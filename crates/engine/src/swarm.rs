//! Runs a whole download: storage, resume, peer connections, verification.
//!
//! Peers arrive on a channel (the peer pool), so the engine doesn't care
//! whether they came from an HTTP tracker, a UDP tracker, the DHT or PEX.

use diphy_core::Metainfo;
use diphy_peer::{Bitfield, Encryption, MseStream};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};

use crate::choker::{PeerRates, choose_unchoked, pick_optimistic};
use crate::picker::{CompletedPiece, PeerKey, Picker};
use crate::ratelimit::RateLimiter;
use crate::resume::{ResumeData, resume_path};
use crate::session::{self, Ctrl, Exit, Origin, SessionStats};
use crate::storage::{Storage, file_paths, sanitize_component};

#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Simultaneous peer connections (including ones still connecting).
    pub max_peers: usize,
    pub connect_timeout: Duration,
    pub handshake_timeout: Duration,
    /// Requests outstanding with no data for this long: drop the peer.
    pub request_timeout: Duration,
    /// Interested but still choked after this long: drop the peer.
    pub choke_timeout: Duration,
    /// Nothing we need from this peer for this long: drop it.
    pub not_useful_timeout: Duration,
    /// No message at all for this long: drop the peer.
    pub idle_timeout: Duration,
    pub keepalive_interval: Duration,
    pub initial_pipeline: usize,
    pub max_pipeline: usize,
    /// Memory for pieces in progress (each holds a piece-sized buffer).
    pub max_buffer_bytes: u64,
    pub resume_save_interval: Duration,
    /// Base wait before reconnecting to a peer that failed (grows per failure).
    pub retry_backoff: Duration,
    /// Give up on a peer address after this many failures in a row.
    pub max_failures: u32,
    /// Ignore resume data and hash every piece on disk.
    pub force_recheck: bool,
    /// Keep running and uploading after the download completes.
    pub seed: bool,
    /// Peers we upload to at once (including one optimistic slot).
    pub upload_slots: usize,
    /// Upload limit in bytes/s; `None` = unlimited.
    pub max_upload_rate: Option<u64>,
    /// How often the choker re-ranks peers.
    pub choke_interval: Duration,
    /// How often the optimistic unchoke rotates.
    pub optimistic_interval: Duration,
    /// Exchange peer lists with peers (BEP 11). Always off for private
    /// torrents (BEP 27), whatever this says.
    pub pex: bool,
    /// How often to send PEX updates to each peer.
    pub pex_interval: Duration,
    /// Our DHT node, if running: advertised to peers (handshake bit and
    /// `port` message), and peers' DHT ports are sent to it. Ignored for
    /// private torrents (BEP 27).
    pub dht: Option<DhtLink>,
    /// Protocol encryption (MSE/PE): try it first when dialling and accept
    /// both kinds of incoming connection (`Prefer`), insist on it
    /// (`Require`), or never use it (`Off`).
    pub encryption: Encryption,
}

/// Connects the engine to a DHT node running elsewhere.
#[derive(Debug, Clone)]
pub struct DhtLink {
    /// Our DHT node's UDP port.
    pub port: u16,
    /// Receives `ip:port` of peers' DHT nodes (from their `port` messages).
    pub nodes: mpsc::UnboundedSender<SocketAddr>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            max_peers: 50,
            connect_timeout: Duration::from_secs(5),
            handshake_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(30),
            choke_timeout: Duration::from_secs(120),
            not_useful_timeout: Duration::from_secs(120),
            idle_timeout: Duration::from_secs(180),
            keepalive_interval: Duration::from_secs(90),
            initial_pipeline: 16,
            max_pipeline: 128,
            max_buffer_bytes: 64 * 1024 * 1024,
            resume_save_interval: Duration::from_secs(30),
            retry_backoff: Duration::from_secs(60),
            max_failures: 3,
            force_recheck: false,
            seed: false,
            upload_slots: 4,
            max_upload_rate: None,
            choke_interval: Duration::from_secs(10),
            optimistic_interval: Duration::from_secs(30),
            pex: true,
            pex_interval: Duration::from_secs(60),
            dht: None,
            encryption: Encryption::Prefer,
        }
    }
}

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("disk error: {0}")]
    Io(String),
    #[error("{0}")]
    Other(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Phase {
    #[default]
    Starting,
    /// Magnet link: getting the torrent's metadata from peers. Set by the
    /// caller before the engine starts (the engine needs the metadata).
    FetchingMetadata,
    /// Hashing existing data on disk.
    Checking {
        done: u32,
        total: u32,
    },
    Downloading,
    /// Download finished; uploading to others.
    Seeding,
    Complete,
    Stopping,
}

#[derive(Debug, Clone, Default)]
pub struct Progress {
    pub phase: Phase,
    pub have_pieces: u32,
    pub total_pieces: u32,
    pub bytes_have: u64,
    pub total_bytes: u64,
    /// Accepted payload this session.
    pub downloaded: u64,
    /// Duplicate, late or unrequested data.
    pub wasted: u64,
    pub hash_failures: u32,
    /// Bytes per second, smoothed.
    pub rate: f64,
    pub peers_v4: usize,
    pub peers_v6: usize,
    /// Sessions running, including ones still connecting.
    pub sessions: usize,
    /// Addresses known and not banned.
    pub known_peers: usize,
    pub endgame: bool,
    /// Bytes uploaded this session.
    pub uploaded: u64,
    /// Upload bytes per second, smoothed.
    pub upload_rate: f64,
    /// Peer addresses learned through PEX.
    pub pex_learned: u64,
    /// Every piece was already on disk when the engine started (a seed
    /// mustn't tell trackers it "completed" a download).
    pub started_complete: bool,
}

#[derive(Debug, Clone)]
pub struct Summary {
    pub complete: bool,
    pub downloaded: u64,
    pub wasted: u64,
    pub hash_failures: u32,
    pub elapsed: Duration,
    pub resumed_pieces: u32,
    pub path: PathBuf,
    /// How sessions ended, by category.
    pub exits: BTreeMap<&'static str, u32>,
    pub uploaded: u64,
    pub pex_learned: u64,
    /// Peer connections that completed a handshake, and how many of those
    /// were encrypted.
    pub connections: u64,
    pub encrypted: u64,
}

pub(crate) enum VerifyMsg {
    Piece(CompletedPiece),
    /// Reply once everything queued before this has been processed.
    Flush(oneshot::Sender<()>),
}

/// State shared by all sessions.
pub(crate) struct Shared {
    pub info_hash: [u8; 20],
    pub our_id: [u8; 20],
    pub num_pieces: u32,
    pub cfg: EngineConfig,
    pub picker: Mutex<Picker>,
    pub sessions: Mutex<HashMap<PeerKey, mpsc::UnboundedSender<Ctrl>>>,
    pub verify_tx: mpsc::UnboundedSender<VerifyMsg>,
    pub downloaded: AtomicU64,
    pub wasted: AtomicU64,
    pub connected_v4: AtomicUsize,
    pub connected_v6: AtomicUsize,
    pub complete: AtomicBool,
    pub storage: Arc<Storage>,
    pub upload_limit: RateLimiter,
    pub uploaded: AtomicU64,
    /// Peer ids we're connected to (one connection per peer).
    /// Peer id -> (session, whether we dialled it).
    pub peer_ids: Mutex<HashMap<[u8; 20], (PeerKey, bool)>>,
    /// Latest rates per session, for the choker.
    pub rates: Mutex<HashMap<PeerKey, PeerRates>>,
    /// Our listening port, sent in the extension handshake.
    pub listen_port: Option<u16>,
    pub pex_enabled: bool,
    /// Where each connected peer can be reached (shared via PEX).
    pub listen_addrs: Mutex<HashMap<PeerKey, SocketAddr>>,
    /// Peers learned from PEX go to the swarm's peer pool.
    pub pex_tx: mpsc::UnboundedSender<SocketAddr>,
    pub pex_learned: AtomicU64,
    /// Our DHT node (`None` for private torrents).
    pub dht: Option<DhtLink>,
    /// The info dictionary, served to peers fetching it for a magnet link
    /// (BEP 9). `None` for private torrents.
    pub metadata: Option<Arc<[u8]>>,
    /// Handshakes completed / of those, encrypted.
    pub handshakes: AtomicU64,
    pub encrypted: AtomicU64,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Family {
    V4,
    V6,
}

fn family(addr: &SocketAddr) -> Family {
    match addr.ip() {
        IpAddr::V4(_) => Family::V4,
        IpAddr::V6(v) if v.to_ipv4_mapped().is_some() => Family::V4,
        IpAddr::V6(_) => Family::V6,
    }
}

enum PeerState {
    Queued,
    Active,
    Backoff { until: Instant },
    Dead,
}

struct PeerEntry {
    state: PeerState,
    failures: u32,
}

/// Where incoming peer connections come from.
pub enum Listen {
    /// Outgoing connections only.
    None,
    /// Our own listening sockets (see [`crate::listen::bind`]).
    Sockets(Vec<TcpListener>),
    /// Connections accepted by a listener shared by several torrents and
    /// already routed to this one (see the client crate). `port` is that
    /// listener's port, which we tell peers.
    Routed {
        rx: mpsc::Receiver<(MseStream<TcpStream>, SocketAddr)>,
        port: u16,
    },
}

/// Download `meta` into `out_dir`, uploading to peers along the way.
/// Returns when the torrent is complete (or, with `cfg.seed`, only when
/// `shutdown` becomes true). Resume data is saved either way.
///
/// `listeners` accept incoming connections (see [`crate::listen::bind`]);
/// pass an empty list to only make outgoing connections.
#[allow(clippy::too_many_arguments)]
pub async fn download(
    meta: &Metainfo,
    out_dir: &Path,
    our_id: [u8; 20],
    cfg: EngineConfig,
    peer_rx: mpsc::Receiver<SocketAddr>,
    shutdown: watch::Receiver<bool>,
    progress_tx: watch::Sender<Progress>,
    listeners: Vec<TcpListener>,
) -> Result<Summary, EngineError> {
    let listen = if listeners.is_empty() {
        Listen::None
    } else {
        Listen::Sockets(listeners)
    };
    download_with(
        meta,
        out_dir,
        our_id,
        cfg,
        peer_rx,
        shutdown,
        progress_tx,
        listen,
    )
    .await
}

/// [`download`], with any [`Listen`] source of incoming connections.
#[allow(clippy::too_many_arguments)]
pub async fn download_with(
    meta: &Metainfo,
    out_dir: &Path,
    our_id: [u8; 20],
    cfg: EngineConfig,
    mut peer_rx: mpsc::Receiver<SocketAddr>,
    mut shutdown: watch::Receiver<bool>,
    progress_tx: watch::Sender<Progress>,
    listen: Listen,
) -> Result<Summary, EngineError> {
    let started = Instant::now();
    let info = &meta.info;
    let num_pieces = info.num_pieces() as u32;
    let info_hash: [u8; 20] = meta
        .info_hash
        .as_bytes()
        .try_into()
        .map_err(|_| EngineError::Other("only v1 torrents are supported".into()))?;
    let storage = Arc::new(Storage::new(file_paths(info, out_dir), info.piece_length));
    let resume_file = resume_path(out_dir, &sanitize_component(&info.name));
    let file_sizes: Vec<u64> = info.files.iter().map(|f| f.length).collect();
    let path = out_dir.join(sanitize_component(&info.name));

    let mut progress = Progress {
        total_pieces: num_pieces,
        total_bytes: info.total_length(),
        ..Progress::default()
    };
    let _ = progress_tx.send(progress.clone());

    // ---- what do we already have? ------------------------------------------
    let resumed = if cfg.force_recheck {
        None
    } else {
        ResumeData::load(&resume_file, &info_hash, num_pieces, &file_sizes)
            .filter(|_| storage.files_complete_size())
    };
    let had_files = storage.any_file_exists();
    {
        let s = storage.clone();
        tokio::task::spawn_blocking(move || s.allocate())
            .await
            .map_err(|e| EngineError::Other(e.to_string()))?
            .map_err(|e| EngineError::Io(e.to_string()))?;
    }
    let have = match resumed {
        Some(r) => r.have,
        None if had_files => {
            let stop = Arc::new(AtomicBool::new(false));
            let checked = recheck(meta, storage.clone(), &progress_tx, &mut shutdown, stop).await?;
            match checked {
                Some(h) => h,
                None => {
                    // Interrupted while checking: nothing reliable to save.
                    return Ok(Summary {
                        complete: false,
                        downloaded: 0,
                        wasted: 0,
                        hash_failures: 0,
                        elapsed: started.elapsed(),
                        resumed_pieces: 0,
                        path,
                        exits: BTreeMap::new(),
                        uploaded: 0,
                        pex_learned: 0,
                        connections: 0,
                        encrypted: 0,
                    });
                }
            }
        }
        None => Bitfield::empty(num_pieces),
    };
    let resumed_pieces = have.count();
    progress.started_complete = resumed_pieces == num_pieces;
    let _ = progress_tx.send(progress.clone());
    save_resume(&storage, &resume_file, info_hash, &have, &file_sizes).await?;

    let max_partial = (cfg.max_buffer_bytes / info.piece_length.max(1)).clamp(4, 1024) as usize;
    let picker = Picker::new(
        num_pieces,
        info.piece_length,
        info.total_length(),
        have,
        max_partial,
    );
    let (verify_tx, verify_rx) = mpsc::unbounded_channel();
    let (pex_tx, mut pex_rx) = mpsc::unbounded_channel::<SocketAddr>();
    let (listeners, mut routed_rx, listen_port) = match listen {
        Listen::None => (Vec::new(), None, None),
        Listen::Sockets(l) => {
            let port = l
                .first()
                .and_then(|l| l.local_addr().ok())
                .map(|a| a.port());
            (l, None, port)
        }
        Listen::Routed { rx, port } => (Vec::new(), Some(rx), Some(port)),
    };
    let shared = Arc::new(Shared {
        info_hash,
        our_id,
        num_pieces,
        cfg: cfg.clone(),
        picker: Mutex::new(picker),
        sessions: Mutex::new(HashMap::new()),
        verify_tx,
        downloaded: AtomicU64::new(0),
        wasted: AtomicU64::new(0),
        connected_v4: AtomicUsize::new(0),
        connected_v6: AtomicUsize::new(0),
        complete: AtomicBool::new(false),
        storage: storage.clone(),
        upload_limit: RateLimiter::new(cfg.max_upload_rate),
        uploaded: AtomicU64::new(0),
        peer_ids: Mutex::new(HashMap::new()),
        rates: Mutex::new(HashMap::new()),
        listen_port,
        // BEP 27: private torrents must only get peers from their tracker.
        pex_enabled: cfg.pex && !info.private,
        listen_addrs: Mutex::new(HashMap::new()),
        pex_tx,
        pex_learned: AtomicU64::new(0),
        dht: cfg.dht.clone().filter(|_| !info.private),
        metadata: (!info.private).then(|| meta.info_bytes.clone()),
        handshakes: AtomicU64::new(0),
        encrypted: AtomicU64::new(0),
    });

    // ---- verifier: hash, write, mark ---------------------------------------
    let hash_failures = Arc::new(AtomicUsize::new(0));
    let fatal: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let verifier = tokio::spawn(verifier(
        verify_rx,
        shared.clone(),
        storage.clone(),
        meta.info.pieces.clone(),
        hash_failures.clone(),
        fatal.clone(),
    ));

    // ---- connections ----------------------------------------------------------
    let mut peers: HashMap<SocketAddr, PeerEntry> = HashMap::new();
    let mut queues: BTreeMap<Family, VecDeque<SocketAddr>> = BTreeMap::new();
    let mut prefer_v4 = true;
    let mut active: JoinSet<(PeerKey, SocketAddr, Exit, SessionStats)> = JoinSet::new();
    let mut next_key: PeerKey = 1;
    let mut exits: BTreeMap<&'static str, u32> = BTreeMap::new();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_save = Instant::now();
    let mut last_downloaded = 0u64;
    let mut peer_rx_open = true;
    let mut last_uploaded = 0u64;

    // Incoming connections: one accept task per listener (IPv4, IPv6).
    let (incoming_tx, mut incoming_rx) = mpsc::channel::<(TcpStream, SocketAddr)>(64);
    let mut acceptors = JoinSet::new();
    for l in listeners {
        let tx = incoming_tx.clone();
        acceptors.spawn(async move {
            loop {
                match l.accept().await {
                    Ok(conn) => {
                        if tx.send(conn).await.is_err() {
                            return;
                        }
                    }
                    // e.g. too many open files: back off briefly.
                    Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
                }
            }
        });
    }
    drop(incoming_tx);

    // Choker state.
    let mut unchoked: HashSet<PeerKey> = HashSet::new();
    let mut optimistic: Option<PeerKey> = None;
    let mut last_choke = Instant::now() - cfg.choke_interval;
    let mut last_optimistic = Instant::now() - cfg.optimistic_interval;
    let mut seeding = false;
    let mut rng_state = u64::from_le_bytes(our_id[12..20].try_into().expect("8 bytes")) | 1;

    let complete = loop {
        if shared.picker.lock().expect("picker lock").is_complete() {
            if !cfg.seed {
                break true;
            }
            if !seeding {
                // Switch to seeding: sessions now only upload, and drop
                // peers that are complete too.
                seeding = true;
                shared.complete.store(true, Ordering::Relaxed);
                let have = shared.picker.lock().expect("picker lock").have().clone();
                save_resume(&storage, &resume_file, info_hash, &have, &file_sizes).await?;
                // With up-to-date counts: a torrent that starts complete
                // must not show as a seed with nothing yet.
                fill_progress(&mut progress, &shared, &hash_failures, &peers, active.len());
                progress.phase = Phase::Seeding;
                let _ = progress_tx.send(progress.clone());
            }
        }
        if fatal.lock().expect("fatal lock").is_some() || *shutdown.borrow() {
            break false;
        }

        // Start connections, alternating IPv4 / IPv6.
        while active.len() < cfg.max_peers {
            let order = if prefer_v4 {
                [Family::V4, Family::V6]
            } else {
                [Family::V6, Family::V4]
            };
            let Some(addr) = order
                .iter()
                .find_map(|f| queues.get_mut(f).and_then(VecDeque::pop_front))
            else {
                break;
            };
            prefer_v4 = !prefer_v4;
            let Some(entry) = peers.get_mut(&addr) else {
                continue;
            };
            if !matches!(entry.state, PeerState::Queued) {
                continue;
            }
            entry.state = PeerState::Active;
            let key = next_key;
            next_key += 1;
            let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
            shared
                .sessions
                .lock()
                .expect("sessions lock")
                .insert(key, ctrl_tx);
            let sh = shared.clone();
            active.spawn(async move {
                let (exit, stats) = session::run(Origin::Outgoing(addr), key, sh, ctrl_rx).await;
                (key, addr, exit, stats)
            });
        }

        tokio::select! {
            Some((stream, addr)) = incoming_rx.recv() => {
                // A little headroom over max_peers for incoming peers; past
                // that, just close the connection.
                if active.len() < cfg.max_peers + 5 {
                    let key = next_key;
                    next_key += 1;
                    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
                    shared.sessions.lock().expect("sessions lock").insert(key, ctrl_tx);
                    let sh = shared.clone();
                    active.spawn(async move {
                        let (exit, stats) = session::run(Origin::Incoming(stream, addr), key, sh, ctrl_rx).await;
                        (key, addr, exit, stats)
                    });
                }
            }
            r = async { routed_rx.as_mut().expect("checked").recv().await }, if routed_rx.is_some() => match r {
                Some((stream, addr)) => {
                    if active.len() < cfg.max_peers + 5 {
                        let key = next_key;
                        next_key += 1;
                        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
                        shared.sessions.lock().expect("sessions lock").insert(key, ctrl_tx);
                        let sh = shared.clone();
                        active.spawn(async move {
                            let (exit, stats) = session::run(Origin::Routed(Box::new(stream), addr), key, sh, ctrl_rx).await;
                            (key, addr, exit, stats)
                        });
                    }
                }
                None => routed_rx = None,
            },
            a = peer_rx.recv(), if peer_rx_open => match a {
                Some(addr) => add_candidate(&mut peers, &mut queues, addr),
                None => peer_rx_open = false,
            },
            Some(addr) = pex_rx.recv() => add_candidate(&mut peers, &mut queues, addr),
            Some(joined) = active.join_next(), if !active.is_empty() => {
                let Ok((key, addr, exit, stats)) = joined else { continue };
                shared.sessions.lock().expect("sessions lock").remove(&key);
                *exits.entry(exit.category()).or_default() += 1;
                if let Some(entry) = peers.get_mut(&addr) {
                    if exit.is_permanent() {
                        entry.state = PeerState::Dead;
                    } else if matches!(exit, Exit::Duplicate) {
                        // Connected over another connection: not a failure.
                        // Retry much later in case that connection drops.
                        entry.state = PeerState::Backoff { until: Instant::now() + cfg.retry_backoff * 5 };
                    } else if matches!(exit, Exit::Finished) {
                        entry.state = PeerState::Queued;
                        queues.entry(family(&addr)).or_default().push_back(addr);
                    } else {
                        // A peer that gave us data is worth retrying soon.
                        entry.failures = if stats.bytes > 0 { 0 } else { entry.failures + 1 };
                        if entry.failures >= cfg.max_failures {
                            entry.state = PeerState::Dead;
                        } else {
                            let wait = cfg.retry_backoff * entry.failures.max(1);
                            entry.state = PeerState::Backoff { until: Instant::now() + wait };
                        }
                    }
                }
            }
            _ = tick.tick() => {
                let now = Instant::now();
                for (addr, e) in peers.iter_mut() {
                    if let PeerState::Backoff { until } = e.state {
                        if until <= now {
                            e.state = PeerState::Queued;
                            queues.entry(family(addr)).or_default().push_back(*addr);
                        }
                    }
                }
                let downloaded = shared.downloaded.load(Ordering::Relaxed);
                let instant = (downloaded - last_downloaded) as f64;
                last_downloaded = downloaded;
                progress.rate = if progress.rate == 0.0 { instant } else { progress.rate * 0.7 + instant * 0.3 };
                let uploaded = shared.uploaded.load(Ordering::Relaxed);
                let up_instant = (uploaded - last_uploaded) as f64;
                last_uploaded = uploaded;
                progress.upload_rate = progress.upload_rate * 0.7 + up_instant * 0.3;
                fill_progress(&mut progress, &shared, &hash_failures, &peers, active.len());
                progress.phase = if seeding { Phase::Seeding } else { Phase::Downloading };

                // ---- choker ----
                let rates: Vec<PeerRates> = shared.rates.lock().expect("rates lock").values().copied().collect();
                let interested: HashSet<PeerKey> = rates.iter().filter(|r| r.interested).map(|r| r.key).collect();
                let regular_slots = cfg.upload_slots.saturating_sub(1).max(1);
                if now.duration_since(last_optimistic) >= cfg.optimistic_interval
                    || optimistic.is_some_and(|o| !interested.contains(&o))
                {
                    let regular = choose_unchoked(&rates, seeding, regular_slots, None);
                    rng_state ^= rng_state << 13;
                    rng_state ^= rng_state >> 7;
                    rng_state ^= rng_state << 17;
                    optimistic = pick_optimistic(&rates, &regular, rng_state);
                    last_optimistic = now;
                }
                let target: HashSet<PeerKey> = if now.duration_since(last_choke) >= cfg.choke_interval {
                    last_choke = now;
                    choose_unchoked(&rates, seeding, regular_slots, optimistic)
                } else {
                    // Between rounds: drop peers that left or lost interest,
                    // and fill free slots right away so new peers needn't
                    // wait up to 10 s.
                    let mut t: HashSet<PeerKey> = unchoked.intersection(&interested).copied().collect();
                    for k in choose_unchoked(&rates, seeding, cfg.upload_slots, optimistic) {
                        if t.len() >= cfg.upload_slots {
                            break;
                        }
                        t.insert(k);
                    }
                    t
                };
                {
                    let sessions = shared.sessions.lock().expect("sessions lock");
                    for k in target.difference(&unchoked) {
                        if let Some(tx) = sessions.get(k) {
                            let _ = tx.send(Ctrl::Unchoke);
                        }
                    }
                    for k in unchoked.difference(&target) {
                        if let Some(tx) = sessions.get(k) {
                            let _ = tx.send(Ctrl::Choke);
                        }
                    }
                }
                unchoked = target;
                let _ = progress_tx.send(progress.clone());
                if now.duration_since(last_save) >= cfg.resume_save_interval {
                    last_save = now;
                    let have = shared.picker.lock().expect("picker lock").have().clone();
                    save_resume(&storage, &resume_file, info_hash, &have, &file_sizes).await?;
                }
            }
            _ = shutdown.changed() => {}
        }
    };

    // ---- wind down ------------------------------------------------------------
    shared.complete.store(complete, Ordering::Relaxed);
    progress.phase = if complete {
        Phase::Complete
    } else {
        Phase::Stopping
    };
    let _ = progress_tx.send(progress.clone());
    acceptors.abort_all();
    active.abort_all();
    while let Some(joined) = active.join_next().await {
        if let Ok((key, _, exit, _)) = joined {
            shared.sessions.lock().expect("sessions lock").remove(&key);
            *exits.entry(exit.category()).or_default() += 1;
        }
    }
    // Let every queued piece get hashed and written before the final save.
    let (done_tx, done_rx) = oneshot::channel();
    let _ = shared.verify_tx.send(VerifyMsg::Flush(done_tx));
    let _ = done_rx.await;
    verifier.abort();

    let have = shared.picker.lock().expect("picker lock").have().clone();
    save_resume(&storage, &resume_file, info_hash, &have, &file_sizes).await?;
    {
        let s = storage.clone();
        let _ = tokio::task::spawn_blocking(move || s.close()).await;
    }
    let complete = have.count() == num_pieces;
    fill_progress(&mut progress, &shared, &hash_failures, &peers, 0);
    progress.phase = if complete {
        Phase::Complete
    } else {
        Phase::Stopping
    };
    progress.rate = 0.0;
    let _ = progress_tx.send(progress.clone());

    if let Some(err) = fatal.lock().expect("fatal lock").take() {
        return Err(EngineError::Io(err));
    }
    Ok(Summary {
        complete,
        downloaded: shared.downloaded.load(Ordering::Relaxed),
        wasted: shared.wasted.load(Ordering::Relaxed),
        hash_failures: hash_failures.load(Ordering::Relaxed) as u32,
        elapsed: started.elapsed(),
        resumed_pieces,
        path,
        exits,
        uploaded: shared.uploaded.load(Ordering::Relaxed),
        pex_learned: shared.pex_learned.load(Ordering::Relaxed),
        connections: shared.handshakes.load(Ordering::Relaxed),
        encrypted: shared.encrypted.load(Ordering::Relaxed),
    })
}

/// Most peer addresses we keep. PEX lets peers tell us about others, so
/// without a cap a hostile swarm could grow this without bound.
const MAX_KNOWN_PEERS: usize = 2000;

fn add_candidate(
    peers: &mut HashMap<SocketAddr, PeerEntry>,
    queues: &mut BTreeMap<Family, VecDeque<SocketAddr>>,
    addr: SocketAddr,
) {
    if addr.port() != 0 && !peers.contains_key(&addr) && peers.len() < MAX_KNOWN_PEERS {
        peers.insert(
            addr,
            PeerEntry {
                state: PeerState::Queued,
                failures: 0,
            },
        );
        queues.entry(family(&addr)).or_default().push_back(addr);
    }
}

fn fill_progress(
    p: &mut Progress,
    shared: &Shared,
    hash_failures: &AtomicUsize,
    peers: &HashMap<SocketAddr, PeerEntry>,
    sessions: usize,
) {
    {
        let picker = shared.picker.lock().expect("picker lock");
        p.have_pieces = picker.have_count();
        p.bytes_have = picker.bytes_have();
        p.endgame = picker.in_endgame();
    }
    p.downloaded = shared.downloaded.load(Ordering::Relaxed);
    p.wasted = shared.wasted.load(Ordering::Relaxed);
    p.hash_failures = hash_failures.load(Ordering::Relaxed) as u32;
    p.peers_v4 = shared.connected_v4.load(Ordering::Relaxed);
    p.peers_v6 = shared.connected_v6.load(Ordering::Relaxed);
    p.sessions = sessions;
    p.uploaded = shared.uploaded.load(Ordering::Relaxed);
    p.pex_learned = shared.pex_learned.load(Ordering::Relaxed);
    p.known_peers = peers
        .values()
        .filter(|e| !matches!(e.state, PeerState::Dead))
        .count();
}

async fn verifier(
    mut rx: mpsc::UnboundedReceiver<VerifyMsg>,
    shared: Arc<Shared>,
    storage: Arc<Storage>,
    hashes: Vec<[u8; 20]>,
    hash_failures: Arc<AtomicUsize>,
    fatal: Arc<Mutex<Option<String>>>,
) {
    while let Some(msg) = rx.recv().await {
        let piece = match msg {
            VerifyMsg::Flush(reply) => {
                let _ = reply.send(());
                continue;
            }
            VerifyMsg::Piece(p) => p,
        };
        let expected = hashes[piece.index as usize];
        let storage = storage.clone();
        let index = piece.index;
        let data = piece.data;
        let result = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
            let digest: [u8; 20] = Sha1::digest(&data).into();
            if digest != expected {
                return Ok(false);
            }
            storage.write_piece(index, &data)?;
            Ok(true)
        })
        .await;
        match result {
            Ok(Ok(true)) => {
                shared
                    .picker
                    .lock()
                    .expect("picker lock")
                    .piece_checked(index, true);
                // Tell every peer we have it, so they can download it from us.
                for tx in shared.sessions.lock().expect("sessions lock").values() {
                    let _ = tx.send(Ctrl::Have(index));
                }
            }
            Ok(Ok(false)) => {
                hash_failures.fetch_add(1, Ordering::Relaxed);
                let mut picker = shared.picker.lock().expect("picker lock");
                picker.piece_checked(index, false);
                if let [only] = piece.contributors[..] {
                    // One peer sent the whole piece: it's certainly guilty.
                    // Throw away everything else it sent too.
                    picker.discard_contributions(only);
                    if let Some(tx) = shared.sessions.lock().expect("sessions lock").get(&only) {
                        let _ = tx.send(Ctrl::Ban);
                    }
                } else {
                    // Can't tell who: make each one prove itself alone.
                    picker.set_parole(&piece.contributors);
                }
            }
            Ok(Err(e)) => {
                *fatal.lock().expect("fatal lock") = Some(format!("writing piece {index}: {e}"));
                shared
                    .picker
                    .lock()
                    .expect("picker lock")
                    .piece_checked(index, false);
            }
            Err(e) => {
                *fatal.lock().expect("fatal lock") = Some(format!("verifier task failed: {e}"));
            }
        }
    }
}

async fn save_resume(
    storage: &Arc<Storage>,
    path: &Path,
    info_hash: [u8; 20],
    have: &Bitfield,
    file_sizes: &[u64],
) -> Result<(), EngineError> {
    // Order matters: `have` was snapshotted *before* this flush, so every
    // piece it lists has already been written and is now on disk.
    let data = ResumeData {
        info_hash,
        have: have.clone(),
        file_sizes: file_sizes.to_vec(),
    };
    let s = storage.clone();
    let p = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        s.flush()?;
        data.save(&p)
    })
    .await
    .map_err(|e| EngineError::Other(e.to_string()))?
    .map_err(|e| EngineError::Io(format!("saving resume data: {e}")))
}

/// Hash every piece already on disk. Returns `None` if interrupted.
async fn recheck(
    meta: &Metainfo,
    storage: Arc<Storage>,
    progress_tx: &watch::Sender<Progress>,
    shutdown: &mut watch::Receiver<bool>,
    stop: Arc<AtomicBool>,
) -> Result<Option<Bitfield>, EngineError> {
    let total = meta.info.num_pieces() as u32;
    let hashes = meta.info.pieces.clone();
    let done = Arc::new(AtomicUsize::new(0));
    let (s, d, st) = (storage.clone(), done.clone(), stop.clone());
    let mut task = tokio::task::spawn_blocking(move || -> std::io::Result<Option<Bitfield>> {
        let mut have = Bitfield::empty(total);
        for i in 0..total {
            if st.load(Ordering::Relaxed) {
                return Ok(None);
            }
            let data = s.read_piece(i)?;
            let digest: [u8; 20] = Sha1::digest(&data).into();
            if digest == hashes[i as usize] {
                have.set(i);
            }
            d.store(i as usize + 1, Ordering::Relaxed);
        }
        Ok(Some(have))
    });
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            r = &mut task => {
                return r
                    .map_err(|e| EngineError::Other(e.to_string()))?
                    .map_err(|e| EngineError::Io(format!("checking existing data: {e}")));
            }
            _ = tick.tick() => {
                let mut p = progress_tx.borrow().clone();
                p.phase = Phase::Checking { done: done.load(Ordering::Relaxed) as u32, total };
                let _ = progress_tx.send(p);
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    stop.store(true, Ordering::Relaxed);
                }
            }
        }
    }
}
