//! Runs a whole download: storage, resume, peer connections, verification.
//!
//! Peers arrive on a channel (the peer pool), so the engine doesn't care
//! whether they came from an HTTP tracker, a UDP tracker, the DHT or PEX.

use diphy_core::Metainfo;
use diphy_peer::Bitfield;
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};

use crate::picker::{CompletedPiece, PeerKey, Picker};
use crate::resume::{ResumeData, resume_path};
use crate::session::{self, Ctrl, Exit, SessionStats};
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
    /// Hashing existing data on disk.
    Checking {
        done: u32,
        total: u32,
    },
    Downloading,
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

/// Download `meta` into `out_dir`. Returns when the torrent is complete or
/// `shutdown` becomes true. Resume data is saved either way.
pub async fn download(
    meta: &Metainfo,
    out_dir: &Path,
    our_id: [u8; 20],
    cfg: EngineConfig,
    mut peer_rx: mpsc::Receiver<SocketAddr>,
    mut shutdown: watch::Receiver<bool>,
    progress_tx: watch::Sender<Progress>,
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
                    });
                }
            }
        }
        None => Bitfield::empty(num_pieces),
    };
    let resumed_pieces = have.count();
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

    let complete = loop {
        if shared.picker.lock().expect("picker lock").is_complete() {
            break true;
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
                let (exit, stats) = session::run(addr, key, sh, ctrl_rx).await;
                (key, addr, exit, stats)
            });
        }

        tokio::select! {
            a = peer_rx.recv(), if peer_rx_open => match a {
                Some(addr) => {
                    if addr.port() != 0 && !peers.contains_key(&addr) {
                        peers.insert(addr, PeerEntry { state: PeerState::Queued, failures: 0 });
                        queues.entry(family(&addr)).or_default().push_back(addr);
                    }
                }
                None => peer_rx_open = false,
            },
            Some(joined) = active.join_next(), if !active.is_empty() => {
                let Ok((key, addr, exit, stats)) = joined else { continue };
                shared.sessions.lock().expect("sessions lock").remove(&key);
                *exits.entry(exit.category()).or_default() += 1;
                if let Some(entry) = peers.get_mut(&addr) {
                    if exit.is_permanent() {
                        entry.state = PeerState::Dead;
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
                fill_progress(&mut progress, &shared, &hash_failures, &peers, active.len());
                progress.phase = Phase::Downloading;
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
    })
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
            Ok(Ok(true)) => shared
                .picker
                .lock()
                .expect("picker lock")
                .piece_checked(index, true),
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
