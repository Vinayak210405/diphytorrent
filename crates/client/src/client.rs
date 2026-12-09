//! The multi-torrent client: what the desktop app (and later the web UI)
//! drives.
//!
//! - One listening port for every torrent ([`Router`]), one DHT, one peer id.
//! - Add (.torrent bytes or magnet link), pause, resume, remove.
//! - The torrent list is saved, so a restart picks up where it left off
//!   (each torrent's engine resumes from its own resume data).
//! - Status snapshots ([`TorrentStatus`], [`TorrentDetails`]) for the UI to
//!   poll.

use diphy_core::{InfoHash, Magnet, Metainfo, PeerId};
use diphy_engine::storage::{file_paths, sanitize_component};
use diphy_engine::{
    Encryption, EngineConfig, Listen, MetadataProgress, Phase, Progress, listen, resume,
};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::{mpsc, watch};

use diphy_tracker::{TrackerKind, tracker_kind};

use crate::dht::DhtNodes;
use crate::events::{Event, Events, Route};
use crate::router::Router;
use crate::runner::{self, Context, PeerPool, RunConfig, Source};
use crate::state::{self, SavedTorrent};

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("invalid torrent file: {0}")]
    BadTorrent(String),
    #[error("invalid magnet link: {0}")]
    BadMagnet(String),
    #[error("this torrent is already in the list")]
    AlreadyAdded(String),
    #[error("no such torrent")]
    NotFound,
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Where the session, torrent files and DHT nodes are kept.
    pub state_dir: PathBuf,
    /// Default folder for downloads.
    pub download_dir: PathBuf,
    /// Listening port (TCP for peers, UDP for the DHT); the next free one
    /// is used if it's taken.
    pub port: u16,
    pub dht: bool,
    /// Engine settings for every torrent: `seed`, `encryption`,
    /// `max_peers`, `max_upload_rate`, timeouts...
    pub engine: EngineConfig,
    pub numwant: u32,
}

impl ClientConfig {
    pub fn new(state_dir: PathBuf, download_dir: PathBuf) -> Self {
        ClientConfig {
            state_dir,
            download_dir,
            port: 6881,
            dht: true,
            engine: EngineConfig {
                seed: true,
                ..EngineConfig::default()
            },
            numwant: 50,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum TorrentState {
    /// Magnet link: getting the torrent's metadata from peers.
    Metadata,
    Starting,
    /// Hashing data already on disk.
    Checking {
        done: u32,
        total: u32,
    },
    Downloading,
    Seeding,
    /// Done, and not seeding.
    Completed,
    Paused,
    Error(String),
}

#[derive(Debug, Clone)]
pub struct TorrentStatus {
    pub id: String,
    pub name: String,
    pub state: TorrentState,
    pub total_bytes: u64,
    pub have_bytes: u64,
    /// 0.0 to 1.0.
    pub progress: f64,
    pub down_rate: f64,
    pub up_rate: f64,
    pub peers: usize,
    /// Peer addresses known.
    pub known_peers: usize,
    pub downloaded: u64,
    pub uploaded: u64,
    pub eta_secs: Option<u64>,
    pub save_dir: PathBuf,
    pub added_at: u64,
    /// While fetching a magnet link's metadata.
    pub metadata: Option<MetadataProgress>,
}

#[derive(Debug, Clone)]
pub struct TrackerStatus {
    pub url: String,
    pub route: Route,
    /// `None` until the tracker has answered (or failed) for the first
    /// time; then `Ok(peers)` or the error.
    pub result: Option<Result<usize, String>>,
    pub seeders: Option<u64>,
    pub leechers: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct FileStatus {
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Clone)]
pub struct TorrentDetails {
    pub status: TorrentStatus,
    /// `None` until a magnet link's metadata arrives.
    pub files: Option<Vec<FileStatus>>,
    pub piece_length: Option<u64>,
    pub pieces: Option<u32>,
    pub private: bool,
    pub comment: Option<String>,
    pub magnet: String,
    pub trackers: Vec<TrackerStatus>,
}

#[derive(Debug, Clone, Default)]
pub struct GlobalStatus {
    pub port: u16,
    pub down_rate: f64,
    pub up_rate: f64,
    pub torrents: usize,
    pub dht_nodes: usize,
    pub dht: bool,
}

/// What a torrent's run task and event reader share with the client.
#[derive(Default)]
struct Live {
    progress: Mutex<Option<watch::Receiver<Progress>>>,
    /// The last progress seen (kept while paused).
    last: Mutex<Progress>,
    meta: Mutex<Option<Metainfo>>,
    metadata: Mutex<Option<MetadataProgress>>,
    trackers: Mutex<BTreeMap<(String, Route), TrackerStatus>>,
    error: Mutex<Option<String>>,
    /// Finished and stopped (download complete, not seeding).
    completed: AtomicBool,
    running: AtomicBool,
}

struct Entry {
    id: String,
    info_hash: [u8; 20],
    magnet: Option<Magnet>,
    save_dir: PathBuf,
    added_at: u64,
    paused: bool,
    live: Arc<Live>,
    run: Option<Running>,
}

struct Running {
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    peers: mpsc::Sender<SocketAddr>,
}

struct Inner {
    cfg: ClientConfig,
    peer_id: PeerId,
    router: Mutex<Router>,
    port: u16,
    dht: Option<Arc<DhtNodes>>,
    torrents: tokio::sync::Mutex<HashMap<String, Entry>>,
}

/// A handle to the running client (cheap to clone).
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn hex(h: &[u8; 20]) -> String {
    h.iter().map(|b| format!("{b:02x}")).collect()
}

impl Client {
    pub async fn start(cfg: ClientConfig) -> Result<Client, ClientError> {
        std::fs::create_dir_all(cfg.state_dir.join("torrents"))?;
        std::fs::create_dir_all(&cfg.download_dir)?;
        let (listeners, port) = listen::bind(cfg.port, 10)?;
        let router = Router::start(
            listeners,
            cfg.engine.encryption,
            cfg.engine.handshake_timeout,
        );
        let dht = if cfg.dht {
            DhtNodes::start(port, Some(cfg.state_dir.join("dht.dat")))
                .await
                .map(Arc::new)
        } else {
            None
        };
        let client = Client {
            inner: Arc::new(Inner {
                peer_id: PeerId::generate(),
                router: Mutex::new(router),
                port,
                dht,
                torrents: tokio::sync::Mutex::new(HashMap::new()),
                cfg,
            }),
        };
        client.restore().await;
        Ok(client)
    }

    fn session_path(&self) -> PathBuf {
        self.inner.cfg.state_dir.join("session.dat")
    }

    fn torrents_dir(&self) -> PathBuf {
        self.inner.cfg.state_dir.join("torrents")
    }

    pub fn port(&self) -> u16 {
        self.inner.port
    }

    /// Bring back the torrents saved by the last run.
    async fn restore(&self) {
        for saved in state::load(&self.session_path()) {
            let file = self.torrents_dir().join(format!("{}.torrent", saved.id));
            let source = match std::fs::read(&file)
                .ok()
                .and_then(|d| Metainfo::from_bytes(&d).ok())
            {
                Some(m) => Source::Torrent(m),
                None => match saved.magnet.as_deref().map(Magnet::parse) {
                    Some(Ok(mg)) => Source::Magnet(mg),
                    _ => continue, // nothing to run it from
                },
            };
            let magnet = saved.magnet.as_deref().and_then(|m| Magnet::parse(m).ok());
            let _ = self
                .insert(source, magnet, saved.save_dir, saved.paused, saved.added_at)
                .await;
        }
    }

    /// Add a .torrent file's contents.
    pub async fn add_torrent(
        &self,
        data: &[u8],
        save_dir: Option<PathBuf>,
        paused: bool,
    ) -> Result<String, ClientError> {
        let m = Metainfo::from_bytes(data).map_err(|e| ClientError::BadTorrent(e.to_string()))?;
        let id = m.info_hash.to_hex();
        if self.inner.torrents.lock().await.contains_key(&id) {
            return Err(ClientError::AlreadyAdded(id));
        }
        std::fs::write(self.torrents_dir().join(format!("{id}.torrent")), data)?;
        let dir = save_dir.unwrap_or_else(|| self.inner.cfg.download_dir.clone());
        self.insert(Source::Torrent(m), None, dir, paused, now_secs())
            .await
    }

    /// Add a magnet link.
    pub async fn add_magnet(
        &self,
        uri: &str,
        save_dir: Option<PathBuf>,
        paused: bool,
    ) -> Result<String, ClientError> {
        let mg = Magnet::parse(uri).map_err(|e| ClientError::BadMagnet(e.to_string()))?;
        let dir = save_dir.unwrap_or_else(|| self.inner.cfg.download_dir.clone());
        self.insert(
            Source::Magnet(mg.clone()),
            Some(mg),
            dir,
            paused,
            now_secs(),
        )
        .await
    }

    async fn insert(
        &self,
        source: Source,
        magnet: Option<Magnet>,
        save_dir: PathBuf,
        paused: bool,
        added_at: u64,
    ) -> Result<String, ClientError> {
        let InfoHash::V1(info_hash) = source.info_hash();
        let id = hex(&info_hash);
        let mut torrents = self.inner.torrents.lock().await;
        if torrents.contains_key(&id) {
            return Err(ClientError::AlreadyAdded(id));
        }
        let live = Arc::new(Live::default());
        if let Source::Torrent(m) = &source {
            *live.meta.lock().expect("meta lock") = Some(m.clone());
        }
        let mut entry = Entry {
            id: id.clone(),
            info_hash,
            magnet,
            save_dir,
            added_at,
            paused,
            live,
            run: None,
        };
        if !paused {
            self.start_run(&mut entry, source);
        }
        torrents.insert(id.clone(), entry);
        self.save_session(&torrents);
        Ok(id)
    }

    /// The source to (re)start a torrent from: its saved .torrent (or
    /// fetched metadata) if there is one, otherwise its magnet link.
    fn source_of(&self, e: &Entry) -> Option<Source> {
        if let Some(m) = e.live.meta.lock().expect("meta lock").clone() {
            return Some(Source::Torrent(m));
        }
        e.magnet.clone().map(Source::Magnet)
    }

    fn start_run(&self, e: &mut Entry, source: Source) {
        let inner = &self.inner;
        let (stop_tx, stop_rx) = watch::channel(false);
        let (prog_tx, prog_rx) = watch::channel(Progress::default());
        let pool = PeerPool::new();
        let peers = pool.tx.clone();
        // A magnet link's peers (`x.pe`) are tried on every start, not just
        // the first: once the metadata is in, the torrent restarts from its
        // saved .torrent, which doesn't carry them.
        if let (Some(mg), Source::Torrent(_)) = (&e.magnet, &source) {
            for a in &mg.peers {
                let _ = peers.try_send(*a);
            }
        }
        let rx = inner
            .router
            .lock()
            .expect("router lock")
            .register(e.info_hash);
        let listen = Listen::Routed {
            rx,
            port: inner.port,
        };
        let cfg = RunConfig {
            out_dir: e.save_dir.clone(),
            engine: inner.cfg.engine.clone(),
            numwant: inner.cfg.numwant,
            metadata_dir: Some(self.torrents_dir()),
        };
        let ctx = Context {
            peer_id: inner.peer_id,
            port: inner.port,
            dht: inner.dht.clone(),
        };
        let live = e.live.clone();
        *live.progress.lock().expect("progress lock") = Some(prog_rx);
        *live.error.lock().expect("error lock") = None;
        live.completed.store(false, Ordering::Relaxed);
        live.running.store(true, Ordering::Relaxed);
        let (events, mut events_rx) = Events::new();
        {
            let live = live.clone();
            tokio::spawn(async move {
                while let Some(ev) = events_rx.recv().await {
                    on_event(&live, ev);
                }
            });
        }
        let task = tokio::spawn(async move {
            let result =
                runner::run(source, cfg, ctx, pool, listen, stop_rx, prog_tx, events).await;
            if let Some(rx) = live.progress.lock().expect("progress lock").take() {
                *live.last.lock().expect("last lock") = rx.borrow().clone();
            }
            match result {
                Ok(r) => {
                    if let Some(m) = r.meta {
                        *live.meta.lock().expect("meta lock") = Some(m);
                    }
                    if r.summary.as_ref().is_some_and(|s| s.complete) {
                        live.completed.store(true, Ordering::Relaxed);
                    }
                }
                Err(e) => *live.error.lock().expect("error lock") = Some(e.to_string()),
            }
            live.running.store(false, Ordering::Relaxed);
        });
        e.run = Some(Running {
            stop: stop_tx,
            task,
            peers,
        });
    }

    /// Stop a torrent's run and wait for it to save its progress.
    async fn stop_run(&self, e: &mut Entry) {
        if let Some(run) = e.run.take() {
            let _ = run.stop.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(30), run.task).await;
        }
        self.inner
            .router
            .lock()
            .expect("router lock")
            .unregister(&e.info_hash);
    }

    pub async fn pause(&self, id: &str) -> Result<(), ClientError> {
        let mut torrents = self.inner.torrents.lock().await;
        let e = torrents.get_mut(id).ok_or(ClientError::NotFound)?;
        e.paused = true;
        self.stop_run(e).await;
        self.save_session(&torrents);
        Ok(())
    }

    /// Resume a paused torrent (or retry one that failed or completed).
    pub async fn resume(&self, id: &str) -> Result<(), ClientError> {
        let mut torrents = self.inner.torrents.lock().await;
        let e = torrents.get_mut(id).ok_or(ClientError::NotFound)?;
        e.paused = false;
        let running = e.live.running.load(Ordering::Relaxed);
        if !running {
            if let Some(old) = e.run.take() {
                let _ = old.task.await;
            }
            if let Some(source) = self.source_of(e) {
                self.start_run(e, source);
            }
        }
        self.save_session(&torrents);
        Ok(())
    }

    /// Remove a torrent; with `delete_data`, also its downloaded files.
    pub async fn remove(&self, id: &str, delete_data: bool) -> Result<(), ClientError> {
        let mut torrents = self.inner.torrents.lock().await;
        let mut e = torrents.remove(id).ok_or(ClientError::NotFound)?;
        self.stop_run(&mut e).await;
        let meta = e.live.meta.lock().expect("meta lock").clone();
        if let Some(m) = &meta {
            let name = sanitize_component(&m.info.name);
            let _ = std::fs::remove_file(resume::resume_path(&e.save_dir, &name));
            if delete_data {
                delete_torrent_files(m, &e.save_dir);
            }
        }
        let _ = std::fs::remove_file(self.torrents_dir().join(format!("{id}.torrent")));
        self.save_session(&torrents);
        Ok(())
    }

    /// Give a torrent some peer addresses to try.
    pub async fn add_peers(&self, id: &str, peers: &[SocketAddr]) -> Result<(), ClientError> {
        let torrents = self.inner.torrents.lock().await;
        let e = torrents.get(id).ok_or(ClientError::NotFound)?;
        if let Some(run) = &e.run {
            for p in peers {
                let _ = run.peers.try_send(*p);
            }
        }
        Ok(())
    }

    fn save_session(&self, torrents: &HashMap<String, Entry>) {
        let mut list: Vec<SavedTorrent> = torrents
            .values()
            .map(|e| SavedTorrent {
                id: e.id.clone(),
                magnet: e.magnet.as_ref().map(Magnet::to_uri),
                save_dir: e.save_dir.clone(),
                paused: e.paused,
                added_at: e.added_at,
            })
            .collect();
        list.sort_by(|a, b| (a.added_at, &a.id).cmp(&(b.added_at, &b.id)));
        // Best effort: the torrents keep running either way.
        let _ = state::save(&self.session_path(), &list);
    }

    pub async fn list(&self) -> Vec<TorrentStatus> {
        let torrents = self.inner.torrents.lock().await;
        let mut v: Vec<TorrentStatus> = torrents.values().map(status_of).collect();
        v.sort_by(|a, b| (a.added_at, &a.id).cmp(&(b.added_at, &b.id)));
        v
    }

    pub async fn details(&self, id: &str) -> Option<TorrentDetails> {
        let torrents = self.inner.torrents.lock().await;
        let e = torrents.get(id)?;
        let status = status_of(e);
        let meta = e.live.meta.lock().expect("meta lock").clone();
        // Every tracker the torrent has, straight away (a dead one can take
        // many seconds to fail); a magnet's are carried into its metadata.
        let mut known = meta.as_ref().map(Metainfo::trackers).unwrap_or_default();
        for t in e.magnet.iter().flat_map(|mg| &mg.trackers) {
            if !known.contains(t) {
                known.push(t.clone());
            }
        }
        let answered = e
            .live
            .trackers
            .lock()
            .expect("trackers lock")
            .values()
            .cloned()
            .collect();
        let trackers = tracker_list(&known, answered);
        let magnet = match &meta {
            Some(m) => Magnet {
                info_hash: m.info_hash,
                name: Some(m.info.name.clone()),
                trackers: m.trackers(),
                peers: Vec::new(),
            }
            .to_uri(),
            None => e.magnet.as_ref().map(Magnet::to_uri).unwrap_or_default(),
        };
        Some(TorrentDetails {
            status,
            files: meta.as_ref().map(|m| {
                m.info
                    .files
                    .iter()
                    .map(|f| FileStatus {
                        path: f.path.join("/"),
                        size: f.length,
                    })
                    .collect()
            }),
            piece_length: meta.as_ref().map(|m| m.info.piece_length),
            pieces: meta.as_ref().map(|m| m.info.num_pieces() as u32),
            private: meta.as_ref().is_some_and(|m| m.info.private),
            comment: meta.as_ref().and_then(|m| m.comment.clone()),
            magnet,
            trackers,
        })
    }

    pub async fn global(&self) -> GlobalStatus {
        let list = self.list().await;
        let dht_nodes = match &self.inner.dht {
            Some(d) => {
                let (a, b) = d.node_counts().await;
                a + b
            }
            None => 0,
        };
        GlobalStatus {
            port: self.inner.port,
            down_rate: list.iter().map(|t| t.down_rate).sum(),
            up_rate: list.iter().map(|t| t.up_rate).sum(),
            torrents: list.len(),
            dht_nodes,
            dht: self.inner.dht.is_some(),
        }
    }

    /// Stop everything cleanly (progress and DHT nodes saved). Paused
    /// flags are kept as they are, so the next start resumes the same set.
    pub async fn shutdown(&self) {
        let mut torrents = self.inner.torrents.lock().await;
        let mut stopping = Vec::new();
        for e in torrents.values_mut() {
            if let Some(run) = e.run.take() {
                let _ = run.stop.send(true);
                stopping.push(run.task);
            }
        }
        for t in stopping {
            let _ = tokio::time::timeout(Duration::from_secs(30), t).await;
        }
        self.save_session(&torrents);
        self.inner.router.lock().expect("router lock").shutdown();
        if let Some(d) = &self.inner.dht {
            d.save().await;
        }
    }
}

/// The torrent's trackers in its own order: each with what it last said
/// (one line per route it was tried on), or as not heard from yet.
fn tracker_list(known: &[String], mut answered: Vec<TrackerStatus>) -> Vec<TrackerStatus> {
    let mut out = Vec::new();
    for url in known {
        let (mine, rest): (Vec<_>, Vec<_>) = answered.into_iter().partition(|t| &t.url == url);
        answered = rest;
        if mine.is_empty() {
            let result = (tracker_kind(url) == TrackerKind::Unsupported)
                .then(|| Err("not supported (only http, https and udp trackers are)".to_string()));
            out.push(TrackerStatus {
                url: url.clone(),
                route: Route::Default,
                result,
                seeders: None,
                leechers: None,
            });
        } else {
            out.extend(mine);
        }
    }
    out.extend(answered);
    out
}

fn on_event(live: &Live, ev: Event) {
    match ev {
        Event::TrackerOk {
            url,
            route,
            peers,
            seeders,
            leechers,
        } => {
            live.trackers.lock().expect("trackers lock").insert(
                (url.clone(), route),
                TrackerStatus {
                    url,
                    route,
                    result: Some(Ok(peers)),
                    seeders,
                    leechers,
                },
            );
        }
        Event::TrackerError { url, route, error } => {
            let mut t = live.trackers.lock().expect("trackers lock");
            let prev = t.get(&(url.clone(), route));
            let (seeders, leechers) = prev.map_or((None, None), |p| (p.seeders, p.leechers));
            t.insert(
                (url.clone(), route),
                TrackerStatus {
                    url,
                    route,
                    result: Some(Err(error)),
                    seeders,
                    leechers,
                },
            );
        }
        Event::Metadata(p) => *live.metadata.lock().expect("metadata lock") = Some(p),
        Event::MetadataReceived { meta, .. } => {
            *live.meta.lock().expect("meta lock") = Some(*meta);
            *live.metadata.lock().expect("metadata lock") = None;
        }
        _ => {}
    }
}

fn status_of(e: &Entry) -> TorrentStatus {
    let live = &e.live;
    let running = live.running.load(Ordering::Relaxed);
    let p = match live.progress.lock().expect("progress lock").as_ref() {
        Some(rx) => rx.borrow().clone(),
        None => live.last.lock().expect("last lock").clone(),
    };
    let meta = live.meta.lock().expect("meta lock");
    let name = match (&*meta, &e.magnet) {
        (Some(m), _) => m.info.name.clone(),
        (None, Some(mg)) => mg.name.clone().unwrap_or_else(|| e.id.clone()),
        (None, None) => e.id.clone(),
    };
    let total = if p.total_bytes > 0 {
        p.total_bytes
    } else {
        meta.as_ref().map_or(0, |m| m.info.total_length())
    };
    let error = live.error.lock().expect("error lock").clone();
    let state = if let Some(err) = error {
        TorrentState::Error(err)
    } else if e.paused {
        TorrentState::Paused
    } else if !running && live.completed.load(Ordering::Relaxed) {
        TorrentState::Completed
    } else {
        match p.phase {
            Phase::FetchingMetadata => TorrentState::Metadata,
            Phase::Starting | Phase::Stopping => TorrentState::Starting,
            Phase::Checking { done, total } => TorrentState::Checking { done, total },
            Phase::Downloading => TorrentState::Downloading,
            Phase::Seeding => TorrentState::Seeding,
            Phase::Complete => TorrentState::Completed,
        }
    };
    let active = matches!(state, TorrentState::Downloading | TorrentState::Seeding);
    let (down, up) = if active {
        // A seed downloads nothing: don't show the tail of the download
        // speed's moving average after it finished.
        let down = if state == TorrentState::Seeding {
            0.0
        } else {
            p.rate
        };
        (down, p.upload_rate)
    } else {
        (0.0, 0.0)
    };
    let eta_secs =
        (down > 1.0 && p.bytes_have < total).then(|| ((total - p.bytes_have) as f64 / down) as u64);
    TorrentStatus {
        id: e.id.clone(),
        name,
        state: state.clone(),
        total_bytes: total,
        have_bytes: p.bytes_have,
        progress: if total > 0 {
            p.bytes_have as f64 / total as f64
        } else {
            0.0
        },
        down_rate: down,
        up_rate: up,
        peers: if active { p.peers_v4 + p.peers_v6 } else { 0 },
        known_peers: p.known_peers,
        downloaded: p.downloaded,
        uploaded: p.uploaded,
        eta_secs,
        save_dir: e.save_dir.clone(),
        added_at: e.added_at,
        metadata: matches!(state, TorrentState::Metadata)
            .then(|| live.metadata.lock().expect("metadata lock").clone())
            .flatten(),
    }
}

/// Delete exactly the torrent's files (sanitized the same way the engine
/// names them), then any of its folders left empty. Never a folder with
/// anything else in it.
fn delete_torrent_files(m: &Metainfo, save_dir: &Path) {
    let root = save_dir.join(sanitize_component(&m.info.name));
    for f in file_paths(&m.info, save_dir) {
        let _ = std::fs::remove_file(&f.path);
        if m.info.multi_file {
            // Empty parents, up to and including the torrent's folder.
            let mut dir = f.path.parent();
            while let Some(d) = dir {
                if !d.starts_with(&root) || std::fs::remove_dir(d).is_err() {
                    break; // not ours, or not empty
                }
                dir = d.parent();
            }
        }
    }
}

/// The encryption policy as a string for settings screens.
pub fn encryption_name(e: Encryption) -> &'static str {
    match e {
        Encryption::Prefer => "prefer",
        Encryption::Require => "require",
        Encryption::Off => "off",
    }
}
