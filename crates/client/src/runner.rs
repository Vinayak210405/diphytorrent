//! Running one torrent from start to finish: for a magnet link, fetch the
//! metadata first; then trackers + DHT + PEX feed the engine with peers
//! until the download is done (or, when seeding, until told to stop).
//!
//! Used by both the CLI (`diphy download`) and the multi-torrent
//! [`crate::Client`].

use diphy_core::{InfoHash, Magnet, Metainfo, PeerId};
use diphy_engine::{
    DhtLink, EngineConfig, EngineError, Listen, MetadataConfig, MetadataProgress, Phase, Progress,
    Summary, download_with, fetch_metadata,
};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use thiserror::Error;
use tokio::sync::{mpsc, watch};

use crate::dht::{DhtNodes, lookup_loop};
use crate::events::{Event, Events};
use crate::trackers::tracker_loop;

/// What to download.
#[derive(Debug, Clone)]
pub enum Source {
    Torrent(Metainfo),
    Magnet(Magnet),
}

impl Source {
    pub fn info_hash(&self) -> InfoHash {
        match self {
            Source::Torrent(m) => m.info_hash,
            Source::Magnet(mg) => mg.info_hash,
        }
    }
}

#[derive(Debug, Error)]
pub enum RunError {
    #[error("{0}")]
    Engine(#[from] EngineError),
    #[error("metadata from peers isn't a valid torrent: {0}")]
    BadMetadata(String),
}

pub struct RunConfig {
    /// Where the data goes.
    pub out_dir: PathBuf,
    /// Engine settings; `dht` is filled in here from the context.
    pub engine: EngineConfig,
    /// Peers to ask each tracker for.
    pub numwant: u32,
    /// Save a magnet link's metadata here (and reuse it if it's already
    /// there): `<dir>/<info hash>.torrent`.
    pub metadata_dir: Option<PathBuf>,
}

/// Things shared by every torrent of a client.
#[derive(Clone)]
pub struct Context {
    pub peer_id: PeerId,
    /// Our listening port (told to trackers and peers).
    pub port: u16,
    pub dht: Option<Arc<DhtNodes>>,
}

/// The peer pool: anything sent on `tx` (trackers, DHT, the caller adding
/// peers by hand) reaches the engine.
pub struct PeerPool {
    pub tx: mpsc::Sender<SocketAddr>,
    pub rx: mpsc::Receiver<SocketAddr>,
}

impl PeerPool {
    pub fn new() -> PeerPool {
        let (tx, rx) = mpsc::channel(4096);
        PeerPool { tx, rx }
    }
}

impl Default for PeerPool {
    fn default() -> Self {
        Self::new()
    }
}

pub struct RunResult {
    /// The torrent (from the source, or fetched for a magnet link).
    /// `None`: stopped before the metadata arrived.
    pub meta: Option<Metainfo>,
    /// `None`: stopped before the engine started.
    pub summary: Option<Summary>,
    /// Peer addresses found through the DHT.
    pub dht_found: u64,
}

pub fn metadata_path(dir: &Path, hash: &InfoHash) -> PathBuf {
    dir.join(format!("{}.torrent", hash.to_hex()))
}

/// A magnet link whose metadata was saved on an earlier run becomes a
/// torrent again (with the magnet's extra trackers).
pub fn reuse_metadata(source: Source, dir: Option<&Path>) -> (Source, Option<PathBuf>) {
    let (Source::Magnet(mg), Some(dir)) = (&source, dir) else {
        return (source, None);
    };
    let path = metadata_path(dir, &mg.info_hash);
    let Some(mut m) = std::fs::read(&path)
        .ok()
        .and_then(|d| Metainfo::from_bytes(&d).ok())
        .filter(|m| m.info_hash == mg.info_hash)
    else {
        return (source, None);
    };
    let extra: Vec<String> = mg
        .trackers
        .iter()
        .filter(|t| !m.trackers().contains(t))
        .cloned()
        .collect();
    if !extra.is_empty() {
        m.announce_list.push(extra);
    }
    (Source::Torrent(m), Some(path))
}

/// Run a torrent until it completes (not seeding) or `stop` becomes true.
/// Progress goes to `progress`, everything else to `events`.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    source: Source,
    cfg: RunConfig,
    ctx: Context,
    pool: PeerPool,
    listen: Listen,
    stop: watch::Receiver<bool>,
    progress: watch::Sender<Progress>,
    events: Events,
) -> Result<RunResult, RunError> {
    let (source, cached) = reuse_metadata(source, cfg.metadata_dir.as_deref());
    if let Some(path) = cached {
        events.emit(Event::MetadataCached { path });
    }
    let info_hash = source.info_hash();
    let InfoHash::V1(hash_bytes) = info_hash;
    let (trackers, private, direct_peers) = match &source {
        Source::Torrent(m) => (m.trackers(), m.info.private, Vec::new()),
        Source::Magnet(mg) => (mg.trackers.clone(), false, mg.peers.clone()),
    };
    let PeerPool {
        tx: peer_tx,
        rx: mut peer_rx,
    } = pool;
    for a in direct_peers {
        let _ = peer_tx.try_send(a);
    }
    if matches!(source, Source::Magnet(_)) {
        let _ = progress.send(Progress {
            phase: Phase::FetchingMetadata,
            ..Progress::default()
        });
    }

    // Side tasks stop when told to, or when the engine finishes.
    let (side_stop_tx, side_stop_rx) = watch::channel(false);
    {
        let mut stop = stop.clone();
        let tx = side_stop_tx.clone();
        tokio::spawn(async move {
            while !*stop.borrow() {
                if stop.changed().await.is_err() {
                    return;
                }
            }
            let _ = tx.send(true);
        });
    }
    let prog_rx = progress.subscribe();
    let mut trackers_task = Some(tokio::spawn(tracker_loop(
        info_hash,
        trackers,
        ctx.peer_id,
        ctx.port,
        cfg.numwant,
        peer_tx.clone(),
        prog_rx.clone(),
        side_stop_rx.clone(),
        events.clone(),
    )));
    let dht = ctx.dht.clone().filter(|_| !private);
    let dht_found = Arc::new(AtomicU64::new(0));
    let mut dht_task = dht.as_ref().map(|d| {
        tokio::spawn(lookup_loop(
            d.clone(),
            hash_bytes,
            Some(ctx.port),
            peer_tx.clone(),
            prog_rx.clone(),
            side_stop_rx.clone(),
            dht_found.clone(),
            events.clone(),
        ))
    });
    let dht_link = dht.as_ref().map(|d| DhtLink {
        port: d.port,
        nodes: d.spawn_contact_feed(),
    });
    // Stop the side tasks: trackers get their `stopped` announce.
    async fn wind_down(tx: &watch::Sender<bool>, tasks: [Option<tokio::task::JoinHandle<()>>; 2]) {
        let _ = tx.send(true);
        for t in tasks.into_iter().flatten() {
            let _ = t.await;
        }
    }

    // ---- magnet: the metadata first ----
    let meta = match source {
        Source::Torrent(m) => m,
        Source::Magnet(mg) => {
            let (mp_tx, mut mp_rx) = watch::channel(MetadataProgress::default());
            let ev = events.clone();
            let forward = tokio::spawn(async move {
                while mp_rx.changed().await.is_ok() {
                    let p = mp_rx.borrow().clone();
                    ev.emit(Event::Metadata(p));
                }
            });
            let mcfg = MetadataConfig {
                listen_port: Some(ctx.port),
                dht_port: dht_link.as_ref().map(|d| d.port),
                dht_nodes: dht_link.as_ref().map(|d| d.nodes.clone()),
                encryption: cfg.engine.encryption,
                ..MetadataConfig::default()
            };
            let fetched = fetch_metadata(
                hash_bytes,
                ctx.peer_id.0,
                mcfg,
                &mut peer_rx,
                stop.clone(),
                Some(mp_tx),
            )
            .await;
            forward.abort();
            let Some(fetched) = fetched else {
                wind_down(&side_stop_tx, [trackers_task.take(), dht_task.take()]).await;
                return Ok(RunResult {
                    meta: None,
                    summary: None,
                    dht_found: dht_found.load(Ordering::Relaxed),
                });
            };
            let m = match Metainfo::from_info_bytes(&fetched.info_bytes, mg.trackers.clone()) {
                Ok(m) => m,
                Err(e) => {
                    wind_down(&side_stop_tx, [trackers_task.take(), dht_task.take()]).await;
                    return Err(RunError::BadMetadata(e.to_string()));
                }
            };
            let saved_to = match &cfg.metadata_dir {
                Some(dir) => {
                    let path = metadata_path(dir, &m.info_hash);
                    std::fs::create_dir_all(dir)
                        .and_then(|_| std::fs::write(&path, m.to_torrent_bytes()))
                        .map(|_| path)
                        .map_err(|e| e.to_string())
                }
                None => Err("not saved".into()),
            };
            events.emit(Event::MetadataReceived {
                from: fetched.from,
                meta: Box::new(m.clone()),
                saved_to,
            });
            if m.info.private {
                // BEP 27: stop using the DHT for this torrent.
                if let Some(t) = dht_task.take() {
                    t.abort();
                }
                events.emit(Event::PrivateTorrent);
            }
            // The peers that led us here are the best first candidates.
            let tx = peer_tx.clone();
            tokio::spawn(async move {
                for a in fetched.peers {
                    if tx.send(a).await.is_err() {
                        return;
                    }
                }
            });
            m
        }
    };
    drop(peer_tx);

    let engine_cfg = EngineConfig {
        dht: dht_link.filter(|_| !meta.info.private),
        ..cfg.engine
    };
    let result = download_with(
        &meta,
        &cfg.out_dir,
        ctx.peer_id.0,
        engine_cfg,
        peer_rx,
        stop,
        progress,
        listen,
    )
    .await;
    wind_down(&side_stop_tx, [trackers_task.take(), dht_task.take()]).await;
    Ok(RunResult {
        meta: Some(meta),
        summary: Some(result?),
        dht_found: dht_found.load(Ordering::Relaxed),
    })
}
