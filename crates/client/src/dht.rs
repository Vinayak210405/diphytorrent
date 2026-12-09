//! Our DHT nodes (one for IPv4, one for IPv6), the saved routing table,
//! and the periodic peer lookups for a torrent.

use diphy_dht::{Dht, DhtConfig, NodeId, SavedState};
use diphy_engine::{Phase, Progress};
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::events::{Event, Events};

/// Where the routing table is kept between runs:
/// `%APPDATA%\Diphytorrent\dht.dat` on Windows,
/// `$XDG_CONFIG_HOME/diphytorrent/dht.dat` or `~/.config/...` elsewhere.
pub fn default_state_path() -> Option<PathBuf> {
    let base = if cfg!(windows) {
        std::env::var_os("APPDATA").map(|a| PathBuf::from(a).join("Diphytorrent"))
    } else {
        std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
            .map(|c| c.join("diphytorrent"))
    }?;
    Some(base.join("dht.dat"))
}

/// Our DHT nodes (IPv4 and/or IPv6), sharing one id and one UDP port
/// number where possible.
pub struct DhtNodes {
    pub v4: Option<Dht>,
    pub v6: Option<Dht>,
    pub port: u16,
    pub saved_nodes: usize,
    state_path: Option<PathBuf>,
}

fn node_cfg(bind: SocketAddr, saved: &Option<SavedState>, id: NodeId) -> DhtConfig {
    let mut c = DhtConfig::new(bind);
    c.id = Some(id);
    if let Some(s) = saved {
        c.nodes = s
            .nodes
            .iter()
            .map(|n| n.addr)
            .filter(|a| a.is_ipv6() == bind.is_ipv6())
            .collect();
    }
    c
}

impl DhtNodes {
    /// Start on UDP `port` (or the next free one). `None` if no socket
    /// could be opened at all.
    pub async fn start(port: u16, state_path: Option<PathBuf>) -> Option<DhtNodes> {
        let saved = state_path.as_deref().and_then(SavedState::load);
        let id = saved.as_ref().map_or_else(NodeId::random, |s| s.id);
        let saved_nodes = saved.as_ref().map_or(0, |s| s.nodes.len());
        // Same port for both families if we can; otherwise any free one.
        let candidates: Vec<u16> = (0..10u16)
            .map(|i| port.wrapping_add(i))
            .filter(|p| *p != 0)
            .chain([0])
            .collect();
        let mut v4 = None;
        let mut chosen = port;
        for p in &candidates {
            let bind = SocketAddr::from(([0, 0, 0, 0], *p));
            if let Ok(d) = Dht::start(node_cfg(bind, &saved, id)).await {
                chosen = d.local_addr().port();
                v4 = Some(d);
                break;
            }
        }
        let mut v6 = None;
        for p in std::iter::once(chosen).chain(candidates.iter().copied()) {
            let bind = SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, p));
            if let Ok(d) = Dht::start(node_cfg(bind, &saved, id)).await {
                v6 = Some(d);
                break;
            }
        }
        let port = v4.as_ref().or(v6.as_ref()).map(|d| d.local_addr().port())?;
        Some(DhtNodes {
            v4,
            v6,
            port,
            saved_nodes,
            state_path,
        })
    }

    pub fn all(&self) -> impl Iterator<Item = &Dht> {
        self.v4.iter().chain(self.v6.iter())
    }

    pub fn families(&self) -> &'static str {
        match (self.v4.is_some(), self.v6.is_some()) {
            (true, true) => "IPv4 + IPv6",
            (true, false) => "IPv4",
            _ => "IPv6",
        }
    }

    /// A DHT node learned from a peer's `port` message: ping it.
    pub fn add_node(&self, addr: SocketAddr) {
        let addr = match addr.ip() {
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => SocketAddr::new(IpAddr::V4(v4), addr.port()),
                None => addr,
            },
            IpAddr::V4(_) => addr,
        };
        let node = if addr.is_ipv6() { &self.v6 } else { &self.v4 };
        if let Some(d) = node {
            d.add_node(addr);
        }
    }

    pub async fn wait_bootstrapped(&self, timeout: Duration) -> bool {
        let mut set = tokio::task::JoinSet::new();
        for d in self.all() {
            let d = d.clone();
            set.spawn(async move { d.wait_bootstrapped(timeout).await });
        }
        let mut any = false;
        while let Some(r) = set.join_next().await {
            any |= r.unwrap_or(false);
        }
        any
    }

    /// Nodes in our routing tables (IPv4, IPv6).
    pub async fn node_counts(&self) -> (usize, usize) {
        let mut out = (0, 0);
        if let Some(d) = &self.v4 {
            out.0 = d.stats().await.nodes;
        }
        if let Some(d) = &self.v6 {
            out.1 = d.stats().await.nodes;
        }
        out
    }

    /// Save the routing tables for next time.
    pub async fn save(&self) {
        let Some(path) = &self.state_path else {
            return;
        };
        let mut id = None;
        let mut nodes = Vec::new();
        for d in self.all() {
            if let Some(s) = d.state().await {
                id = Some(s.id);
                nodes.extend(s.nodes);
            }
        }
        let Some(id) = id else { return };
        if nodes.is_empty() {
            return; // don't overwrite a good file with an empty table
        }
        // Best effort: losing the saved nodes only makes the next start
        // a few seconds slower.
        let _ = (SavedState { id, nodes }).save(path);
    }

    /// Forward DHT contacts reported by the engine to our nodes.
    pub fn spawn_contact_feed(self: &Arc<Self>) -> mpsc::UnboundedSender<SocketAddr> {
        let (tx, mut rx) = mpsc::unbounded_channel::<SocketAddr>();
        let me = self.clone();
        tokio::spawn(async move {
            let mut seen = HashSet::new();
            while let Some(a) = rx.recv().await {
                if seen.len() < 10_000 && seen.insert(a) {
                    me.add_node(a);
                }
            }
        });
        tx
    }
}

/// Run get_peers lookups on every node, again and again, sending peers to
/// the engine. With `announce_port`, also announce ourselves as a peer.
/// Lookups repeat every 30 s while fetching metadata, every 2 minutes while
/// short of peers, otherwise every 10 minutes.
#[allow(clippy::too_many_arguments)]
pub async fn lookup_loop(
    nodes: Arc<DhtNodes>,
    info_hash: [u8; 20],
    announce_port: Option<u16>,
    peer_tx: mpsc::Sender<SocketAddr>,
    prog_rx: watch::Receiver<Progress>,
    mut stop_rx: watch::Receiver<bool>,
    found: Arc<AtomicU64>,
    events: Events,
) {
    if !nodes.wait_bootstrapped(Duration::from_secs(15)).await {
        events.emit(Event::DhtSlowBootstrap);
    }
    let mut seen: HashSet<SocketAddr> = HashSet::new();
    loop {
        if *stop_rx.borrow() {
            return;
        }
        let started = Instant::now();
        let mut lookups = Vec::new();
        for d in nodes.all() {
            lookups.push(d.get_peers(info_hash, announce_port));
        }
        let mut total_new = 0usize;
        for mut l in lookups {
            loop {
                tokio::select! {
                    p = l.peers.recv() => match p {
                        Some(addr) => {
                            if seen.len() < 20_000 && seen.insert(addr) {
                                total_new += 1;
                                found.fetch_add(1, Ordering::Relaxed);
                                if peer_tx.send(addr).await.is_err() {
                                    return;
                                }
                            }
                        }
                        None => break, // lookup finished
                    },
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            return;
                        }
                    }
                }
            }
        }
        let (v4, v6) = nodes.node_counts().await;
        events.emit(Event::DhtLookup {
            new_peers: total_new,
            nodes_v4: v4,
            nodes_v6: v6,
            secs: started.elapsed().as_secs_f64(),
        });
        let p = prog_rx.borrow().clone();
        let wait = if matches!(p.phase, Phase::FetchingMetadata) {
            Duration::from_secs(30)
        } else if p.peers_v4 + p.peers_v6 < 10 {
            Duration::from_secs(120)
        } else {
            Duration::from_secs(600)
        };
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = stop_rx.changed() => {}
        }
    }
}
