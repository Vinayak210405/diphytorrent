//! Running our DHT nodes from the CLI: one for IPv4 and one for IPv6, the
//! saved routing table, the periodic peer lookups, and `diphy dht`.

use anyhow::{Context, Result, bail};
use diphy_core::{InfoHash, Magnet, Metainfo};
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
        if let Err(e) = (SavedState { id, nodes }).save(path) {
            eprintln!(
                "warning: couldn't save DHT nodes to {}: {e}",
                path.display()
            );
        }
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
    verbose: bool,
) {
    if !nodes.wait_bootstrapped(Duration::from_secs(15)).await && verbose {
        eprintln!("\nDHT: still bootstrapping; looking up peers anyway");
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
        if verbose {
            let (v4, v6) = nodes.node_counts().await;
            eprintln!(
                "\nDHT: lookup found {total_new} new peer(s) in {:.1}s ({v4} IPv4 + {v6} IPv6 nodes known)",
                started.elapsed().as_secs_f64()
            );
        }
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

// ---- `diphy dht` ---------------------------------------------------------------

pub struct Options {
    pub port: u16,
    pub timeout_secs: u64,
    pub limit: usize,
}

/// Parse a 40-character hex info hash.
fn parse_hex_hash(s: &str) -> Option<[u8; 20]> {
    let s = s.trim();
    if s.len() != 40 {
        return None;
    }
    let mut out = [0u8; 20];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

/// What `diphy dht` looks up: a magnet link, a .torrent, or a hex hash.
pub fn target_hash(target: &str) -> Result<[u8; 20]> {
    if let Some(h) = parse_hex_hash(target) {
        return Ok(h);
    }
    let hash = if target
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("magnet:")
    {
        Magnet::parse(target)?.info_hash
    } else {
        let data = std::fs::read(target).with_context(|| format!("reading {target}"))?;
        let m = Metainfo::from_bytes(&data).with_context(|| format!("parsing {target}"))?;
        if m.info.private {
            bail!("this is a private torrent: it must not be looked up on the DHT");
        }
        m.info_hash
    };
    let InfoHash::V1(h) = hash;
    Ok(h)
}

pub async fn run_command(target: &str, opts: &Options) -> Result<()> {
    let hash = target_hash(target)?;
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    let state_path = default_state_path();
    let nodes = DhtNodes::start(opts.port, state_path.clone())
        .await
        .context("couldn't open a UDP socket for the DHT")?;
    println!("Info hash: {hex}");
    println!(
        "DHT:       UDP port {} ({}), {} saved node(s){}",
        nodes.port,
        nodes.families(),
        nodes.saved_nodes,
        state_path
            .as_ref()
            .map(|p| format!(" from {}", p.display()))
            .unwrap_or_default()
    );
    let started = Instant::now();
    print!("Bootstrapping... ");
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let ok = nodes.wait_bootstrapped(Duration::from_secs(20)).await;
    let (v4, v6) = nodes.node_counts().await;
    println!(
        "{} in {:.1}s: {v4} IPv4 + {v6} IPv6 nodes",
        if ok { "done" } else { "not finished" },
        started.elapsed().as_secs_f64()
    );
    if !ok && v4 + v6 == 0 {
        println!(
            "\nNo DHT node answered. UDP may be blocked on this network (common on college\n\
             and office Wi-Fi), or the bootstrap routers' names didn't resolve."
        );
        return Ok(());
    }

    let lookup_start = Instant::now();
    let deadline = lookup_start + Duration::from_secs(opts.timeout_secs);
    let mut lookups: Vec<(&'static str, diphy_dht::PeerLookup)> = Vec::new();
    if let Some(d) = &nodes.v4 {
        lookups.push(("IPv4", d.get_peers(hash, None)));
    }
    if let Some(d) = &nodes.v6 {
        lookups.push(("IPv6", d.get_peers(hash, None)));
    }
    let mut peers: Vec<SocketAddr> = Vec::new();
    let mut set = HashSet::new();
    for (fam, mut l) in lookups {
        let report = loop {
            tokio::select! {
                p = l.peers.recv() => {
                    if let Some(a) = p {
                        if set.insert(a) {
                            if opts.limit == 0 || peers.len() < opts.limit {
                                println!("  peer {a}");
                            }
                            peers.push(a);
                        }
                    }
                }
                r = &mut l.done => break r.unwrap_or_default(),
                _ = tokio::time::sleep_until(deadline) => break Default::default(),
            }
        };
        while let Ok(a) = l.peers.try_recv() {
            if set.insert(a) {
                if opts.limit == 0 || peers.len() < opts.limit {
                    println!("  peer {a}");
                }
                peers.push(a);
            }
        }
        println!(
            "{fam} lookup: {} nodes asked, {} answered, {} peer(s), {:.1}s",
            report.queried,
            report.answered,
            report.peers,
            report.elapsed.as_secs_f64()
        );
    }
    if opts.limit > 0 && peers.len() > opts.limit {
        println!("  ... and {} more", peers.len() - opts.limit);
    }
    println!(
        "\nFound {} peer(s) through the DHT in {:.1}s.",
        peers.len(),
        lookup_start.elapsed().as_secs_f64()
    );
    nodes.save().await;
    Ok(())
}
