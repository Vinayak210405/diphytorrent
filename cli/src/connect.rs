//! `diphy connect`: the end-to-end check for the peer wire protocol.
//!
//! 1. Announce to every HTTP tracker twice: once over the default route and
//!    once forced over IPv4 (trackers mostly return peers of the family you
//!    reached them by, so this gets both IPv4 and IPv6 peers).
//! 2. Trackers feed peer addresses into a channel: the "peer pool". Any
//!    future peer source (UDP trackers, DHT, PEX) just writes to the same
//!    channel.
//! 3. Connect to many peers at once, alternating IPv4 and IPv6 so neither
//!    family can starve the other. The first peer that delivers the piece
//!    with a correct SHA-1 wins; the rest are cancelled.

use anyhow::{Context, Result, bail};
use diphy_core::{Metainfo, PeerId};
use diphy_peer::{
    DownloadConfig, DownloadStats, Handshake, PeerConn, PeerError, PieceJob, connect_tcp,
    download_piece,
};
use diphy_tracker::{
    AnnounceRequest, DEFAULT_RETRY_DELAYS, Event, HttpTracker, HttpTrackerConfig, TrackerError,
    TrackerKind, tracker_kind,
};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::human_bytes;

pub struct Options {
    pub piece: u32,
    pub numwant: u32,
    pub concurrency: usize,
    pub timeout_secs: u64,
    pub out: Option<PathBuf>,
    pub verbose: bool,
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Family {
    V4,
    V6,
}

impl Family {
    fn of(addr: &SocketAddr) -> Self {
        // An IPv4-mapped IPv6 address (::ffff:1.2.3.4) is really IPv4.
        match addr.ip() {
            IpAddr::V4(_) => Family::V4,
            IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some() => Family::V4,
            IpAddr::V6(_) => Family::V6,
        }
    }
    fn label(self) -> &'static str {
        match self {
            Family::V4 => "IPv4",
            Family::V6 => "IPv6",
        }
    }
}

/// A tracker announce that succeeded, so we can say `stopped` afterwards.
struct Announced {
    url: String,
    force_v4: bool,
    tracker_id: Option<Vec<u8>>,
}

struct Success {
    addr: SocketAddr,
    data: Vec<u8>,
    stats: DownloadStats,
    client: String,
    flags: String,
    connect_ms: u128,
    download: Duration,
}

pub async fn run(m: &Metainfo, opts: &Options) -> Result<()> {
    let info = &m.info;
    if opts.piece as usize >= info.num_pieces() {
        bail!(
            "piece {} doesn't exist (this torrent has pieces 0..={})",
            opts.piece,
            info.num_pieces() - 1
        );
    }
    let length = info.piece_size(opts.piece as usize).expect("index checked") as u32;
    let job = PieceJob {
        index: opts.piece,
        length,
        hash: info.pieces[opts.piece as usize],
        num_pieces: info.num_pieces() as u32,
    };
    let http_trackers: Vec<String> = m
        .trackers()
        .into_iter()
        .filter(|u| tracker_kind(u) == TrackerKind::Http)
        .collect();
    if http_trackers.is_empty() {
        bail!("this torrent has no HTTP/HTTPS trackers (UDP trackers and DHT aren't built yet)");
    }

    let peer_id = PeerId::generate();
    let request = AnnounceRequest {
        info_hash: m.info_hash,
        peer_id,
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: info.total_length(),
        event: Some(Event::Started),
        numwant: Some(opts.numwant),
        key: Some(u32::from_be_bytes(
            peer_id.0[16..20].try_into().expect("4 bytes"),
        )),
        tracker_id: None,
    };

    println!("Torrent:   {}", info.name);
    println!("Info hash: {}", m.info_hash);
    println!(
        "Target:    piece {} of {} ({})",
        opts.piece,
        info.num_pieces(),
        human_bytes(length as u64)
    );
    println!(
        "Peer ID:   {}\n",
        String::from_utf8_lossy(peer_id.as_bytes())
    );

    // --- 1 & 2: trackers feed the peer pool -------------------------------
    let (tx, mut rx) = mpsc::channel::<SocketAddr>(1024);
    let announced = Arc::new(Mutex::new(Vec::<Announced>::new()));
    {
        let announced = announced.clone();
        let request = request.clone();
        tokio::spawn(async move {
            let mut set = JoinSet::new();
            for url in http_trackers {
                for force_v4 in [false, true] {
                    let url = url.clone();
                    let request = request.clone();
                    set.spawn(async move {
                        let (res, tries) = match tracker_client(force_v4) {
                            Ok(c) => {
                                c.announce_with_retry(&url, &request, &DEFAULT_RETRY_DELAYS)
                                    .await
                            }
                            Err(e) => (Err(e), 1),
                        };
                        (url, force_v4, res, tries)
                    });
                }
            }
            while let Some(Ok((url, force_v4, res, tries))) = set.join_next().await {
                let route = if force_v4 {
                    "forced IPv4"
                } else {
                    "default route"
                };
                let retried = if tries > 1 {
                    format!(" after {tries} attempts")
                } else {
                    String::new()
                };
                match res {
                    Ok(r) => {
                        println!(
                            "tracker {url} ({route}): {} peers ({} seeders, {} leechers){retried}",
                            r.peers.len(),
                            r.complete.map_or("?".into(), |n| n.to_string()),
                            r.incomplete.map_or("?".into(), |n| n.to_string()),
                        );
                        if r.peers.is_empty() {
                            println!(
                                "  note: the tracker answered but listed no peers we can use over this route"
                            );
                        }
                        announced.lock().expect("lock").push(Announced {
                            url,
                            force_v4,
                            tracker_id: r.tracker_id.clone(),
                        });
                        for p in r.peers {
                            if tx.send(p).await.is_err() {
                                return; // connector finished
                            }
                        }
                    }
                    Err(e) => {
                        println!("tracker {url} ({route}): failed{retried}: {e}");
                        // Forcing IPv4 against an IPv6-only tracker host
                        // can't work; say so instead of looking like a bug.
                        if force_v4 && matches!(e, TrackerError::Connect(_)) {
                            println!("  note: this tracker may not be reachable over IPv4");
                        }
                    }
                }
            }
            // Dropping `tx` here tells the connector no more peers are coming.
        });
    }

    // --- 3: connect, alternating families ---------------------------------
    let mut queues: BTreeMap<Family, VecDeque<SocketAddr>> = BTreeMap::new();
    let mut seen = HashSet::new();
    let mut prefer_v4 = true;
    let mut trackers_done = false;
    let mut attempts: JoinSet<(SocketAddr, Result<Success, PeerError>)> = JoinSet::new();
    let mut tried: BTreeMap<Family, u32> = BTreeMap::new();
    let mut failures: BTreeMap<(Family, &'static str), u32> = BTreeMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(opts.timeout_secs.max(5));
    let cfg = DownloadConfig::default();
    let started = Instant::now();
    let ours = Handshake::new(
        m.info_hash
            .as_bytes()
            .try_into()
            .expect("v1 hash is 20 bytes"),
        peer_id.0,
    );

    let winner: Option<Success> = loop {
        // Start attempts up to the concurrency limit.
        while attempts.len() < opts.concurrency.max(1) {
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
            *tried.entry(Family::of(&addr)).or_default() += 1;
            let (job, cfg) = (job.clone(), cfg.clone());
            attempts.spawn(async move { (addr, attempt(addr, ours, job, cfg).await) });
        }

        if trackers_done && attempts.is_empty() && queues.values().all(VecDeque::is_empty) {
            break None;
        }

        tokio::select! {
            msg = rx.recv(), if !trackers_done => match msg {
                Some(addr) => {
                    if seen.insert(addr) {
                        queues.entry(Family::of(&addr)).or_default().push_back(addr);
                    }
                }
                None => trackers_done = true,
            },
            Some(joined) = attempts.join_next(), if !attempts.is_empty() => {
                let Ok((addr, res)) = joined else { continue };
                let fam = Family::of(&addr);
                match res {
                    Ok(s) => break Some(s),
                    Err(e) => {
                        *failures.entry((fam, e.category())).or_default() += 1;
                        if opts.verbose {
                            println!("  x [{}] {addr}: {e}", fam.label());
                        }
                    }
                }
            }
            _ = tokio::time::sleep_until(deadline) => break None,
        }
    };
    attempts.abort_all();
    drop(rx);

    // --- Report -------------------------------------------------------------
    println!();
    let winner_fam = winner.as_ref().map(|w| Family::of(&w.addr));
    let summary = |fam: Family| -> String {
        let n = tried.get(&fam).copied().unwrap_or(0);
        let mut parts: Vec<String> = failures
            .iter()
            .filter(|((f, _), _)| *f == fam)
            .map(|((_, cat), c)| format!("{c} {cat}"))
            .collect();
        let failed: u32 = failures
            .iter()
            .filter(|((f, _), _)| *f == fam)
            .map(|(_, c)| c)
            .sum();
        let won = u32::from(winner_fam == Some(fam));
        if won == 1 {
            parts.insert(0, "1 succeeded".into());
        }
        let cancelled = n.saturating_sub(failed + won);
        if cancelled > 0 {
            parts.push(format!("{cancelled} cancelled"));
        }
        if parts.is_empty() {
            return "none".into();
        }
        format!("{n} tried: {}", parts.join(", "))
    };
    println!("IPv4 peers: {}", summary(Family::V4));
    println!("IPv6 peers: {}", summary(Family::V6));
    let v6_tried = tried.get(&Family::V6).copied().unwrap_or(0);
    let v6_unreachable = failures
        .get(&(Family::V6, "unreachable"))
        .copied()
        .unwrap_or(0);
    if v6_tried > 0 && v6_unreachable == v6_tried {
        println!("note: every IPv6 peer was unreachable; your network probably has no IPv6 route.");
    }

    let result = match winner {
        Some(s) => {
            let secs = s.download.as_secs_f64().max(0.001);
            println!(
                "\nSUCCESS: piece {} downloaded and SHA-1 verified",
                job.index
            );
            println!("  from:      {} ({})", s.addr, Family::of(&s.addr).label());
            println!("  client:    {}{}", s.client, s.flags);
            println!("  connect:   {} ms", s.connect_ms);
            println!(
                "  transfer:  {} in {:.2}s ({}/s)",
                human_bytes(s.data.len() as u64),
                secs,
                human_bytes((s.data.len() as f64 / secs) as u64)
            );
            println!(
                "  peer has:  {}/{} pieces, {} requests sent, {} chokes",
                s.stats.peer_pieces, job.num_pieces, s.stats.requests_sent, s.stats.chokes
            );
            println!("  total:     {:.1}s", started.elapsed().as_secs_f64());
            if let Some(path) = &opts.out {
                std::fs::write(path, &s.data)
                    .with_context(|| format!("writing {}", path.display()))?;
                println!("  saved to:  {}", path.display());
            }
            Ok(())
        }
        None => {
            let why = if seen.is_empty() {
                "no tracker returned any peers (trackers can be briefly overloaded: try again in a minute)"
            } else if tokio::time::Instant::now() >= deadline {
                "timed out before any peer delivered the piece"
            } else {
                "every peer failed"
            };
            Err(anyhow::anyhow!(
                "{why} ({} unique peers). Try --verbose, a different --piece, or a longer --timeout.",
                seen.len()
            ))
        }
    };

    // Leave the swarm politely: we aren't accepting connections yet.
    let stopped = AnnounceRequest {
        event: Some(Event::Stopped),
        numwant: Some(0),
        ..request
    };
    let list = std::mem::take(&mut *announced.lock().expect("lock"));
    let mut byes = JoinSet::new();
    for a in list {
        let mut req = stopped.clone();
        req.tracker_id = a.tracker_id;
        byes.spawn(async move {
            if let Ok(c) = tracker_client(a.force_v4) {
                let _ =
                    tokio::time::timeout(Duration::from_secs(5), c.announce(&a.url, &req)).await;
            }
        });
    }
    while byes.join_next().await.is_some() {}

    result
}

fn tracker_client(force_v4: bool) -> Result<HttpTracker, diphy_tracker::TrackerError> {
    HttpTracker::new(HttpTrackerConfig {
        connect_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(15),
        local_address: force_v4.then_some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
        ..HttpTrackerConfig::default()
    })
}

async fn attempt(
    addr: SocketAddr,
    ours: Handshake,
    job: PieceJob,
    cfg: DownloadConfig,
) -> Result<Success, PeerError> {
    let t0 = Instant::now();
    let stream = connect_tcp(addr, CONNECT_TIMEOUT).await?;
    let connect_ms = t0.elapsed().as_millis();
    let mut conn = PeerConn::handshake(stream, &ours, job.num_pieces, HANDSHAKE_TIMEOUT).await?;
    let mut flags = Vec::new();
    if conn.remote.supports_dht() {
        flags.push("DHT");
    }
    if conn.remote.supports_extensions() {
        flags.push("extensions");
    }
    if conn.remote.supports_fast() {
        flags.push("fast");
    }
    let flags = if flags.is_empty() {
        String::new()
    } else {
        format!(" (supports {})", flags.join(", "))
    };
    let t1 = Instant::now();
    let (data, stats) = download_piece(&mut conn, &job, &cfg).await?;
    Ok(Success {
        addr,
        data,
        stats,
        client: conn.remote.client_tag(),
        flags,
        connect_ms,
        download: t1.elapsed(),
    })
}
