//! Fetching a torrent's metadata from peers (BEP 9), for magnet links.
//!
//! A magnet link gives us only the info hash. Peers that have the torrent
//! can send us its info dictionary in 16 KiB pieces over the extension
//! protocol. We try several peers at once; each attempt fetches the whole
//! dictionary from one peer and checks that its SHA-1 is the info hash, so
//! a lying peer can't make us accept fake metadata (or even waste much
//! time: its attempt simply fails).

use diphy_peer::ext::{
    ExtHandshake, HANDSHAKE_ID, MAX_PEX_ADDED, OUR_UT_METADATA_ID, OUR_UT_PEX_ID, Pex,
};
use diphy_peer::metadata::{MAX_METADATA_SIZE, MetadataMsg, num_pieces, piece_range};
use diphy_peer::{Encryption, Handshake, Message, OurExtensions, PeerConn, PeerError, mse};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

#[derive(Debug, Clone)]
pub struct MetadataConfig {
    /// Peers tried at the same time.
    pub concurrency: usize,
    pub connect_timeout: Duration,
    pub handshake_timeout: Duration,
    /// Whole attempt with one peer, connect to verified metadata.
    pub peer_timeout: Duration,
    /// Retry a peer that had no metadata to give (it may be fetching it
    /// too) after this long, a few times.
    pub retry_after: Duration,
    pub max_attempts: u32,
    /// Our TCP listening port, for the extension handshake.
    pub listen_port: Option<u16>,
    /// Our DHT port: set the DHT bit and send it in a `port` message.
    pub dht_port: Option<u16>,
    /// Where to send DHT nodes learned from peers' `port` messages.
    pub dht_nodes: Option<mpsc::UnboundedSender<SocketAddr>>,
    /// Protocol encryption policy, as for the download.
    pub encryption: Encryption,
}

impl Default for MetadataConfig {
    fn default() -> Self {
        MetadataConfig {
            concurrency: 12,
            connect_timeout: Duration::from_secs(5),
            handshake_timeout: Duration::from_secs(10),
            peer_timeout: Duration::from_secs(30),
            retry_after: Duration::from_secs(20),
            max_attempts: 3,
            listen_port: None,
            dht_port: None,
            dht_nodes: None,
            encryption: Encryption::Prefer,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct MetadataProgress {
    /// Distinct peer addresses we know.
    pub known_peers: usize,
    /// Connection attempts started.
    pub attempts: usize,
    /// Attempts that completed a handshake.
    pub connected: usize,
    /// Peers that couldn't give us metadata (no extension, still fetching
    /// it themselves, rejected us).
    pub without_metadata: usize,
    /// Peers that sent metadata that failed the SHA-1 check.
    pub bad_metadata: usize,
    /// Size of the metadata once a peer told us.
    pub size: Option<u64>,
}

pub struct FetchedMetadata {
    /// The info dictionary; SHA-1 matches the info hash.
    pub info_bytes: Vec<u8>,
    /// The peer it came from.
    pub from: SocketAddr,
    /// Every peer address seen while fetching, to reuse for the download.
    pub peers: Vec<SocketAddr>,
}

#[derive(Debug)]
enum Failure {
    /// Couldn't talk to the peer at all.
    Unreachable,
    /// Talked, but it had no metadata for us (yet): no extension protocol,
    /// no `ut_metadata`, rejected our requests, closed, timed out.
    NoMetadata,
    /// Sent metadata that's wrong (bad hash or sizes): never ask it again.
    Bad,
}

struct Outcome {
    addr: SocketAddr,
    connected: bool,
    size: Option<u64>,
    result: Result<Vec<u8>, Failure>,
    pex: Vec<SocketAddr>,
}

/// Fetch the metadata for `info_hash` from peers arriving on `peer_rx`.
/// Returns `None` if `shutdown` becomes true first, or if `peer_rx` closes
/// and every peer has been tried.
pub async fn fetch_metadata(
    info_hash: [u8; 20],
    our_id: [u8; 20],
    cfg: MetadataConfig,
    peer_rx: &mut mpsc::Receiver<SocketAddr>,
    mut shutdown: watch::Receiver<bool>,
    progress: Option<watch::Sender<MetadataProgress>>,
) -> Option<FetchedMetadata> {
    let mut seen: Vec<SocketAddr> = Vec::new();
    let mut seen_set: HashSet<SocketAddr> = HashSet::new();
    let mut queue: VecDeque<SocketAddr> = VecDeque::new();
    let mut attempts: HashMap<SocketAddr, u32> = HashMap::new();
    let mut retry: Vec<(Instant, SocketAddr)> = Vec::new();
    let mut active: JoinSet<Outcome> = JoinSet::new();
    let mut p = MetadataProgress::default();
    let mut rx_open = true;
    let mut tick = tokio::time::interval(Duration::from_millis(500));

    let mut add = |a: SocketAddr, queue: &mut VecDeque<SocketAddr>, seen: &mut Vec<SocketAddr>| {
        if a.port() != 0 && seen_set.len() < 5000 && seen_set.insert(a) {
            seen.push(a);
            queue.push_back(a);
        }
    };

    loop {
        if *shutdown.borrow() {
            return None;
        }
        while active.len() < cfg.concurrency {
            let Some(addr) = queue.pop_front() else { break };
            *attempts.entry(addr).or_default() += 1;
            p.attempts += 1;
            let cfg = cfg.clone();
            active.spawn(async move {
                let mut out = Outcome {
                    addr,
                    connected: false,
                    size: None,
                    result: Err(Failure::NoMetadata),
                    pex: Vec::new(),
                };
                let r = tokio::time::timeout(
                    cfg.peer_timeout,
                    attempt(addr, info_hash, our_id, &cfg, &mut out),
                )
                .await;
                if let Ok(r) = r {
                    out.result = r;
                }
                out
            });
        }
        p.known_peers = seen.len();
        if let Some(tx) = &progress {
            let _ = tx.send(p.clone());
        }
        if !rx_open && queue.is_empty() && active.is_empty() && retry.is_empty() {
            return None; // nobody left to ask
        }

        tokio::select! {
            a = peer_rx.recv(), if rx_open => match a {
                Some(a) => add(a, &mut queue, &mut seen),
                None => rx_open = false,
            },
            Some(joined) = active.join_next(), if !active.is_empty() => {
                let Ok(o) = joined else { continue };
                if o.connected {
                    p.connected += 1;
                }
                if o.size.is_some() {
                    p.size = o.size;
                }
                for a in o.pex {
                    add(a, &mut queue, &mut seen);
                }
                match o.result {
                    Ok(info_bytes) => {
                        active.abort_all();
                        if let Some(tx) = &progress {
                            let _ = tx.send(p.clone());
                        }
                        return Some(FetchedMetadata { info_bytes, from: o.addr, peers: seen });
                    }
                    Err(Failure::Bad) => p.bad_metadata += 1,
                    Err(f) => {
                        if matches!(f, Failure::NoMetadata) {
                            p.without_metadata += 1;
                        }
                        // Peers often connect before they have the metadata
                        // themselves, and connections fail transiently.
                        if attempts.get(&o.addr).copied().unwrap_or(0) < cfg.max_attempts {
                            retry.push((Instant::now() + cfg.retry_after, o.addr));
                        }
                    }
                }
            }
            _ = tick.tick() => {
                let now = Instant::now();
                retry.retain(|(t, a)| {
                    if *t <= now {
                        queue.push_back(*a);
                        false
                    } else {
                        true
                    }
                });
            }
            _ = shutdown.changed() => {}
        }
    }
}

async fn attempt(
    addr: SocketAddr,
    info_hash: [u8; 20],
    our_id: [u8; 20],
    cfg: &MetadataConfig,
    out: &mut Outcome,
) -> Result<Vec<u8>, Failure> {
    let stream = mse::connect(
        addr,
        &info_hash,
        cfg.encryption,
        cfg.connect_timeout,
        cfg.handshake_timeout,
    )
    .await
    .map_err(|_| Failure::Unreachable)?;
    let mut ours = Handshake::new(info_hash, our_id).with_extensions();
    if cfg.dht_port.is_some() {
        ours = ours.with_dht();
    }
    // We don't know the piece count yet: allow any sane bitfield.
    let mut conn = PeerConn::handshake(stream, &ours, 8_000_000, cfg.handshake_timeout)
        .await
        .map_err(|_| Failure::Unreachable)?;
    out.connected = true;
    if !conn.remote.supports_extensions() {
        return Err(Failure::NoMetadata);
    }
    let payload = ExtHandshake::ours(&OurExtensions {
        listen_port: cfg.listen_port,
        pex: true,
        ut_metadata: true,
        metadata_size: None,
    });
    let io = |_: PeerError| Failure::NoMetadata;
    conn.send(&Message::Extended {
        id: HANDSHAKE_ID,
        payload,
    })
    .await
    .map_err(io)?;
    if let (Some(port), true) = (cfg.dht_port, conn.remote.supports_dht()) {
        conn.send(&Message::Port(port)).await.map_err(io)?;
    }

    let mut their_id: Option<u8> = None;
    let mut size: u64 = 0;
    let mut pieces: Vec<Option<Vec<u8>>> = Vec::new();
    let mut next_request = 0u32;
    let mut received = 0u32;
    loop {
        let msg = conn.recv().await.map_err(io)?;
        match msg {
            Message::Port(p) if p != 0 => {
                if let Some(tx) = &cfg.dht_nodes {
                    let _ = tx.send(SocketAddr::new(addr.ip(), p));
                }
            }
            Message::Extended {
                id: HANDSHAKE_ID,
                payload,
            } if their_id.is_none() => {
                let h = ExtHandshake::decode(&payload).map_err(io)?;
                let (Some(id), Some(s)) = (h.ut_metadata, h.metadata_size) else {
                    return Err(Failure::NoMetadata); // doesn't have it (yet)
                };
                if s > MAX_METADATA_SIZE {
                    return Err(Failure::Bad); // no real torrent is this big
                }
                their_id = Some(id);
                size = s;
                out.size = Some(s);
                pieces = vec![None; num_pieces(s) as usize];
            }
            Message::Extended {
                id: OUR_UT_PEX_ID,
                payload,
            } => {
                if let Ok(pex) = Pex::decode(&payload, MAX_PEX_ADDED) {
                    out.pex.extend(pex.added.into_iter().filter(|a| *a != addr));
                }
            }
            Message::Extended {
                id: OUR_UT_METADATA_ID,
                payload,
            } if their_id.is_some() => match MetadataMsg::decode(&payload) {
                Ok(MetadataMsg::Data {
                    piece,
                    total_size,
                    data,
                }) => {
                    let Some(range) = piece_range(size, piece) else {
                        return Err(Failure::Bad);
                    };
                    if total_size != size || data.len() != range.len() {
                        return Err(Failure::Bad);
                    }
                    let slot = &mut pieces[piece as usize];
                    if slot.is_none() {
                        *slot = Some(data);
                        received += 1;
                    }
                }
                Ok(MetadataMsg::Reject { .. }) => {
                    return Err(Failure::NoMetadata);
                }
                Ok(MetadataMsg::Request { .. }) | Err(_) => {} // nothing to give
            },
            _ => {} // bitfield, have, choke...: irrelevant for now
        }

        // Keep a few requests in flight.
        if let Some(id) = their_id {
            let total = pieces.len() as u32;
            let mut batch = Vec::new();
            while next_request < total && next_request < received + 8 {
                let payload = MetadataMsg::Request {
                    piece: next_request,
                }
                .encode();
                batch.push(Message::Extended { id, payload });
                next_request += 1;
            }
            conn.send_all(&batch).await.map_err(io)?;
            if received == total {
                let mut info = Vec::with_capacity(size as usize);
                for p in pieces.iter().flatten() {
                    info.extend_from_slice(p);
                }
                let digest: [u8; 20] = Sha1::digest(&info).into();
                return if digest == info_hash {
                    Ok(info)
                } else {
                    Err(Failure::Bad)
                };
            }
        }
    }
}
