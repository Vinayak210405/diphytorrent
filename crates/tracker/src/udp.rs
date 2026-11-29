//! UDP tracker protocol (BEP 15), plus URL data (BEP 41).
//!
//! Two round trips over UDP:
//! 1. `connect`: get a connection id (valid ~1 minute; we cache it).
//! 2. `announce`: send our info with that id, get peers back.
//!
//! UDP has no delivery guarantee, so every request carries a random
//! transaction id, replies with the wrong id are ignored, and lost packets
//! are retransmitted with growing timeouts.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;

use crate::error::TrackerError;
use crate::request::{AnnounceRequest, Event};
use crate::response::AnnounceResponse;

/// Magic constant identifying the protocol in `connect` requests.
pub const PROTOCOL_ID: u64 = 0x0417_2710_1980;
const ACTION_CONNECT: u32 = 0;
const ACTION_ANNOUNCE: u32 = 1;
const ACTION_ERROR: u32 = 3;
/// Connection ids expire after a minute; refresh a little early.
const CONNECTION_ID_TTL: Duration = Duration::from_secs(55);

// ---- packets (pure, unit-tested) ---------------------------------------------

pub fn connect_request(tid: u32) -> [u8; 16] {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&PROTOCOL_ID.to_be_bytes());
    b[8..12].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
    b[12..16].copy_from_slice(&tid.to_be_bytes());
    b
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}

/// What a reply said. `Ignore` = not for us (wrong transaction id, junk).
#[derive(Debug, PartialEq, Eq)]
pub enum Reply<T> {
    Ok(T),
    Error(String),
    Ignore,
}

fn error_reply<T>(b: &[u8], tid: u32) -> Option<Reply<T>> {
    if b.len() >= 8 && u32_at(b, 0) == ACTION_ERROR && u32_at(b, 4) == tid {
        Some(Reply::Error(
            String::from_utf8_lossy(&b[8..]).trim().to_string(),
        ))
    } else {
        None
    }
}

pub fn parse_connect_reply(b: &[u8], tid: u32) -> Reply<u64> {
    if let Some(e) = error_reply(b, tid) {
        return e;
    }
    if b.len() < 16 || u32_at(b, 0) != ACTION_CONNECT || u32_at(b, 4) != tid {
        return Reply::Ignore;
    }
    Reply::Ok(u64::from_be_bytes(b[8..16].try_into().expect("8 bytes")))
}

fn event_code(e: Option<Event>) -> u32 {
    match e {
        None => 0,
        Some(Event::Completed) => 1,
        Some(Event::Started) => 2,
        Some(Event::Stopped) => 3,
    }
}

/// BEP 41: the announce URL's path and query (e.g. a passkey), split into
/// options of at most 255 bytes. Plain `/announce` URLs send nothing.
pub fn url_data(path_and_query: &str) -> Vec<u8> {
    let p = path_and_query.trim();
    if p.is_empty() || p == "/" || p == "/announce" {
        return Vec::new();
    }
    let mut out = Vec::new();
    for chunk in p.as_bytes().chunks(255) {
        out.push(0x2); // URLData
        out.push(chunk.len() as u8);
        out.extend_from_slice(chunk);
    }
    out
}

pub fn announce_request(conn_id: u64, tid: u32, req: &AnnounceRequest, url_data: &[u8]) -> Vec<u8> {
    let mut b = Vec::with_capacity(98 + url_data.len());
    b.extend_from_slice(&conn_id.to_be_bytes());
    b.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
    b.extend_from_slice(&tid.to_be_bytes());
    b.extend_from_slice(req.info_hash.as_bytes());
    b.extend_from_slice(req.peer_id.as_bytes());
    b.extend_from_slice(&req.downloaded.to_be_bytes());
    b.extend_from_slice(&req.left.to_be_bytes());
    b.extend_from_slice(&req.uploaded.to_be_bytes());
    b.extend_from_slice(&event_code(req.event).to_be_bytes());
    b.extend_from_slice(&0u32.to_be_bytes()); // IP: let the tracker see it
    b.extend_from_slice(&req.key.unwrap_or(0).to_be_bytes());
    let numwant: i32 = req.numwant.map_or(-1, |n| n.min(i32::MAX as u32) as i32);
    b.extend_from_slice(&numwant.to_be_bytes());
    b.extend_from_slice(&req.port.to_be_bytes());
    b.extend_from_slice(url_data);
    b
}

/// Peers come as 6-byte IPv4 entries, or 18-byte IPv6 entries when the
/// announce was sent over IPv6.
pub fn parse_announce_reply(b: &[u8], tid: u32, ipv6: bool) -> Reply<AnnounceResponse> {
    if let Some(e) = error_reply(b, tid) {
        return e;
    }
    if b.len() < 20 || u32_at(b, 0) != ACTION_ANNOUNCE || u32_at(b, 4) != tid {
        return Reply::Ignore;
    }
    let interval = u32_at(b, 8).max(60);
    let leechers = u32_at(b, 12);
    let seeders = u32_at(b, 16);
    let entry = if ipv6 { 18 } else { 6 };
    let body = &b[20..];
    let mut peers = Vec::new();
    let mut skipped = 0;
    // A truncated last entry is ignored rather than failing the whole reply.
    for c in body.chunks_exact(entry) {
        let (ip, port) = if ipv6 {
            let o: [u8; 16] = c[..16].try_into().expect("16 bytes");
            (
                IpAddr::V6(Ipv6Addr::from(o)),
                u16::from_be_bytes([c[16], c[17]]),
            )
        } else {
            (
                IpAddr::V4(Ipv4Addr::new(c[0], c[1], c[2], c[3])),
                u16::from_be_bytes([c[4], c[5]]),
            )
        };
        let addr = SocketAddr::new(ip, port);
        if port == 0 || ip.is_unspecified() {
            skipped += 1;
        } else if !peers.contains(&addr) {
            peers.push(addr);
        }
    }
    Reply::Ok(AnnounceResponse {
        interval: Duration::from_secs(interval as u64),
        min_interval: None,
        complete: Some(seeders as u64),
        incomplete: Some(leechers as u64),
        peers,
        warning: None,
        tracker_id: None,
        skipped_peers: skipped,
    })
}

// ---- client -------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct UdpTrackerConfig {
    /// Wait this long for each try; one entry per try. BEP 15 suggests
    /// 15 s * 2^n, which is far too slow for interactive use.
    pub timeouts: Vec<Duration>,
    /// Only use IPv4 addresses of the tracker.
    pub force_v4: bool,
    /// Time allowed for the DNS lookup.
    pub dns_timeout: Duration,
}

impl Default for UdpTrackerConfig {
    fn default() -> Self {
        UdpTrackerConfig {
            timeouts: vec![
                Duration::from_secs(3),
                Duration::from_secs(5),
                Duration::from_secs(8),
            ],
            force_v4: false,
            dns_timeout: Duration::from_secs(10),
        }
    }
}

pub struct UdpTracker {
    cfg: UdpTrackerConfig,
    conn_ids: Mutex<HashMap<SocketAddr, (u64, Instant)>>,
}

fn random_u32() -> u32 {
    let mut b = [0u8; 4];
    let _ = getrandom::fill(&mut b);
    u32::from_ne_bytes(b)
}

impl UdpTracker {
    pub fn new(cfg: UdpTrackerConfig) -> Self {
        UdpTracker {
            cfg,
            conn_ids: Mutex::new(HashMap::new()),
        }
    }

    pub async fn announce(
        &self,
        announce_url: &str,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        let invalid = |reason: &str| TrackerError::InvalidUrl {
            url: announce_url.to_string(),
            reason: reason.to_string(),
        };
        let url = reqwest::Url::parse(announce_url.trim()).map_err(|e| invalid(&e.to_string()))?;
        if url.scheme() != "udp" {
            return Err(TrackerError::UnsupportedScheme(announce_url.to_string()));
        }
        let host = url.host_str().ok_or_else(|| invalid("no host"))?;
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let port = url.port().ok_or_else(|| invalid("no port"))?;
        let mut pq = url.path().to_string();
        if let Some(q) = url.query() {
            pq.push('?');
            pq.push_str(q);
        }
        let extra = url_data(&pq);

        let lookup = tokio::net::lookup_host((host.as_str(), port));
        let addrs: Vec<SocketAddr> = tokio::time::timeout(self.cfg.dns_timeout, lookup)
            .await
            .map_err(|_| TrackerError::Connect(format!("DNS lookup for {host} timed out")))?
            .map_err(|e| TrackerError::Connect(format!("DNS lookup for {host} failed: {e}")))?
            .filter(|a| !self.cfg.force_v4 || a.is_ipv4())
            .collect();
        if addrs.is_empty() {
            let what = if self.cfg.force_v4 {
                "no IPv4 address"
            } else {
                "no address"
            };
            return Err(TrackerError::Connect(format!("{host}: {what}")));
        }

        // Try at most one address per family, in the resolver's order.
        let mut tried_v4 = false;
        let mut tried_v6 = false;
        let mut last = None;
        for addr in addrs {
            let fam_tried = if addr.is_ipv4() {
                &mut tried_v4
            } else {
                &mut tried_v6
            };
            if *fam_tried {
                continue;
            }
            *fam_tried = true;
            match self.announce_to(addr, req, &extra).await {
                Ok(r) => return Ok(r),
                Err(e @ TrackerError::Failure(_)) => return Err(e),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one address was tried"))
    }

    async fn announce_to(
        &self,
        addr: SocketAddr,
        req: &AnnounceRequest,
        extra: &[u8],
    ) -> Result<AnnounceResponse, TrackerError> {
        let bind: SocketAddr = if addr.is_ipv6() {
            (Ipv6Addr::UNSPECIFIED, 0).into()
        } else {
            (Ipv4Addr::UNSPECIFIED, 0).into()
        };
        let sock = UdpSocket::bind(bind)
            .await
            .map_err(|e| TrackerError::Connect(e.to_string()))?;
        // `connect` makes the OS drop datagrams from anyone else.
        sock.connect(addr)
            .await
            .map_err(|e| TrackerError::Connect(e.to_string()))?;
        let mut total = Duration::ZERO;
        for &wait in &self.cfg.timeouts {
            total += wait;
            let conn_id = match self.cached_conn_id(addr) {
                Some(id) => id,
                None => {
                    let tid = random_u32();
                    send(&sock, &connect_request(tid)).await?;
                    match recv_reply(&sock, wait, |b| parse_connect_reply(b, tid)).await? {
                        Some(Reply::Ok(id)) => {
                            self.conn_ids
                                .lock()
                                .expect("conn id lock")
                                .insert(addr, (id, Instant::now()));
                            id
                        }
                        Some(Reply::Error(msg)) => return Err(TrackerError::Failure(msg)),
                        _ => continue, // lost: retransmit with a longer wait
                    }
                }
            };
            let tid = random_u32();
            send(&sock, &announce_request(conn_id, tid, req, extra)).await?;
            match recv_reply(&sock, wait, |b| {
                parse_announce_reply(b, tid, addr.is_ipv6())
            })
            .await?
            {
                Some(Reply::Ok(r)) => return Ok(r),
                Some(Reply::Error(msg)) => return Err(TrackerError::Failure(msg)),
                _ => {
                    // No answer: the connection id may have expired.
                    self.conn_ids.lock().expect("conn id lock").remove(&addr);
                }
            }
        }
        Err(TrackerError::Timeout(total.as_secs()))
    }

    fn cached_conn_id(&self, addr: SocketAddr) -> Option<u64> {
        let cache = self.conn_ids.lock().expect("conn id lock");
        cache
            .get(&addr)
            .filter(|(_, at)| at.elapsed() < CONNECTION_ID_TTL)
            .map(|(id, _)| *id)
    }
}

async fn send(sock: &UdpSocket, b: &[u8]) -> Result<(), TrackerError> {
    sock.send(b)
        .await
        .map(|_| ())
        .map_err(|e| TrackerError::Connect(e.to_string()))
}

/// Wait up to `wait` for a reply `parse` accepts. `Ok(None)` = timed out.
async fn recv_reply<T>(
    sock: &UdpSocket,
    wait: Duration,
    parse: impl Fn(&[u8]) -> Reply<T>,
) -> Result<Option<Reply<T>>, TrackerError> {
    let deadline = tokio::time::Instant::now() + wait;
    let mut buf = vec![0u8; 65536];
    loop {
        let n = match tokio::time::timeout_at(deadline, sock.recv(&mut buf)).await {
            Err(_) => return Ok(None),
            Ok(Ok(n)) => n,
            // ICMP "port unreachable" surfaces here (ConnectionRefused on
            // Linux, ConnectionReset on Windows): nobody is listening.
            Ok(Err(e)) => return Err(TrackerError::Connect(e.to_string())),
        };
        match parse(&buf[..n]) {
            Reply::Ignore => continue, // stale or foreign datagram
            r => return Ok(Some(r)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use diphy_core::{InfoHash, PeerId};

    fn req() -> AnnounceRequest {
        AnnounceRequest {
            info_hash: InfoHash::V1([0xAB; 20]),
            peer_id: PeerId(*b"-DP0010-udpudpudpudp"),
            port: 6881,
            uploaded: 3,
            downloaded: 2,
            left: 1,
            event: Some(Event::Started),
            numwant: Some(50),
            key: Some(0xDEADBEEF),
            tracker_id: None,
        }
    }

    #[test]
    fn connect_packet() {
        let b = connect_request(0x01020304);
        assert_eq!(&b[..8], &[0, 0, 0x04, 0x17, 0x27, 0x10, 0x19, 0x80]);
        assert_eq!(&b[8..12], &[0, 0, 0, 0]);
        assert_eq!(&b[12..], &[1, 2, 3, 4]);
    }

    #[test]
    fn connect_reply() {
        let mut ok = vec![0, 0, 0, 0, 0, 0, 0, 7];
        ok.extend_from_slice(&0x1122334455667788u64.to_be_bytes());
        assert_eq!(parse_connect_reply(&ok, 7), Reply::Ok(0x1122334455667788));
        assert_eq!(parse_connect_reply(&ok, 8), Reply::Ignore); // wrong tid
        assert_eq!(parse_connect_reply(&ok[..15], 7), Reply::Ignore); // short
        let mut err = vec![0, 0, 0, 3, 0, 0, 0, 7];
        err.extend_from_slice(b"go away");
        assert_eq!(parse_connect_reply(&err, 7), Reply::Error("go away".into()));
    }

    #[test]
    fn announce_packet_layout() {
        let b = announce_request(0x0A0B0C0D0E0F1011, 99, &req(), &[]);
        assert_eq!(b.len(), 98);
        assert_eq!(&b[..8], &0x0A0B0C0D0E0F1011u64.to_be_bytes());
        assert_eq!(u32_at(&b, 8), 1);
        assert_eq!(u32_at(&b, 12), 99);
        assert_eq!(&b[16..36], &[0xAB; 20]);
        assert_eq!(&b[36..56], b"-DP0010-udpudpudpudp");
        assert_eq!(u64::from_be_bytes(b[56..64].try_into().unwrap()), 2); // downloaded
        assert_eq!(u64::from_be_bytes(b[64..72].try_into().unwrap()), 1); // left
        assert_eq!(u64::from_be_bytes(b[72..80].try_into().unwrap()), 3); // uploaded
        assert_eq!(u32_at(&b, 80), 2); // started
        assert_eq!(u32_at(&b, 84), 0); // ip
        assert_eq!(u32_at(&b, 88), 0xDEADBEEF); // key
        assert_eq!(i32::from_be_bytes(b[92..96].try_into().unwrap()), 50);
        assert_eq!(u16::from_be_bytes([b[96], b[97]]), 6881);
        let mut r = req();
        r.numwant = None;
        r.event = Some(Event::Stopped);
        let b = announce_request(1, 1, &r, &[]);
        assert_eq!(i32::from_be_bytes(b[92..96].try_into().unwrap()), -1);
        assert_eq!(u32_at(&b, 80), 3);
    }

    #[test]
    fn bep41_url_data() {
        assert!(url_data("").is_empty());
        assert!(url_data("/announce").is_empty());
        assert_eq!(url_data("/dir?a=b"), [&[2u8, 8][..], b"/dir?a=b"].concat());
        let long = "/".to_string() + &"x".repeat(300);
        let d = url_data(&long);
        assert_eq!(d[0], 2);
        assert_eq!(d[1], 255);
        assert_eq!(d[257], 2);
        assert_eq!(d[258] as usize, 301 - 255);
        let b = announce_request(1, 1, &req(), &url_data("/x?pk=1"));
        assert_eq!(&b[98..], &[&[2u8, 7][..], b"/x?pk=1"].concat()[..]);
    }

    fn reply_header(tid: u32) -> Vec<u8> {
        let mut b = vec![0, 0, 0, 1];
        b.extend_from_slice(&tid.to_be_bytes());
        b.extend_from_slice(&1800u32.to_be_bytes());
        b.extend_from_slice(&4u32.to_be_bytes()); // leechers
        b.extend_from_slice(&9u32.to_be_bytes()); // seeders
        b
    }

    #[test]
    fn announce_reply_v4() {
        let mut b = reply_header(5);
        b.extend_from_slice(&[1, 2, 3, 4, 0x1A, 0xE1]);
        b.extend_from_slice(&[1, 2, 3, 4, 0x1A, 0xE1]); // duplicate
        b.extend_from_slice(&[5, 6, 7, 8, 0, 0]); // port 0
        b.extend_from_slice(&[9, 9]); // truncated trailing entry
        let Reply::Ok(r) = parse_announce_reply(&b, 5, false) else {
            panic!()
        };
        assert_eq!(r.peers, vec!["1.2.3.4:6881".parse().unwrap()]);
        assert_eq!((r.complete, r.incomplete), (Some(9), Some(4)));
        assert_eq!(r.interval, Duration::from_secs(1800));
        assert_eq!(r.skipped_peers, 1);
        assert_eq!(parse_announce_reply(&b, 6, false), Reply::Ignore);
    }

    #[test]
    fn announce_reply_v6_and_min_interval() {
        let mut b = reply_header(5);
        b[8..12].copy_from_slice(&5u32.to_be_bytes()); // absurd 5 s interval
        let mut e = [0u8; 18];
        e[0] = 0x20;
        e[1] = 0x01;
        e[15] = 1;
        e[16] = 0x1A;
        e[17] = 0xE1;
        b.extend_from_slice(&e);
        let Reply::Ok(r) = parse_announce_reply(&b, 5, true) else {
            panic!()
        };
        assert_eq!(r.peers, vec!["[2001::1]:6881".parse().unwrap()]);
        assert_eq!(r.interval, Duration::from_secs(60), "clamped to 60 s");
    }
}
