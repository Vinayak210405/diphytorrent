//! Parsing the tracker's bencoded announce response.
//!
//! Peers can arrive in three shapes, and real trackers use all of them:
//! - `peers` as a byte string: compact IPv4, 6 bytes each (BEP 23)
//! - `peers` as a list of dicts: `{ip, port, peer id}` (original BEP 3)
//! - `peers6` as a byte string: compact IPv6, 18 bytes each (BEP 7)

use bencode::Value;
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use crate::error::TrackerError;

/// Used when a tracker omits `interval`. 30 minutes is the common default.
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(1800);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceResponse {
    /// How long to wait before the next regular announce.
    pub interval: Duration,
    /// Never announce more often than this, if given.
    pub min_interval: Option<Duration>,
    /// Seeders, if reported.
    pub complete: Option<u64>,
    /// Leechers, if reported.
    pub incomplete: Option<u64>,
    /// Unique, valid peer addresses (IPv4 first, then IPv6).
    pub peers: Vec<SocketAddr>,
    /// Non-fatal message from the tracker.
    pub warning: Option<String>,
    /// Must be echoed back on later announces, if present.
    pub tracker_id: Option<Vec<u8>>,
    /// Entries we threw away (port 0, unparseable IP, hostnames).
    pub skipped_peers: usize,
}

pub fn parse_announce_response(body: &[u8]) -> Result<AnnounceResponse, TrackerError> {
    if body.is_empty() {
        return Err(TrackerError::BadResponse("empty body".into()));
    }
    let root = bencode::decode(body).map_err(|e| {
        // An HTML error page instead of bencode is a common failure: show a
        // readable snippet instead of just "unexpected byte 0x3c".
        TrackerError::BadResponse(format!("{e} (body starts with {:?})", snippet(body)))
    })?;
    let dict = root
        .as_dict()
        .ok_or_else(|| TrackerError::BadResponse("response is not a dictionary".into()))?;

    if let Some(reason) = dict.get(b"failure reason".as_slice()) {
        let text = reason
            .as_bytes()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .unwrap_or_else(|| "(no reason given)".into());
        return Err(TrackerError::Failure(text));
    }

    let secs = |key: &str| -> Option<Duration> {
        dict.get(key.as_bytes())
            .and_then(Value::as_int)
            .filter(|&s| s > 0)
            .map(|s| Duration::from_secs(s as u64))
    };
    let count = |key: &str| -> Option<u64> {
        dict.get(key.as_bytes())
            .and_then(Value::as_int)
            .and_then(|n| u64::try_from(n).ok())
    };

    let mut peers = Vec::new();
    let mut seen = HashSet::new();
    let mut skipped = 0usize;
    let mut push = |addr: SocketAddr, peers: &mut Vec<SocketAddr>, skipped: &mut usize| {
        if addr.port() == 0 || addr.ip().is_unspecified() {
            *skipped += 1;
        } else if seen.insert(addr) {
            peers.push(addr);
        }
    };

    match dict.get(b"peers".as_slice()) {
        None => {}
        Some(Value::Bytes(b)) => {
            if b.len() % 6 != 0 {
                return Err(TrackerError::BadResponse(format!(
                    "compact peers length {} is not a multiple of 6",
                    b.len()
                )));
            }
            for c in b.chunks_exact(6) {
                let ip = Ipv4Addr::new(c[0], c[1], c[2], c[3]);
                let port = u16::from_be_bytes([c[4], c[5]]);
                push(
                    SocketAddr::new(IpAddr::V4(ip), port),
                    &mut peers,
                    &mut skipped,
                );
            }
        }
        Some(Value::List(list)) => {
            for entry in list {
                match dict_peer(entry) {
                    Some(addr) => push(addr, &mut peers, &mut skipped),
                    None => skipped += 1,
                }
            }
        }
        Some(_) => {
            return Err(TrackerError::BadResponse(
                "`peers` is neither a string nor a list".into(),
            ));
        }
    }

    if let Some(v) = dict.get(b"peers6".as_slice()) {
        let b = v
            .as_bytes()
            .ok_or_else(|| TrackerError::BadResponse("`peers6` is not a string".into()))?;
        if b.len() % 18 != 0 {
            return Err(TrackerError::BadResponse(format!(
                "compact peers6 length {} is not a multiple of 18",
                b.len()
            )));
        }
        for c in b.chunks_exact(18) {
            let octets: [u8; 16] = c[..16].try_into().expect("16 bytes");
            let port = u16::from_be_bytes([c[16], c[17]]);
            push(
                SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port),
                &mut peers,
                &mut skipped,
            );
        }
    }

    Ok(AnnounceResponse {
        interval: secs("interval").unwrap_or(DEFAULT_INTERVAL),
        min_interval: secs("min interval"),
        complete: count("complete"),
        incomplete: count("incomplete"),
        peers,
        warning: dict
            .get(b"warning message".as_slice())
            .and_then(Value::as_bytes)
            .map(|b| String::from_utf8_lossy(b).into_owned()),
        tracker_id: dict
            .get(b"tracker id".as_slice())
            .and_then(Value::as_bytes)
            .map(<[u8]>::to_vec),
        skipped_peers: skipped,
    })
}

/// `{ip: "1.2.3.4" | "::1", port: 6881}`. Hostnames are skipped rather than
/// resolved: DNS lookups for untrusted names would be slow and abusable.
fn dict_peer(v: &Value) -> Option<SocketAddr> {
    let ip: IpAddr = v.get("ip")?.as_str()?.trim().parse().ok()?;
    let port = u16::try_from(v.get("port")?.as_int()?).ok()?;
    Some(SocketAddr::new(ip, port))
}

pub(crate) fn snippet(body: &[u8]) -> String {
    let s = String::from_utf8_lossy(&body[..body.len().min(120)]);
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(body: &[u8]) -> AnnounceResponse {
        parse_announce_response(body).unwrap()
    }

    #[test]
    fn compact_ipv4() {
        let mut body =
            b"d8:completei12e10:incompletei3e8:intervali1800e12:min intervali900e5:peers12:"
                .to_vec();
        body.extend_from_slice(&[192, 168, 1, 10, 0x1A, 0xE1]); // 192.168.1.10:6881
        body.extend_from_slice(&[10, 0, 0, 1, 0xC8, 0xD5]); // 10.0.0.1:51413
        body.push(b'e');
        let r = ok(&body);
        assert_eq!(r.interval, Duration::from_secs(1800));
        assert_eq!(r.min_interval, Some(Duration::from_secs(900)));
        assert_eq!(r.complete, Some(12));
        assert_eq!(r.incomplete, Some(3));
        assert_eq!(
            r.peers,
            vec![
                "192.168.1.10:6881".parse().unwrap(),
                "10.0.0.1:51413".parse().unwrap()
            ]
        );
    }

    #[test]
    fn dict_model_peers() {
        let body = b"d8:intervali60e5:peersld2:ip7:1.2.3.47:peer id20:AAAAAAAAAAAAAAAAAAAA4:porti6881eed2:ip3:::14:porti51413eed2:ip11:example.com4:porti80eed2:ip7:5.6.7.84:porti0eeee";
        let r = ok(body);
        assert_eq!(
            r.peers,
            vec![
                "1.2.3.4:6881".parse().unwrap(),
                "[::1]:51413".parse().unwrap()
            ]
        );
        assert_eq!(r.skipped_peers, 2); // hostname + port 0
    }

    #[test]
    fn compact_ipv6_and_dedup() {
        let mut body = b"d8:intervali60e5:peers12:".to_vec();
        body.extend_from_slice(&[1, 2, 3, 4, 0, 80, 1, 2, 3, 4, 0, 80]); // duplicate
        body.extend_from_slice(b"6:peers618:");
        let mut v6 = [0u8; 18];
        v6[0] = 0x20;
        v6[1] = 0x01;
        v6[15] = 1;
        v6[16] = 0x1A;
        v6[17] = 0xE1;
        body.extend_from_slice(&v6);
        body.push(b'e');
        let r = ok(&body);
        assert_eq!(
            r.peers,
            vec![
                "1.2.3.4:80".parse().unwrap(),
                "[2001::1]:6881".parse().unwrap()
            ]
        );
    }

    #[test]
    fn failure_reason() {
        let err = parse_announce_response(b"d14:failure reason17:torrent not founde").unwrap_err();
        assert!(matches!(err, TrackerError::Failure(ref m) if m == "torrent not found"));
    }

    #[test]
    fn warning_and_tracker_id_and_defaults() {
        let r = ok(b"d15:warning message4:slow10:tracker id3:xyz5:peers0:e");
        assert_eq!(r.warning.as_deref(), Some("slow"));
        assert_eq!(r.tracker_id.as_deref(), Some(b"xyz".as_slice()));
        assert_eq!(r.interval, DEFAULT_INTERVAL);
        assert!(r.peers.is_empty());
        // No peers key at all is fine too.
        assert!(ok(b"d8:intervali60ee").peers.is_empty());
    }

    #[test]
    fn rejects_garbage() {
        let html =
            parse_announce_response(b"<html><body>502 Bad Gateway</body></html>").unwrap_err();
        assert!(html.to_string().contains("502 Bad Gateway"), "{html}");
        assert!(parse_announce_response(b"").is_err());
        assert!(parse_announce_response(b"le").is_err());
        assert!(parse_announce_response(b"d5:peers5:abcdee").is_err()); // not multiple of 6
        assert!(parse_announce_response(b"d5:peersi5ee").is_err());
        assert!(parse_announce_response(b"d6:peers61:xe").is_err());
    }
}
