//! Building the announce URL (BEP 3, plus BEP 23 `compact`).
//!
//! The classic bug here is encoding the info hash wrong. It must be the
//! 20 RAW bytes, percent-encoded byte by byte, never the 40-char hex string
//! and never passed through a UTF-8 string first.

use diphy_core::{InfoHash, PeerId};

use crate::error::TrackerError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// First announce for a torrent.
    Started,
    /// We're leaving the swarm; the tracker should forget us.
    Stopped,
    /// Download just finished (sent once).
    Completed,
}

impl Event {
    fn as_str(self) -> &'static str {
        match self {
            Event::Started => "started",
            Event::Stopped => "stopped",
            Event::Completed => "completed",
        }
    }
}

#[derive(Debug, Clone)]
pub struct AnnounceRequest {
    pub info_hash: InfoHash,
    pub peer_id: PeerId,
    /// Port we accept peer connections on.
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    /// Bytes still needed. Total size for a fresh download, 0 when seeding.
    pub left: u64,
    pub event: Option<Event>,
    /// How many peers we'd like. Trackers cap this (often at 50-200).
    pub numwant: Option<u32>,
    /// Random per-session value so the tracker can recognise us if our IP
    /// changes.
    pub key: Option<u32>,
    /// Echo of `tracker id` from a previous response, if one was given.
    pub tracker_id: Option<Vec<u8>>,
}

/// Percent-encode raw bytes. Unreserved characters (RFC 3986) are kept,
/// everything else becomes `%XX`.
pub fn percent_encode_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Append the announce parameters to the tracker's URL.
///
/// Handles announce URLs that already carry a query string (private trackers
/// often embed a passkey like `?passkey=abc`), and drops any `#fragment`.
pub fn build_announce_url(announce: &str, req: &AnnounceRequest) -> Result<String, TrackerError> {
    let announce = announce.trim();
    let lower = announce.to_ascii_lowercase();
    if !(lower.starts_with("http://") || lower.starts_with("https://")) {
        return Err(TrackerError::UnsupportedScheme(announce.to_string()));
    }
    if announce
        .chars()
        .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(TrackerError::InvalidUrl {
            url: announce.to_string(),
            reason: "contains whitespace or control characters".into(),
        });
    }
    let base = announce.split('#').next().unwrap_or(announce);

    let mut q = Vec::with_capacity(12);
    q.push(format!(
        "info_hash={}",
        percent_encode_bytes(req.info_hash.as_bytes())
    ));
    q.push(format!(
        "peer_id={}",
        percent_encode_bytes(req.peer_id.as_bytes())
    ));
    q.push(format!("port={}", req.port));
    q.push(format!("uploaded={}", req.uploaded));
    q.push(format!("downloaded={}", req.downloaded));
    q.push(format!("left={}", req.left));
    q.push("compact=1".to_string());
    // Ignored when compact is honoured; saves bytes when it isn't.
    q.push("no_peer_id=1".to_string());
    if let Some(e) = req.event {
        q.push(format!("event={}", e.as_str()));
    }
    if let Some(n) = req.numwant {
        q.push(format!("numwant={n}"));
    }
    if let Some(k) = req.key {
        q.push(format!("key={k:08X}"));
    }
    if let Some(t) = &req.tracker_id {
        q.push(format!("trackerid={}", percent_encode_bytes(t)));
    }

    let sep = if !base.contains('?') {
        "?"
    } else if base.ends_with('?') || base.ends_with('&') {
        ""
    } else {
        "&"
    };
    Ok(format!("{base}{sep}{}", q.join("&")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req() -> AnnounceRequest {
        let mut hash = [0u8; 20];
        for (i, b) in hash.iter_mut().enumerate() {
            *b = (i as u8) * 13;
        }
        AnnounceRequest {
            info_hash: InfoHash::V1(hash),
            peer_id: PeerId(*b"-DP0010-abcdefghijkl"),
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 6482409472,
            event: Some(Event::Started),
            numwant: Some(50),
            key: Some(0xDEADBEEF),
            tracker_id: None,
        }
    }

    #[test]
    fn encodes_raw_bytes() {
        assert_eq!(percent_encode_bytes(b"aZ9-_.~"), "aZ9-_.~");
        assert_eq!(
            percent_encode_bytes(&[0x00, 0xff, b' ', b'%', b'&']),
            "%00%FF%20%25%26"
        );
    }

    #[test]
    fn info_hash_round_trips() {
        let r = req();
        let url = build_announce_url("http://t.example/announce", &r).unwrap();
        let encoded = url
            .split(['?', '&'])
            .find_map(|p| p.strip_prefix("info_hash="))
            .unwrap();
        assert_eq!(decode_percent(encoded), r.info_hash.as_bytes());
    }

    #[test]
    fn full_url() {
        let url = build_announce_url("https://torrent.ubuntu.com/announce", &req()).unwrap();
        assert!(url.starts_with("https://torrent.ubuntu.com/announce?info_hash="));
        for part in [
            "peer_id=-DP0010-abcdefghijkl",
            "port=6881",
            "uploaded=0",
            "downloaded=0",
            "left=6482409472",
            "compact=1",
            "event=started",
            "numwant=50",
            "key=DEADBEEF",
        ] {
            assert!(url.contains(&format!("&{part}")), "missing {part} in {url}");
        }
    }

    #[test]
    fn existing_query_and_fragment() {
        let r = req();
        let u = build_announce_url("http://t.example/announce?passkey=abc", &r).unwrap();
        assert!(u.starts_with("http://t.example/announce?passkey=abc&info_hash="));
        let u = build_announce_url("http://t.example/a?", &r).unwrap();
        assert!(u.starts_with("http://t.example/a?info_hash="));
        let u = build_announce_url("http://t.example/a#frag", &r).unwrap();
        assert!(u.starts_with("http://t.example/a?info_hash="));
        assert!(!u.contains("frag"));
        let u = build_announce_url("  http://t.example/a  ", &r).unwrap();
        assert!(u.starts_with("http://t.example/a?"));
    }

    #[test]
    fn rejects_non_http() {
        assert!(matches!(
            build_announce_url("udp://t.example:1337/announce", &req()),
            Err(TrackerError::UnsupportedScheme(_))
        ));
        assert!(build_announce_url("http://t.example/an nounce", &req()).is_err());
    }

    fn decode_percent(s: &str) -> Vec<u8> {
        let b = s.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < b.len() {
            if b[i] == b'%' {
                let hex = std::str::from_utf8(&b[i + 1..i + 3]).unwrap();
                out.push(u8::from_str_radix(hex, 16).unwrap());
                i += 3;
            } else {
                out.push(b[i]);
                i += 1;
            }
        }
        out
    }
}
