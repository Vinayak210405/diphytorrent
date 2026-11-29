//! Extension protocol (BEP 10) and peer exchange (BEP 11).
//!
//! BEP 10: peers that set reserved bit 0x10 in byte 5 can send message 20.
//! Its first byte picks the extension: 0 is the "extension handshake", a
//! bencoded dict whose `m` maps extension names to the ids the *sender*
//! wants to receive them on. So we send `ut_pex` messages using the id the
//! peer chose, and the peer sends them to us using ours.
//!
//! BEP 11 (`ut_pex`): every minute or so, tell each peer which peers we've
//! connected to (`added`) or lost (`dropped`) since last time.
//!
//! BEP 9 (`ut_metadata`): fetch a torrent's info dictionary from peers, for
//! magnet links. The handshake's `metadata_size` says how big it is; see
//! [`crate::metadata`] for the messages.

use bencode::Value;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use crate::error::PeerError;

/// Extension handshake message id (always 0).
pub const HANDSHAKE_ID: u8 = 0;
/// The id we ask peers to use when sending us `ut_pex`.
pub const OUR_UT_PEX_ID: u8 = 1;
/// The id we ask peers to use when sending us `ut_metadata`.
pub const OUR_UT_METADATA_ID: u8 = 2;
/// BEP 11: at most 50 added peers per message.
pub const MAX_PEX_ADDED: usize = 50;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtHandshake {
    /// The id the peer wants `ut_pex` sent on; `None` = doesn't support it
    /// (or disabled it, e.g. for a private torrent).
    pub ut_pex: Option<u8>,
    /// The peer's listening port (lets us share an incoming peer via PEX).
    pub listen_port: Option<u16>,
    /// Client name and version, e.g. "qBittorrent/5.1.0".
    pub client: Option<String>,
    /// How many requests it will queue for us.
    pub reqq: Option<u32>,
    /// The id the peer wants `ut_metadata` sent on.
    pub ut_metadata: Option<u8>,
    /// Size of the torrent's info dictionary, if the peer has it.
    pub metadata_size: Option<u64>,
}

/// What we offer in our extension handshake.
#[derive(Debug, Clone, Copy, Default)]
pub struct OurExtensions {
    pub listen_port: Option<u16>,
    /// Offer `ut_pex` (never for private torrents, BEP 27).
    pub pex: bool,
    /// Offer `ut_metadata`: to fetch metadata (magnet links) or to serve it.
    pub ut_metadata: bool,
    /// We have the metadata, and it's this big.
    pub metadata_size: Option<u64>,
}

impl ExtHandshake {
    /// Payload of our handshake.
    pub fn ours(o: &OurExtensions) -> Vec<u8> {
        let mut m = BTreeMap::new();
        if o.pex {
            m.insert(b"ut_pex".to_vec(), Value::Int(OUR_UT_PEX_ID as i64));
        }
        if o.ut_metadata {
            m.insert(
                b"ut_metadata".to_vec(),
                Value::Int(OUR_UT_METADATA_ID as i64),
            );
        }
        let mut d = BTreeMap::new();
        d.insert(b"m".to_vec(), Value::Dict(m));
        if let Some(p) = o.listen_port {
            d.insert(b"p".to_vec(), Value::Int(p as i64));
        }
        if let (true, Some(size)) = (o.ut_metadata, o.metadata_size) {
            d.insert(b"metadata_size".to_vec(), Value::Int(size as i64));
        }
        d.insert(
            b"v".to_vec(),
            Value::from(format!("Diphytorrent {}", env!("CARGO_PKG_VERSION")).as_str()),
        );
        d.insert(b"reqq".to_vec(), Value::Int(512));
        bencode::encode(&Value::Dict(d))
    }

    pub fn decode(payload: &[u8]) -> Result<Self, PeerError> {
        let bad = |why: &str| PeerError::Protocol(format!("extension handshake: {why}"));
        // Some clients append data after the dict; only the dict matters.
        let (v, _) = bencode::decode_prefix(payload).map_err(|e| bad(&e.to_string()))?;
        if v.as_dict().is_none() {
            return Err(bad("not a dictionary"));
        }
        let ext_id = |name: &str| {
            v.get("m")
                .and_then(|m| m.get(name))
                .and_then(Value::as_int)
                .filter(|&id| (1..=255).contains(&id)) // 0 = disabled
                .map(|id| id as u8)
        };
        let ut_pex = ext_id("ut_pex");
        let ut_metadata = ext_id("ut_metadata");
        let metadata_size = v
            .get("metadata_size")
            .and_then(Value::as_int)
            .and_then(|n| u64::try_from(n).ok())
            .filter(|&n| n > 0);
        let listen_port = v
            .get("p")
            .and_then(Value::as_int)
            .and_then(|p| u16::try_from(p).ok())
            .filter(|&p| p != 0);
        let client = v
            .get("v")
            .and_then(Value::as_bytes)
            .map(|b| String::from_utf8_lossy(&b[..b.len().min(64)]).into_owned());
        let reqq = v
            .get("reqq")
            .and_then(Value::as_int)
            .and_then(|n| u32::try_from(n).ok());
        Ok(ExtHandshake {
            ut_pex,
            listen_port,
            client,
            reqq,
            ut_metadata,
            metadata_size,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pex {
    pub added: Vec<SocketAddr>,
    pub dropped: Vec<SocketAddr>,
}

fn compact(addrs: &[SocketAddr], v6: bool) -> Vec<u8> {
    let mut out = Vec::new();
    for a in addrs {
        match (a.ip(), v6) {
            (IpAddr::V4(ip), false) => out.extend_from_slice(&ip.octets()),
            (IpAddr::V6(ip), true) => out.extend_from_slice(&ip.octets()),
            _ => continue,
        }
        out.extend_from_slice(&a.port().to_be_bytes());
    }
    out
}

fn parse_compact(b: &[u8], v6: bool, max: usize, out: &mut Vec<SocketAddr>) {
    let entry = if v6 { 18 } else { 6 };
    for c in b.chunks_exact(entry).take(max.saturating_sub(out.len())) {
        let (ip, port) = if v6 {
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
        if port != 0 && !ip.is_unspecified() && !ip.is_multicast() {
            let a = SocketAddr::new(ip, port);
            if !out.contains(&a) {
                out.push(a);
            }
        }
    }
}

impl Pex {
    pub fn encode(&self) -> Vec<u8> {
        let v4: Vec<SocketAddr> = self.added.iter().filter(|a| a.is_ipv4()).copied().collect();
        let v6: Vec<SocketAddr> = self.added.iter().filter(|a| a.is_ipv6()).copied().collect();
        let mut d = BTreeMap::new();
        d.insert(b"added".to_vec(), Value::Bytes(compact(&v4, false)));
        // One flags byte per added peer; we don't track any of the flags yet.
        d.insert(b"added.f".to_vec(), Value::Bytes(vec![0; v4.len()]));
        d.insert(b"added6".to_vec(), Value::Bytes(compact(&v6, true)));
        d.insert(b"added6.f".to_vec(), Value::Bytes(vec![0; v6.len()]));
        d.insert(
            b"dropped".to_vec(),
            Value::Bytes(compact(&self.dropped, false)),
        );
        d.insert(
            b"dropped6".to_vec(),
            Value::Bytes(compact(&self.dropped, true)),
        );
        bencode::encode(&Value::Dict(d))
    }

    /// Parse, keeping at most `max_added` added peers (a hostile peer could
    /// send thousands to flood our peer list).
    pub fn decode(payload: &[u8], max_added: usize) -> Result<Self, PeerError> {
        let v = bencode::decode(payload).map_err(|e| PeerError::Protocol(format!("pex: {e}")))?;
        if v.as_dict().is_none() {
            return Err(PeerError::Protocol("pex: not a dictionary".into()));
        }
        let field = |k: &str| v.get(k).and_then(Value::as_bytes).unwrap_or(&[]);
        let mut added = Vec::new();
        parse_compact(field("added"), false, max_added, &mut added);
        parse_compact(field("added6"), true, max_added, &mut added);
        let mut dropped = Vec::new();
        parse_compact(field("dropped"), false, usize::MAX, &mut dropped);
        parse_compact(field("dropped6"), true, usize::MAX, &mut dropped);
        Ok(Pex { added, dropped })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn our_handshake_round_trips() {
        let o = OurExtensions {
            listen_port: Some(6881),
            pex: true,
            ut_metadata: true,
            metadata_size: Some(31_337),
        };
        let h = ExtHandshake::decode(&ExtHandshake::ours(&o)).unwrap();
        assert_eq!(h.ut_pex, Some(OUR_UT_PEX_ID));
        assert_eq!(h.ut_metadata, Some(OUR_UT_METADATA_ID));
        assert_eq!(h.metadata_size, Some(31_337));
        assert_eq!(h.listen_port, Some(6881));
        assert!(h.client.unwrap().starts_with("Diphytorrent"));
        // Private torrent: no ut_pex, no metadata.
        let h = ExtHandshake::decode(&ExtHandshake::ours(&OurExtensions::default())).unwrap();
        assert_eq!(
            (h.ut_pex, h.ut_metadata, h.metadata_size),
            (None, None, None)
        );
        assert_eq!(h.listen_port, None);
        // Fetching metadata for a magnet: ut_metadata without a size.
        let o = OurExtensions {
            ut_metadata: true,
            ..OurExtensions::default()
        };
        let h = ExtHandshake::decode(&ExtHandshake::ours(&o)).unwrap();
        assert_eq!(
            (h.ut_metadata, h.metadata_size),
            (Some(OUR_UT_METADATA_ID), None)
        );
    }

    #[test]
    fn foreign_handshakes() {
        // libtorrent-style, with extra keys and trailing junk.
        let h = ExtHandshake::decode(
            b"d1:md11:ut_metadatai2e6:ut_pexi7ee1:pi51413e1:v17:qBittorrent/5.3.14:reqqi500e6:yourip4:\x7f\x00\x00\x01eTRAILING",
        )
        .unwrap();
        assert_eq!(h.ut_pex, Some(7));
        assert_eq!(h.ut_metadata, Some(2));
        assert_eq!(h.listen_port, Some(51413));
        assert_eq!(h.client.as_deref(), Some("qBittorrent/5.3.1"));
        assert_eq!(h.reqq, Some(500));
        // ut_pex = 0 means "disabled"; bad port values are ignored.
        let h = ExtHandshake::decode(b"d1:md6:ut_pexi0ee1:pi70000ee").unwrap();
        assert_eq!((h.ut_pex, h.listen_port), (None, None));
        // metadata_size must be positive; ids above 255 are invalid.
        let h = ExtHandshake::decode(b"d1:md11:ut_metadatai300ee13:metadata_sizei-5ee").unwrap();
        assert_eq!((h.ut_metadata, h.metadata_size), (None, None));
        let h = ExtHandshake::decode(b"d1:md11:ut_metadatai3ee13:metadata_sizei40000ee").unwrap();
        assert_eq!((h.ut_metadata, h.metadata_size), (Some(3), Some(40_000)));
        assert!(ExtHandshake::decode(b"le").is_err());
        assert!(ExtHandshake::decode(b"garbage").is_err());
    }

    #[test]
    fn pex_round_trip_v4_v6() {
        let p = Pex {
            added: vec![
                "1.2.3.4:6881".parse().unwrap(),
                "[2001:db8::1]:51413".parse().unwrap(),
            ],
            dropped: vec![
                "5.6.7.8:80".parse().unwrap(),
                "[2001:db8::2]:1".parse().unwrap(),
            ],
        };
        let back = Pex::decode(&p.encode(), 50).unwrap();
        assert_eq!(back, p);
    }

    #[test]
    fn pex_decode_is_defensive() {
        // 100 added peers, capped at 10; junk entries and odd lengths ignored.
        let mut added = Vec::new();
        for i in 0..100u8 {
            added.extend_from_slice(&[10, 0, 0, i, 0x1A, 0xE1]);
        }
        added.extend_from_slice(&[0, 0, 0, 0, 0x1A, 0xE1]); // unspecified
        added.extend_from_slice(&[1, 2, 3]); // truncated
        let mut d = BTreeMap::new();
        d.insert(b"added".to_vec(), Value::Bytes(added));
        let p = Pex::decode(&bencode::encode(&Value::Dict(d)), 10).unwrap();
        assert_eq!(p.added.len(), 10);
        assert!(Pex::decode(b"de", 10).unwrap().added.is_empty());
        assert!(Pex::decode(b"i1e", 10).is_err());
        assert!(Pex::decode(b"d5:added", 10).is_err());
    }
}
