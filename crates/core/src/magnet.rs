//! Magnet links (BEP 9):
//!
//! ```text
//! magnet:?xt=urn:btih:<info hash>&dn=<name>&tr=<tracker>&x.pe=<ip:port>
//! ```
//!
//! A magnet link carries only the info hash, so we can find peers (DHT,
//! trackers in `tr`, peers in `x.pe`) but must download the rest of the
//! torrent's metadata from them before downloading any data.
//!
//! The info hash is 40 hex digits or 32 base32 characters. Links for
//! BitTorrent v2 carry `urn:btmh:` instead; hybrid links carry both, and we
//! use the v1 hash.

use std::net::SocketAddr;
use thiserror::Error;

use crate::hash::InfoHash;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MagnetError {
    #[error("not a magnet link (should start with `magnet:?`)")]
    NotMagnet,
    #[error("magnet link has no BitTorrent info hash (`xt=urn:btih:...`)")]
    NoInfoHash,
    #[error("this is a BitTorrent v2-only magnet link (`urn:btmh`), which isn't supported yet")]
    V2Only,
    #[error("invalid info hash {0:?} (expected 40 hex digits or 32 base32 characters)")]
    BadInfoHash(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Magnet {
    pub info_hash: InfoHash,
    /// Display name (`dn`); just a hint until the metadata arrives.
    pub name: Option<String>,
    /// Tracker URLs (`tr`), in order, without duplicates.
    pub trackers: Vec<String>,
    /// Peers to try directly (`x.pe`), when given as IP:port.
    pub peers: Vec<SocketAddr>,
}

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Percent-decoding; `+` means space (form encoding, used by some sites).
fn percent_decode(s: &str, plus_is_space: bool) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => match (hex_val(b[i + 1]), hex_val(b[i + 2])) {
                (Some(h), Some(l)) => {
                    out.push(h << 4 | l);
                    i += 3;
                    continue;
                }
                _ => out.push(b'%'),
            },
            b'+' if plus_is_space => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn decode_hex(s: &str) -> Option<[u8; 20]> {
    let b = s.as_bytes();
    if b.len() != 40 {
        return None;
    }
    let mut out = [0u8; 20];
    for (i, o) in out.iter_mut().enumerate() {
        *o = hex_val(b[2 * i])? << 4 | hex_val(b[2 * i + 1])?;
    }
    Some(out)
}

/// RFC 4648 base32 (A-Z, 2-7), 32 characters = 160 bits.
fn decode_base32(s: &str) -> Option<[u8; 20]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 20];
    let (mut acc, mut bits, mut n) = (0u64, 0u32, 0usize);
    for c in s.bytes() {
        let v = match c.to_ascii_uppercase() {
            c @ b'A'..=b'Z' => c - b'A',
            c @ b'2'..=b'7' => c - b'2' + 26,
            _ => return None,
        };
        acc = acc << 5 | v as u64;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out[n] = (acc >> bits) as u8;
            n += 1;
        }
    }
    Some(out)
}

fn parse_info_hash(v: &str) -> Result<[u8; 20], MagnetError> {
    decode_hex(v)
        .or_else(|| decode_base32(v))
        .ok_or_else(|| MagnetError::BadInfoHash(v.chars().take(64).collect()))
}

/// `xt`, `xt.1`, `xt.2`, ... all count as `xt` (same for `tr`).
fn base_key(k: &str) -> &str {
    match k.split_once('.') {
        Some((base, n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => base,
        _ => k,
    }
}

impl Magnet {
    pub fn parse(uri: &str) -> Result<Magnet, MagnetError> {
        let uri = uri.trim();
        let query = uri
            .get(..8)
            .filter(|p| p.eq_ignore_ascii_case("magnet:?"))
            .map(|_| &uri[8..])
            .ok_or(MagnetError::NotMagnet)?;
        let mut v1 = None;
        let mut saw_v2 = false;
        let mut name = None;
        let mut trackers: Vec<String> = Vec::new();
        let mut peers: Vec<SocketAddr> = Vec::new();
        for part in query.split('&') {
            let Some((k, v)) = part.split_once('=') else {
                continue;
            };
            match base_key(k) {
                "xt" => {
                    let v = percent_decode(v, false);
                    let lower = v.to_ascii_lowercase();
                    if let Some(h) = lower.strip_prefix("urn:btih:") {
                        if v1.is_none() {
                            v1 = Some(parse_info_hash(&v[v.len() - h.len()..])?);
                        }
                    } else if lower.starts_with("urn:btmh:") {
                        saw_v2 = true;
                    }
                }
                "dn" => name = Some(percent_decode(v, true)).filter(|n| !n.is_empty()),
                "tr" => {
                    let t = percent_decode(v, false).trim().to_string();
                    if !t.is_empty() && !trackers.contains(&t) && trackers.len() < 100 {
                        trackers.push(t);
                    }
                }
                "x.pe" => {
                    if let Ok(a) = percent_decode(v, false).parse::<SocketAddr>() {
                        if a.port() != 0 && !peers.contains(&a) && peers.len() < 100 {
                            peers.push(a);
                        }
                    }
                }
                _ => {} // ws (web seeds), xl (length), so (select only), ...
            }
        }
        let info_hash = match v1 {
            Some(h) => InfoHash::V1(h),
            None if saw_v2 => return Err(MagnetError::V2Only),
            None => return Err(MagnetError::NoInfoHash),
        };
        Ok(Magnet {
            info_hash,
            name,
            trackers,
            peers,
        })
    }

    pub fn to_uri(&self) -> String {
        let mut s = format!("magnet:?xt=urn:btih:{}", self.info_hash.to_hex());
        if let Some(n) = &self.name {
            s.push_str("&dn=");
            s.push_str(&percent_encode(n));
        }
        for t in &self.trackers {
            s.push_str("&tr=");
            s.push_str(&percent_encode(t));
        }
        for p in &self.peers {
            s.push_str("&x.pe=");
            s.push_str(&percent_encode(&p.to_string()));
        }
        s
    }
}

pub fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX: &str = "dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c";

    fn hash() -> InfoHash {
        let mut b = [0u8; 20];
        for i in 0..20 {
            b[i] = u8::from_str_radix(&HEX[2 * i..2 * i + 2], 16).unwrap();
        }
        InfoHash::V1(b)
    }

    #[test]
    fn typical_link() {
        let m = Magnet::parse(&format!(
            "magnet:?xt=urn:btih:{HEX}&dn=Big+Buck+Bunny%20%28HD%29&tr=udp%3A%2F%2Fexplodie.org%3A6969&tr=wss%3A%2F%2Ftracker.btorrent.xyz&tr=udp%3A%2F%2Fexplodie.org%3A6969&ws=https%3A%2F%2Fwebtorrent.io%2Ftorrents%2F"
        ))
        .unwrap();
        assert_eq!(m.info_hash, hash());
        assert_eq!(m.name.as_deref(), Some("Big Buck Bunny (HD)"));
        assert_eq!(
            m.trackers,
            vec!["udp://explodie.org:6969", "wss://tracker.btorrent.xyz"]
        );
        assert!(m.peers.is_empty());
    }

    #[test]
    fn hash_forms() {
        // Upper-case hex, and the same hash in base32.
        let up = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", HEX.to_uppercase())).unwrap();
        assert_eq!(up.info_hash, hash());
        let b32 = "3WBFL3G4PSSV7MF37AJSHWDQMLNR63I4";
        let m = Magnet::parse(&format!("MAGNET:?xt=URN:BTIH:{b32}")).unwrap();
        assert_eq!(m.info_hash, hash());
        let m = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", b32.to_lowercase())).unwrap();
        assert_eq!(m.info_hash, hash());
        for bad in [
            "magnet:?xt=urn:btih:1234",
            "magnet:?xt=urn:btih:zz8255ecdc7ca55fb0bbf81323d87062db1f6d1c",
            "magnet:?xt=urn:btih:3WBFL3G4PSSV7MF37AJSHWDQMLNR63I1", // '1' not base32
        ] {
            assert!(
                matches!(Magnet::parse(bad), Err(MagnetError::BadInfoHash(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn hybrid_and_v2_links() {
        let v2 = "urn:btmh:1220caf1e1c30e81cb361b9ee167c4aa64228a7fa4fa9f6105232b28ad099f3a302e";
        let hybrid = Magnet::parse(&format!("magnet:?xt={v2}&xt=urn:btih:{HEX}")).unwrap();
        assert_eq!(hybrid.info_hash, hash());
        let numbered = Magnet::parse(&format!("magnet:?xt.1={v2}&xt.2=urn:btih:{HEX}")).unwrap();
        assert_eq!(numbered.info_hash, hash());
        assert_eq!(
            Magnet::parse(&format!("magnet:?xt={v2}&dn=x")),
            Err(MagnetError::V2Only)
        );
    }

    #[test]
    fn peers_and_errors() {
        let m = Magnet::parse(&format!(
            "magnet:?xt=urn:btih:{HEX}&x.pe=1.2.3.4:6881&x.pe=%5B2001%3Adb8%3A%3A1%5D%3A51413&x.pe=host.example:1&x.pe=5.6.7.8:0"
        ))
        .unwrap();
        assert_eq!(
            m.peers,
            vec![
                "1.2.3.4:6881".parse::<SocketAddr>().unwrap(),
                "[2001:db8::1]:51413".parse().unwrap()
            ]
        );
        assert_eq!(Magnet::parse("http://x"), Err(MagnetError::NotMagnet));
        assert_eq!(Magnet::parse("magnet"), Err(MagnetError::NotMagnet));
        assert_eq!(Magnet::parse("magnet:?dn=x"), Err(MagnetError::NoInfoHash));
        assert_eq!(Magnet::parse("magnet:?"), Err(MagnetError::NoInfoHash));
        // Odd percent escapes don't panic.
        let m = Magnet::parse(&format!("magnet:?xt=urn:btih:{HEX}&dn=100%&tr=%Z")).unwrap();
        assert_eq!(m.name.as_deref(), Some("100%"));
        assert_eq!(m.trackers, vec!["%Z"]);
        let m = Magnet::parse(&format!("  magnet:?xt=urn:btih:{HEX}&dn=%e2%9c%93  ")).unwrap();
        assert_eq!(m.name.as_deref(), Some("✓"));
    }

    #[test]
    fn round_trip() {
        let m = Magnet {
            info_hash: hash(),
            name: Some("a b&c=d/é".into()),
            trackers: vec!["udp://t.example:1337/announce".into()],
            peers: vec!["[2001:db8::1]:1".parse().unwrap()],
        };
        assert_eq!(Magnet::parse(&m.to_uri()).unwrap(), m);
    }
}
