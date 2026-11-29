//! The 68-byte handshake:
//!
//! ```text
//! <19><"BitTorrent protocol"><8 reserved bytes><20-byte info hash><20-byte peer id>
//! ```
//!
//! The reserved bytes advertise optional features. We record the peer's bits
//! now even though we don't use them yet, so DHT (BEP 5), the extension
//! protocol (BEP 10, needed for magnet links) and the fast extension (BEP 6)
//! can be switched on later without changing this code.

use crate::error::PeerError;

pub const PROTOCOL: &[u8; 19] = b"BitTorrent protocol";
pub const HANDSHAKE_LEN: usize = 68;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
}

impl Handshake {
    /// Our handshake. We advertise no optional features yet: claiming support
    /// we don't have would make peers send messages we can't handle.
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Handshake {
            reserved: [0; 8],
            info_hash,
            peer_id,
        }
    }

    /// Advertise the extension protocol (BEP 10): reserved byte 5, bit 0x10.
    pub fn with_extensions(mut self) -> Self {
        self.reserved[5] |= 0x10;
        self
    }

    /// Advertise a DHT node (BEP 5): reserved byte 7, bit 0x01. Peers may
    /// then send a `port` message with their DHT port, and expect ours.
    pub fn with_dht(mut self) -> Self {
        self.reserved[7] |= 0x01;
        self
    }

    pub fn encode(&self) -> [u8; HANDSHAKE_LEN] {
        let mut out = [0u8; HANDSHAKE_LEN];
        out[0] = 19;
        out[1..20].copy_from_slice(PROTOCOL);
        out[20..28].copy_from_slice(&self.reserved);
        out[28..48].copy_from_slice(&self.info_hash);
        out[48..68].copy_from_slice(&self.peer_id);
        out
    }

    pub fn decode(b: &[u8; HANDSHAKE_LEN]) -> Result<Self, PeerError> {
        if b[0] != 19 || &b[1..20] != PROTOCOL {
            return Err(PeerError::BadHandshake(format!(
                "not a BitTorrent handshake (starts with {:02x?})",
                &b[..b.len().min(8)]
            )));
        }
        let mut h = Handshake {
            reserved: [0; 8],
            info_hash: [0; 20],
            peer_id: [0; 20],
        };
        h.reserved.copy_from_slice(&b[20..28]);
        h.info_hash.copy_from_slice(&b[28..48]);
        h.peer_id.copy_from_slice(&b[48..68]);
        Ok(h)
    }

    /// BEP 5: peer runs a DHT node (and may send a `port` message).
    pub fn supports_dht(&self) -> bool {
        self.reserved[7] & 0x01 != 0
    }

    /// BEP 6: fast extension (have-all, have-none, reject, ...).
    pub fn supports_fast(&self) -> bool {
        self.reserved[7] & 0x04 != 0
    }

    /// BEP 10: extension protocol (used for magnet metadata, PEX, ...).
    pub fn supports_extensions(&self) -> bool {
        self.reserved[5] & 0x10 != 0
    }

    /// Human-readable client, e.g. `-qB4630-` or `-TR4060-`.
    pub fn client_tag(&self) -> String {
        let id = &self.peer_id;
        if id[0] == b'-' && id[7] == b'-' && id[1..7].iter().all(u8::is_ascii_alphanumeric) {
            String::from_utf8_lossy(&id[..8]).into_owned()
        } else {
            id[..8]
                .iter()
                .map(|&b| if b.is_ascii_graphic() { b as char } else { '.' })
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let h = Handshake::new([7; 20], *b"-DP0010-abcdefghijkl");
        let bytes = h.encode();
        assert_eq!(bytes[0], 19);
        assert_eq!(&bytes[1..20], b"BitTorrent protocol");
        assert_eq!(Handshake::decode(&bytes).unwrap(), h);
    }

    #[test]
    fn reserved_bits() {
        let mut h = Handshake::new([0; 20], [0; 20]);
        assert!(!h.supports_dht() && !h.supports_fast() && !h.supports_extensions());
        h.reserved[7] = 0x05;
        h.reserved[5] = 0x10;
        assert!(h.supports_dht() && h.supports_fast() && h.supports_extensions());
        let e = Handshake::new([0; 20], [0; 20]).with_extensions();
        assert!(e.supports_extensions() && !e.supports_dht());
        let d = Handshake::new([0; 20], [0; 20])
            .with_dht()
            .with_extensions();
        assert!(d.supports_extensions() && d.supports_dht() && !d.supports_fast());
        assert_eq!(d.reserved, [0, 0, 0, 0, 0, 0x10, 0, 0x01]);
    }

    #[test]
    fn rejects_garbage() {
        let mut b = Handshake::new([0; 20], [0; 20]).encode();
        b[0] = 18;
        assert!(Handshake::decode(&b).is_err());
        let mut b = Handshake::new([0; 20], [0; 20]).encode();
        b[5] = b'x';
        assert!(Handshake::decode(&b).is_err());
        let http = *b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\nxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
        assert!(Handshake::decode(&http).is_err());
    }

    #[test]
    fn client_tags() {
        let h = Handshake::new([0; 20], *b"-qB4630-xxxxxxxxxxxx");
        assert_eq!(h.client_tag(), "-qB4630-");
        let h = Handshake::new([0; 20], *b"M7-4-3--\x00\x01xxxxxxxxxx");
        assert_eq!(h.client_tag(), "M7-4-3--");
        let h = Handshake::new([0; 20], [0xff; 20]);
        assert_eq!(h.client_tag(), "........");
    }
}
