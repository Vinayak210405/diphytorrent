//! Info-hash type.
//!
//! An enum rather than a bare `[u8; 20]` so BitTorrent v2 (SHA-256, 32 bytes,
//! BEP 52) can be added later as another variant without touching callers.

use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum InfoHash {
    /// SHA-1 of the bencoded `info` dictionary (BitTorrent v1).
    V1([u8; 20]),
}

impl InfoHash {
    /// Raw bytes, as sent in tracker requests and peer handshakes.
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            InfoHash::V1(b) => b,
        }
    }

    /// Lowercase hex, as shown by clients and used in magnet links.
    pub fn to_hex(&self) -> String {
        to_hex(self.as_bytes())
    }

    /// Percent-encode every byte, for the `info_hash` tracker query parameter.
    pub fn url_encode(&self) -> String {
        self.as_bytes()
            .iter()
            .map(|b| format!("%{b:02X}"))
            .collect()
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InfoHash::V1(_) => write!(f, "InfoHash::V1({})", self.to_hex()),
        }
    }
}

pub(crate) fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_and_url_encoding() {
        let mut b = [0u8; 20];
        b[0] = 0x12;
        b[1] = 0xab;
        b[19] = 0xff;
        let h = InfoHash::V1(b);
        assert!(h.to_hex().starts_with("12ab00"));
        assert!(h.to_hex().ends_with("ff"));
        assert_eq!(h.to_hex().len(), 40);
        assert!(h.url_encode().starts_with("%12%AB%00"));
        assert_eq!(h.url_encode().len(), 60);
    }
}
