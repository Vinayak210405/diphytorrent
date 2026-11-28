//! Our 20-byte peer ID, sent to trackers and in peer handshakes.
//!
//! Azureus-style: `-DP0010-` + 12 random characters. `DP` is our client code
//! (Diphytorrent) and `0010` the version 0.1.0. Other clients and trackers
//! parse this prefix to show which client a peer is running.

use std::fmt;

pub const CLIENT_PREFIX: &[u8; 8] = b"-DP0010-";

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerId(pub [u8; 20]);

impl PeerId {
    /// A fresh random peer ID. Generate one per session, not per torrent.
    pub fn generate() -> Self {
        const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let mut id = [0u8; 20];
        id[..8].copy_from_slice(CLIENT_PREFIX);
        let mut random = [0u8; 12];
        getrandom::fill(&mut random).expect("OS random number generator failed");
        for (slot, r) in id[8..].iter_mut().zip(random) {
            // Printable characters: some trackers mangle or reject raw bytes.
            *slot = ALPHABET[r as usize % ALPHABET.len()];
        }
        PeerId(id)
    }

    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }
}

impl fmt::Debug for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PeerId({})", String::from_utf8_lossy(&self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format() {
        let id = PeerId::generate();
        assert_eq!(&id.0[..8], CLIENT_PREFIX);
        assert!(id.0[8..].iter().all(u8::is_ascii_alphanumeric));
        assert_ne!(id, PeerId::generate());
    }
}
