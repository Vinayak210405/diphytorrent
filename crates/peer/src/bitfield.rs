//! Which pieces a peer has: one bit per piece, piece 0 = high bit of byte 0.

use crate::error::PeerError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bitfield {
    bytes: Vec<u8>,
    num_pieces: u32,
}

pub fn bitfield_len(num_pieces: u32) -> usize {
    num_pieces.div_ceil(8) as usize
}

impl Bitfield {
    pub fn empty(num_pieces: u32) -> Self {
        Bitfield {
            bytes: vec![0; bitfield_len(num_pieces)],
            num_pieces,
        }
    }

    pub fn full(num_pieces: u32) -> Self {
        let mut b = Bitfield::empty(num_pieces);
        for i in 0..num_pieces {
            b.set(i);
        }
        b
    }

    /// Validate a peer's `bitfield` payload: exact length and zero spare bits.
    pub fn from_bytes(bytes: &[u8], num_pieces: u32) -> Result<Self, PeerError> {
        let expected = bitfield_len(num_pieces);
        if bytes.len() != expected {
            return Err(PeerError::Protocol(format!(
                "bitfield is {} bytes, expected {expected}",
                bytes.len()
            )));
        }
        let spare = (expected * 8) as u32 - num_pieces;
        if spare > 0 {
            let mask = (1u8 << spare) - 1;
            if bytes[expected - 1] & mask != 0 {
                return Err(PeerError::Protocol("bitfield has spare bits set".into()));
            }
        }
        Ok(Bitfield {
            bytes: bytes.to_vec(),
            num_pieces,
        })
    }

    pub fn has(&self, index: u32) -> bool {
        index < self.num_pieces && (self.bytes[(index / 8) as usize] >> (7 - index % 8)) & 1 == 1
    }

    /// Mark a piece as present. Out-of-range indexes are ignored; callers
    /// validate `have` messages before getting here.
    pub fn set(&mut self, index: u32) {
        if index < self.num_pieces {
            self.bytes[(index / 8) as usize] |= 1 << (7 - index % 8);
        }
    }

    /// Add every piece `other` has. Both must describe the same torrent.
    pub fn union_with(&mut self, other: &Bitfield) {
        debug_assert_eq!(self.num_pieces, other.num_pieces);
        for (a, b) in self.bytes.iter_mut().zip(&other.bytes) {
            *a |= *b;
        }
    }

    pub fn count(&self) -> u32 {
        self.bytes.iter().map(|b| b.count_ones()).sum()
    }

    pub fn num_pieces(&self) -> u32 {
        self.num_pieces
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_from_spec() {
        // 10 pieces, has 0, 1, 3, 9 -> 0xD0 0x40
        let b = Bitfield::from_bytes(&[0xD0, 0x40], 10).unwrap();
        let have: Vec<u32> = (0..10).filter(|&i| b.has(i)).collect();
        assert_eq!(have, vec![0, 1, 3, 9]);
        assert_eq!(b.count(), 4);
        assert!(!b.has(10));
        assert!(!b.has(u32::MAX));
    }

    #[test]
    fn validation() {
        assert!(Bitfield::from_bytes(&[0xD0], 10).is_err()); // too short
        assert!(Bitfield::from_bytes(&[0xD0, 0x40, 0], 10).is_err()); // too long
        assert!(Bitfield::from_bytes(&[0xD0, 0x60], 10).is_err()); // spare bit set
        assert!(Bitfield::from_bytes(&[0xFF], 8).is_ok()); // no spare bits
    }

    #[test]
    fn union() {
        let mut a = Bitfield::from_bytes(&[0x80, 0x00], 10).unwrap(); // piece 0
        let b = Bitfield::from_bytes(&[0x00, 0x40], 10).unwrap(); // piece 9
        a.union_with(&b);
        assert!(a.has(0) && a.has(9));
        assert_eq!(a.count(), 2);
    }

    #[test]
    fn set_and_full() {
        let mut b = Bitfield::empty(24729);
        assert_eq!(b.as_bytes().len(), 3092);
        b.set(24728);
        b.set(24729); // out of range: ignored
        assert!(b.has(24728));
        assert_eq!(b.count(), 1);
        let f = Bitfield::full(10);
        assert_eq!(f.as_bytes(), &[0xFF, 0xC0]);
        assert!(Bitfield::from_bytes(f.as_bytes(), 10).is_ok());
    }
}
