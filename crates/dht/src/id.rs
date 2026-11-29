//! 160-bit node ids and the XOR distance metric (Kademlia).
//!
//! Node ids and info hashes live in the same 160-bit space. The "distance"
//! between two ids is their XOR, compared as a big-endian number: nodes
//! whose ids share a longer prefix with a target are "closer" to it. Each
//! node stores peers for the info hashes closest to its own id, so a search
//! for an info hash walks towards nodes whose ids look like it.

use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub [u8; 20]);

impl NodeId {
    pub const ZERO: NodeId = NodeId([0; 20]);

    pub fn random() -> NodeId {
        let mut b = [0u8; 20];
        getrandom::fill(&mut b).expect("OS random number generator failed");
        NodeId(b)
    }

    pub fn from_slice(b: &[u8]) -> Option<NodeId> {
        b.try_into().ok().map(NodeId)
    }

    /// XOR distance. Compare results with `<`: arrays compare
    /// lexicographically, which is the same as comparing big-endian numbers.
    pub fn distance(&self, other: &NodeId) -> [u8; 20] {
        let mut d = [0u8; 20];
        for (i, out) in d.iter_mut().enumerate() {
            *out = self.0[i] ^ other.0[i];
        }
        d
    }

    /// Number of leading bits `self` and `other` have in common
    /// (160 if they're equal). This is the routing-table bucket index.
    pub fn common_prefix_len(&self, other: &NodeId) -> usize {
        for (i, d) in self.distance(other).iter().enumerate() {
            if *d != 0 {
                return i * 8 + d.leading_zeros() as usize;
            }
        }
        160
    }

    /// A random id that shares exactly `prefix` leading bits with `self`
    /// (so it lands in bucket `prefix` of our routing table). Used to
    /// refresh a bucket by searching for a random id inside it.
    pub fn random_with_prefix(&self, prefix: usize) -> NodeId {
        assert!(prefix < 160, "prefix must be below 160");
        let mut out = NodeId::random();
        let full = prefix / 8;
        let bits = prefix % 8;
        out.0[..full].copy_from_slice(&self.0[..full]);
        // Within byte `full`: copy the top `bits` bits, then flip the next one.
        let keep: u8 = if bits == 0 { 0 } else { 0xFF << (8 - bits) };
        let flip: u8 = 0x80 >> bits;
        let b = (self.0[full] & keep) | (out.0[full] & !keep);
        out.0[full] = (b & !flip) | (!self.0[full] & flip);
        out
    }

    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeId({})", &self.to_hex()[..12])
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distance_is_xor_and_symmetric() {
        let a = NodeId([0b1010_0000; 20]);
        let b = NodeId([0b0110_0000; 20]);
        assert_eq!(a.distance(&b), [0b1100_0000; 20]);
        assert_eq!(a.distance(&b), b.distance(&a));
        assert_eq!(a.distance(&a), [0; 20]);
    }

    #[test]
    fn closer_means_smaller_xor() {
        let target = NodeId([0; 20]);
        let mut near = [0u8; 20];
        near[19] = 0xFF; // differs only in the last byte
        let mut far = [0u8; 20];
        far[0] = 0x01; // differs in the first byte
        assert!(NodeId(near).distance(&target) < NodeId(far).distance(&target));
    }

    #[test]
    fn common_prefix() {
        let a = NodeId([0; 20]);
        assert_eq!(a.common_prefix_len(&a), 160);
        let mut b = [0u8; 20];
        b[0] = 0x80;
        assert_eq!(a.common_prefix_len(&NodeId(b)), 0);
        let mut c = [0u8; 20];
        c[2] = 0x10; // bits 16..=19 equal, bit 19 differs
        assert_eq!(a.common_prefix_len(&NodeId(c)), 19);
        let mut d = [0u8; 20];
        d[19] = 0x01;
        assert_eq!(a.common_prefix_len(&NodeId(d)), 159);
    }

    #[test]
    fn random_with_prefix_lands_in_the_right_bucket() {
        for _ in 0..50 {
            let own = NodeId::random();
            for prefix in [0, 1, 7, 8, 9, 15, 16, 80, 158, 159] {
                let r = own.random_with_prefix(prefix);
                assert_eq!(own.common_prefix_len(&r), prefix, "prefix {prefix}");
            }
        }
    }
}
