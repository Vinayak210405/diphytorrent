//! Peers other nodes announced to us (we're one of the nodes "closest" to
//! those info hashes). Bounded everywhere: a flood of announces can't eat
//! memory, and entries expire unless re-announced.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::id::NodeId;

/// Peers expire unless re-announced within this time (BEP 5 suggests ~30 min).
pub const PEER_TTL: Duration = Duration::from_secs(30 * 60);
/// Most peers kept per info hash.
pub const MAX_PEERS_PER_HASH: usize = 200;
/// Most info hashes tracked.
pub const MAX_HASHES: usize = 2000;
/// Most peers returned in one `get_peers` reply (keeps it within one
/// datagram).
pub const MAX_RETURNED: usize = 50;

#[derive(Default)]
pub struct PeerStore {
    map: HashMap<NodeId, Vec<(SocketAddr, Instant)>>,
}

impl PeerStore {
    pub fn add(&mut self, info_hash: NodeId, peer: SocketAddr, now: Instant) {
        if !self.map.contains_key(&info_hash) && self.map.len() >= MAX_HASHES {
            self.expire(now);
            if self.map.len() >= MAX_HASHES {
                return;
            }
        }
        let peers = self.map.entry(info_hash).or_default();
        if let Some(p) = peers.iter_mut().find(|(a, _)| *a == peer) {
            p.1 = now;
            return;
        }
        if peers.len() >= MAX_PEERS_PER_HASH {
            // Replace the stalest entry.
            if let Some((i, _)) = peers.iter().enumerate().min_by_key(|(_, (_, t))| *t) {
                peers.swap_remove(i);
            }
        }
        peers.push((peer, now));
    }

    /// Up to `MAX_RETURNED` live peers, the most recently announced first,
    /// only of the asker's address family (we answer on one socket per
    /// family, and the asker's socket is of that family).
    pub fn get(&self, info_hash: &NodeId, v6: bool, now: Instant) -> Vec<SocketAddr> {
        let Some(peers) = self.map.get(info_hash) else {
            return Vec::new();
        };
        let mut live: Vec<&(SocketAddr, Instant)> = peers
            .iter()
            .filter(|(a, t)| a.is_ipv6() == v6 && now.saturating_duration_since(*t) < PEER_TTL)
            .collect();
        live.sort_by_key(|(_, t)| std::cmp::Reverse(*t));
        live.into_iter()
            .take(MAX_RETURNED)
            .map(|(a, _)| *a)
            .collect()
    }

    pub fn expire(&mut self, now: Instant) {
        self.map.retain(|_, peers| {
            peers.retain(|(_, t)| now.saturating_duration_since(*t) < PEER_TTL);
            !peers.is_empty()
        });
    }

    pub fn hashes(&self) -> usize {
        self.map.len()
    }

    pub fn peers(&self) -> usize {
        self.map.values().map(Vec::len).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(i: u32) -> SocketAddr {
        SocketAddr::from((std::net::Ipv4Addr::from(0x0A00_0000 + i), 6881))
    }

    #[test]
    fn stores_dedupes_and_expires() {
        let now = Instant::now();
        let mut s = PeerStore::default();
        let h = NodeId([1; 20]);
        s.add(h, peer(1), now);
        s.add(h, peer(1), now);
        s.add(h, peer(2), now + Duration::from_secs(10));
        s.add(h, "[2001:db8::1]:1".parse().unwrap(), now);
        assert_eq!(s.get(&h, false, now), vec![peer(2), peer(1)]);
        assert_eq!(s.get(&h, true, now).len(), 1);
        assert!(s.get(&NodeId([2; 20]), false, now).is_empty());
        // Peer 1 expires first; re-announcing refreshes it.
        let t = now + PEER_TTL + Duration::from_secs(5);
        assert_eq!(s.get(&h, false, t), vec![peer(2)]);
        s.add(h, peer(1), t);
        assert_eq!(s.get(&h, false, t).len(), 2);
        s.expire(t + PEER_TTL);
        assert_eq!(s.hashes(), 0);
    }

    #[test]
    fn floods_are_bounded() {
        let now = Instant::now();
        let mut s = PeerStore::default();
        let h = NodeId([1; 20]);
        for i in 0..1000 {
            s.add(h, peer(i), now + Duration::from_millis(i as u64));
        }
        assert_eq!(s.peers(), MAX_PEERS_PER_HASH);
        let got = s.get(&h, false, now + Duration::from_secs(5));
        assert_eq!(got.len(), MAX_RETURNED);
        assert_eq!(got[0], peer(999), "newest first");
        for i in 0..(MAX_HASHES as u32 + 100) {
            let mut b = [0u8; 20];
            b[..4].copy_from_slice(&i.to_be_bytes());
            s.add(NodeId(b), peer(i), now);
        }
        assert_eq!(s.hashes(), MAX_HASHES);
    }
}
