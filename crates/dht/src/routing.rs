//! The routing table: which other DHT nodes we know, organised so we know
//! many nodes close to our own id and a few far away (Kademlia k-buckets).
//!
//! Bucket `i` holds nodes whose id shares exactly `i` leading bits with
//! ours. Half of all ids land in bucket 0, a quarter in bucket 1, and so on,
//! so with at most `K` nodes per bucket we know about `K` nodes in every
//! "distance band". From any node, a lookup can then halve the distance to
//! a target with each hop.
//!
//! What protects the table from junk:
//! - A node enters as *verified* only after it answered one of our queries.
//!   Nodes that merely queried us (their source address could be spoofed)
//!   only take free slots, and are the first to be replaced.
//! - One entry per address and, by default, per IP: a single machine can't
//!   fill a bucket by using many ports.
//! - An id already in the table keeps its address: a stranger claiming a
//!   known id from another address is ignored.
//! - Nodes that stop answering are dropped and replaced from a small cache
//!   of verified spares.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::id::NodeId;
use crate::krpc::{NodeInfo, usable_addr};

/// Nodes per bucket (Kademlia's `k`; BEP 5 uses 8).
pub const K: usize = 8;
/// Failed queries in a row before a node counts as bad.
pub const BAD_AFTER: u32 = 2;
/// Remove a node after this many failures even with no replacement.
const REMOVE_AFTER: u32 = 3;
/// BEP 5: a node unheard from for this long is "questionable".
pub const QUESTIONABLE_AFTER: Duration = Duration::from_secs(15 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seen {
    /// It answered one of our queries.
    Response,
    /// It sent us a query.
    Query,
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub id: NodeId,
    pub addr: SocketAddr,
    pub last_seen: Instant,
    pub fails: u32,
    /// Has answered a query of ours.
    pub verified: bool,
}

impl Entry {
    fn info(&self) -> NodeInfo {
        NodeInfo {
            id: self.id,
            addr: self.addr,
        }
    }

    fn is_bad(&self) -> bool {
        self.fails >= BAD_AFTER
    }
}

#[derive(Debug, Clone)]
struct Bucket {
    nodes: Vec<Entry>,
    /// Verified spares, newest last.
    spares: Vec<Entry>,
    /// Last time a node was added or answered: for refreshing.
    changed: Instant,
}

pub struct RoutingTable {
    own: NodeId,
    buckets: Vec<Bucket>,
    /// At most one node per IP address (off in tests on one machine).
    restrict_ips: bool,
}

impl RoutingTable {
    pub fn new(own: NodeId, restrict_ips: bool, now: Instant) -> Self {
        RoutingTable {
            own,
            buckets: vec![
                Bucket {
                    nodes: Vec::new(),
                    spares: Vec::new(),
                    changed: now,
                };
                160
            ],
            restrict_ips,
        }
    }

    pub fn own_id(&self) -> NodeId {
        self.own
    }

    /// Nodes in the table (not counting spares).
    pub fn len(&self) -> usize {
        self.buckets.iter().map(|b| b.nodes.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Nodes that have answered us at least once.
    pub fn verified_len(&self) -> usize {
        self.buckets
            .iter()
            .flat_map(|b| &b.nodes)
            .filter(|e| e.verified)
            .count()
    }

    fn bucket_of(&self, id: &NodeId) -> Option<usize> {
        let p = self.own.common_prefix_len(id);
        (p < 160).then_some(p)
    }

    pub fn get(&self, addr: &SocketAddr) -> Option<&Entry> {
        self.buckets
            .iter()
            .flat_map(|b| &b.nodes)
            .find(|e| e.addr == *addr)
    }

    /// We heard from `id` at `addr`. Returns `true` if it's in the table
    /// afterwards.
    pub fn insert(&mut self, id: NodeId, addr: SocketAddr, how: Seen, now: Instant) -> bool {
        let Some(bi) = self.bucket_of(&id) else {
            return false; // that's our own id
        };
        if !usable_addr(&addr) {
            return false;
        }
        let response = how == Seen::Response;

        // Already known?
        if let Some(e) = self.buckets[bi].nodes.iter_mut().find(|e| e.id == id) {
            if e.addr != addr {
                // Someone else claiming a known id: keep the original.
                return false;
            }
            if response {
                e.fails = 0;
                e.verified = true;
                e.last_seen = now;
                self.buckets[bi].changed = now;
            } else if e.verified {
                // BEP 5: a node that has answered before and is querying
                // us now is still good.
                e.last_seen = now;
            }
            return true;
        }

        // The same address (or IP) under another id.
        let clash = |e: &Entry| e.addr == addr || (self.restrict_ips && e.addr.ip() == addr.ip());
        let mut clash_at = None;
        for (b, bucket) in self.buckets.iter().enumerate() {
            if let Some(pos) = bucket.nodes.iter().position(clash) {
                clash_at = Some((b, pos));
                break;
            }
        }
        if let Some((b, pos)) = clash_at {
            let old = &self.buckets[b].nodes[pos];
            // Replace the old entry only if it's dead (the node restarted
            // with a new id) and the new one has proven itself.
            if !(old.is_bad() || (response && !old.verified)) {
                return false;
            }
            self.buckets[b].nodes.remove(pos);
        }

        let entry = Entry {
            id,
            addr,
            last_seen: now,
            fails: 0,
            verified: response,
        };
        let bucket = &mut self.buckets[bi];
        bucket.spares.retain(|s| s.addr != addr && s.id != id);
        if bucket.nodes.len() < K {
            bucket.nodes.push(entry);
            bucket.changed = now;
            return true;
        }
        // Full: evict a bad node, or (for a verified newcomer) the oldest
        // node that has never answered us.
        let victim = bucket.nodes.iter().position(Entry::is_bad).or_else(|| {
            if !response {
                return None;
            }
            bucket
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, e)| !e.verified)
                .min_by_key(|(_, e)| e.last_seen)
                .map(|(i, _)| i)
        });
        if let Some(v) = victim {
            bucket.nodes[v] = entry;
            bucket.changed = now;
            return true;
        }
        if response {
            if bucket.spares.len() >= K {
                bucket.spares.remove(0);
            }
            bucket.spares.push(entry);
        }
        false
    }

    /// A query to `addr` went unanswered.
    pub fn failed(&mut self, addr: &SocketAddr) {
        for bucket in &mut self.buckets {
            bucket.spares.retain(|s| s.addr != *addr);
            let Some(pos) = bucket.nodes.iter().position(|e| e.addr == *addr) else {
                continue;
            };
            let e = &mut bucket.nodes[pos];
            e.fails += 1;
            let drop = !e.verified // never answered: don't wait any longer
                || e.fails >= REMOVE_AFTER
                || (e.fails >= BAD_AFTER && !bucket.spares.is_empty());
            if drop {
                bucket.nodes.remove(pos);
                if let Some(spare) = bucket.spares.pop() {
                    bucket.nodes.push(spare);
                }
            }
            return;
        }
    }

    /// Up to `n` known nodes closest to `target`, nearest first. Bad nodes
    /// are left out.
    pub fn closest(&self, target: &NodeId, n: usize) -> Vec<NodeInfo> {
        let mut all: Vec<&Entry> = self
            .buckets
            .iter()
            .flat_map(|b| &b.nodes)
            .filter(|e| !e.is_bad())
            .collect();
        all.sort_by_key(|e| e.id.distance(target));
        all.into_iter().take(n).map(Entry::info).collect()
    }

    /// Nodes we haven't heard from in a while, longest-silent first: ping
    /// them to find out whether they're still there.
    pub fn questionable(&self, now: Instant, n: usize) -> Vec<NodeInfo> {
        let mut q: Vec<&Entry> = self
            .buckets
            .iter()
            .flat_map(|b| &b.nodes)
            .filter(|e| now.saturating_duration_since(e.last_seen) >= QUESTIONABLE_AFTER)
            .collect();
        q.sort_by_key(|e| e.last_seen);
        q.into_iter().take(n).map(Entry::info).collect()
    }

    /// A bucket nothing has happened in for `age`: refresh it by looking up
    /// a random id inside it. Only buckets up to just past the deepest
    /// non-empty one count (deeper ones are empty because so few ids exist
    /// that close to ours).
    pub fn stale_bucket(&self, now: Instant, age: Duration) -> Option<usize> {
        let deepest = self.buckets.iter().rposition(|b| !b.nodes.is_empty())?;
        (0..=(deepest + 1).min(159))
            .find(|&i| now.saturating_duration_since(self.buckets[i].changed) >= age)
    }

    /// Mark a bucket as just refreshed.
    pub fn touch_bucket(&mut self, i: usize, now: Instant) {
        if let Some(b) = self.buckets.get_mut(i) {
            b.changed = now;
        }
    }

    /// Every node (verified first) for saving to disk.
    pub fn nodes(&self) -> Vec<NodeInfo> {
        let mut all: Vec<&Entry> = self.buckets.iter().flat_map(|b| &b.nodes).collect();
        all.sort_by_key(|e| (!e.verified, e.fails));
        all.into_iter().map(Entry::info).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(i: u32) -> SocketAddr {
        SocketAddr::from(([10, (i >> 16) as u8, (i >> 8) as u8, i as u8], 6881))
    }

    /// An id in bucket `b` of a table whose own id is all zeros.
    fn id_in_bucket(b: usize, salt: u8) -> NodeId {
        let mut id = NodeId::ZERO.random_with_prefix(b);
        id.0[19] = salt; // keep it distinct but in the same bucket
        if b >= 152 {
            id = NodeId::ZERO.random_with_prefix(b);
        }
        id
    }

    fn table() -> (RoutingTable, Instant) {
        let now = Instant::now();
        (RoutingTable::new(NodeId::ZERO, true, now), now)
    }

    #[test]
    fn buckets_hold_k_nodes_and_keep_spares() {
        let (mut t, now) = table();
        for i in 0..K as u32 {
            assert!(t.insert(id_in_bucket(0, i as u8), addr(i), Seen::Response, now));
        }
        assert_eq!(t.len(), K);
        // Bucket 0 is full: a ninth verified node becomes a spare.
        assert!(!t.insert(id_in_bucket(0, 100), addr(100), Seen::Response, now));
        assert_eq!(t.len(), K);
        // Other buckets are independent.
        assert!(t.insert(id_in_bucket(1, 1), addr(200), Seen::Response, now));
        assert_eq!(t.len(), K + 1);
        // A full bucket's node fails twice: the spare takes its place.
        t.failed(&addr(0));
        assert!(t.get(&addr(0)).is_some(), "one failure is forgiven");
        t.failed(&addr(0));
        assert!(t.get(&addr(0)).is_none());
        assert!(t.get(&addr(100)).is_some(), "spare promoted");
        assert_eq!(t.len(), K + 1);
    }

    #[test]
    fn own_id_and_junk_addresses_are_refused() {
        let (mut t, now) = table();
        assert!(!t.insert(NodeId::ZERO, addr(1), Seen::Response, now));
        assert!(!t.insert(
            id_in_bucket(3, 0),
            "0.0.0.0:6881".parse().unwrap(),
            Seen::Response,
            now
        ));
        assert!(!t.insert(
            id_in_bucket(3, 0),
            "1.2.3.4:0".parse().unwrap(),
            Seen::Response,
            now
        ));
        assert!(t.is_empty());
    }

    #[test]
    fn a_known_id_keeps_its_address() {
        let (mut t, now) = table();
        let id = id_in_bucket(5, 1);
        assert!(t.insert(id, addr(1), Seen::Response, now));
        // Hijack attempt from another address.
        assert!(!t.insert(id, addr(2), Seen::Response, now));
        assert_eq!(t.get(&addr(1)).unwrap().id, id);
        assert!(t.get(&addr(2)).is_none());
    }

    #[test]
    fn one_node_per_ip() {
        let (mut t, now) = table();
        let a: SocketAddr = "8.8.8.8:1000".parse().unwrap();
        let b: SocketAddr = "8.8.8.8:2000".parse().unwrap();
        assert!(t.insert(id_in_bucket(0, 1), a, Seen::Response, now));
        assert!(!t.insert(id_in_bucket(1, 2), b, Seen::Response, now));
        assert_eq!(t.len(), 1);
        // Without the restriction (local tests), both fit.
        let mut t = RoutingTable::new(NodeId::ZERO, false, now);
        assert!(t.insert(id_in_bucket(0, 1), a, Seen::Response, now));
        assert!(t.insert(id_in_bucket(1, 2), b, Seen::Response, now));
    }

    #[test]
    fn unverified_nodes_yield_to_verified_ones() {
        let (mut t, now) = table();
        // Fill bucket 0 with nodes that only queried us.
        for i in 0..K as u32 {
            assert!(t.insert(id_in_bucket(0, i as u8), addr(i), Seen::Query, now));
        }
        // Another querier: no room, and it can't evict anyone.
        assert!(!t.insert(id_in_bucket(0, 50), addr(50), Seen::Query, now));
        // A node that answered us takes an unverified node's slot.
        assert!(t.insert(id_in_bucket(0, 60), addr(60), Seen::Response, now));
        assert_eq!(t.len(), K);
        assert_eq!(t.verified_len(), 1);
        // An unverified node is dropped after a single failure.
        t.failed(&addr(1));
        assert!(t.get(&addr(1)).is_none());
    }

    #[test]
    fn restarted_node_with_new_id_replaces_dead_entry() {
        let (mut t, now) = table();
        let (old, new) = (id_in_bucket(2, 1), id_in_bucket(4, 1));
        assert!(t.insert(old, addr(7), Seen::Response, now));
        // Same address, new id, while the old entry is healthy: ignored.
        assert!(!t.insert(new, addr(7), Seen::Response, now));
        t.failed(&addr(7));
        t.failed(&addr(7)); // now bad (kept: no spare to replace it)
        assert!(t.get(&addr(7)).is_some());
        assert!(t.insert(new, addr(7), Seen::Response, now));
        assert_eq!(t.get(&addr(7)).unwrap().id, new);
        assert_eq!(t.len(), 1);
    }

    #[test]
    fn closest_sorts_by_xor_and_skips_bad_nodes() {
        let (mut t, now) = table();
        let mut ids = Vec::new();
        for i in 0..40u32 {
            let id = NodeId::random();
            if t.insert(id, addr(i), Seen::Response, now) {
                ids.push((id, addr(i)));
            }
        }
        let target = NodeId::random();
        let got = t.closest(&target, 8);
        assert_eq!(got.len(), 8.min(ids.len()));
        let mut want = ids.clone();
        want.sort_by_key(|(id, _)| id.distance(&target));
        let want: Vec<NodeId> = want.iter().take(8).map(|(id, _)| *id).collect();
        assert_eq!(got.iter().map(|n| n.id).collect::<Vec<_>>(), want);
        // Make the closest one bad: it disappears from results.
        let first = got[0].addr;
        t.failed(&first);
        t.failed(&first);
        assert!(t.closest(&target, 8).iter().all(|n| n.addr != first));

        // A bad node with no spare to replace it stays in the table (so a
        // later answer can revive it) but isn't handed out.
        let mut t = RoutingTable::new(NodeId::ZERO, true, now);
        let (a, b) = (id_in_bucket(3, 1), id_in_bucket(9, 1));
        t.insert(a, addr(1), Seen::Response, now);
        t.insert(b, addr(2), Seen::Response, now);
        t.failed(&addr(1));
        t.failed(&addr(1));
        assert!(t.get(&addr(1)).is_some(), "kept while bad");
        let ids: Vec<NodeId> = t.closest(&a, 8).iter().map(|n| n.id).collect();
        assert_eq!(ids, vec![b]);
        t.insert(a, addr(1), Seen::Response, now);
        assert_eq!(t.closest(&a, 8).len(), 2, "revived by an answer");
    }

    #[test]
    fn questionable_and_stale() {
        let (mut t, now) = table();
        let a = id_in_bucket(0, 1);
        t.insert(a, addr(1), Seen::Response, now);
        t.insert(
            id_in_bucket(1, 1),
            addr(2),
            Seen::Response,
            now + Duration::from_secs(60),
        );
        let later = now + QUESTIONABLE_AFTER + Duration::from_secs(30);
        let q = t.questionable(later, 10);
        assert_eq!(q.len(), 1);
        assert_eq!(q[0].addr, addr(1));
        // An answer makes it good again.
        t.insert(a, addr(1), Seen::Response, later);
        assert!(t.questionable(later, 10).is_empty());

        assert_eq!(t.stale_bucket(now, Duration::from_secs(600)), None);
        let much_later = later + Duration::from_secs(3600);
        assert_eq!(
            t.stale_bucket(much_later, Duration::from_secs(600)),
            Some(0)
        );
        t.touch_bucket(0, much_later);
        assert_eq!(
            t.stale_bucket(much_later, Duration::from_secs(600)),
            Some(1)
        );
    }
}
