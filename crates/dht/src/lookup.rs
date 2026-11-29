//! An iterative Kademlia lookup, as a pure state machine (no I/O), so it
//! can be tested deterministically.
//!
//! Start with the closest nodes we know. Ask the `ALPHA` closest ones not
//! yet asked; each answer contains nodes even closer to the target, which
//! join the candidate list. Stop when the `K` closest candidates have all
//! answered: no one knows anybody closer.
//!
//! Slow nodes: after `soft_timeout` without an answer, a query stops
//! counting towards `ALPHA` (so the lookup moves on) but a late answer is
//! still used until the caller reports a hard failure.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::id::NodeId;
use crate::krpc::NodeInfo;

/// Queries in flight at once.
pub const ALPHA: usize = 3;
/// Candidates remembered (the farthest unasked ones are dropped beyond this).
const MAX_CANDIDATES: usize = 200;
/// Queries per lookup, at most (a normal lookup needs 20-60).
pub const MAX_QUERIES: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Fresh,
    InFlight { since: Instant },
    Answered,
    Failed,
}

#[derive(Debug, Clone)]
struct Cand {
    /// Unknown for bootstrap routers we only know by address.
    id: Option<NodeId>,
    addr: SocketAddr,
    dist: [u8; 20],
    state: State,
    token: Option<Vec<u8>>,
}

pub struct Lookup {
    target: NodeId,
    own: NodeId,
    k: usize,
    soft_timeout: Duration,
    /// Sorted by distance to `target`, nearest first.
    cands: Vec<Cand>,
    known: HashSet<SocketAddr>,
    queries: usize,
}

impl Lookup {
    pub fn new(target: NodeId, own: NodeId, k: usize, soft_timeout: Duration) -> Self {
        Lookup {
            target,
            own,
            k,
            soft_timeout,
            cands: Vec::new(),
            known: HashSet::new(),
            queries: 0,
        }
    }

    pub fn target(&self) -> NodeId {
        self.target
    }

    pub fn queries(&self) -> usize {
        self.queries
    }

    fn dist(&self, id: &Option<NodeId>) -> [u8; 20] {
        id.map_or([0xFF; 20], |i| i.distance(&self.target))
    }

    /// Add a candidate (ignored if already known, or it's us).
    pub fn add(&mut self, id: Option<NodeId>, addr: SocketAddr) {
        if id == Some(self.own) || !self.known.insert(addr) {
            return;
        }
        let dist = self.dist(&id);
        let pos = self.cands.partition_point(|c| c.dist <= dist);
        self.cands.insert(
            pos,
            Cand {
                id,
                addr,
                dist,
                state: State::Fresh,
                token: None,
            },
        );
        if self.cands.len() > MAX_CANDIDATES {
            // Drop the farthest candidate we haven't asked yet.
            if let Some(i) = self.cands.iter().rposition(|c| c.state == State::Fresh) {
                self.cands.remove(i);
            }
        }
    }

    /// How far down the list we're working: the `k` closest candidates
    /// that haven't failed, plus one more for each slow query among them.
    fn window(&self, now: Instant) -> usize {
        let mut live = 0;
        let mut end = 0;
        let mut slow = 0;
        for (i, c) in self.cands.iter().enumerate() {
            if c.state == State::Failed {
                continue;
            }
            if let State::InFlight { since } = c.state {
                if now.saturating_duration_since(since) >= self.soft_timeout {
                    slow += 1;
                }
            }
            live += 1;
            end = i + 1;
            if live >= self.k + slow {
                break;
            }
        }
        end
    }

    /// Nodes to query now. They're marked in flight.
    pub fn next(&mut self, now: Instant) -> Vec<SocketAddr> {
        let window = self.window(now);
        let active = self
            .cands
            .iter()
            .filter(|c| matches!(c.state, State::InFlight { since } if now.saturating_duration_since(since) < self.soft_timeout))
            .count();
        let mut out = Vec::new();
        for c in self.cands[..window].iter_mut() {
            if active + out.len() >= ALPHA || self.queries >= MAX_QUERIES {
                break;
            }
            if c.state == State::Fresh {
                c.state = State::InFlight { since: now };
                self.queries += 1;
                out.push(c.addr);
            }
        }
        out
    }

    /// `addr` answered with its id, the nodes it knows near the target,
    /// and (for get_peers) a token for announcing.
    pub fn on_reply(
        &mut self,
        addr: SocketAddr,
        id: NodeId,
        nodes: &[NodeInfo],
        token: Option<Vec<u8>>,
    ) {
        if let Some(i) = self.cands.iter().position(|c| c.addr == addr) {
            let mut c = self.cands.remove(i);
            if c.state == State::Failed {
                self.cands.insert(i, c);
                return;
            }
            c.state = State::Answered;
            c.id = Some(id);
            c.dist = id.distance(&self.target);
            c.token = token;
            let pos = self.cands.partition_point(|x| x.dist <= c.dist);
            self.cands.insert(pos, c);
        }
        for n in nodes {
            self.add(Some(n.id), n.addr);
        }
    }

    pub fn on_fail(&mut self, addr: SocketAddr) {
        if let Some(c) = self.cands.iter_mut().find(|c| c.addr == addr) {
            c.state = State::Failed;
        }
    }

    pub fn in_flight(&self) -> usize {
        self.cands
            .iter()
            .filter(|c| matches!(c.state, State::InFlight { .. }))
            .count()
    }

    /// Finished: the closest candidates have all answered (or failed), or
    /// we ran out of candidates or of query budget.
    pub fn is_done(&self, now: Instant) -> bool {
        let window = self.window(now);
        let open = self.cands[..window]
            .iter()
            .any(|c| matches!(c.state, State::Fresh | State::InFlight { .. }));
        if !open {
            return true;
        }
        // Out of budget: done once nothing is in flight any more.
        self.queries >= MAX_QUERIES && self.in_flight() == 0
    }

    /// The `k` closest nodes that answered, with their tokens.
    pub fn closest_answered(&self) -> Vec<(NodeInfo, Option<Vec<u8>>)> {
        self.cands
            .iter()
            .filter(|c| c.state == State::Answered)
            .take(self.k)
            .filter_map(|c| {
                c.id.map(|id| (NodeInfo { id, addr: c.addr }, c.token.clone()))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn addr(i: u32) -> SocketAddr {
        SocketAddr::from((std::net::Ipv4Addr::from(0x0A00_0000 + i), 6881))
    }

    /// A simulated network: every node knows the `per_node` nodes closest
    /// to it among `n` nodes (like a converged DHT), plus a few random far
    /// ones.
    struct Net {
        ids: Vec<NodeId>,
        knows: Vec<Vec<usize>>,
    }

    /// Deterministic pseudo-random numbers, so the simulated networks
    /// (and so these tests) are the same on every run.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn id(&mut self) -> NodeId {
            let mut b = [0u8; 20];
            for chunk in b.chunks_mut(8) {
                let r = self.next().to_le_bytes();
                chunk.copy_from_slice(&r[..chunk.len()]);
            }
            NodeId(b)
        }
    }

    impl Net {
        /// Each node's table looks like a converged Kademlia table: up to
        /// `per_bucket` contacts in every bucket (distance band). Dead
        /// nodes stay in tables, but only half of them (real tables evict
        /// dead entries over time, so they hold fewer than chance).
        fn new(n: usize, per_bucket: usize, dead: &[usize], rng: &mut Rng) -> Net {
            let ids: Vec<NodeId> = (0..n).map(|_| rng.id()).collect();
            let mut knows = Vec::new();
            for i in 0..n {
                let mut buckets: HashMap<usize, Vec<usize>> = HashMap::new();
                for j in (0..n).filter(|&j| j != i) {
                    if dead.contains(&j) && rng.next() % 2 == 0 {
                        continue;
                    }
                    let b = ids[i].common_prefix_len(&ids[j]);
                    let v = buckets.entry(b).or_default();
                    if v.len() < per_bucket {
                        v.push(j);
                    }
                }
                knows.push(buckets.into_values().flatten().collect());
            }
            Net { ids, knows }
        }

        /// The `k` nodes a node returns for `target`: its contacts sorted.
        fn reply(&self, i: usize, target: &NodeId, k: usize) -> Vec<NodeInfo> {
            let mut c = self.knows[i].clone();
            c.sort_by_key(|&j| self.ids[j].distance(target));
            c.into_iter()
                .take(k)
                .map(|j| NodeInfo {
                    id: self.ids[j],
                    addr: addr(j as u32),
                })
                .collect()
        }

        fn true_closest(&self, target: &NodeId, k: usize) -> Vec<NodeId> {
            let mut all = self.ids.clone();
            all.sort_by_key(|id| id.distance(target));
            all.truncate(k);
            all
        }
    }

    /// Drive a lookup to completion. `dead` nodes never answer.
    fn run(net: &Net, target: NodeId, start: usize, dead: &[usize]) -> (Lookup, usize) {
        let own = NodeId::random();
        let mut l = Lookup::new(target, own, 8, Duration::from_millis(500));
        let index: HashMap<SocketAddr, usize> =
            (0..net.ids.len()).map(|i| (addr(i as u32), i)).collect();
        l.add(Some(net.ids[start]), addr(start as u32));
        let mut now = Instant::now();
        let mut rounds = 0;
        while !l.is_done(now) {
            rounds += 1;
            assert!(rounds < 1000, "lookup didn't terminate");
            let batch = l.next(now);
            now += Duration::from_millis(100);
            for a in batch {
                let i = index[&a];
                if dead.contains(&i) {
                    l.on_fail(a);
                } else {
                    let nodes = net.reply(i, &target, 8);
                    l.on_reply(a, net.ids[i], &nodes, Some(vec![i as u8]));
                }
            }
        }
        (l, rounds)
    }

    #[test]
    fn finds_the_true_closest_nodes() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let net = Net::new(500, 8, &[], &mut rng);
        for trial in 0..20 {
            let target = rng.id();
            let (l, _) = run(&net, target, trial * 7 % 500, &[]);
            let got: Vec<NodeId> = l.closest_answered().iter().map(|(n, _)| n.id).collect();
            assert_eq!(got, net.true_closest(&target, 8), "trial {trial}");
            assert!(l.queries() < 120, "too many queries: {}", l.queries());
        }
    }

    #[test]
    fn survives_dead_nodes() {
        // A third of the network is dead.
        let dead: Vec<usize> = (0..400).filter(|i| i % 3 == 1).collect();
        let mut rng = Rng(0xD1B5_4A32_D192_ED03);
        let net = Net::new(400, 8, &dead, &mut rng);
        let mut total_overlap = 0;
        for trial in 0..10 {
            let target = rng.id();
            let (l, _) = run(&net, target, 0, &dead);
            let got: Vec<NodeId> = l.closest_answered().iter().map(|(n, _)| n.id).collect();
            // Fewer than 8 only if fewer live nodes near the target were ever
            // mentioned by anyone (the sim never evicts dead contacts).
            assert!(got.len() >= 7, "trial {trial}: {} answered", got.len());
            // Every answer is from a live node, and they're sorted.
            let dists: Vec<[u8; 20]> = got.iter().map(|id| id.distance(&target)).collect();
            let mut sorted = dists.clone();
            sorted.sort();
            assert_eq!(dists, sorted);
            // The live closest nodes are found.
            let live_closest: Vec<NodeId> = {
                let mut all: Vec<NodeId> = (0..400)
                    .filter(|i| !dead.contains(i))
                    .map(|i| net.ids[i])
                    .collect();
                all.sort_by_key(|id| id.distance(&target));
                all.truncate(8);
                all
            };
            // Replies are capped at 8 nodes and include dead ones, so one or
            // two of the true closest may never be mentioned by anyone. What
            // matters: the very closest nodes (which store the peers) are
            // found every time, and most of the rest.
            let overlap = got.iter().filter(|id| live_closest.contains(id)).count();
            assert!(live_closest[..3].contains(&got[0]), "trial {trial}");
            assert!(
                overlap >= 5,
                "trial {trial}: only {overlap}/8 of the true closest"
            );
            total_overlap += overlap;
        }
        assert!(
            total_overlap >= 65,
            "average overlap {}/8",
            total_overlap as f64 / 10.0
        );
    }

    #[test]
    fn alpha_limits_parallel_queries() {
        let mut l = Lookup::new(
            NodeId::random(),
            NodeId::random(),
            8,
            Duration::from_secs(1),
        );
        for i in 0..20 {
            l.add(Some(NodeId::random()), addr(i));
        }
        let now = Instant::now();
        assert_eq!(l.next(now).len(), ALPHA);
        assert!(l.next(now).is_empty(), "all slots busy");
        // After the soft timeout, slow queries stop blocking.
        let later = now + Duration::from_secs(2);
        assert_eq!(l.next(later).len(), ALPHA);
        assert_eq!(l.in_flight(), ALPHA * 2);
    }

    #[test]
    fn ignores_self_duplicates_and_empty_lookups_finish() {
        let own = NodeId::random();
        let mut l = Lookup::new(NodeId::random(), own, 8, Duration::from_secs(1));
        let now = Instant::now();
        assert!(l.is_done(now), "nothing to ask");
        l.add(Some(own), addr(1));
        l.add(Some(NodeId::random()), addr(2));
        l.add(Some(NodeId::random()), addr(2));
        assert_eq!(l.next(now), vec![addr(2)]);
        l.on_fail(addr(2));
        assert!(l.is_done(now));
        assert!(l.closest_answered().is_empty());
    }

    #[test]
    fn bootstrap_routers_without_ids() {
        let target = NodeId::random();
        let mut l = Lookup::new(target, NodeId::random(), 8, Duration::from_secs(1));
        l.add(None, addr(100));
        let now = Instant::now();
        assert_eq!(l.next(now), vec![addr(100)]);
        let router_id = NodeId::random();
        let nodes: Vec<NodeInfo> = (0..8)
            .map(|i| NodeInfo {
                id: NodeId::random(),
                addr: addr(i),
            })
            .collect();
        l.on_reply(addr(100), router_id, &nodes, None);
        assert_eq!(l.next(now).len(), ALPHA);
    }

    #[test]
    fn query_budget_is_enforced() {
        // An endless supply of fake "closer" nodes, none of which answer.
        let target = NodeId::random();
        let mut l = Lookup::new(target, NodeId::random(), 8, Duration::from_millis(1));
        l.add(Some(NodeId::random()), addr(0));
        let mut now = Instant::now();
        let mut n = 1u32;
        for _ in 0..10_000 {
            if l.is_done(now) {
                break;
            }
            for a in l.next(now) {
                // Each query "answers" with 8 brand-new nodes, then the
                // asked node counts as failed.
                let nodes: Vec<NodeInfo> = (0..8)
                    .map(|_| {
                        n += 1;
                        NodeInfo {
                            id: NodeId::random(),
                            addr: addr(n),
                        }
                    })
                    .collect();
                l.on_reply(a, NodeId::random(), &nodes, None);
            }
            now += Duration::from_millis(5);
        }
        assert!(l.is_done(now));
        assert!(l.queries() <= MAX_QUERIES);
    }
}
