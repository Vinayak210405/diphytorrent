//! Deciding which blocks to request from which peer.
//!
//! Rules:
//! - **Finish what's started:** blocks of partly-downloaded pieces first, so
//!   pieces complete (and can be verified) quickly.
//! - **Rarest first:** new pieces are chosen by lowest availability among
//!   the peers we know, with a random tie-break so clients don't all pick the
//!   same piece.
//! - **No duplicates** outside endgame: a block is requested from one peer.
//! - **Endgame:** once every missing piece is already in progress, idle peers
//!   may request blocks that are outstanding elsewhere; whoever delivers
//!   first wins and the others get `cancel`.
//! - At most `max_partial` pieces are in progress at once, which bounds
//!   memory (each holds a piece-sized buffer).
//! - **Parole:** when a piece built from several peers fails its hash check,
//!   we can't tell who sent the bad block. Those peers go on parole: each
//!   one then downloads only whole pieces on its own, so the next failure
//!   points at exactly one peer, and innocent peers keep working.

use diphy_peer::{BLOCK_SIZE, Bitfield};
use std::collections::{HashMap, HashSet};

pub type PeerKey = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockReq {
    pub index: u32,
    pub begin: u32,
    pub length: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BlockState {
    Free,
    Requested(Vec<PeerKey>),
    Received,
}

struct Partial {
    /// Set for pieces reserved for one peer on parole.
    owner: Option<PeerKey>,
    blocks: Vec<BlockState>,
    data: Vec<u8>,
    received: usize,
    contributors: HashSet<PeerKey>,
}

/// A piece whose blocks have all arrived and now needs its SHA-1 checked.
#[derive(Debug)]
pub struct CompletedPiece {
    pub index: u32,
    pub data: Vec<u8>,
    pub contributors: Vec<PeerKey>,
}

#[derive(Debug, Default)]
pub struct BlockOutcome {
    /// Other peers that also had this block requested (endgame): cancel them.
    pub cancel: Vec<PeerKey>,
    pub completed: Option<CompletedPiece>,
    /// False if we didn't ask this peer for this block (or already had it).
    pub accepted: bool,
}

pub struct Picker {
    num_pieces: u32,
    piece_length: u64,
    total_length: u64,
    have: Bitfield,
    verifying: HashSet<u32>,
    availability: Vec<u32>,
    partial: HashMap<u32, Partial>,
    max_partial: usize,
    rng: u64,
    parole: HashSet<PeerKey>,
}

impl Picker {
    pub fn new(
        num_pieces: u32,
        piece_length: u64,
        total_length: u64,
        have: Bitfield,
        max_partial: usize,
    ) -> Self {
        let mut seed = [0u8; 8];
        let _ = getrandom::fill(&mut seed);
        Picker {
            num_pieces,
            piece_length,
            total_length,
            have,
            verifying: HashSet::new(),
            availability: vec![0; num_pieces as usize],
            partial: HashMap::new(),
            max_partial: max_partial.max(1),
            rng: u64::from_le_bytes(seed) | 1,
            parole: HashSet::new(),
        }
    }

    fn rand(&mut self) -> u64 {
        // xorshift64: plenty for tie-breaking.
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng
    }

    pub fn piece_size(&self, index: u32) -> u32 {
        let start = index as u64 * self.piece_length;
        (self.total_length - start).min(self.piece_length) as u32
    }

    fn block_count(&self, index: u32) -> usize {
        self.piece_size(index).div_ceil(BLOCK_SIZE) as usize
    }

    fn block_req(&self, index: u32, block: usize) -> BlockReq {
        let begin = block as u32 * BLOCK_SIZE;
        BlockReq {
            index,
            begin,
            length: BLOCK_SIZE.min(self.piece_size(index) - begin),
        }
    }

    pub fn have(&self) -> &Bitfield {
        &self.have
    }

    pub fn have_count(&self) -> u32 {
        self.have.count()
    }

    pub fn is_complete(&self) -> bool {
        self.have.count() == self.num_pieces
    }

    pub fn bytes_have(&self) -> u64 {
        (0..self.num_pieces)
            .filter(|&i| self.have.has(i))
            .map(|i| self.piece_size(i) as u64)
            .sum()
    }

    pub fn in_progress(&self) -> usize {
        self.partial.len()
    }

    fn missing(&self) -> usize {
        (self.num_pieces - self.have.count()) as usize
    }

    /// Every missing piece is already being downloaded or verified.
    pub fn in_endgame(&self) -> bool {
        let missing = self.missing();
        missing > 0 && self.partial.len() + self.verifying.len() >= missing
    }

    fn needed(&self, i: u32) -> bool {
        !self.have.has(i) && !self.verifying.contains(&i)
    }

    // ---- availability -------------------------------------------------------

    pub fn peer_has_piece(&mut self, index: u32) {
        if let Some(a) = self.availability.get_mut(index as usize) {
            *a += 1;
        }
    }

    pub fn peer_gone(&mut self, peer_has: &Bitfield) {
        for i in 0..self.num_pieces {
            if peer_has.has(i) {
                let a = &mut self.availability[i as usize];
                *a = a.saturating_sub(1);
            }
        }
    }

    pub fn availability(&self, index: u32) -> u32 {
        self.availability[index as usize]
    }

    /// Does the peer have anything we still need?
    pub fn interesting(&self, peer_has: &Bitfield) -> bool {
        (0..self.num_pieces).any(|i| peer_has.has(i) && self.needed(i))
    }

    pub fn interesting_piece(&self, index: u32) -> bool {
        index < self.num_pieces && self.needed(index)
    }

    // ---- requests -----------------------------------------------------------

    /// Up to `max` blocks for `peer` to request next.
    pub fn next_requests(
        &mut self,
        peer: PeerKey,
        peer_has: &Bitfield,
        max: usize,
    ) -> Vec<BlockReq> {
        let mut out = Vec::new();
        if max == 0 {
            return out;
        }

        let on_parole = self.parole.contains(&peer);
        // A peer on parole only works on pieces reserved for it; everyone
        // else stays away from reserved pieces.
        let usable = |p: &Partial| match p.owner {
            Some(o) => o == peer,
            None => !on_parole,
        };

        // 1. Free blocks of pieces already in progress.
        let mut started: Vec<u32> = self
            .partial
            .iter()
            .filter(|(i, p)| peer_has.has(**i) && usable(p))
            .map(|(i, _)| *i)
            .collect();
        started.sort_unstable(); // deterministic order
        for i in started {
            self.take_free(i, peer, max, &mut out);
            if out.len() >= max {
                return out;
            }
        }

        // 2. New pieces, rarest first.
        while out.len() < max && self.partial.len() < self.max_partial {
            let Some(i) = self.pick_new(peer_has) else {
                break;
            };
            let blocks = self.block_count(i);
            self.partial.insert(
                i,
                Partial {
                    owner: on_parole.then_some(peer),
                    blocks: vec![BlockState::Free; blocks],
                    data: vec![0; self.piece_size(i) as usize],
                    received: 0,
                    contributors: HashSet::new(),
                },
            );
            self.take_free(i, peer, max, &mut out);
        }

        // 2b. A peer on parole may restart an idle, unreserved piece (no
        //     requests in flight) as its own, so pieces can't get stuck when
        //     every connected peer is on parole. The old data is discarded.
        if out.is_empty() && on_parole && self.partial.len() <= self.max_partial {
            let mut idle: Vec<u32> = self
                .partial
                .iter()
                .filter(|(i, p)| {
                    peer_has.has(**i)
                        && p.owner.is_none()
                        && !p
                            .blocks
                            .iter()
                            .any(|b| matches!(b, BlockState::Requested(_)))
                })
                .map(|(i, _)| *i)
                .collect();
            idle.sort_unstable();
            if let Some(&i) = idle.first() {
                let p = self.partial.get_mut(&i).expect("exists");
                p.owner = Some(peer);
                p.blocks.iter_mut().for_each(|b| *b = BlockState::Free);
                p.received = 0;
                p.contributors.clear();
                self.take_free(i, peer, max, &mut out);
                return out;
            }
        }

        // 3. Endgame: duplicate requests for blocks outstanding elsewhere.
        //    Never for, or by, peers on parole.
        if out.is_empty() && !on_parole && self.in_endgame() {
            let mut started: Vec<u32> = self
                .partial
                .iter()
                .filter(|(i, p)| peer_has.has(**i) && p.owner.is_none())
                .map(|(i, _)| *i)
                .collect();
            started.sort_unstable();
            for i in started {
                let reqs: Vec<usize> = self.partial[&i]
                    .blocks
                    .iter()
                    .enumerate()
                    .filter(|(_, b)| matches!(b, BlockState::Requested(by) if !by.contains(&peer)))
                    .map(|(n, _)| n)
                    .collect();
                for n in reqs {
                    if out.len() >= max {
                        return out;
                    }
                    if let BlockState::Requested(by) =
                        &mut self.partial.get_mut(&i).expect("exists").blocks[n]
                    {
                        by.push(peer);
                    }
                    out.push(self.block_req(i, n));
                }
            }
        }
        out
    }

    fn take_free(&mut self, i: u32, peer: PeerKey, max: usize, out: &mut Vec<BlockReq>) {
        let free: Vec<usize> = self.partial[&i]
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, b)| **b == BlockState::Free)
            .map(|(n, _)| n)
            .take(max - out.len())
            .collect();
        for n in free {
            self.partial.get_mut(&i).expect("exists").blocks[n] = BlockState::Requested(vec![peer]);
            out.push(self.block_req(i, n));
        }
    }

    fn pick_new(&mut self, peer_has: &Bitfield) -> Option<u32> {
        let n = self.num_pieces;
        if n == 0 {
            return None;
        }
        let start = (self.rand() % n as u64) as u32;
        let mut best: Option<(u32, u32)> = None; // (availability, index)
        for k in 0..n {
            let i = (start + k) % n;
            if !peer_has.has(i) || !self.needed(i) || self.partial.contains_key(&i) {
                continue;
            }
            let a = self.availability[i as usize];
            if best.is_none_or(|(ba, _)| a < ba) {
                best = Some((a, i));
                if a <= 1 {
                    break; // can't get rarer than "only this peer"
                }
            }
        }
        best.map(|(_, i)| i)
    }

    /// Store a received block.
    pub fn on_block(&mut self, peer: PeerKey, index: u32, begin: u32, data: &[u8]) -> BlockOutcome {
        let mut outcome = BlockOutcome::default();
        if begin % BLOCK_SIZE != 0 {
            return outcome;
        }
        let n = (begin / BLOCK_SIZE) as usize;
        let expected = match self.partial.get(&index) {
            Some(p) if n < p.blocks.len() => self.block_req(index, n).length as usize,
            _ => return outcome,
        };
        if data.len() != expected {
            return outcome;
        }
        let p = self.partial.get_mut(&index).expect("checked");
        let by = match &p.blocks[n] {
            BlockState::Requested(by) if by.contains(&peer) => by.clone(),
            _ => return outcome,
        };
        let start = begin as usize;
        p.data[start..start + data.len()].copy_from_slice(data);
        p.blocks[n] = BlockState::Received;
        p.received += 1;
        p.contributors.insert(peer);
        outcome.accepted = true;
        outcome.cancel = by.into_iter().filter(|&k| k != peer).collect();

        if p.received == p.blocks.len() {
            let p = self.partial.remove(&index).expect("exists");
            self.verifying.insert(index);
            let mut contributors: Vec<PeerKey> = p.contributors.into_iter().collect();
            contributors.sort_unstable();
            outcome.completed = Some(CompletedPiece {
                index,
                data: p.data,
                contributors,
            });
        }
        outcome
    }

    /// The SHA-1 check finished. A failed piece is simply needed again.
    pub fn piece_checked(&mut self, index: u32, ok: bool) {
        self.verifying.remove(&index);
        if ok {
            self.have.set(index);
        }
    }

    /// A peer was caught sending bad data: throw away every piece it
    /// contributed blocks to, so its data can't end up in a later piece.
    pub fn discard_contributions(&mut self, peer: PeerKey) {
        self.partial.retain(|_, p| !p.contributors.contains(&peer));
    }

    /// Put these peers on parole (see module docs).
    pub fn set_parole(&mut self, peers: &[PeerKey]) {
        self.parole.extend(peers.iter().copied());
    }

    pub fn on_parole(&self, peer: PeerKey) -> bool {
        self.parole.contains(&peer)
    }

    /// The peer's session ended: forget its requests, and drop pieces that
    /// were reserved for it (their data can't be trusted to anyone else).
    pub fn peer_disconnected(&mut self, peer: PeerKey) {
        self.parole.remove(&peer);
        self.partial.retain(|_, p| p.owner != Some(peer));
        self.release_peer(peer);
    }

    /// Forget `peer`'s outstanding requests (it choked us or disconnected).
    pub fn release_peer(&mut self, peer: PeerKey) {
        for p in self.partial.values_mut() {
            for b in &mut p.blocks {
                if let BlockState::Requested(by) = b {
                    by.retain(|&k| k != peer);
                    if by.is_empty() {
                        *b = BlockState::Free;
                    }
                }
            }
        }
        self.drop_untouched();
    }

    /// Forget one request (it timed out).
    pub fn release_request(&mut self, peer: PeerKey, req: BlockReq) {
        if let Some(p) = self.partial.get_mut(&req.index) {
            let n = (req.begin / BLOCK_SIZE) as usize;
            if let Some(BlockState::Requested(by)) = p.blocks.get_mut(n) {
                by.retain(|&k| k != peer);
                if by.is_empty() {
                    p.blocks[n] = BlockState::Free;
                }
            }
        }
        self.drop_untouched();
    }

    /// Pieces with nothing received and nothing requested are dropped, so a
    /// rarer piece can be chosen next time instead.
    fn drop_untouched(&mut self) {
        self.partial
            .retain(|_, p| p.received > 0 || p.blocks.iter().any(|b| *b != BlockState::Free));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PL: u64 = 2 * BLOCK_SIZE as u64; // 2 blocks per piece

    fn full(n: u32) -> Bitfield {
        Bitfield::full(n)
    }

    fn only(n: u32, pieces: &[u32]) -> Bitfield {
        let mut b = Bitfield::empty(n);
        for &p in pieces {
            b.set(p);
        }
        b
    }

    fn picker(n: u32) -> Picker {
        Picker::new(n, PL, n as u64 * PL - 100, Bitfield::empty(n), 16)
    }

    fn block(r: &BlockReq) -> Vec<u8> {
        vec![r.index as u8; r.length as usize]
    }

    #[test]
    fn rarest_first() {
        let mut p = picker(4);
        // Availability: piece 0 x3, 1 x2, 2 x1, 3 x3.
        for (i, a) in [(0, 3), (1, 2), (2, 1), (3, 3)] {
            for _ in 0..a {
                p.peer_has_piece(i);
            }
        }
        let r = p.next_requests(1, &full(4), 2);
        assert_eq!(r.iter().map(|r| r.index).collect::<Vec<_>>(), vec![2, 2]);
        let r = p.next_requests(1, &full(4), 2);
        assert_eq!(r[0].index, 1);
    }

    #[test]
    fn last_piece_and_last_block_lengths() {
        let mut p = picker(3); // total = 3*32768 - 100
        let r = p.next_requests(1, &only(3, &[2]), 10);
        assert_eq!(r.len(), 2);
        assert_eq!(
            r[0],
            BlockReq {
                index: 2,
                begin: 0,
                length: BLOCK_SIZE
            }
        );
        assert_eq!(
            r[1],
            BlockReq {
                index: 2,
                begin: BLOCK_SIZE,
                length: BLOCK_SIZE - 100
            }
        );
    }

    #[test]
    fn no_duplicate_requests_outside_endgame() {
        let mut p = picker(10);
        let mut seen = HashSet::new();
        for peer in 1..=4 {
            for r in p.next_requests(peer, &full(10), 4) {
                assert!(seen.insert(r), "duplicate {r:?}");
            }
        }
        assert!(!p.in_endgame());
    }

    #[test]
    fn finishes_started_pieces_first() {
        let mut p = picker(10);
        let a = p.next_requests(1, &full(10), 1); // starts a piece, takes block 0
        let b = p.next_requests(2, &full(10), 1); // must take block 1 of the same piece
        assert_eq!(a[0].index, b[0].index);
        assert_eq!(b[0].begin, BLOCK_SIZE);
    }

    #[test]
    fn complete_piece_then_verify() {
        let mut p = picker(2);
        let reqs = p.next_requests(7, &only(2, &[0]), 10);
        assert_eq!(reqs.len(), 2);
        let o1 = p.on_block(7, 0, reqs[0].begin, &block(&reqs[0]));
        assert!(o1.accepted && o1.completed.is_none());
        let o2 = p.on_block(7, 0, reqs[1].begin, &block(&reqs[1]));
        let done = o2.completed.unwrap();
        assert_eq!(done.index, 0);
        assert_eq!(done.data.len(), PL as usize);
        assert_eq!(done.contributors, vec![7]);
        assert!(!p.interesting(&only(2, &[0]))); // verifying: not needed
        p.piece_checked(0, true);
        assert!(p.have().has(0));
        assert_eq!(p.bytes_have(), PL);
    }

    #[test]
    fn failed_hash_makes_piece_needed_again() {
        let mut p = picker(1);
        let reqs = p.next_requests(1, &full(1), 10);
        for r in &reqs {
            p.on_block(1, r.index, r.begin, &block(r));
        }
        p.piece_checked(0, false);
        assert!(!p.have().has(0));
        assert_eq!(p.next_requests(2, &full(1), 10).len(), 2);
    }

    #[test]
    fn rejects_unrequested_wrong_size_and_duplicate_blocks() {
        let mut p = picker(2);
        let r = p.next_requests(1, &only(2, &[0]), 1)[0];
        assert!(!p.on_block(2, r.index, r.begin, &block(&r)).accepted); // other peer
        assert!(!p.on_block(1, r.index, r.begin, &[0; 10]).accepted); // wrong size
        assert!(!p.on_block(1, r.index, r.begin + 1, &block(&r)).accepted); // misaligned
        assert!(!p.on_block(1, 1, 0, &block(&r)).accepted); // piece not started
        assert!(p.on_block(1, r.index, r.begin, &block(&r)).accepted);
        assert!(!p.on_block(1, r.index, r.begin, &block(&r)).accepted); // duplicate
    }

    #[test]
    fn choke_releases_requests() {
        let mut p = picker(1);
        let r1 = p.next_requests(1, &full(1), 10);
        assert_eq!(r1.len(), 2);
        p.release_peer(1);
        // Peer 2 can now take the same blocks as normal (not endgame) requests.
        let r2 = p.next_requests(2, &full(1), 10);
        assert_eq!(r1, r2);
        // Peer 1's late block is no longer accepted.
        assert!(!p.on_block(1, 0, 0, &block(&r1[0])).accepted);
        assert!(p.on_block(2, 0, 0, &block(&r2[0])).accepted);
    }

    #[test]
    fn endgame_duplicates_and_cancels() {
        let mut p = picker(1);
        let r1 = p.next_requests(1, &full(1), 10);
        assert!(p.in_endgame());
        let r2 = p.next_requests(2, &full(1), 10);
        assert_eq!(r1, r2, "endgame: same blocks from a second peer");
        assert!(
            p.next_requests(2, &full(1), 10).is_empty(),
            "no triple-requesting by the same peer"
        );
        let o = p.on_block(2, 0, 0, &block(&r2[0]));
        assert_eq!(o.cancel, vec![1]);
        // Peer 1's copy arriving late is ignored.
        assert!(!p.on_block(1, 0, 0, &block(&r1[0])).accepted);
    }

    #[test]
    fn caps_pieces_in_progress() {
        let mut p = Picker::new(100, PL, 100 * PL, Bitfield::empty(100), 3);
        for peer in 1..10 {
            p.next_requests(peer, &full(100), 2);
        }
        assert!(p.in_progress() <= 3);
    }

    #[test]
    fn availability_tracking_and_interest() {
        let mut p = picker(3);
        let peer = only(3, &[1, 2]);
        for i in [1, 2] {
            p.peer_has_piece(i);
        }
        assert_eq!(p.availability(1), 1);
        assert!(p.interesting(&peer));
        assert!(!p.interesting(&only(3, &[])));
        p.peer_gone(&peer);
        assert_eq!(p.availability(1), 0);
        assert_eq!(p.availability(0), 0);
    }

    #[test]
    fn parole_isolates_peers() {
        let mut p = picker(6);
        p.set_parole(&[1]);
        // Peer 2 (not on parole) starts a piece; peer 1 must not join it.
        let r2 = p.next_requests(2, &full(6), 1);
        let r1 = p.next_requests(1, &full(6), 4);
        assert!(r1.iter().all(|r| r.index != r2[0].index));
        // Peer 1's piece is reserved: peer 2 never gets its free blocks.
        let mine: HashSet<u32> = r1.iter().map(|r| r.index).collect();
        let r2b = p.next_requests(2, &full(6), 20);
        assert!(r2b.iter().all(|r| !mine.contains(&r.index)), "{r2b:?}");
        // The reserved piece is completed by peer 1 alone.
        let first = r1[0].index;
        for r in r1.iter().filter(|r| r.index == first) {
            let o = p.on_block(1, r.index, r.begin, &block(r));
            if let Some(done) = o.completed {
                assert_eq!(done.contributors, vec![1]);
            }
        }
    }

    #[test]
    fn parole_peer_leaving_frees_its_pieces() {
        let mut p = picker(1);
        p.set_parole(&[1]);
        let r1 = p.next_requests(1, &full(1), 1);
        assert_eq!(r1.len(), 1);
        p.on_block(1, 0, 0, &block(&r1[0]));
        assert!(p.next_requests(2, &full(1), 10).is_empty());
        p.peer_disconnected(1);
        // The half-done reserved piece was dropped; peer 2 starts it afresh.
        assert_eq!(p.next_requests(2, &full(1), 10).len(), 2);
        assert!(!p.on_parole(1));
    }

    #[test]
    fn banned_peers_blocks_are_discarded() {
        let mut p = picker(2);
        let r = p.next_requests(9, &full(2), 1); // bad peer: 1 block of a piece
        assert!(
            p.on_block(9, r[0].index, r[0].begin, &block(&r[0]))
                .accepted
        );
        p.discard_contributions(9);
        p.peer_disconnected(9);
        // The piece restarts from scratch: both blocks requested again.
        let again = p.next_requests(1, &only(2, &[r[0].index]), 10);
        assert_eq!(again.len(), 2);
    }

    #[test]
    fn parole_peer_restarts_stuck_piece() {
        // A half-done unreserved piece whose helper left; the only peer is
        // on parole. It must be able to restart the piece instead of hanging.
        let mut p = picker(1);
        let r = p.next_requests(5, &full(1), 1);
        p.on_block(5, 0, 0, &block(&r[0]));
        p.peer_disconnected(5);
        p.set_parole(&[1]);
        let got = p.next_requests(1, &full(1), 10);
        assert_eq!(got.len(), 2, "parole peer should restart the whole piece");
        for g in &got {
            let o = p.on_block(1, g.index, g.begin, &block(g));
            if let Some(done) = o.completed {
                assert_eq!(done.contributors, vec![1]);
            }
        }
    }

    #[test]
    fn existing_pieces_are_never_requested() {
        let mut have = Bitfield::empty(4);
        have.set(0);
        have.set(2);
        let mut p = Picker::new(4, PL, 4 * PL, have, 16);
        let reqs = p.next_requests(1, &full(4), 100);
        assert!(reqs.iter().all(|r| r.index == 1 || r.index == 3));
        assert_eq!(reqs.len(), 4);
    }
}
