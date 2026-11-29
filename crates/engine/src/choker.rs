//! Who we upload to: BitTorrent's tit-for-tat choking.
//!
//! Every 10 s we unchoke the interested peers that are best for us: while
//! downloading, the ones sending us data fastest (they reciprocate); while
//! seeding, the ones we upload to fastest (they spread the data quickest).
//! One extra "optimistic" slot rotates every 30 s to a random interested
//! peer, so newcomers with nothing to offer yet get a start, and we keep
//! discovering better partners.

use crate::picker::PeerKey;
use std::collections::HashSet;

#[derive(Debug, Clone, Copy, Default)]
pub struct PeerRates {
    pub key: PeerKey,
    pub interested: bool,
    /// Bytes/s they send us.
    pub download_rate: f64,
    /// Bytes/s we send them.
    pub upload_rate: f64,
}

/// Peers to keep unchoked: the best `regular_slots` interested peers, plus
/// `optimistic` if it's still connected and interested.
pub fn choose_unchoked(
    peers: &[PeerRates],
    seeding: bool,
    regular_slots: usize,
    optimistic: Option<PeerKey>,
) -> HashSet<PeerKey> {
    let mut interested: Vec<&PeerRates> = peers.iter().filter(|p| p.interested).collect();
    interested.sort_by(|a, b| {
        let (ra, rb) = if seeding {
            (a.upload_rate, b.upload_rate)
        } else {
            (a.download_rate, b.download_rate)
        };
        rb.partial_cmp(&ra)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.key.cmp(&b.key))
    });
    let mut out: HashSet<PeerKey> = interested
        .iter()
        .take(regular_slots)
        .map(|p| p.key)
        .collect();
    if let Some(o) = optimistic {
        if interested.iter().any(|p| p.key == o) {
            out.insert(o);
        }
    }
    out
}

/// Pick a new optimistic peer: an interested peer not already unchoked.
pub fn pick_optimistic(
    peers: &[PeerRates],
    regular: &HashSet<PeerKey>,
    random: u64,
) -> Option<PeerKey> {
    let pool: Vec<PeerKey> = peers
        .iter()
        .filter(|p| p.interested && !regular.contains(&p.key))
        .map(|p| p.key)
        .collect();
    if pool.is_empty() {
        None
    } else {
        Some(pool[(random % pool.len() as u64) as usize])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(key: PeerKey, interested: bool, down: f64, up: f64) -> PeerRates {
        PeerRates {
            key,
            interested,
            download_rate: down,
            upload_rate: up,
        }
    }

    #[test]
    fn leeching_rewards_fastest_uploaders_to_us() {
        let peers = [
            p(1, true, 10.0, 0.0),
            p(2, true, 50.0, 0.0),
            p(3, true, 30.0, 0.0),
            p(4, false, 99.0, 0.0),
        ];
        let u = choose_unchoked(&peers, false, 2, None);
        assert_eq!(u, HashSet::from([2, 3]));
    }

    #[test]
    fn seeding_prefers_fastest_downloaders_from_us() {
        let peers = [
            p(1, true, 0.0, 5.0),
            p(2, true, 0.0, 1.0),
            p(3, true, 0.0, 9.0),
        ];
        assert_eq!(
            choose_unchoked(&peers, true, 2, None),
            HashSet::from([1, 3])
        );
    }

    #[test]
    fn optimistic_slot_added_only_if_interested() {
        let peers = [
            p(1, true, 9.0, 0.0),
            p(2, true, 0.0, 0.0),
            p(3, false, 0.0, 0.0),
        ];
        assert_eq!(
            choose_unchoked(&peers, false, 1, Some(2)),
            HashSet::from([1, 2])
        );
        assert_eq!(
            choose_unchoked(&peers, false, 1, Some(3)),
            HashSet::from([1])
        );
        let regular = HashSet::from([1]);
        assert_eq!(pick_optimistic(&peers, &regular, 12345), Some(2));
        assert_eq!(pick_optimistic(&peers[..1], &regular, 7), None);
    }
}
