//! Announcing to a torrent's trackers (HTTP, HTTPS, UDP): over the default
//! route and forced over IPv4, re-announcing on each tracker's interval or
//! sooner when peers run low, `completed` when the download finishes during
//! this run, `stopped` when we leave.

use diphy_core::{InfoHash, PeerId};
use diphy_engine::{Phase, Progress};
use diphy_tracker::{
    AnnounceRequest, AnyTracker, DEFAULT_RETRY_DELAYS, Event as TrackerEvent, TrackerKind,
    tracker_kind,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::events::{Event, Events, Route};

/// One (tracker URL, route) pair we announce to.
struct TrackerSlot {
    url: String,
    force_v4: bool,
    client: Option<Arc<AnyTracker>>,
    next: Instant,
    min_interval: Duration,
    last: Option<Instant>,
    tracker_id: Option<Vec<u8>>,
    started_ok: bool,
}

/// `left` to report while we don't know the size yet (magnet link still
/// fetching metadata): anything non-zero says "leecher".
const LEFT_UNKNOWN: u64 = 16 * 1024;

fn announce_request(
    info_hash: InfoHash,
    peer_id: PeerId,
    port: u16,
    numwant: u32,
    p: &Progress,
    event: Option<TrackerEvent>,
) -> AnnounceRequest {
    AnnounceRequest {
        info_hash,
        peer_id,
        port,
        uploaded: p.uploaded,
        downloaded: p.downloaded,
        left: if p.total_bytes > 0 {
            p.total_bytes - p.bytes_have
        } else {
            LEFT_UNKNOWN
        },
        event,
        numwant: Some(numwant),
        key: Some(u32::from_be_bytes(
            peer_id.0[16..20].try_into().expect("4 bytes"),
        )),
        tracker_id: None,
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn tracker_loop(
    info_hash: InfoHash,
    trackers: Vec<String>,
    peer_id: PeerId,
    port: u16,
    numwant: u32,
    peer_tx: mpsc::Sender<SocketAddr>,
    prog_rx: watch::Receiver<Progress>,
    mut stop_rx: watch::Receiver<bool>,
    events: Events,
) {
    let mut slots: Vec<TrackerSlot> = trackers
        .into_iter()
        .filter(|u| tracker_kind(u) != TrackerKind::Unsupported)
        .flat_map(|url| {
            [false, true].map(|force_v4| TrackerSlot {
                url: url.clone(),
                force_v4,
                client: AnyTracker::new(force_v4).ok().map(Arc::new),
                next: Instant::now(),
                min_interval: Duration::from_secs(60),
                last: None,
                tracker_id: None,
                started_ok: false,
            })
        })
        .collect();
    if slots.is_empty() {
        events.emit(Event::NoTrackers);
    }
    // Wait until existing data has been checked: until then we don't know
    // how much is `left`, and a seed must not announce itself as a leecher.
    let mut wait_rx = prog_rx.clone();
    loop {
        if *stop_rx.borrow() {
            return;
        }
        if !matches!(
            wait_rx.borrow().phase,
            Phase::Starting | Phase::Checking { .. }
        ) {
            break;
        }
        tokio::select! {
            r = wait_rx.changed() => if r.is_err() { return },
            _ = stop_rx.changed() => {}
        }
    }
    // `completed` is only for a download that finished during this run; a
    // seed that started complete never sends it (trackers count it as a
    // finished download). The engine reports which it is once it has
    // checked the data (for a magnet link, after the metadata arrived).
    let mut completed_sent = false;

    loop {
        let p = prog_rx.borrow().clone();
        completed_sent |= p.started_complete;
        let now = Instant::now();
        let low_on_peers = p.peers_v4 + p.peers_v6 < 10;
        let finished = matches!(p.phase, Phase::Complete | Phase::Seeding);
        let just_completed = finished && !completed_sent;

        // Announce to every due tracker at the same time, so one slow or
        // dead tracker can't delay the others.
        let mut calls = tokio::task::JoinSet::new();
        for (idx, slot) in slots.iter().enumerate() {
            let Some(client) = slot.client.clone() else {
                continue;
            };
            let since_last = slot.last.map(|t| now.duration_since(t));
            let early_ok =
                since_last.is_none_or(|d| d >= slot.min_interval.max(Duration::from_secs(120)));
            let due = now >= slot.next || (low_on_peers && early_ok);
            if !(due || (just_completed && slot.started_ok)) {
                continue;
            }
            let event = if !slot.started_ok {
                Some(TrackerEvent::Started)
            } else if just_completed {
                Some(TrackerEvent::Completed)
            } else {
                None
            };
            let mut req = announce_request(info_hash, peer_id, port, numwant, &p, event);
            req.tracker_id = slot.tracker_id.clone();
            let url = slot.url.clone();
            calls.spawn(async move {
                let (res, _) = client
                    .announce_with_retry(&url, &req, &DEFAULT_RETRY_DELAYS)
                    .await;
                (idx, res)
            });
        }
        while let Some(joined) = calls.join_next().await {
            let Ok((idx, res)) = joined else { continue };
            let slot = &mut slots[idx];
            slot.last = Some(Instant::now());
            let route = if slot.force_v4 {
                Route::Ipv4
            } else {
                Route::Default
            };
            match res {
                Ok(r) => {
                    slot.started_ok = true;
                    slot.next = Instant::now() + r.interval.max(Duration::from_secs(60));
                    slot.min_interval = r.min_interval.unwrap_or(Duration::from_secs(60));
                    if r.tracker_id.is_some() {
                        slot.tracker_id = r.tracker_id.clone();
                    }
                    events.emit(Event::TrackerOk {
                        url: slot.url.clone(),
                        route,
                        peers: r.peers.len(),
                        seeders: r.complete,
                        leechers: r.incomplete,
                    });
                    for addr in r.peers {
                        if peer_tx.send(addr).await.is_err() {
                            break;
                        }
                    }
                }
                Err(e) => {
                    // Try again in a few minutes; the other trackers carry on.
                    slot.next = Instant::now() + Duration::from_secs(300);
                    events.emit(Event::TrackerError {
                        url: slot.url.clone(),
                        route,
                        error: e.to_string(),
                    });
                }
            }
        }
        if just_completed {
            completed_sent = true;
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(15)) => {}
            _ = stop_rx.changed() => {}
        }
        if *stop_rx.borrow() {
            break;
        }
    }

    // Leave the swarm. If we finished but haven't reported it yet (a fast
    // download can complete between two loop iterations), send `completed`
    // first, then `stopped`.
    let p = prog_rx.borrow().clone();
    let report_completed = matches!(p.phase, Phase::Complete | Phase::Seeding)
        && !completed_sent
        && !p.started_complete;
    let mut byes = tokio::task::JoinSet::new();
    for slot in slots.into_iter().filter(|s| s.started_ok) {
        let Some(client) = slot.client else { continue };
        let mut done_req = announce_request(
            info_hash,
            peer_id,
            port,
            0,
            &p,
            Some(TrackerEvent::Completed),
        );
        done_req.tracker_id = slot.tracker_id.clone();
        let mut stop_req =
            announce_request(info_hash, peer_id, port, 0, &p, Some(TrackerEvent::Stopped));
        stop_req.tracker_id = slot.tracker_id;
        byes.spawn(async move {
            let t = Duration::from_secs(5);
            if report_completed {
                let _ = tokio::time::timeout(t, client.announce(&slot.url, &done_req)).await;
            }
            let _ = tokio::time::timeout(t, client.announce(&slot.url, &stop_req)).await;
        });
    }
    while byes.join_next().await.is_some() {}
}
