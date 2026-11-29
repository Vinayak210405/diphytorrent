//! `diphy peers`: announce to the torrent's trackers and print the peers.

use anyhow::{Result, bail};
use diphy_core::{Metainfo, PeerId};
use diphy_tracker::{
    AnnounceRequest, DEFAULT_RETRY_DELAYS, Event, HttpTracker, HttpTrackerConfig, TrackerKind,
    build_announce_url, tracker_kind,
};
use std::time::{Duration, Instant};

pub struct Options {
    pub all: bool,
    pub port: u16,
    pub numwant: u32,
    pub limit: usize,
    pub timeout_secs: u64,
    pub verbose: bool,
}

pub async fn run(m: &Metainfo, opts: &Options) -> Result<()> {
    let trackers = m.trackers();
    if trackers.is_empty() {
        bail!("this torrent lists no trackers (it relies on DHT, which isn't built yet)");
    }

    let peer_id = PeerId::generate();
    let key = u32::from_be_bytes(peer_id.0[16..20].try_into().expect("4 bytes"));
    let timeout = Duration::from_secs(opts.timeout_secs.max(1));
    let client = HttpTracker::new(HttpTrackerConfig {
        connect_timeout: timeout.min(Duration::from_secs(10)),
        request_timeout: timeout,
        ..HttpTrackerConfig::default()
    })?;

    let started = AnnounceRequest {
        info_hash: m.info_hash,
        peer_id,
        port: opts.port,
        uploaded: 0,
        downloaded: 0,
        left: m.info.total_length(),
        event: Some(Event::Started),
        numwant: Some(opts.numwant),
        key: Some(key),
        tracker_id: None,
    };

    println!("Torrent:   {}", m.info.name);
    println!("Info hash: {}", m.info_hash);
    println!("Peer ID:   {}", String::from_utf8_lossy(peer_id.as_bytes()));
    println!();

    let total = trackers.len();
    let mut successes = 0usize;
    let mut failures: Vec<String> = Vec::new();

    for (i, url) in trackers.iter().enumerate() {
        println!("[{}/{total}] {url}", i + 1);
        match tracker_kind(url) {
            TrackerKind::Udp => {
                println!("  skipped: UDP trackers (BEP 15) come in a later PR\n");
                failures.push(format!("{url}: UDP not supported yet"));
                continue;
            }
            TrackerKind::Unsupported => {
                println!("  skipped: unsupported tracker type\n");
                failures.push(format!("{url}: unsupported scheme"));
                continue;
            }
            TrackerKind::Http => {}
        }
        if opts.verbose {
            if let Ok(full) = build_announce_url(url, &started) {
                println!("  GET {full}");
            }
        }

        let t0 = Instant::now();
        let (result, tries) = client
            .announce_with_retry(url, &started, &DEFAULT_RETRY_DELAYS)
            .await;
        let retried = if tries > 1 {
            format!(" (after {tries} attempts)")
        } else {
            String::new()
        };
        match result {
            Ok(resp) => {
                successes += 1;
                let secs = t0.elapsed().as_secs_f64();
                let n = |v: Option<u64>| v.map_or("?".to_string(), |x| x.to_string());
                println!(
                    "  OK in {secs:.1}s{retried}: {} seeders, {} leechers, {} peers returned, re-announce every {}",
                    n(resp.complete),
                    n(resp.incomplete),
                    resp.peers.len(),
                    fmt_duration(resp.interval)
                );
                if let Some(w) = &resp.warning {
                    println!("  tracker warning: {w}");
                }
                if opts.verbose && resp.skipped_peers > 0 {
                    println!("  ({} invalid peer entries ignored)", resp.skipped_peers);
                }
                let shown = if opts.limit == 0 {
                    resp.peers.len()
                } else {
                    opts.limit.min(resp.peers.len())
                };
                for p in &resp.peers[..shown] {
                    println!("    {p}");
                }
                if shown < resp.peers.len() {
                    println!(
                        "    ... and {} more (use --limit 0 to show all)",
                        resp.peers.len() - shown
                    );
                }

                // We aren't accepting connections yet, so tell the tracker
                // to drop us again instead of advertising a dead peer.
                let stopped = AnnounceRequest {
                    event: Some(Event::Stopped),
                    numwant: Some(0),
                    tracker_id: resp.tracker_id.clone(),
                    ..started.clone()
                };
                let bye =
                    tokio::time::timeout(Duration::from_secs(5), client.announce(url, &stopped))
                        .await;
                if opts.verbose {
                    match bye {
                        Ok(Ok(_)) => println!("  sent `stopped` announce"),
                        Ok(Err(e)) => println!("  `stopped` announce failed (harmless): {e}"),
                        Err(_) => println!("  `stopped` announce timed out (harmless)"),
                    }
                }
                println!();
                if !opts.all {
                    break;
                }
            }
            Err(e) => {
                println!("  FAILED{retried}: {e}\n");
                failures.push(format!("{url}: {e}"));
            }
        }
    }

    if successes == 0 {
        bail!(
            "no tracker answered:\n  {}\n\nCheck your internet connection, or try again with --verbose.",
            failures.join("\n  ")
        );
    }
    Ok(())
}

fn fmt_duration(d: Duration) -> String {
    let s = d.as_secs();
    if s >= 3600 && s % 3600 == 0 {
        format!("{}h", s / 3600)
    } else if s >= 60 && s % 60 == 0 {
        format!("{}m", s / 60)
    } else {
        format!("{s}s")
    }
}
