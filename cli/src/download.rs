//! `diphy download`: download a whole torrent, with live progress.
//!
//! The engine gets peers through a channel; this module fills it from the
//! HTTP trackers (announcing over the default route and forced IPv4) and
//! re-announces on the tracker's interval, or sooner if peers run low.
//! Ctrl+C stops cleanly and saves resume data; run the same command again
//! to continue.

use anyhow::{Context, Result};
use diphy_core::{Metainfo, PeerId};
use diphy_engine::{EngineConfig, Phase, Progress, download, listen};
use diphy_tracker::{
    AnnounceRequest, DEFAULT_RETRY_DELAYS, Event, HttpTracker, HttpTrackerConfig, TrackerKind,
    tracker_kind,
};
use std::io::{IsTerminal, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::human_bytes;

pub struct Options {
    pub out_dir: PathBuf,
    /// Port to accept peer connections on (falls back to the next free one).
    pub port: u16,
    /// Keep uploading after the download completes, until Ctrl+C.
    pub seed: bool,
    /// Upload limit in KiB/s; 0 = unlimited.
    pub max_upload_kib: u64,
    pub max_peers: usize,
    pub numwant: u32,
    pub recheck: bool,
    pub verbose: bool,
}

/// One (tracker URL, route) pair we announce to.
struct TrackerSlot {
    url: String,
    force_v4: bool,
    client: Option<Arc<HttpTracker>>,
    next: Instant,
    min_interval: Duration,
    last: Option<Instant>,
    tracker_id: Option<Vec<u8>>,
    started_ok: bool,
}

pub async fn run(m: &Metainfo, opts: &Options) -> Result<()> {
    std::fs::create_dir_all(&opts.out_dir)
        .with_context(|| format!("creating {}", opts.out_dir.display()))?;
    let info = &m.info;
    let peer_id = PeerId::generate();

    println!("Torrent:   {}", info.name);
    println!("Info hash: {}", m.info_hash);
    println!(
        "Size:      {} in {} file(s), {} pieces of {}",
        human_bytes(info.total_length()),
        info.files.len(),
        info.num_pieces(),
        human_bytes(info.piece_length)
    );
    println!("Saving to: {}", opts.out_dir.display());

    // Listen for incoming peers (IPv4 + IPv6). Without this we can still
    // upload over connections we open ourselves.
    let (listeners, port) = match listen::bind(opts.port, 10) {
        Ok((l, p)) => {
            let fams = if l.len() > 1 { "IPv4 + IPv6" } else { "IPv4" };
            println!("Listening: port {p} ({fams})");
            if p != opts.port {
                println!("           (port {} was busy)", opts.port);
            }
            (l, p)
        }
        Err(e) => {
            eprintln!(
                "warning: can't listen for incoming peers ({e}); continuing with outgoing connections only"
            );
            (Vec::new(), opts.port)
        }
    };
    if opts.max_upload_kib > 0 {
        println!("Upload:    limited to {} KiB/s", opts.max_upload_kib);
    }
    if opts.seed {
        println!("Seeding:   will keep uploading after the download completes");
    }
    println!("Press Ctrl+C to stop; run the same command again to resume.\n");

    let (peer_tx, peer_rx) = mpsc::channel::<SocketAddr>(4096);
    let (stop_tx, stop_rx) = watch::channel(false);
    let (prog_tx, prog_rx) = watch::channel(Progress::default());

    // Ctrl+C: first press stops cleanly, second press exits immediately.
    {
        let stop_tx = stop_tx.clone();
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                eprintln!(
                    "\nStopping: saving progress (press Ctrl+C again to quit immediately)..."
                );
                let _ = stop_tx.send(true);
                if tokio::signal::ctrl_c().await.is_ok() {
                    std::process::exit(130);
                }
            }
        });
    }

    let printer = tokio::spawn(print_progress(prog_rx.clone(), opts.verbose));
    let trackers = tokio::spawn(tracker_loop(
        m.clone(),
        peer_id,
        port,
        opts.numwant,
        peer_tx,
        prog_rx.clone(),
        stop_rx.clone(),
        opts.verbose,
    ));

    let cfg = EngineConfig {
        max_peers: opts.max_peers.max(1),
        force_recheck: opts.recheck,
        seed: opts.seed,
        max_upload_rate: (opts.max_upload_kib > 0).then(|| opts.max_upload_kib * 1024),
        ..EngineConfig::default()
    };
    let result = download(
        m,
        &opts.out_dir,
        peer_id.0,
        cfg,
        peer_rx,
        stop_rx,
        prog_tx,
        listeners,
    )
    .await;

    // Stop the side tasks; the tracker loop says `stopped` to each tracker.
    let _ = stop_tx.send(true);
    let _ = trackers.await;
    printer.abort();
    let last = prog_rx.borrow().clone();
    eprintln!();

    let summary = result.context("download failed")?;
    let secs = summary.elapsed.as_secs_f64().max(0.001);
    if summary.complete && opts.seed {
        println!("\nSEEDING STOPPED: all data present and SHA-1 verified");
        println!("  data:       {}", summary.path.display());
        if summary.downloaded > 0 {
            println!(
                "  downloaded: {} in {} before seeding",
                human_bytes(summary.downloaded),
                fmt_duration(summary.elapsed)
            );
        }
    } else if summary.complete {
        println!("\nCOMPLETE: every piece downloaded and SHA-1 verified");
        println!("  saved to:   {}", summary.path.display());
        if summary.resumed_pieces > 0 {
            println!(
                "  resumed:    {} pieces were already on disk",
                summary.resumed_pieces
            );
        }
        println!(
            "  this run:   {} in {} ({}/s average)",
            human_bytes(summary.downloaded),
            fmt_duration(summary.elapsed),
            human_bytes((summary.downloaded as f64 / secs) as u64)
        );
    } else {
        let pct = 100.0 * last.bytes_have as f64 / last.total_bytes.max(1) as f64;
        println!("\nSTOPPED at {pct:.1}%: progress saved. Run the same command to continue.");
        println!("  this run:   {}", human_bytes(summary.downloaded));
    }
    if summary.uploaded > 0 {
        println!(
            "  uploaded:   {} to other peers (ratio {:.2})",
            human_bytes(summary.uploaded),
            summary.uploaded as f64 / last.total_bytes.max(1) as f64
        );
    }
    if summary.hash_failures > 0 {
        println!(
            "  bad pieces: {} rejected by SHA-1 check and downloaded again",
            summary.hash_failures
        );
    }
    if summary.wasted > 0 {
        println!(
            "  discarded:  {} (duplicates, late or bad blocks)",
            human_bytes(summary.wasted)
        );
    }
    if opts.verbose && !summary.exits.is_empty() {
        let parts: Vec<String> = summary
            .exits
            .iter()
            .map(|(k, v)| format!("{v} {k}"))
            .collect();
        println!("  peer exits: {}", parts.join(", "));
    }
    Ok(())
}

fn announce_request(
    m: &Metainfo,
    peer_id: PeerId,
    port: u16,
    numwant: u32,
    p: &Progress,
    event: Option<Event>,
) -> AnnounceRequest {
    AnnounceRequest {
        info_hash: m.info_hash,
        peer_id,
        port,
        uploaded: p.uploaded,
        downloaded: p.downloaded,
        left: if p.total_bytes > 0 {
            p.total_bytes - p.bytes_have
        } else {
            m.info.total_length()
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
async fn tracker_loop(
    m: Metainfo,
    peer_id: PeerId,
    port: u16,
    numwant: u32,
    peer_tx: mpsc::Sender<SocketAddr>,
    prog_rx: watch::Receiver<Progress>,
    mut stop_rx: watch::Receiver<bool>,
    verbose: bool,
) {
    let mut slots: Vec<TrackerSlot> = m
        .trackers()
        .into_iter()
        .filter(|u| tracker_kind(u) == TrackerKind::Http)
        .flat_map(|url| {
            [false, true].map(|force_v4| TrackerSlot {
                url: url.clone(),
                force_v4,
                client: HttpTracker::new(HttpTrackerConfig {
                    connect_timeout: Duration::from_secs(10),
                    request_timeout: Duration::from_secs(15),
                    local_address: force_v4.then_some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
                    ..HttpTrackerConfig::default()
                })
                .ok()
                .map(Arc::new),
                next: Instant::now(),
                min_interval: Duration::from_secs(60),
                last: None,
                tracker_id: None,
                started_ok: false,
            })
        })
        .collect();
    if slots.is_empty() {
        eprintln!(
            "warning: no HTTP/HTTPS trackers in this torrent (UDP trackers and DHT aren't built yet)"
        );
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
    // finished download).
    let started_complete = {
        let p = prog_rx.borrow();
        p.total_bytes > 0 && p.bytes_have == p.total_bytes
    };
    let mut completed_sent = started_complete;

    loop {
        let p = prog_rx.borrow().clone();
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
                Some(Event::Started)
            } else if just_completed {
                Some(Event::Completed)
            } else {
                None
            };
            let mut req = announce_request(&m, peer_id, port, numwant, &p, event);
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
                "IPv4"
            } else {
                "default route"
            };
            match res {
                Ok(r) => {
                    slot.started_ok = true;
                    slot.next = Instant::now() + r.interval.max(Duration::from_secs(60));
                    slot.min_interval = r.min_interval.unwrap_or(Duration::from_secs(60));
                    if r.tracker_id.is_some() {
                        slot.tracker_id = r.tracker_id.clone();
                    }
                    if verbose {
                        eprintln!(
                            "\ntracker {} ({route}): {} peers ({} seeders)",
                            slot.url,
                            r.peers.len(),
                            r.complete.map_or("?".into(), |n| n.to_string())
                        );
                    }
                    for addr in r.peers {
                        if peer_tx.send(addr).await.is_err() {
                            break;
                        }
                    }
                }
                Err(e) => {
                    // Try again in a few minutes; the other trackers carry on.
                    slot.next = Instant::now() + Duration::from_secs(300);
                    if verbose || !slot.force_v4 {
                        eprintln!("\ntracker {} ({route}) failed: {e}", slot.url);
                    }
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
    let report_completed = matches!(p.phase, Phase::Complete | Phase::Seeding) && !completed_sent;
    let mut byes = tokio::task::JoinSet::new();
    for slot in slots.into_iter().filter(|s| s.started_ok) {
        let Some(client) = slot.client else { continue };
        let mut done_req = announce_request(&m, peer_id, port, 0, &p, Some(Event::Completed));
        done_req.tracker_id = slot.tracker_id.clone();
        let mut stop_req = announce_request(&m, peer_id, port, 0, &p, Some(Event::Stopped));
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

async fn print_progress(mut rx: watch::Receiver<Progress>, verbose: bool) {
    let interactive = std::io::stderr().is_terminal() && !verbose;
    let mut last_line = Instant::now() - Duration::from_secs(60);
    let mut announced_seeding = false;
    while rx.changed().await.is_ok() {
        let p = rx.borrow().clone();
        let line = match p.phase {
            Phase::Starting => continue,
            Phase::Checking { done, total } => {
                format!("Checking existing data: {done}/{total} pieces")
            }
            Phase::Downloading | Phase::Complete | Phase::Stopping => {
                let pct = 100.0 * p.bytes_have as f64 / p.total_bytes.max(1) as f64;
                let eta = if p.rate > 1.0 && p.bytes_have < p.total_bytes {
                    fmt_duration(Duration::from_secs_f64(
                        (p.total_bytes - p.bytes_have) as f64 / p.rate,
                    ))
                } else {
                    "-".into()
                };
                format!(
                    "[{pct:5.1}%] {} / {} | down {}/s up {}/s | peers {} (v4 {} v6 {}) | ETA {eta}{}",
                    human_bytes(p.bytes_have),
                    human_bytes(p.total_bytes),
                    human_bytes(p.rate as u64),
                    human_bytes(p.upload_rate as u64),
                    p.peers_v4 + p.peers_v6,
                    p.peers_v4,
                    p.peers_v6,
                    if p.endgame { " | endgame" } else { "" }
                )
            }
            Phase::Seeding => format!(
                "[Seeding] up {} (ratio {:.2}) | {}/s | peers {} (v4 {} v6 {})",
                human_bytes(p.uploaded),
                p.uploaded as f64 / p.total_bytes.max(1) as f64,
                human_bytes(p.upload_rate as u64),
                p.peers_v4 + p.peers_v6,
                p.peers_v4,
                p.peers_v6,
            ),
        };
        let mut err = std::io::stderr().lock();
        if p.phase == Phase::Seeding && !announced_seeding {
            announced_seeding = true;
            let _ = writeln!(
                err,
                "\nDownload complete and verified. Seeding until Ctrl+C..."
            );
        }
        if interactive {
            // Overwrite the same line. Keep it narrower than the window: a
            // line that wraps leaves `\r` on the second row, so updates pile
            // up instead of replacing each other (seen in PowerShell).
            let width = terminal_width().saturating_sub(1).max(20);
            let shown: String = line.chars().take(width).collect();
            let _ = write!(err, "\r{shown:<width$}");
            let _ = err.flush();
        } else if last_line.elapsed() >= Duration::from_secs(5) {
            // Logs and pipes: a line every few seconds instead of \r updates.
            let _ = writeln!(err, "{line}");
            last_line = Instant::now();
        }
    }
}

/// Columns in the terminal (80 if unknown, e.g. when redirected).
fn terminal_width() -> usize {
    terminal_size::terminal_size()
        .map(|(w, _)| w.0 as usize)
        .unwrap_or(80)
}

pub fn fmt_duration(d: Duration) -> String {
    let s = d.as_secs();
    if s >= 3600 {
        format!("{}h {:02}m", s / 3600, (s % 3600) / 60)
    } else if s >= 60 {
        format!("{}m {:02}s", s / 60, s % 60)
    } else {
        format!("{:.1}s", d.as_secs_f64())
    }
}
