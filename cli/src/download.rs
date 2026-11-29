//! `diphy download`: download a whole torrent, with live progress.
//!
//! The work is done by `diphy_client::runner` (the same code the desktop
//! app runs): trackers and the DHT feed the engine with peers; for a magnet
//! link the torrent's metadata is fetched from peers first and saved as
//! `<info hash>.torrent` next to the data. This module prints what happens.
//! Ctrl+C stops cleanly and saves resume data; run the same command again
//! to continue.

use anyhow::{Context as _, Result};
use diphy_client::dht::{DhtNodes, default_state_path};
use diphy_client::runner::{self, Context, PeerPool, RunConfig};
use diphy_client::{Event, Events, Route};
use diphy_core::{Metainfo, PeerId};
use diphy_engine::{Encryption, EngineConfig, Listen, MetadataProgress, Phase, Progress, listen};
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

pub use diphy_client::Source;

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
    /// Don't use the DHT (trackers and PEX only).
    pub no_dht: bool,
    pub encryption: Encryption,
    pub verbose: bool,
}

fn print_torrent(m: &Metainfo) {
    let info = &m.info;
    println!("Torrent:   {}", info.name);
    println!("Info hash: {}", m.info_hash);
    println!(
        "Size:      {} in {} file(s), {} pieces of {}",
        human_bytes(info.total_length()),
        info.files.len(),
        info.num_pieces(),
        human_bytes(info.piece_length)
    );
}

pub async fn run(source: Source, opts: &Options) -> Result<()> {
    std::fs::create_dir_all(&opts.out_dir)
        .with_context(|| format!("creating {}", opts.out_dir.display()))?;
    let peer_id = PeerId::generate();

    // Show what we're downloading (a magnet fetched before counts as a
    // torrent: the runner reuses its saved metadata).
    let (shown, cached) = runner::reuse_metadata(source.clone(), Some(&opts.out_dir));
    if let Some(path) = &cached {
        println!("Metadata:  {} (fetched earlier)", path.display());
    }
    let private = match &shown {
        Source::Torrent(m) => {
            print_torrent(m);
            m.info.private
        }
        Source::Magnet(mg) => {
            println!(
                "Magnet:    {}",
                mg.name.as_deref().unwrap_or("(no name given)")
            );
            println!("Info hash: {}", mg.info_hash);
            false
        }
    };
    println!("Saving to: {}", opts.out_dir.display());

    // Listen for incoming peers (IPv4 + IPv6). Without this we can still
    // upload over connections we open ourselves.
    let (listen, port) = match listen::bind(opts.port, 10) {
        Ok((l, p)) => {
            let fams = if l.len() > 1 { "IPv4 + IPv6" } else { "IPv4" };
            println!("Listening: port {p} ({fams})");
            if p != opts.port {
                println!("           (port {} was busy)", opts.port);
            }
            (Listen::Sockets(l), p)
        }
        Err(e) => {
            eprintln!(
                "warning: can't listen for incoming peers ({e}); continuing with outgoing connections only"
            );
            (Listen::None, opts.port)
        }
    };

    // The DHT (never for private torrents: BEP 27).
    let dht = if opts.no_dht || private {
        if private {
            println!("DHT:       off (private torrent: trackers only)");
        }
        None
    } else {
        match DhtNodes::start(port, default_state_path()).await {
            Some(d) => {
                println!(
                    "DHT:       UDP port {} ({}), {} saved node(s)",
                    d.port,
                    d.families(),
                    d.saved_nodes
                );
                Some(Arc::new(d))
            }
            None => {
                eprintln!("warning: can't open a UDP socket; continuing without the DHT");
                None
            }
        }
    };
    match opts.encryption {
        Encryption::Prefer => println!("Encryption: preferred (plaintext peers still allowed)"),
        Encryption::Require => println!("Encryption: required (encrypted peers only)"),
        Encryption::Off => println!("Encryption: off"),
    }
    if opts.max_upload_kib > 0 {
        println!("Upload:    limited to {} KiB/s", opts.max_upload_kib);
    }
    if opts.seed {
        println!("Seeding:   will keep uploading after the download completes");
    }
    println!("Press Ctrl+C to stop; run the same command again to resume.\n");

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

    let (events, events_rx) = Events::new();
    let printer = tokio::spawn(print_progress(prog_rx.clone(), opts.verbose));
    let event_printer = tokio::spawn(print_events(events_rx, opts.verbose, dht.is_some()));
    let cfg = RunConfig {
        out_dir: opts.out_dir.clone(),
        engine: EngineConfig {
            max_peers: opts.max_peers.max(1),
            force_recheck: opts.recheck,
            seed: opts.seed,
            max_upload_rate: (opts.max_upload_kib > 0).then(|| opts.max_upload_kib * 1024),
            encryption: opts.encryption,
            ..EngineConfig::default()
        },
        numwant: opts.numwant,
        metadata_dir: Some(opts.out_dir.clone()),
    };
    let ctx = Context {
        peer_id,
        port,
        dht: dht.clone(),
    };
    let result = runner::run(
        source,
        cfg,
        ctx,
        PeerPool::new(),
        listen,
        stop_rx,
        prog_tx,
        events,
    )
    .await;
    let _ = stop_tx.send(true);
    if let Some(d) = &dht {
        d.save().await;
    }
    let _ = event_printer.await;
    printer.abort();
    let last = prog_rx.borrow().clone();
    eprintln!();
    let result = result.context("download failed")?;

    let Some(summary) = result.summary else {
        println!("\nSTOPPED before the metadata arrived: nothing downloaded yet.");
        return Ok(());
    };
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
    let via_dht = result.dht_found;
    if via_dht > 0 {
        println!(
            "  via DHT:    {via_dht} peer address{} found",
            if via_dht == 1 { "" } else { "es" }
        );
    }
    if summary.pex_learned > 0 {
        let n = summary.pex_learned;
        println!(
            "  via PEX:    {n} peer address{} learned from other peers",
            if n == 1 { "" } else { "es" }
        );
    }
    if summary.connections > 0 {
        println!(
            "  encrypted:  {} of {} peer connection(s)",
            summary.encrypted, summary.connections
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

/// Print what the runner reports: metadata progress (one updating line),
/// tracker and DHT results (with `--verbose`; tracker failures always).
async fn print_events(mut rx: mpsc::UnboundedReceiver<Event>, verbose: bool, dht: bool) {
    let interactive = std::io::stderr().is_terminal();
    let started = Instant::now();
    let mut last_line = Instant::now() - Duration::from_secs(60);
    let mut dht_found = 0usize;
    let mut meta: Option<MetadataProgress> = None;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        let ev = tokio::select! {
            e = rx.recv() => match e {
                Some(e) => Some(e),
                None => return,
            },
            _ = tick.tick() => None,
        };
        match ev {
            Some(Event::TrackerOk {
                url,
                route,
                peers,
                seeders,
                ..
            }) if verbose => {
                eprintln!(
                    "\ntracker {url} ({}): {peers} peers ({} seeders)",
                    route_name(route),
                    seeders.map_or("?".into(), |n| n.to_string())
                );
            }
            Some(Event::TrackerError { url, route, error }) => {
                if verbose || route == Route::Default {
                    eprintln!("\ntracker {url} ({}) failed: {error}", route_name(route));
                }
            }
            Some(Event::NoTrackers) if verbose => {
                let how = if dht {
                    "the DHT and PEX"
                } else {
                    "PEX and the peers in the link"
                };
                eprintln!("note: no HTTP, HTTPS or UDP trackers; finding peers through {how}");
            }
            Some(Event::DhtSlowBootstrap) if verbose => {
                eprintln!("\nDHT: still bootstrapping; looking up peers anyway");
            }
            Some(Event::DhtLookup {
                new_peers,
                nodes_v4,
                nodes_v6,
                secs,
            }) => {
                dht_found += new_peers;
                if verbose {
                    eprintln!(
                        "\nDHT: lookup found {new_peers} new peer(s) in {secs:.1}s ({nodes_v4} IPv4 + {nodes_v6} IPv6 nodes known)"
                    );
                }
            }
            Some(Event::Metadata(p)) => meta = Some(p),
            Some(Event::MetadataReceived {
                from,
                meta: m,
                saved_to,
            }) => {
                meta = None;
                eprintln!();
                match saved_to {
                    Ok(path) => println!(
                        "Metadata:  received from {from}, saved as {}",
                        path.display()
                    ),
                    Err(e) => {
                        println!("Metadata:  received from {from}");
                        eprintln!("warning: couldn't save the metadata: {e}");
                    }
                }
                print_torrent(&m);
                println!();
            }
            Some(Event::PrivateTorrent) => {
                println!("Private:   yes; DHT and PEX are off for the download");
            }
            _ => {}
        }
        // The "fetching metadata" line, while that's going on.
        if let Some(p) = &meta {
            let line = format!(
                "Fetching metadata ({}s): {} peers known, {} tried, {} connected, {} without it{}{}",
                started.elapsed().as_secs(),
                p.known_peers,
                p.attempts,
                p.connected,
                p.without_metadata,
                if p.bad_metadata > 0 {
                    format!(", {} bad", p.bad_metadata)
                } else {
                    String::new()
                },
                if dht {
                    format!(" | DHT {dht_found} peers")
                } else {
                    String::new()
                }
            );
            let mut err = std::io::stderr().lock();
            if interactive {
                let width = terminal_width().saturating_sub(1).max(20);
                let shown: String = line.chars().take(width).collect();
                let _ = write!(err, "\r{shown:<width$}");
                let _ = err.flush();
            } else if last_line.elapsed() >= Duration::from_secs(5) {
                let _ = writeln!(err, "{line}");
                last_line = Instant::now();
            }
        }
    }
}

fn route_name(r: Route) -> &'static str {
    match r {
        Route::Default => "default route",
        Route::Ipv4 => "IPv4",
    }
}

async fn print_progress(mut rx: watch::Receiver<Progress>, verbose: bool) {
    let interactive = std::io::stderr().is_terminal() && !verbose;
    let mut last_line = Instant::now() - Duration::from_secs(60);
    let mut announced_seeding = false;
    while rx.changed().await.is_ok() {
        let p = rx.borrow().clone();
        let line = match p.phase {
            // (Metadata progress has its own printer.)
            Phase::Starting | Phase::FetchingMetadata => continue,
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

/// One status line while a magnet link's metadata is being fetched.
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
