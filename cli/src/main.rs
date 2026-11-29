use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use diphy_core::Metainfo;
use std::path::{Path, PathBuf};

mod connect;
mod download;
mod peers;

#[derive(Parser)]
#[command(
    name = "diphy",
    version,
    about = "Diphytorrent - our own torrent engine"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show what's inside a .torrent file, including its info hash.
    Info {
        /// Path to the .torrent file
        torrent: PathBuf,
        /// List every file in a multi-file torrent
        #[arg(long)]
        files: bool,
    },
    /// Ask the torrent's trackers (HTTP, HTTPS, UDP) for peers.
    Peers {
        /// Path to the .torrent file
        torrent: PathBuf,
        /// Query every tracker instead of stopping at the first that answers
        #[arg(long)]
        all: bool,
        /// Port we tell trackers we listen on
        #[arg(long, default_value_t = 6881)]
        port: u16,
        /// How many peers to ask each tracker for
        #[arg(long, default_value_t = 50)]
        numwant: u32,
        /// Show at most this many peers per tracker (0 = all)
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Seconds to wait for each tracker
        #[arg(long, default_value_t = 20)]
        timeout: u64,
        /// Extra tracker URL to use (http, https or udp); can be repeated
        #[arg(long = "tracker", value_name = "URL")]
        trackers: Vec<String>,
        /// Print the full announce URL and extra details
        #[arg(short, long)]
        verbose: bool,
    },
    /// Download the whole torrent (resumable: run it again to continue).
    Download {
        /// Path to the .torrent file
        torrent: PathBuf,
        /// Folder to save into
        #[arg(long, short = 'o', default_value = ".")]
        out_dir: PathBuf,
        /// Maximum simultaneous peer connections
        #[arg(long, default_value_t = 50)]
        max_peers: usize,
        /// How many peers to ask each tracker for
        #[arg(long, default_value_t = 50)]
        numwant: u32,
        /// Ignore saved progress and re-verify every piece on disk
        #[arg(long)]
        recheck: bool,
        /// Port to accept incoming peer connections on
        #[arg(long, default_value_t = 6881)]
        port: u16,
        /// Keep seeding (uploading) after the download completes, until Ctrl+C
        #[arg(long)]
        seed: bool,
        /// Upload limit in KiB/s (0 = unlimited)
        #[arg(long, default_value_t = 0)]
        max_upload: u64,
        /// Extra tracker URL to use (http, https or udp); can be repeated
        #[arg(long = "tracker", value_name = "URL")]
        trackers: Vec<String>,
        /// Log tracker results and peer statistics
        #[arg(short, long)]
        verbose: bool,
    },
    /// Seed a torrent you already have (checks the data, then uploads until Ctrl+C).
    Seed {
        /// Path to the .torrent file
        torrent: PathBuf,
        /// Folder that contains the downloaded data
        #[arg(long, short = 'o', default_value = ".")]
        out_dir: PathBuf,
        /// Port to accept incoming peer connections on
        #[arg(long, default_value_t = 6881)]
        port: u16,
        /// Upload limit in KiB/s (0 = unlimited)
        #[arg(long, default_value_t = 0)]
        max_upload: u64,
        /// Maximum simultaneous peer connections
        #[arg(long, default_value_t = 50)]
        max_peers: usize,
        /// Extra tracker URL to use (http, https or udp); can be repeated
        #[arg(long = "tracker", value_name = "URL")]
        trackers: Vec<String>,
        /// Log tracker results and peer statistics
        #[arg(short, long)]
        verbose: bool,
    },
    /// Connect to peers and download + SHA-1 verify one piece (end-to-end test).
    Connect {
        /// Path to the .torrent file
        torrent: PathBuf,
        /// Which piece to fetch
        #[arg(long, default_value_t = 0)]
        piece: u32,
        /// How many peers to ask each tracker for
        #[arg(long, default_value_t = 50)]
        numwant: u32,
        /// Peers to try at the same time
        #[arg(long, default_value_t = 30)]
        concurrency: usize,
        /// Give up after this many seconds
        #[arg(long, default_value_t = 120)]
        timeout: u64,
        /// Save the verified piece to this file
        #[arg(long)]
        out: Option<PathBuf>,
        /// Extra tracker URL to use (http, https or udp); can be repeated
        #[arg(long = "tracker", value_name = "URL")]
        trackers: Vec<String>,
        /// Show every peer attempt
        #[arg(short, long)]
        verbose: bool,
    },
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Info { torrent, files } => info(&torrent, files),
        Command::Peers {
            torrent,
            all,
            port,
            numwant,
            limit,
            timeout,
            verbose,
            trackers,
        } => {
            let m = with_trackers(load(&torrent)?, trackers);
            let opts = peers::Options {
                all,
                port,
                numwant,
                limit,
                timeout_secs: timeout,
                verbose,
            };
            runtime()?.block_on(peers::run(&m, &opts))
        }
        Command::Download {
            torrent,
            out_dir,
            max_peers,
            numwant,
            recheck,
            port,
            seed,
            max_upload,
            verbose,
            trackers,
        } => {
            let m = with_trackers(load(&torrent)?, trackers);
            let opts = download::Options {
                out_dir,
                port,
                seed,
                max_upload_kib: max_upload,
                max_peers,
                numwant,
                recheck,
                verbose,
            };
            runtime()?.block_on(download::run(&m, &opts))
        }
        Command::Seed {
            torrent,
            out_dir,
            port,
            max_upload,
            max_peers,
            verbose,
            trackers,
        } => {
            let m = with_trackers(load(&torrent)?, trackers);
            let opts = download::Options {
                out_dir,
                port,
                seed: true,
                max_upload_kib: max_upload,
                max_peers,
                numwant: 50,
                recheck: false,
                verbose,
            };
            runtime()?.block_on(download::run(&m, &opts))
        }
        Command::Connect {
            torrent,
            piece,
            numwant,
            concurrency,
            timeout,
            out,
            verbose,
            trackers,
        } => {
            let m = with_trackers(load(&torrent)?, trackers);
            let opts = connect::Options {
                piece,
                numwant,
                concurrency,
                timeout_secs: timeout,
                out,
                verbose,
            };
            runtime()?.block_on(connect::run(&m, &opts))
        }
    }
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("starting async runtime")
}

/// Add trackers given on the command line as one extra tier.
fn with_trackers(mut m: Metainfo, extra: Vec<String>) -> Metainfo {
    let extra: Vec<String> = extra
        .into_iter()
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect();
    if !extra.is_empty() {
        m.announce_list.push(extra);
    }
    m
}

fn load(path: &Path) -> Result<Metainfo> {
    let data = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    Metainfo::from_bytes(&data).with_context(|| format!("parsing {}", path.display()))
}

fn info(path: &Path, list_files: bool) -> Result<()> {
    let m = load(path)?;
    let i = &m.info;

    println!("Name:          {}", i.name);
    println!("Info hash:     {}", m.info_hash);
    println!(
        "Total size:    {} ({} bytes)",
        human_bytes(i.total_length()),
        i.total_length()
    );
    println!(
        "Pieces:        {} x {}",
        i.num_pieces(),
        human_bytes(i.piece_length)
    );
    println!(
        "Files:         {}{}",
        i.files.len(),
        if i.multi_file { " (multi-file)" } else { "" }
    );
    println!("Private:       {}", if i.private { "yes" } else { "no" });

    let trackers = m.trackers();
    if trackers.is_empty() {
        println!("Trackers:      none (DHT only)");
    } else {
        println!("Trackers:");
        for t in &trackers {
            println!("  {t}");
        }
    }
    if let Some(c) = &m.comment {
        println!("Comment:       {c}");
    }
    if let Some(c) = &m.created_by {
        println!("Created by:    {c}");
    }
    println!(
        "Magnet:        magnet:?xt=urn:btih:{}&dn={}",
        m.info_hash,
        percent_encode(&i.name)
    );

    if list_files && i.multi_file {
        println!("\nFiles:");
        for f in &i.files {
            println!(
                "  {:>10}  @{:<14} {}",
                human_bytes(f.length),
                f.offset,
                f.path.join("/")
            );
        }
    }
    Ok(())
}

pub(crate) fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{n} B")
    } else {
        format!("{v:.2} {}", UNITS[u])
    }
}

fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}
