use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use diphy_core::{Magnet, Metainfo};
use std::path::{Path, PathBuf};

mod connect;
mod dht;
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

/// Protocol encryption (MSE/PE).
#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum EncryptionArg {
    /// Try encrypted first, fall back to plaintext; accept both
    Prefer,
    /// Encrypted connections only
    Require,
    /// Plain BitTorrent only
    Off,
}

impl From<EncryptionArg> for diphy_engine::Encryption {
    fn from(e: EncryptionArg) -> Self {
        match e {
            EncryptionArg::Prefer => diphy_engine::Encryption::Prefer,
            EncryptionArg::Require => diphy_engine::Encryption::Require,
            EncryptionArg::Off => diphy_engine::Encryption::Off,
        }
    }
}

#[derive(Subcommand)]
enum Command {
    /// Show what's inside a .torrent file (or a magnet link), including its info hash.
    Info {
        /// Path to the .torrent file, or a magnet link in quotes
        torrent: String,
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
        /// Path to the .torrent file, or a magnet link in quotes
        torrent: String,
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
        /// Don't use the DHT (find peers through trackers and PEX only)
        #[arg(long)]
        no_dht: bool,
        /// Protocol encryption: prefer, require or off
        #[arg(long, value_enum, default_value = "prefer")]
        encryption: EncryptionArg,
        /// Log tracker results and peer statistics
        #[arg(short, long)]
        verbose: bool,
    },
    /// Seed a torrent you already have (checks the data, then uploads until Ctrl+C).
    Seed {
        /// Path to the .torrent file (or a magnet link downloaded before)
        torrent: String,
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
        /// Don't use the DHT (find peers through trackers and PEX only)
        #[arg(long)]
        no_dht: bool,
        /// Protocol encryption: prefer, require or off
        #[arg(long, value_enum, default_value = "prefer")]
        encryption: EncryptionArg,
        /// Log tracker results and peer statistics
        #[arg(short, long)]
        verbose: bool,
    },
    /// Find peers for a torrent through the DHT alone (no trackers): a test of the DHT.
    Dht {
        /// A magnet link (in quotes), a .torrent file, or a 40-digit hex info hash
        target: String,
        /// UDP port for our DHT node
        #[arg(long, default_value_t = 6881)]
        port: u16,
        /// Give up the lookup after this many seconds
        #[arg(long, default_value_t = 60)]
        timeout: u64,
        /// Show at most this many peers (0 = all)
        #[arg(long, default_value_t = 20)]
        limit: usize,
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
        Command::Dht {
            target,
            port,
            timeout,
            limit,
        } => {
            let opts = dht::Options {
                port,
                timeout_secs: timeout,
                limit,
            };
            runtime()?.block_on(dht::run_command(&target, &opts))
        }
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
            let m = with_trackers(load(Path::new(&torrent))?, trackers);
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
            no_dht,
            encryption,
        } => {
            let source = source_with_trackers(load_source(&torrent)?, trackers);
            let opts = download::Options {
                out_dir,
                port,
                seed,
                max_upload_kib: max_upload,
                max_peers,
                numwant,
                recheck,
                no_dht,
                encryption: encryption.into(),
                verbose,
            };
            runtime()?.block_on(download::run(source, &opts))
        }
        Command::Seed {
            torrent,
            out_dir,
            port,
            max_upload,
            max_peers,
            verbose,
            trackers,
            no_dht,
            encryption,
        } => {
            let source = match load_source(&torrent)? {
                download::Source::Magnet(mg) => {
                    // Seeding needs the metadata: use the one saved when
                    // this magnet was downloaded.
                    let cache = out_dir.join(format!("{}.torrent", mg.info_hash.to_hex()));
                    if !cache.exists() {
                        bail!(
                            "no metadata for this magnet link in {}: download it first",
                            out_dir.display()
                        );
                    }
                    download::Source::Torrent(load(&cache)?)
                }
                t => t,
            };
            let source = source_with_trackers(source, trackers);
            let opts = download::Options {
                out_dir,
                port,
                seed: true,
                max_upload_kib: max_upload,
                max_peers,
                numwant: 50,
                recheck: false,
                no_dht,
                encryption: encryption.into(),
                verbose,
            };
            runtime()?.block_on(download::run(source, &opts))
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
            let m = with_trackers(load(Path::new(&torrent))?, trackers);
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

fn is_magnet(s: &str) -> bool {
    s.trim_start()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("magnet:"))
}

/// A .torrent path or a magnet link.
fn load_source(arg: &str) -> Result<download::Source> {
    if is_magnet(arg) {
        Ok(download::Source::Magnet(
            Magnet::parse(arg).context("parsing the magnet link")?,
        ))
    } else {
        Ok(download::Source::Torrent(load(Path::new(arg))?))
    }
}

fn source_with_trackers(source: download::Source, extra: Vec<String>) -> download::Source {
    match source {
        download::Source::Torrent(m) => download::Source::Torrent(with_trackers(m, extra)),
        download::Source::Magnet(mut mg) => {
            for t in extra {
                let t = t.trim().to_string();
                if !t.is_empty() && !mg.trackers.contains(&t) {
                    mg.trackers.push(t);
                }
            }
            download::Source::Magnet(mg)
        }
    }
}

fn load(path: &Path) -> Result<Metainfo> {
    let data = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    Metainfo::from_bytes(&data).with_context(|| format!("parsing {}", path.display()))
}

fn info(arg: &str, list_files: bool) -> Result<()> {
    if is_magnet(arg) {
        let mg = Magnet::parse(arg).context("parsing the magnet link")?;
        println!("Magnet link (the rest of the torrent's details come from peers)");
        println!(
            "Name:          {}",
            mg.name.as_deref().unwrap_or("(not given)")
        );
        println!("Info hash:     {}", mg.info_hash);
        if mg.trackers.is_empty() {
            println!("Trackers:      none (DHT only)");
        } else {
            println!("Trackers:");
            for t in &mg.trackers {
                println!("  {t}");
            }
        }
        for p in &mg.peers {
            println!("Peer:          {p}");
        }
        return Ok(());
    }
    let m = load(Path::new(arg))?;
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
    if !i.private {
        let mg = Magnet {
            info_hash: m.info_hash,
            name: Some(i.name.clone()),
            trackers: Vec::new(),
            peers: Vec::new(),
        };
        println!("Magnet:        {}", mg.to_uri());
    }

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
