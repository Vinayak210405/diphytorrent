use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use diphy_core::Metainfo;
use std::path::PathBuf;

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
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Info { torrent, files } => info(&torrent, files),
    }
}

fn info(path: &PathBuf, list_files: bool) -> Result<()> {
    let data = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    let m = Metainfo::from_bytes(&data).with_context(|| format!("parsing {}", path.display()))?;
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

fn human_bytes(n: u64) -> String {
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
