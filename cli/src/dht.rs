//! `diphy dht`: find peers for a torrent through the DHT alone.

use anyhow::{Context, Result, bail};
use diphy_client::dht::{DhtNodes, default_state_path};
use diphy_core::{InfoHash, Magnet, Metainfo};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::Instant;

// ---- `diphy dht` ---------------------------------------------------------------

pub struct Options {
    pub port: u16,
    pub timeout_secs: u64,
    pub limit: usize,
}

/// Parse a 40-character hex info hash.
fn parse_hex_hash(s: &str) -> Option<[u8; 20]> {
    let s = s.trim();
    if s.len() != 40 {
        return None;
    }
    let mut out = [0u8; 20];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

/// What `diphy dht` looks up: a magnet link, a .torrent, or a hex hash.
pub fn target_hash(target: &str) -> Result<[u8; 20]> {
    if let Some(h) = parse_hex_hash(target) {
        return Ok(h);
    }
    let hash = if target
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("magnet:")
    {
        Magnet::parse(target)?.info_hash
    } else {
        let data = std::fs::read(target).with_context(|| format!("reading {target}"))?;
        let m = Metainfo::from_bytes(&data).with_context(|| format!("parsing {target}"))?;
        if m.info.private {
            bail!("this is a private torrent: it must not be looked up on the DHT");
        }
        m.info_hash
    };
    let InfoHash::V1(h) = hash;
    Ok(h)
}

pub async fn run_command(target: &str, opts: &Options) -> Result<()> {
    let hash = target_hash(target)?;
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    let state_path = default_state_path();
    let nodes = DhtNodes::start(opts.port, state_path.clone())
        .await
        .context("couldn't open a UDP socket for the DHT")?;
    println!("Info hash: {hex}");
    println!(
        "DHT:       UDP port {} ({}), {} saved node(s){}",
        nodes.port,
        nodes.families(),
        nodes.saved_nodes,
        state_path
            .as_ref()
            .map(|p| format!(" from {}", p.display()))
            .unwrap_or_default()
    );
    let started = Instant::now();
    print!("Bootstrapping... ");
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let ok = nodes.wait_bootstrapped(Duration::from_secs(20)).await;
    let (v4, v6) = nodes.node_counts().await;
    println!(
        "{} in {:.1}s: {v4} IPv4 + {v6} IPv6 nodes",
        if ok { "done" } else { "not finished" },
        started.elapsed().as_secs_f64()
    );
    if !ok && v4 + v6 == 0 {
        println!(
            "\nNo DHT node answered. UDP may be blocked on this network (common on college\n\
             and office Wi-Fi), or the bootstrap routers' names didn't resolve."
        );
        return Ok(());
    }

    let lookup_start = Instant::now();
    let deadline = lookup_start + Duration::from_secs(opts.timeout_secs);
    let mut lookups: Vec<(&'static str, diphy_dht::PeerLookup)> = Vec::new();
    if let Some(d) = &nodes.v4 {
        lookups.push(("IPv4", d.get_peers(hash, None)));
    }
    if let Some(d) = &nodes.v6 {
        lookups.push(("IPv6", d.get_peers(hash, None)));
    }
    let mut peers: Vec<SocketAddr> = Vec::new();
    let mut set = HashSet::new();
    for (fam, mut l) in lookups {
        let report = loop {
            tokio::select! {
                p = l.peers.recv() => {
                    if let Some(a) = p {
                        if set.insert(a) {
                            if opts.limit == 0 || peers.len() < opts.limit {
                                println!("  peer {a}");
                            }
                            peers.push(a);
                        }
                    }
                }
                r = &mut l.done => break r.unwrap_or_default(),
                _ = tokio::time::sleep_until(deadline) => break Default::default(),
            }
        };
        while let Ok(a) = l.peers.try_recv() {
            if set.insert(a) {
                if opts.limit == 0 || peers.len() < opts.limit {
                    println!("  peer {a}");
                }
                peers.push(a);
            }
        }
        println!(
            "{fam} lookup: {} nodes asked, {} answered, {} peer(s), {:.1}s",
            report.queried,
            report.answered,
            report.peers,
            report.elapsed.as_secs_f64()
        );
    }
    if opts.limit > 0 && peers.len() > opts.limit {
        println!("  ... and {} more", peers.len() - opts.limit);
    }
    println!(
        "\nFound {} peer(s) through the DHT in {:.1}s.",
        peers.len(),
        lookup_start.elapsed().as_secs_f64()
    );
    nodes.save().await;
    Ok(())
}
