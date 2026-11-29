//! Protocol encryption between two of our engines: every policy pairing,
//! over incoming and outgoing connections, and for magnet metadata.

use bencode::Value;
use diphy_core::Metainfo;
use diphy_engine::{
    Encryption, EngineConfig, MetadataConfig, Phase, Progress, Summary, download, fetch_metadata,
    listen,
};
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

const PIECE: u64 = 32 * 1024;

fn make_torrent(name: &str) -> (Metainfo, Vec<u8>) {
    let data: Vec<u8> = (0..700_000u64).map(|i| ((i * 131) >> 4) as u8).collect();
    let pieces: Vec<u8> = data
        .chunks(PIECE as usize)
        .flat_map(|c| <[u8; 20]>::from(Sha1::digest(c)))
        .collect();
    let mut info = BTreeMap::new();
    info.insert(b"name".to_vec(), Value::from(name));
    info.insert(b"piece length".to_vec(), Value::Int(PIECE as i64));
    info.insert(b"pieces".to_vec(), Value::Bytes(pieces));
    info.insert(b"length".to_vec(), Value::Int(data.len() as i64));
    let mut root = BTreeMap::new();
    root.insert(b"info".to_vec(), Value::Dict(info));
    (
        Metainfo::from_bytes(&bencode::encode(&Value::Dict(root))).unwrap(),
        data,
    )
}

fn temp_dir(tag: &str) -> PathBuf {
    let mut r = [0u8; 8];
    getrandom::fill(&mut r).unwrap();
    let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
    let d = std::env::temp_dir().join(format!("diphy-enc-{tag}-{hex}"));
    std::fs::create_dir_all(&d).unwrap();
    d
}

struct Engine {
    handle: tokio::task::JoinHandle<Summary>,
    port: Option<u16>,
    stop: watch::Sender<bool>,
    progress: watch::Receiver<Progress>,
    _peers: mpsc::Sender<SocketAddr>,
}

fn start(
    meta: &Metainfo,
    dir: &Path,
    id: [u8; 20],
    seed: bool,
    listen_on: bool,
    peers: &[SocketAddr],
    encryption: Encryption,
) -> Engine {
    let (peer_tx, peer_rx) = mpsc::channel(16);
    for p in peers {
        peer_tx.try_send(*p).unwrap();
    }
    let (stop, stop_rx) = watch::channel(false);
    let (prog_tx, progress) = watch::channel(Progress::default());
    let (listeners, port) = if listen_on {
        let (l, p) = listen::bind(0, 1).unwrap();
        (l, Some(p))
    } else {
        (vec![], None)
    };
    let cfg = EngineConfig {
        seed,
        encryption,
        connect_timeout: Duration::from_secs(2),
        handshake_timeout: Duration::from_secs(3),
        retry_backoff: Duration::from_millis(300),
        choke_interval: Duration::from_millis(500),
        ..EngineConfig::default()
    };
    let (meta, dir) = (meta.clone(), dir.to_path_buf());
    let handle = tokio::spawn(async move {
        download(&meta, &dir, id, cfg, peer_rx, stop_rx, prog_tx, listeners)
            .await
            .expect("engine failed")
    });
    Engine {
        handle,
        port,
        stop,
        progress,
        _peers: peer_tx,
    }
}

async fn stop(e: Engine) -> Summary {
    let _ = e.stop.send(true);
    tokio::time::timeout(Duration::from_secs(20), e.handle)
        .await
        .expect("engine didn't stop")
        .unwrap()
}

/// Wait for completion; `false` if it didn't happen in time.
async fn completes(e: &mut Engine, secs: u64) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    loop {
        {
            let p = e.progress.borrow();
            if p.total_pieces > 0 && p.have_pieces == p.total_pieces {
                return true;
            }
        }
        tokio::select! {
            r = e.progress.changed() => if r.is_err() { return false },
            _ = tokio::time::sleep_until(deadline) => return false,
        }
    }
}

async fn seeding(e: &mut Engine) {
    while e.progress.borrow().phase != Phase::Seeding {
        tokio::time::timeout(Duration::from_secs(10), e.progress.changed())
            .await
            .expect("seed didn't start")
            .unwrap();
    }
}

fn local(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

/// Seed with `seed_enc`, leech with `leech_enc`; the leech dials the seed
/// (`seed_listens`) or the seed dials the leech.
async fn transfer(
    seed_enc: Encryption,
    leech_enc: Encryption,
    seed_listens: bool,
    wait_secs: u64,
) -> Option<Summary> {
    let (meta, data) = make_torrent("enc");
    let (ds, dl) = (temp_dir("seed"), temp_dir("leech"));
    std::fs::write(ds.join("enc"), &data).unwrap();
    let mut s;
    let mut l;
    if seed_listens {
        s = start(
            &meta,
            &ds,
            *b"-DP0010-ENCSEED00000",
            true,
            true,
            &[],
            seed_enc,
        );
        seeding(&mut s).await;
        l = start(
            &meta,
            &dl,
            *b"-DP0010-ENCLEECH0000",
            false,
            false,
            &[local(s.port.unwrap())],
            leech_enc,
        );
    } else {
        l = start(
            &meta,
            &dl,
            *b"-DP0010-ENCLEECH0000",
            false,
            true,
            &[],
            leech_enc,
        );
        s = start(
            &meta,
            &ds,
            *b"-DP0010-ENCSEED00000",
            true,
            false,
            &[local(l.port.unwrap())],
            seed_enc,
        );
    }
    let ok = completes(&mut l, wait_secs).await;
    let ls = stop(l).await;
    stop(s).await;
    if ok {
        assert_eq!(std::fs::read(dl.join("enc")).unwrap(), data);
    }
    std::fs::remove_dir_all(&ds).unwrap();
    std::fs::remove_dir_all(&dl).unwrap();
    ok.then_some(ls)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn policy_pairings_over_both_connection_directions() {
    use Encryption::*;
    // (seed, leech) -> Some(encrypted) or None (no transfer possible).
    let cases = [
        (Require, Require, Some(true)),
        (Prefer, Prefer, Some(true)),
        (Prefer, Require, Some(true)),
        (Require, Prefer, Some(true)),
        (Prefer, Off, Some(false)),
        (Off, Prefer, Some(false)),
        (Off, Require, None),
        (Require, Off, None),
    ];
    for seed_listens in [true, false] {
        for (seed, leech, want) in cases {
            // Failing pairings get a short wait; working ones finish in ~1 s.
            let wait = if want.is_some() { 15 } else { 3 };
            let got = transfer(seed, leech, seed_listens, wait).await;
            let what = format!("seed {seed:?}, leech {leech:?}, seed listens: {seed_listens}");
            match (want, got) {
                (None, None) => {}
                (None, Some(_)) => panic!("{what}: should not have transferred"),
                (Some(_), None) => panic!("{what}: didn't complete"),
                (Some(enc), Some(s)) => {
                    assert!(s.connections >= 1, "{what}");
                    if enc {
                        assert_eq!(s.encrypted, s.connections, "{what}: not all encrypted");
                    } else {
                        assert_eq!(s.encrypted, 0, "{what}");
                    }
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_metadata_over_an_encrypted_connection() {
    let (meta, data) = make_torrent("enc magnet");
    let ds = temp_dir("mseed");
    std::fs::write(ds.join("enc magnet"), &data).unwrap();
    let mut s = start(
        &meta,
        &ds,
        *b"-DP0010-ENCMSEED0000",
        true,
        true,
        &[],
        Encryption::Require,
    );
    seeding(&mut s).await;
    let (tx, mut rx) = mpsc::channel(4);
    tx.send(local(s.port.unwrap())).await.unwrap();
    let (_stop, stop_rx) = watch::channel(false);
    let cfg = MetadataConfig {
        encryption: Encryption::Require,
        connect_timeout: Duration::from_secs(2),
        handshake_timeout: Duration::from_secs(3),
        ..MetadataConfig::default()
    };
    let ih: [u8; 20] = meta.info_hash.as_bytes().try_into().unwrap();
    let got = tokio::time::timeout(
        Duration::from_secs(20),
        fetch_metadata(ih, *b"-DP0010-ENCFETCH0000", cfg, &mut rx, stop_rx, None),
    )
    .await
    .unwrap()
    .expect("no metadata");
    assert_eq!(&got.info_bytes[..], &meta.info_bytes[..]);
    let summary = stop(s).await;
    assert!(summary.encrypted >= 1 && summary.encrypted == summary.connections);
    std::fs::remove_dir_all(&ds).unwrap();
}
