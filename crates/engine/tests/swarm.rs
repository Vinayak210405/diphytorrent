//! Whole-download tests against a local swarm of real TCP seeders.

use bencode::Value;
use diphy_core::Metainfo;
use diphy_engine::{EngineConfig, Phase, Progress, Summary, download};
use diphy_peer::message::decode_frame;
use diphy_peer::{Bitfield, Handshake, Message};
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

const PIECE: u64 = 64 * 1024;
// Uneven sizes, an empty file and a tiny one, so pieces cross file
// boundaries in every way.
const FILES: &[(&str, u64)] = &[
    ("big.bin", 1_000_000),
    ("tiny.txt", 7),
    ("empty.dat", 0),
    ("sub/second.bin", 1_500_000),
    ("CON.txt", 123_456), // reserved name on Windows
];

struct Torrent {
    meta: Metainfo,
    data: Arc<Vec<u8>>,
}

fn make_torrent(name: &str) -> Torrent {
    make_torrent_opts(name, false)
}

fn make_torrent_opts(name: &str, private: bool) -> Torrent {
    let total: u64 = FILES.iter().map(|f| f.1).sum();
    let data: Vec<u8> = (0..total)
        .map(|i| ((i * 2_654_435_761) >> 13) as u8)
        .collect();
    let pieces: Vec<u8> = data
        .chunks(PIECE as usize)
        .flat_map(|c| <[u8; 20]>::from(Sha1::digest(c)))
        .collect();
    let files = Value::List(
        FILES
            .iter()
            .map(|(path, len)| {
                let mut d = BTreeMap::new();
                d.insert(b"length".to_vec(), Value::Int(*len as i64));
                d.insert(
                    b"path".to_vec(),
                    Value::List(path.split('/').map(Value::from).collect()),
                );
                Value::Dict(d)
            })
            .collect(),
    );
    let mut info = BTreeMap::new();
    info.insert(b"name".to_vec(), Value::from(name));
    info.insert(b"piece length".to_vec(), Value::Int(PIECE as i64));
    info.insert(b"pieces".to_vec(), Value::Bytes(pieces));
    info.insert(b"files".to_vec(), files);
    if private {
        info.insert(b"private".to_vec(), Value::Int(1));
    }
    let mut root = BTreeMap::new();
    root.insert(b"info".to_vec(), Value::Dict(info));
    let meta = Metainfo::from_bytes(&bencode::encode(&Value::Dict(root))).unwrap();
    Torrent {
        meta,
        data: Arc::new(data),
    }
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Good,
    /// Only even-numbered pieces.
    EvenOnly,
    /// Flips a byte in every block.
    Corrupt,
    /// Chokes us every few blocks, then unchokes.
    ChokeCycle,
    /// Delay before every block.
    Slow(u64),
    /// A good seeder that waits before unchoking.
    LateUnchoke(u64),
    WrongTorrent,
}

async fn seeder(t: &Torrent, mode: Mode) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let info_hash: [u8; 20] = t.meta.info_hash.as_bytes().try_into().unwrap();
    let data = t.data.clone();
    let n = t.meta.info.num_pieces() as u32;
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(serve(sock, info_hash, data.clone(), n, mode));
        }
    });
    addr
}

async fn serve(mut s: TcpStream, info_hash: [u8; 20], data: Arc<Vec<u8>>, n: u32, mode: Mode) {
    let mut hs = [0u8; 68];
    if s.read_exact(&mut hs).await.is_err() {
        return;
    }
    let mut id = *b"-FK0001-seeder000000";
    getrandom::fill(&mut id[14..]).unwrap();
    let ih = if matches!(mode, Mode::WrongTorrent) {
        [0xEE; 20]
    } else {
        info_hash
    };
    if s.write_all(&Handshake::new(ih, id).encode()).await.is_err() {
        return;
    }
    let mut bf = Bitfield::empty(n);
    for i in 0..n {
        if !matches!(mode, Mode::EvenOnly) || i % 2 == 0 {
            bf.set(i);
        }
    }
    if s.write_all(&Message::Bitfield(bf.as_bytes().to_vec()).encode())
        .await
        .is_err()
    {
        return;
    }
    let mut buf = Vec::new();
    let mut tmp = [0u8; 16 * 1024];
    let mut served = 0u32;
    loop {
        let msg = loop {
            match decode_frame(&buf, 1 << 20) {
                Ok(Some((m, used))) => {
                    buf.drain(..used);
                    break m;
                }
                Ok(None) => {}
                Err(_) => return,
            }
            match s.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(k) => buf.extend_from_slice(&tmp[..k]),
            }
        };
        match msg {
            Message::Interested => {
                if let Mode::LateUnchoke(ms) = mode {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                if s.write_all(&Message::Unchoke.encode()).await.is_err() {
                    return;
                }
            }
            Message::Request {
                index,
                begin,
                length,
            } => {
                if !bf.has(index) || length > 16384 {
                    continue;
                }
                if let Mode::Slow(ms) = mode {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                let start = (index as u64 * PIECE + begin as u64) as usize;
                let Some(slice) = data.get(start..start + length as usize) else {
                    continue;
                };
                let mut block = slice.to_vec();
                if matches!(mode, Mode::Corrupt) {
                    block[0] ^= 0xFF;
                }
                let m = Message::Piece {
                    index,
                    begin,
                    data: block,
                };
                if s.write_all(&m.encode()).await.is_err() {
                    return;
                }
                served += 1;
                if matches!(mode, Mode::ChokeCycle) && served % 12 == 0 {
                    // Choke, pause, forget queued requests, unchoke: like a
                    // real client rotating its unchoke slots.
                    if s.write_all(&Message::Choke.encode()).await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    buf.clear();
                    if s.write_all(&Message::Unchoke.encode()).await.is_err() {
                        return;
                    }
                }
            }
            _ => {}
        }
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let mut r = [0u8; 8];
    getrandom::fill(&mut r).unwrap();
    let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
    let d = std::env::temp_dir().join(format!("diphy-swarm-{tag}-{hex}"));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn test_cfg() -> EngineConfig {
    EngineConfig {
        connect_timeout: Duration::from_secs(2),
        handshake_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(5),
        retry_backoff: Duration::from_millis(300),
        resume_save_interval: Duration::from_millis(500),
        pex_interval: Duration::from_millis(300),
        ..EngineConfig::default()
    }
}

struct Run {
    summary: Summary,
}

async fn run_download(
    t: &Torrent,
    out: &Path,
    peers: &[SocketAddr],
    stop_at_fraction: Option<f64>,
) -> Run {
    let (peer_tx, peer_rx) = mpsc::channel(64);
    for p in peers {
        peer_tx.send(*p).await.unwrap();
    }
    let (stop_tx, stop_rx) = watch::channel(false);
    let (prog_tx, mut prog_rx) = watch::channel(Progress::default());
    if let Some(frac) = stop_at_fraction {
        tokio::spawn(async move {
            while prog_rx.changed().await.is_ok() {
                let p = prog_rx.borrow().clone();
                if p.total_pieces > 0 && p.have_pieces as f64 >= p.total_pieces as f64 * frac {
                    let _ = stop_tx.send(true);
                    return;
                }
            }
        });
    } else {
        std::mem::forget(stop_tx);
    }
    let summary = tokio::time::timeout(
        Duration::from_secs(60),
        download(
            &t.meta,
            out,
            *b"-DP0010-testtesttest",
            test_cfg(),
            peer_rx,
            stop_rx,
            prog_tx,
            vec![],
        ),
    )
    .await
    .expect("download timed out")
    .expect("download failed");
    drop(peer_tx);
    Run { summary }
}

fn assert_files_match(t: &Torrent, root: &Path) {
    let mut offset = 0usize;
    for (path, len) in FILES {
        let mut p = root.to_path_buf();
        for c in path.split('/') {
            p.push(diphy_engine::storage::sanitize_component(c));
        }
        let got = std::fs::read(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()));
        assert_eq!(got.len() as u64, *len, "{}", p.display());
        assert!(
            got == t.data[offset..offset + *len as usize],
            "content mismatch in {}",
            p.display()
        );
        offset += *len as usize;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_download_with_misbehaving_peers() {
    // ':' and '?' are invalid on Windows: exercises path sanitizing.
    let t = make_torrent("swarm test: data?");
    let peers = vec![
        seeder(&t, Mode::Corrupt).await,
        seeder(&t, Mode::WrongTorrent).await,
        seeder(&t, Mode::EvenOnly).await,
        seeder(&t, Mode::ChokeCycle).await,
        seeder(&t, Mode::Slow(5)).await,
        seeder(&t, Mode::Good).await,
    ];
    let out = temp_dir("full");
    let r = run_download(&t, &out, &peers, None).await;
    let s = &r.summary;
    assert!(s.complete, "{s:?}");
    assert_eq!(s.path.file_name().unwrap(), "swarm test_ data_");
    assert_files_match(&t, &s.path);
    // Only one peer sends bad data, so at most one may be banned: innocent
    // peers that shared a bad piece go on parole, never straight to a ban.
    // (The corrupt one may not get banned if the download finishes first.)
    let banned = s.exits.get("banned (bad data)").copied().unwrap_or(0);
    assert!(banned <= 1, "innocent peer banned: {s:?}");
    assert!(
        s.exits.get("wrong torrent").copied().unwrap_or(0) >= 1,
        "{s:?}"
    );
    assert!(out.join("swarm test_ data_.diphy-resume").exists());

    // Running again finds everything done via resume data, downloads nothing.
    let again = run_download(&t, &out, &peers, None).await.summary;
    assert!(again.complete);
    assert_eq!(again.downloaded, 0);
    assert_eq!(again.resumed_pieces, t.meta.info.num_pieces() as u32);
    std::fs::remove_dir_all(&out).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bans_the_peer_sending_bad_data() {
    let t = make_torrent("ban test");
    // The good peer unchokes late, so the corrupt one is guaranteed to
    // deliver whole pieces alone first: those fail and must get it banned.
    let peers = vec![
        seeder(&t, Mode::Corrupt).await,
        seeder(&t, Mode::LateUnchoke(500)).await,
    ];
    let out = temp_dir("ban");
    let s = run_download(&t, &out, &peers, None).await.summary;
    assert!(s.complete, "{s:?}");
    assert!(s.hash_failures >= 1, "{s:?}");
    assert_eq!(s.exits.get("banned (bad data)").copied(), Some(1), "{s:?}");
    assert_files_match(&t, &s.path);
    std::fs::remove_dir_all(&out).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_after_interruption() {
    let t = make_torrent("resume test");
    let n = t.meta.info.num_pieces() as u32;
    let total = t.meta.info.total_length();
    let slow = seeder(&t, Mode::Slow(40)).await;
    let out = temp_dir("resume");

    // First run: stop at ~40%.
    let first = run_download(&t, &out, &[slow], Some(0.4)).await.summary;
    assert!(!first.complete);
    let resume = out.join("resume test.diphy-resume");
    let bytes = std::fs::read(&resume).unwrap();
    let saved = bencode::decode(&bytes).unwrap();
    let saved_bf =
        Bitfield::from_bytes(saved.get("bitfield").unwrap().as_bytes().unwrap(), n).unwrap();
    assert!(
        saved_bf.count() >= n * 2 / 5,
        "saved {} of {n}",
        saved_bf.count()
    );
    assert!(saved_bf.count() < n);

    // Second run with a fast peer: only the rest is downloaded.
    let fast = seeder(&t, Mode::Good).await;
    let second = run_download(&t, &out, &[fast], None).await.summary;
    assert!(second.complete);
    assert_eq!(second.resumed_pieces, saved_bf.count());
    assert!(second.downloaded < total, "re-downloaded everything");
    assert!(second.downloaded + saved_bf.count() as u64 * PIECE >= total - PIECE);
    assert_files_match(&t, &second.path);
    std::fs::remove_dir_all(&out).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recheck_reuses_existing_data_without_resume_file() {
    let t = make_torrent("recheck test");
    let n = t.meta.info.num_pieces() as u32;
    let out = temp_dir("recheck");
    // Put the correct data on disk, then damage the first 3 pieces' bytes.
    let root = out.join("recheck test");
    let mut offset = 0usize;
    for (path, len) in FILES {
        let mut p = root.clone();
        for c in path.split('/') {
            p.push(diphy_engine::storage::sanitize_component(c));
        }
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let mut bytes = t.data[offset..offset + *len as usize].to_vec();
        if offset == 0 {
            for b in bytes.iter_mut().take(3 * PIECE as usize) {
                *b = !*b;
            }
        }
        std::fs::write(&p, bytes).unwrap();
        offset += *len as usize;
    }
    let good = seeder(&t, Mode::Good).await;
    let s = run_download(&t, &out, &[good], None).await.summary;
    assert!(s.complete);
    assert_eq!(s.resumed_pieces, n - 3);
    assert_eq!(s.downloaded, 3 * PIECE);
    assert_files_match(&t, &s.path);
    std::fs::remove_dir_all(&out).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stops_cleanly_with_no_peers() {
    let t = make_torrent("no peers");
    let out = temp_dir("nopeers");
    let (_peer_tx, peer_rx) = mpsc::channel(1);
    let (stop_tx, stop_rx) = watch::channel(false);
    let (prog_tx, prog_rx) = watch::channel(Progress::default());
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let _ = stop_tx.send(true);
    });
    let s = tokio::time::timeout(
        Duration::from_secs(10),
        download(
            &t.meta,
            &out,
            *b"-DP0010-testtesttest",
            test_cfg(),
            peer_rx,
            stop_rx,
            prog_tx,
            vec![],
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!s.complete);
    assert_eq!(s.downloaded, 0);
    assert_eq!(prog_rx.borrow().phase, Phase::Stopping);
    std::fs::remove_dir_all(&out).unwrap();
}

// ---------------------------------------------------------------------------
// Uploading: Diphytorrent engines downloading from each other.
// ---------------------------------------------------------------------------

use diphy_engine::listen;
use tokio::task::JoinHandle;

struct Engine {
    handle: JoinHandle<Summary>,
    port: Option<u16>,
    stop: watch::Sender<bool>,
    progress: watch::Receiver<Progress>,
    _peers: mpsc::Sender<SocketAddr>,
}

fn place_full_data(t: &Torrent, out: &Path) {
    let root = out.join(diphy_engine::storage::sanitize_component(&t.meta.info.name));
    let mut offset = 0usize;
    for (path, len) in FILES {
        let mut p = root.clone();
        for c in path.split('/') {
            p.push(diphy_engine::storage::sanitize_component(c));
        }
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, &t.data[offset..offset + *len as usize]).unwrap();
        offset += *len as usize;
    }
}

fn start_engine(
    t: &Torrent,
    out: &Path,
    id: [u8; 20],
    seed: bool,
    listen_on: bool,
    peers: &[SocketAddr],
) -> Engine {
    start_engine_with(t, out, id, seed, listen_on, peers, |c| c)
}

fn start_engine_with(
    t: &Torrent,
    out: &Path,
    id: [u8; 20],
    seed: bool,
    listen_on: bool,
    peers: &[SocketAddr],
    tweak: impl FnOnce(EngineConfig) -> EngineConfig,
) -> Engine {
    let (peer_tx, peer_rx) = mpsc::channel(64);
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
    let cfg = tweak(EngineConfig {
        seed,
        choke_interval: Duration::from_millis(500),
        ..test_cfg()
    });
    let meta = t.meta.clone();
    let out = out.to_path_buf();
    let handle = tokio::spawn(async move {
        download(&meta, &out, id, cfg, peer_rx, stop_rx, prog_tx, listeners)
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

async fn wait_complete(e: &mut Engine, secs: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    loop {
        {
            let p = e.progress.borrow();
            if p.total_pieces > 0 && p.have_pieces == p.total_pieces {
                return;
            }
        }
        tokio::select! {
            r = e.progress.changed() => if r.is_err() { return },
            _ = tokio::time::sleep_until(deadline) => panic!("not complete in time: {:?}", *e.progress.borrow()),
        }
    }
}

async fn stop(e: Engine) -> Summary {
    let _ = e.stop.send(true);
    tokio::time::timeout(Duration::from_secs(20), e.handle)
        .await
        .expect("engine didn't stop")
        .unwrap()
}

fn local(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leech_downloads_from_our_seed_over_incoming_connection() {
    let t = make_torrent("seed incoming");
    let total = t.meta.info.total_length();
    let (dir_a, dir_b) = (temp_dir("seedA"), temp_dir("leechB"));
    place_full_data(&t, &dir_a);
    let mut a = start_engine(&t, &dir_a, *b"-DP0010-AAAAAAAAAAAA", true, true, &[]);
    // B dials A: A serves over an *incoming* connection.
    let mut b = start_engine(
        &t,
        &dir_b,
        *b"-DP0010-BBBBBBBBBBBB",
        false,
        false,
        &[local(a.port.unwrap())],
    );
    wait_complete(&mut b, 30).await;
    let sb = stop(b).await;
    assert!(sb.complete);
    assert_files_match(&t, &sb.path);
    wait_complete(&mut a, 1).await;
    let sa = stop(a).await;
    assert!(
        sa.uploaded >= total,
        "seed uploaded only {} of {total}",
        sa.uploaded
    );
    std::fs::remove_dir_all(&dir_a).unwrap();
    std::fs::remove_dir_all(&dir_b).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_seed_uploads_over_outgoing_connection() {
    let t = make_torrent("seed outgoing");
    let (dir_a, dir_b) = (temp_dir("seedA2"), temp_dir("leechB2"));
    place_full_data(&t, &dir_a);
    // B only listens; A learns B's address and dials it.
    let mut b = start_engine(&t, &dir_b, *b"-DP0010-BBBBBBBBBBB2", false, true, &[]);
    let a = start_engine(
        &t,
        &dir_a,
        *b"-DP0010-AAAAAAAAAAA2",
        true,
        false,
        &[local(b.port.unwrap())],
    );
    wait_complete(&mut b, 30).await;
    let sb = stop(b).await;
    assert!(sb.complete);
    assert_files_match(&t, &sb.path);
    assert!(stop(a).await.uploaded > 0);
    std::fs::remove_dir_all(&dir_a).unwrap();
    std::fs::remove_dir_all(&dir_b).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pieces_relay_through_a_downloading_peer() {
    // A (seed) -> B (downloading, seeds afterwards) -> C. C never talks to A,
    // so everything C gets, B must have re-uploaded as it arrived. PEX is
    // off here: with it, B would (correctly) tell C about A.
    let t = make_torrent("relay");
    let (dir_a, dir_b, dir_c) = (temp_dir("relayA"), temp_dir("relayB"), temp_dir("relayC"));
    place_full_data(&t, &dir_a);
    let a = start_engine_with(&t, &dir_a, *b"-DP0010-AAAAAAAAAAA3", true, true, &[], |c| {
        EngineConfig { pex: false, ..c }
    });
    let mut b = start_engine_with(
        &t,
        &dir_b,
        *b"-DP0010-BBBBBBBBBBB3",
        true,
        true,
        &[local(a.port.unwrap())],
        |c| EngineConfig { pex: false, ..c },
    );
    let mut c = start_engine_with(
        &t,
        &dir_c,
        *b"-DP0010-CCCCCCCCCCC3",
        false,
        false,
        &[local(b.port.unwrap())],
        |c| EngineConfig { pex: false, ..c },
    );
    wait_complete(&mut c, 40).await;
    let sc = stop(c).await;
    assert!(sc.complete);
    assert_files_match(&t, &sc.path);
    wait_complete(&mut b, 10).await;
    let sb = stop(b).await;
    assert!(
        sb.uploaded >= t.meta.info.total_length(),
        "B relayed only {}",
        sb.uploaded
    );
    let _ = stop(a).await;
    for d in [dir_a, dir_b, dir_c] {
        std::fs::remove_dir_all(&d).unwrap();
    }
}

/// A raw client talking to our seed, to check it serves correctly and
/// disconnects abusive requests.
async fn raw_leecher(t: &Torrent, port: u16) -> (TcpStream, Vec<u8>) {
    raw_leecher_ext(t, port, false).await
}

async fn raw_leecher_ext(t: &Torrent, port: u16, extensions: bool) -> (TcpStream, Vec<u8>) {
    let mut s = TcpStream::connect(local(port)).await.unwrap();
    let ih: [u8; 20] = t.meta.info_hash.as_bytes().try_into().unwrap();
    // A unique peer id per connection: the seed rejects duplicates.
    let mut id = *b"-XX0001-rawleecher00";
    getrandom::fill(&mut id[8..]).unwrap();
    let mut hs_out = Handshake::new(ih, id);
    if extensions {
        hs_out = hs_out.with_extensions();
    }
    s.write_all(&hs_out.encode()).await.unwrap();
    let mut hs = [0u8; 68];
    s.read_exact(&mut hs).await.unwrap();
    assert_eq!(&hs[28..48], &ih);
    (s, Vec::new())
}

async fn next_msg(s: &mut TcpStream, buf: &mut Vec<u8>) -> Option<Message> {
    let mut tmp = [0u8; 32 * 1024];
    loop {
        if let Ok(Some((m, used))) = decode_frame(buf, 1 << 20) {
            buf.drain(..used);
            return Some(m);
        }
        match tokio::time::timeout(Duration::from_secs(5), s.read(&mut tmp)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return None,
            Ok(Ok(n)) => buf.extend_from_slice(&tmp[..n]),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_serves_valid_requests_and_drops_abusive_ones() {
    let t = make_torrent("serve");
    let dir = temp_dir("serve");
    place_full_data(&t, &dir);
    let mut a = start_engine(&t, &dir, *b"-DP0010-AAAAAAAAAAA4", true, true, &[]);
    wait_complete(&mut a, 10).await;
    let port = a.port.unwrap();
    let n = t.meta.info.num_pieces() as u32;

    // Valid exchange: bitfield first, unchoke after interest, correct data.
    let (mut s, mut buf) = raw_leecher(&t, port).await;
    match next_msg(&mut s, &mut buf).await {
        Some(Message::Bitfield(b)) => assert_eq!(Bitfield::from_bytes(&b, n).unwrap().count(), n),
        other => panic!("expected bitfield first, got {other:?}"),
    }
    // A request while choked is ignored, not answered.
    s.write_all(
        &Message::Request {
            index: 0,
            begin: 0,
            length: 16384,
        }
        .encode(),
    )
    .await
    .unwrap();
    s.write_all(&Message::Interested.encode()).await.unwrap();
    loop {
        match next_msg(&mut s, &mut buf).await {
            Some(Message::Unchoke) => break,
            Some(Message::Piece { .. }) => panic!("served a request sent while choked"),
            Some(_) => {}
            None => panic!("no unchoke"),
        }
    }
    let begin = 16384u32;
    s.write_all(
        &Message::Request {
            index: 3,
            begin,
            length: 16384,
        }
        .encode(),
    )
    .await
    .unwrap();
    loop {
        match next_msg(&mut s, &mut buf).await {
            Some(Message::Piece {
                index,
                begin: b,
                data,
            }) => {
                assert_eq!((index, b), (3, begin));
                let off = (3 * PIECE + begin as u64) as usize;
                assert!(data == t.data[off..off + 16384], "served wrong bytes");
                break;
            }
            Some(_) => {}
            None => panic!("request not served"),
        }
    }

    // Abusive requests close the connection.
    for bad in [
        Message::Request {
            index: n + 5,
            begin: 0,
            length: 16384,
        },
        Message::Request {
            index: 0,
            begin: 0,
            length: 1 << 20,
        },
        Message::Request {
            index: n - 1,
            begin: 0,
            length: 16384 * 4,
        },
    ] {
        let (mut s, mut buf) = raw_leecher(&t, port).await;
        s.write_all(&Message::Interested.encode()).await.unwrap();
        loop {
            match next_msg(&mut s, &mut buf).await {
                Some(Message::Unchoke) => break,
                Some(_) => {}
                None => panic!("no unchoke"),
            }
        }
        s.write_all(&bad.encode()).await.unwrap();
        loop {
            match next_msg(&mut s, &mut buf).await {
                None => break, // disconnected: good
                Some(Message::Piece { .. }) => panic!("served abusive request {bad:?}"),
                Some(_) => {}
            }
        }
    }
    let sa = stop(a).await;
    assert!(sa.uploaded >= 16384);
    std::fs::remove_dir_all(&dir).unwrap();
}

// ---------------------------------------------------------------------------
// PEX (BEP 11)
// ---------------------------------------------------------------------------

/// Wait until `cond` holds for the engine's progress.
async fn wait_for(e: &mut Engine, secs: u64, what: &str, cond: impl Fn(&Progress) -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    loop {
        if cond(&e.progress.borrow()) {
            return;
        }
        tokio::select! {
            r = e.progress.changed() => if r.is_err() { panic!("engine stopped while waiting for {what}") },
            _ = tokio::time::sleep_until(deadline) => panic!("timed out waiting for {what}: {:?}", *e.progress.borrow()),
        }
    }
}

/// A seeds; B and C each only know A. A's upload is throttled so the
/// downloads overlap several PEX rounds.
async fn pex_swarm(private: bool) -> (Summary, Summary, Summary, Torrent, [PathBuf; 3]) {
    let t = make_torrent_opts(if private { "pex private" } else { "pex public" }, private);
    let dirs = [temp_dir("pexA"), temp_dir("pexB"), temp_dir("pexC")];
    place_full_data(&t, &dirs[0]);
    let a = start_engine_with(
        &t,
        &dirs[0],
        *b"-DP0010-PEXAAAAAAAAA",
        true,
        true,
        &[],
        |c| EngineConfig {
            max_upload_rate: Some(512 * 1024),
            ..c
        },
    );
    let a_addr = local(a.port.unwrap());
    let mut b = start_engine(
        &t,
        &dirs[1],
        *b"-DP0010-PEXBBBBBBBBB",
        true,
        true,
        &[a_addr],
    );
    let mut c = start_engine(
        &t,
        &dirs[2],
        *b"-DP0010-PEXCCCCCCCCC",
        true,
        true,
        &[a_addr],
    );
    if private {
        wait_complete(&mut b, 40).await;
        wait_complete(&mut c, 40).await;
        // Give PEX every chance to (wrongly) happen.
        tokio::time::sleep(Duration::from_secs(2)).await;
    } else {
        wait_for(&mut b, 20, "B to learn a peer via PEX", |p| {
            p.pex_learned >= 1
        })
        .await;
        wait_for(&mut c, 20, "C to learn a peer via PEX", |p| {
            p.pex_learned >= 1
        })
        .await;
        wait_complete(&mut b, 40).await;
        wait_complete(&mut c, 40).await;
    }
    let sb = stop(b).await;
    let sc = stop(c).await;
    let sa = stop(a).await;
    (sa, sb, sc, t, dirs)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pex_lets_peers_find_each_other() {
    let (_, sb, sc, t, dirs) = pex_swarm(false).await;
    assert!(sb.complete && sc.complete);
    assert!(
        sb.pex_learned >= 1 && sc.pex_learned >= 1,
        "B {} C {}",
        sb.pex_learned,
        sc.pex_learned
    );
    // A is a seed, so anything B or C uploaded went to the other one: they
    // really connected to each other through what PEX told them.
    assert!(
        sb.uploaded + sc.uploaded > 0,
        "B and C never exchanged data"
    );
    assert_files_match(&t, &sb.path);
    assert_files_match(&t, &sc.path);
    for d in dirs {
        std::fs::remove_dir_all(&d).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_torrents_never_use_pex() {
    let (_, sb, sc, t, dirs) = pex_swarm(true).await;
    assert!(sb.complete && sc.complete);
    assert_eq!(
        (sb.pex_learned, sc.pex_learned),
        (0, 0),
        "BEP 27: no PEX on private torrents"
    );
    assert_files_match(&t, &sc.path);
    for d in dirs {
        std::fs::remove_dir_all(&d).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extension_handshake_contents() {
    for private in [false, true] {
        let t = make_torrent_opts(if private { "ext private" } else { "ext public" }, private);
        let dir = temp_dir("ext");
        place_full_data(&t, &dir);
        let mut a = start_engine(&t, &dir, *b"-DP0010-EXTAAAAAAAAA", true, true, &[]);
        wait_complete(&mut a, 10).await;
        let port = a.port.unwrap();

        // A client that supports extensions gets our extension handshake.
        let (mut s, mut buf) = raw_leecher_ext(&t, port, true).await;
        let mut ext = None;
        for _ in 0..5 {
            match next_msg(&mut s, &mut buf).await {
                Some(Message::Extended { id: 0, payload }) => {
                    ext = Some(diphy_peer::ExtHandshake::decode(&payload).unwrap());
                    break;
                }
                Some(_) => {}
                None => break,
            }
        }
        let ext = ext.expect("no extension handshake");
        assert_eq!(ext.listen_port, Some(port));
        assert_eq!(
            ext.ut_pex.is_some(),
            !private,
            "ut_pex offered only for public torrents"
        );

        // A client without the extension bit never gets message 20.
        let (mut s, mut buf) = raw_leecher_ext(&t, port, false).await;
        s.write_all(&Message::Interested.encode()).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(500), next_msg(&mut s, &mut buf)).await
            {
                Ok(Some(Message::Extended { .. })) => {
                    panic!("sent an extension message to a non-extension peer")
                }
                Ok(None) => break,
                _ => {}
            }
        }
        stop(a).await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_dialling_each_other_still_transfer() {
    // Two peers that dial each other at the same moment may get two TCP
    // connections and must close one. The tie-break rule itself is tested
    // exhaustively in `session::tests`; this checks the whole path works
    // end to end (the exact race is too timing-dependent to force here).
    let t = make_torrent("simultaneous");
    for round in 0..5 {
        let (dir_a, dir_b) = (temp_dir("simA"), temp_dir("simB"));
        place_full_data(&t, &dir_a);
        // A long retry delay, so a wrong tie-break (both connections
        // closed) can't be rescued by simply reconnecting.
        let nopex = |c| EngineConfig {
            pex: false,
            retry_backoff: Duration::from_secs(60),
            ..c
        };
        let (la, pa) = listen::bind(0, 1).unwrap();
        let (lb, pb) = listen::bind(0, 1).unwrap();
        // Ids chosen so either ordering of the tie-break is exercised.
        let (ida, idb) = if round % 2 == 0 {
            (*b"-DP0010-SIMAAAAAAAA1", *b"-DP0010-SIMBBBBBBBB1")
        } else {
            (*b"-DP0010-SIMZZZZZZZZ1", *b"-DP0010-SIMBBBBBBBB1")
        };
        let start = |dir: PathBuf, id: [u8; 20], seed: bool, l, other: u16| {
            let (peer_tx, peer_rx) = mpsc::channel(4);
            peer_tx.try_send(local(other)).unwrap();
            let (stop, stop_rx) = watch::channel(false);
            let (prog_tx, progress) = watch::channel(Progress::default());
            let meta = t.meta.clone();
            let cfg = nopex(EngineConfig { seed, ..test_cfg() });
            let handle = tokio::spawn(async move {
                download(&meta, &dir, id, cfg, peer_rx, stop_rx, prog_tx, l)
                    .await
                    .unwrap()
            });
            Engine {
                handle,
                port: None,
                stop,
                progress,
                _peers: peer_tx,
            }
        };
        let a = start(dir_a.clone(), ida, true, la, pb);
        let mut b = start(dir_b.clone(), idb, false, lb, pa);
        wait_complete(&mut b, 20).await;
        let sb = stop(b).await;
        assert!(sb.complete, "round {round}: {sb:?}");
        stop(a).await;
        std::fs::remove_dir_all(&dir_a).unwrap();
        std::fs::remove_dir_all(&dir_b).unwrap();
    }
}
