//! Magnet links end to end: metadata from peers (BEP 9), lying peers, the
//! DHT handshake bit and `port` message, and a download that starts from
//! nothing but an info hash, with peers found through a local DHT.

use bencode::Value;
use diphy_core::Metainfo;
use diphy_dht::{Dht, DhtConfig};
use diphy_engine::{
    DhtLink, EngineConfig, MetadataConfig, MetadataProgress, Progress, Summary, download,
    fetch_metadata, listen,
};
use diphy_peer::ext::{ExtHandshake, OUR_UT_METADATA_ID};
use diphy_peer::message::decode_frame;
use diphy_peer::metadata::MetadataMsg;
use diphy_peer::{Handshake, Message, OurExtensions};
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

const PIECE: u64 = 32 * 1024;

struct Torrent {
    meta: Metainfo,
    data: Arc<Vec<u8>>,
}

/// A multi-file torrent whose info dict is several metadata pieces long
/// (lots of files with long names), so piece assembly is exercised.
fn make_torrent(name: &str, private: bool) -> Torrent {
    let sizes: Vec<u64> = (0..450u64).map(|i| 500 + (i * 373) % 4000).collect();
    let total: u64 = sizes.iter().sum();
    let data: Vec<u8> = (0..total).map(|i| ((i * 31 + 7) >> 3) as u8).collect();
    let pieces: Vec<u8> = data
        .chunks(PIECE as usize)
        .flat_map(|c| <[u8; 20]>::from(Sha1::digest(c)))
        .collect();
    let files = Value::List(
        sizes
            .iter()
            .enumerate()
            .map(|(i, len)| {
                let mut d = BTreeMap::new();
                d.insert(b"length".to_vec(), Value::Int(*len as i64));
                let long = format!("file number {i:03} with a deliberately long name to grow the info dictionary.bin");
                d.insert(
                    b"path".to_vec(),
                    Value::List(vec![Value::from("dir"), Value::from(long.as_str())]),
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
    assert!(
        meta.info_bytes.len() > 3 * 16384,
        "want a multi-piece info dict"
    );
    Torrent {
        meta,
        data: Arc::new(data),
    }
}

fn hash(t: &Torrent) -> [u8; 20] {
    t.meta.info_hash.as_bytes().try_into().unwrap()
}

fn temp_dir(tag: &str) -> PathBuf {
    let mut r = [0u8; 8];
    getrandom::fill(&mut r).unwrap();
    let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
    let d = std::env::temp_dir().join(format!("diphy-magnet-{tag}-{hex}"));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn place_full_data(t: &Torrent, out: &Path) {
    let root = out.join(&t.meta.info.name);
    for f in &t.meta.info.files {
        let mut p = root.clone();
        for c in &f.path {
            p.push(c);
        }
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let start = f.offset as usize;
        std::fs::write(&p, &t.data[start..start + f.length as usize]).unwrap();
    }
}

fn assert_files_match(t: &Torrent, root: &Path) {
    for f in &t.meta.info.files {
        let mut p = root.to_path_buf();
        for c in &f.path {
            p.push(c);
        }
        let got = std::fs::read(&p).unwrap();
        let start = f.offset as usize;
        assert!(
            got == t.data[start..start + f.length as usize],
            "{}",
            p.display()
        );
    }
}

fn local(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn test_cfg() -> EngineConfig {
    EngineConfig {
        connect_timeout: Duration::from_secs(2),
        handshake_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(5),
        retry_backoff: Duration::from_millis(300),
        resume_save_interval: Duration::from_millis(500),
        choke_interval: Duration::from_millis(500),
        ..EngineConfig::default()
    }
}

fn metadata_cfg() -> MetadataConfig {
    MetadataConfig {
        connect_timeout: Duration::from_secs(2),
        handshake_timeout: Duration::from_secs(2),
        peer_timeout: Duration::from_secs(5),
        retry_after: Duration::from_millis(300),
        ..MetadataConfig::default()
    }
}

struct Engine {
    handle: tokio::task::JoinHandle<Summary>,
    port: u16,
    stop: watch::Sender<bool>,
    progress: watch::Receiver<Progress>,
    _peers: mpsc::Sender<SocketAddr>,
}

/// One of our engines seeding `t`, listening on a local port.
fn seed(t: &Torrent, dir: &Path, id: [u8; 20], dht: Option<DhtLink>) -> Engine {
    place_full_data(t, dir);
    let (peer_tx, peer_rx) = mpsc::channel(64);
    let (stop, stop_rx) = watch::channel(false);
    let (prog_tx, progress) = watch::channel(Progress::default());
    let (listeners, port) = listen::bind(0, 1).unwrap();
    let cfg = EngineConfig {
        seed: true,
        dht,
        ..test_cfg()
    };
    let meta = t.meta.clone();
    let dir = dir.to_path_buf();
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

async fn wait_seeding(e: &mut Engine) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while e.progress.borrow().phase != diphy_engine::Phase::Seeding {
        tokio::select! {
            r = e.progress.changed() => r.unwrap(),
            _ = tokio::time::sleep_until(deadline) => panic!("seed never started seeding"),
        }
    }
    // The first report as a seed already counts everything it has.
    let p = e.progress.borrow();
    assert!(
        p.total_bytes > 0 && p.bytes_have == p.total_bytes,
        "a seed reported {} of {} bytes",
        p.bytes_have,
        p.total_bytes
    );
}

async fn stop(e: Engine) -> Summary {
    let _ = e.stop.send(true);
    tokio::time::timeout(Duration::from_secs(20), e.handle)
        .await
        .expect("engine didn't stop")
        .unwrap()
}

async fn fetch(
    t: &Torrent,
    peers: &[SocketAddr],
    cfg: MetadataConfig,
) -> (Option<diphy_engine::FetchedMetadata>, MetadataProgress) {
    let (tx, mut rx) = mpsc::channel(64);
    for p in peers {
        tx.send(*p).await.unwrap();
    }
    // No more peers will come: the fetch must end once all were tried.
    drop(tx);
    let (_stop_tx, stop_rx) = watch::channel(false);
    let (ptx, prx) = watch::channel(MetadataProgress::default());
    let got = tokio::time::timeout(
        Duration::from_secs(30),
        fetch_metadata(
            hash(t),
            *b"-DP0010-fetcher00000",
            cfg,
            &mut rx,
            stop_rx,
            Some(ptx),
        ),
    )
    .await
    .expect("metadata fetch hung");
    let p = prx.borrow().clone();
    (got, p)
}

// ---- tests ------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metadata_from_our_seed_then_full_download() {
    let t = make_torrent("magnet e2e", false);
    let dir_a = temp_dir("seed");
    let mut a = seed(&t, &dir_a, *b"-DP0010-SEEDAAAAAAAA", None);
    wait_seeding(&mut a).await;

    let (got, p) = fetch(&t, &[local(a.port)], metadata_cfg()).await;
    let got = got.expect("no metadata");
    assert_eq!(&got.info_bytes[..], &t.meta.info_bytes[..]);
    assert_eq!(got.from, local(a.port));
    assert_eq!(p.size, Some(t.meta.info_bytes.len() as u64));

    // Build the torrent from the fetched bytes and download it.
    let m = Metainfo::from_info_bytes(&got.info_bytes, vec![]).unwrap();
    assert_eq!(m.info_hash, t.meta.info_hash);
    let dir_b = temp_dir("leech");
    let (peer_tx, peer_rx) = mpsc::channel(64);
    for p in got.peers {
        peer_tx.send(p).await.unwrap();
    }
    let (_stop_tx, stop_rx) = watch::channel(false);
    let (prog_tx, _prog) = watch::channel(Progress::default());
    let summary = tokio::time::timeout(
        Duration::from_secs(60),
        download(
            &m,
            &dir_b,
            *b"-DP0010-LEECHBBBBBBB",
            test_cfg(),
            peer_rx,
            stop_rx,
            prog_tx,
            vec![],
        ),
    )
    .await
    .expect("download hung")
    .unwrap();
    assert!(summary.complete);
    assert_files_match(&t, &summary.path);
    stop(a).await;
    std::fs::remove_dir_all(&dir_a).unwrap();
    std::fs::remove_dir_all(&dir_b).unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Liar {
    /// Valid-looking pieces with the wrong content (hash mismatch).
    WrongBytes,
    /// Claims a different total_size in data messages.
    WrongTotal,
    /// Rejects every request.
    Rejects,
    /// No extension protocol at all.
    NoExtensions,
    /// Advertises a 1 GiB info dict.
    Huge,
    /// Sends ut_metadata without metadata_size (doesn't have it yet).
    NoSize,
    /// Accepts the connection and then says nothing.
    Silent,
    /// Sends pieces of the wrong length.
    ShortPiece,
}

async fn liar(t: &Torrent, mode: Liar) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ih = hash(t);
    let size = t.meta.info_bytes.len() as u64;
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            tokio::spawn(serve_liar(s, ih, size, mode));
        }
    });
    addr
}

async fn serve_liar(mut s: TcpStream, ih: [u8; 20], size: u64, mode: Liar) {
    let mut hs = [0u8; 68];
    if s.read_exact(&mut hs).await.is_err() {
        return;
    }
    let mut id = *b"-LI0001-liar00000000";
    getrandom::fill(&mut id[8..]).unwrap();
    let mut ours = Handshake::new(ih, id);
    if !matches!(mode, Liar::NoExtensions) {
        ours = ours.with_extensions();
    }
    if s.write_all(&ours.encode()).await.is_err() {
        return;
    }
    if matches!(mode, Liar::Silent) {
        tokio::time::sleep(Duration::from_secs(60)).await;
        return;
    }
    if matches!(mode, Liar::NoExtensions) {
        let _ = s.write_all(&Message::Unchoke.encode()).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        return;
    }
    let claimed = match mode {
        Liar::Huge => Some(1 << 30),
        Liar::NoSize => None,
        _ => Some(size),
    };
    let ext = ExtHandshake::ours(&OurExtensions {
        ut_metadata: true,
        metadata_size: claimed,
        ..OurExtensions::default()
    });
    // Note: `ours` puts metadata_size only when given; NoSize leaves it out.
    if s.write_all(
        &Message::Extended {
            id: 0,
            payload: ext,
        }
        .encode(),
    )
    .await
    .is_err()
    {
        return;
    }
    let mut buf = Vec::new();
    let mut tmp = [0u8; 16384];
    let mut their_id = None;
    loop {
        let msg = loop {
            if let Ok(Some((m, used))) = decode_frame(&buf, 1 << 20) {
                buf.drain(..used);
                break m;
            }
            match s.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
        };
        let Message::Extended { id, payload } = msg else {
            continue;
        };
        if id == 0 {
            their_id = ExtHandshake::decode(&payload)
                .ok()
                .and_then(|h| h.ut_metadata);
            continue;
        }
        let (Some(their), Ok(MetadataMsg::Request { piece })) =
            (their_id, MetadataMsg::decode(&payload))
        else {
            continue;
        };
        let start = piece as u64 * 16384;
        let len = (size - start.min(size)).min(16384) as usize;
        let reply = match mode {
            Liar::Rejects => MetadataMsg::Reject { piece },
            Liar::WrongTotal => MetadataMsg::Data {
                piece,
                total_size: size + 1,
                data: vec![b'x'; len],
            },
            Liar::ShortPiece => MetadataMsg::Data {
                piece,
                total_size: size,
                data: vec![b'x'; len.saturating_sub(1)],
            },
            _ => MetadataMsg::Data {
                piece,
                total_size: size,
                data: vec![b'x'; len], // wrong content, right shape
            },
        };
        if s.write_all(
            &Message::Extended {
                id: their,
                payload: reply.encode(),
            }
            .encode(),
        )
        .await
        .is_err()
        {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn liars_cant_poison_the_metadata() {
    let t = make_torrent("magnet liars", false);
    let mut peers = Vec::new();
    for mode in [
        Liar::WrongBytes,
        Liar::WrongTotal,
        Liar::Rejects,
        Liar::NoExtensions,
        Liar::Huge,
        Liar::NoSize,
        Liar::Silent,
        Liar::ShortPiece,
    ] {
        peers.push(liar(&t, mode).await);
    }
    // Only liars: no metadata, and the fetch gives up once everyone has
    // had their attempts (instead of hanging).
    let cfg = MetadataConfig {
        max_attempts: 2,
        ..metadata_cfg()
    };
    let (got, p) = fetch(&t, &peers, cfg.clone()).await;
    assert!(got.is_none(), "accepted metadata from liars");
    assert!(p.bad_metadata >= 3, "{p:?}");

    // With one honest seed among them, we get the real thing.
    let dir = temp_dir("liars");
    let mut a = seed(&t, &dir, *b"-DP0010-HONESTSEED00", None);
    wait_seeding(&mut a).await;
    peers.insert(3, local(a.port));
    let (got, _) = fetch(&t, &peers, cfg).await;
    let got = got.expect("honest seed not used");
    assert_eq!(&got.info_bytes[..], &t.meta.info_bytes[..]);
    assert_eq!(got.from, local(a.port));
    stop(a).await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Raw client: handshake (optionally with the DHT bit), then read until
/// the seed's extension handshake.
async fn raw_client(
    t: &Torrent,
    port: u16,
    dht: bool,
) -> (TcpStream, Vec<u8>, Handshake, Vec<Message>) {
    let mut s = TcpStream::connect(local(port)).await.unwrap();
    let mut id = *b"-XX0001-raw000000000";
    getrandom::fill(&mut id[8..]).unwrap();
    let mut hs = Handshake::new(hash(t), id).with_extensions();
    if dht {
        hs = hs.with_dht();
    }
    s.write_all(&hs.encode()).await.unwrap();
    let mut b = [0u8; 68];
    s.read_exact(&mut b).await.unwrap();
    let remote = Handshake::decode(&b).unwrap();
    let ext = ExtHandshake::ours(&OurExtensions {
        ut_metadata: true,
        ..OurExtensions::default()
    });
    s.write_all(
        &Message::Extended {
            id: 0,
            payload: ext,
        }
        .encode(),
    )
    .await
    .unwrap();
    let mut buf = Vec::new();
    let mut msgs = Vec::new();
    // Collect the first few messages (bitfield, extension handshake, port).
    let deadline = tokio::time::Instant::now() + Duration::from_millis(800);
    let mut tmp = [0u8; 32 * 1024];
    while tokio::time::Instant::now() < deadline {
        while let Ok(Some((m, used))) = decode_frame(&buf, 1 << 20) {
            buf.drain(..used);
            msgs.push(m);
        }
        match tokio::time::timeout(Duration::from_millis(200), s.read(&mut tmp)).await {
            Ok(Ok(0)) | Ok(Err(_)) => break,
            Ok(Ok(n)) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => {}
        }
    }
    (s, buf, remote, msgs)
}

async fn read_msg(s: &mut TcpStream, buf: &mut Vec<u8>) -> Option<Message> {
    let mut tmp = [0u8; 32 * 1024];
    loop {
        if let Ok(Some((m, used))) = decode_frame(buf, 1 << 20) {
            buf.drain(..used);
            return Some(m);
        }
        match tokio::time::timeout(Duration::from_secs(3), s.read(&mut tmp)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return None,
            Ok(Ok(n)) => buf.extend_from_slice(&tmp[..n]),
        }
    }
}

fn ext_handshake(msgs: &[Message]) -> Option<ExtHandshake> {
    msgs.iter().find_map(|m| match m {
        Message::Extended { id: 0, payload } => ExtHandshake::decode(payload).ok(),
        _ => None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dht_bit_port_messages_and_private_torrents() {
    for private in [false, true] {
        let t = make_torrent(if private { "dht private" } else { "dht public" }, private);
        let dir = temp_dir("dhtbit");
        let (nodes_tx, mut nodes_rx) = mpsc::unbounded_channel();
        let link = DhtLink {
            port: 7001,
            nodes: nodes_tx,
        };
        let mut a = seed(&t, &dir, *b"-DP0010-DHTBITAAAAAA", Some(link));
        wait_seeding(&mut a).await;

        let (mut s, _buf, remote, msgs) = raw_client(&t, a.port, true).await;
        let ext = ext_handshake(&msgs).expect("no extension handshake");
        let sent_port = msgs.iter().any(|m| matches!(m, Message::Port(7001)));
        if private {
            // BEP 27: no DHT, no PEX, and no metadata for magnet links.
            assert!(!remote.supports_dht(), "private torrent advertised DHT");
            assert!(!sent_port, "private torrent sent a port message");
            assert_eq!(
                (ext.ut_pex, ext.ut_metadata, ext.metadata_size),
                (None, None, None)
            );
        } else {
            assert!(remote.supports_dht());
            assert!(sent_port, "no port message: {msgs:?}");
            assert_eq!(ext.ut_metadata, Some(OUR_UT_METADATA_ID));
            assert_eq!(ext.metadata_size, Some(t.meta.info_bytes.len() as u64));
        }
        // Our port message reaches the DHT (public torrents only).
        s.write_all(&Message::Port(9999).encode()).await.unwrap();
        s.write_all(&Message::Port(0).encode()).await.unwrap(); // ignored
        let got = tokio::time::timeout(Duration::from_secs(2), nodes_rx.recv()).await;
        if private {
            assert!(
                got.is_err() || got.unwrap().is_none(),
                "private torrent fed the DHT"
            );
        } else {
            assert_eq!(got.unwrap(), Some(local(9999)));
        }
        stop(a).await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_serves_metadata_pieces_and_limits_requests() {
    let t = make_torrent("serve metadata", false);
    let dir = temp_dir("servemeta");
    let mut a = seed(&t, &dir, *b"-DP0010-METASERVE000", None);
    wait_seeding(&mut a).await;
    let (mut s, mut buf, _, msgs) = raw_client(&t, a.port, false).await;
    let ext = ext_handshake(&msgs).unwrap();
    let their = ext.ut_metadata.unwrap();
    let size = ext.metadata_size.unwrap();
    let n = size.div_ceil(16384) as u32;

    // Ask for every piece; the reassembled bytes hash to the info hash.
    let mut info = vec![0u8; size as usize];
    for piece in 0..n {
        let req = MetadataMsg::Request { piece }.encode();
        s.write_all(
            &Message::Extended {
                id: their,
                payload: req,
            }
            .encode(),
        )
        .await
        .unwrap();
    }
    let mut got = 0;
    while got < n {
        match read_msg(&mut s, &mut buf)
            .await
            .expect("connection dropped")
        {
            Message::Extended { id, payload } if id == OUR_UT_METADATA_ID => {
                let MetadataMsg::Data {
                    piece,
                    total_size,
                    data,
                } = MetadataMsg::decode(&payload).unwrap()
                else {
                    panic!("expected data");
                };
                assert_eq!(total_size, size);
                let start = piece as usize * 16384;
                info[start..start + data.len()].copy_from_slice(&data);
                got += 1;
            }
            _ => {}
        }
    }
    let digest: [u8; 20] = Sha1::digest(&info).into();
    assert_eq!(digest, hash(&t));

    // A piece past the end: rejected, connection stays up.
    let req = MetadataMsg::Request { piece: n + 5 }.encode();
    s.write_all(
        &Message::Extended {
            id: their,
            payload: req,
        }
        .encode(),
    )
    .await
    .unwrap();
    let mut rejected = false;
    while let Some(m) = read_msg(&mut s, &mut buf).await {
        if let Message::Extended {
            id: OUR_UT_METADATA_ID,
            payload,
        } = m
        {
            assert_eq!(
                MetadataMsg::decode(&payload).unwrap(),
                MetadataMsg::Reject { piece: n + 5 }
            );
            rejected = true;
            break;
        }
    }
    assert!(rejected);
    // Endless requests: after a generous allowance, only rejects.
    for _ in 0..(3 * n + 20) {
        let req = MetadataMsg::Request { piece: 0 }.encode();
        s.write_all(
            &Message::Extended {
                id: their,
                payload: req,
            }
            .encode(),
        )
        .await
        .unwrap();
    }
    let (mut data, mut rejects) = (0, 0);
    while data + rejects < 3 * n + 20 {
        match read_msg(&mut s, &mut buf).await {
            Some(Message::Extended {
                id: OUR_UT_METADATA_ID,
                payload,
            }) => match MetadataMsg::decode(&payload).unwrap() {
                MetadataMsg::Data { .. } => data += 1,
                MetadataMsg::Reject { .. } => rejects += 1,
                other => panic!("{other:?}"),
            },
            Some(_) => {}
            None => break,
        }
    }
    assert!(data <= n + 8 + 1, "served {data} pieces to a flood");
    assert!(rejects > 0);
    stop(a).await;
    std::fs::remove_dir_all(&dir).unwrap();
}

fn dht_cfg(nodes: Vec<SocketAddr>) -> DhtConfig {
    let mut c = DhtConfig::new("127.0.0.1:0".parse().unwrap());
    c.routers = vec![];
    c.restrict_ips = false;
    c.nodes = nodes;
    c.query_timeout = Duration::from_millis(800);
    c.soft_timeout = Duration::from_millis(250);
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_download_with_peers_found_only_through_the_dht() {
    // A small DHT network.
    let first = Dht::start(dht_cfg(vec![])).await.unwrap();
    let mut net = vec![first.clone()];
    for _ in 0..11 {
        let d = Dht::start(dht_cfg(vec![first.local_addr()])).await.unwrap();
        assert!(d.wait_bootstrapped(Duration::from_secs(5)).await);
        net.push(d);
    }
    let t = make_torrent("trackerless", false);

    // The seed runs its own DHT node and announces itself.
    let seed_dht = Dht::start(dht_cfg(vec![first.local_addr()])).await.unwrap();
    assert!(seed_dht.wait_bootstrapped(Duration::from_secs(5)).await);
    let dir_a = temp_dir("dhtseed");
    let (nodes_tx, _nodes_rx) = mpsc::unbounded_channel();
    let mut a = seed(
        &t,
        &dir_a,
        *b"-DP0010-DHTSEEDAAAAA",
        Some(DhtLink {
            port: seed_dht.local_addr().port(),
            nodes: nodes_tx,
        }),
    );
    wait_seeding(&mut a).await;
    let announce = seed_dht.get_peers(hash(&t), Some(a.port));
    let report = announce.done.await.unwrap();
    assert!(report.announced >= 4, "{report:?}");

    // The downloader knows only the info hash and one DHT node.
    let my_dht = Dht::start(dht_cfg(vec![net[5].local_addr()]))
        .await
        .unwrap();
    assert!(my_dht.wait_bootstrapped(Duration::from_secs(5)).await);
    let (peer_tx, mut peer_rx) = mpsc::channel(64);
    let mut lookup = my_dht.get_peers(hash(&t), None);
    tokio::spawn(async move {
        while let Some(p) = lookup.peers.recv().await {
            if peer_tx.send(p).await.is_err() {
                return;
            }
        }
        // Keep the channel open, like the real client does between lookups.
        std::future::pending::<()>().await;
    });
    let (_stop_tx, stop_rx) = watch::channel(false);
    let fetched = tokio::time::timeout(
        Duration::from_secs(30),
        fetch_metadata(
            hash(&t),
            *b"-DP0010-DHTLEECHBBBB",
            metadata_cfg(),
            &mut peer_rx,
            stop_rx.clone(),
            None,
        ),
    )
    .await
    .expect("metadata fetch hung")
    .expect("no metadata");
    assert_eq!(fetched.from, local(a.port));
    let m = Metainfo::from_info_bytes(&fetched.info_bytes, vec![]).unwrap();
    let dir_b = temp_dir("dhtleech");
    let (tx2, rx2) = mpsc::channel(64);
    for p in fetched.peers {
        tx2.send(p).await.unwrap();
    }
    let (prog_tx, _p) = watch::channel(Progress::default());
    let summary = tokio::time::timeout(
        Duration::from_secs(60),
        download(
            &m,
            &dir_b,
            *b"-DP0010-DHTLEECHBBBB",
            test_cfg(),
            rx2,
            stop_rx,
            prog_tx,
            vec![],
        ),
    )
    .await
    .expect("download hung")
    .unwrap();
    assert!(summary.complete);
    assert_files_match(&t, &summary.path);
    stop(a).await;
    std::fs::remove_dir_all(&dir_a).unwrap();
    std::fs::remove_dir_all(&dir_b).unwrap();
}
