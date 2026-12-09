//! The multi-torrent client end to end: two clients on one machine, each
//! with one listening port for all its torrents.

use bencode::Value;
use diphy_client::router::Router;
use diphy_client::{Client, ClientConfig, ClientError, TorrentState, TorrentStatus};
use diphy_core::Metainfo;
use diphy_engine::{EngineConfig, listen};
use diphy_peer::mse::{self, CRYPTO_RC4};
use diphy_peer::{Encryption, Handshake};
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: u64 = 32 * 1024;

struct T {
    bytes: Vec<u8>,
    meta: Metainfo,
    data: Vec<u8>,
}

/// A multi-file torrent (so deletion has folders to deal with).
fn torrent(name: &str, seed: u64) -> T {
    let sizes = [300_000u64, 12_345, 0, 500_000];
    let names = ["a.bin", "sub/b.txt", "sub/empty", "sub/deeper/c.bin"];
    let total: u64 = sizes.iter().sum();
    let data: Vec<u8> = (0..total)
        .map(|i| ((i * 7 + seed * 13) >> 2) as u8)
        .collect();
    let pieces: Vec<u8> = data
        .chunks(PIECE as usize)
        .flat_map(|c| <[u8; 20]>::from(Sha1::digest(c)))
        .collect();
    let files = Value::List(
        sizes
            .iter()
            .zip(names)
            .map(|(len, path)| {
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
    let mut root = BTreeMap::new();
    root.insert(b"info".to_vec(), Value::Dict(info));
    let bytes = bencode::encode(&Value::Dict(root));
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    T { bytes, meta, data }
}

fn place(t: &T, dir: &Path) {
    for f in &t.meta.info.files {
        let mut p = dir.join(&t.meta.info.name);
        for c in &f.path {
            p.push(c);
        }
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let s = f.offset as usize;
        std::fs::write(&p, &t.data[s..s + f.length as usize]).unwrap();
    }
}

fn matches(t: &T, dir: &Path) -> bool {
    t.meta.info.files.iter().all(|f| {
        let mut p = dir.join(&t.meta.info.name);
        for c in &f.path {
            p.push(c);
        }
        let s = f.offset as usize;
        std::fs::read(&p).is_ok_and(|d| d == t.data[s..s + f.length as usize])
    })
}

fn temp_dir(tag: &str) -> PathBuf {
    let mut r = [0u8; 8];
    getrandom::fill(&mut r).unwrap();
    let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
    let d = std::env::temp_dir().join(format!("diphy-client-{tag}-{hex}"));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn config(root: &Path) -> ClientConfig {
    let mut c = ClientConfig::new(root.join("state"), root.join("downloads"));
    c.port = 0;
    c.dht = false; // a local test: peers are given directly
    c.engine = EngineConfig {
        seed: true,
        connect_timeout: Duration::from_secs(2),
        handshake_timeout: Duration::from_secs(3),
        retry_backoff: Duration::from_millis(300),
        choke_interval: Duration::from_millis(500),
        resume_save_interval: Duration::from_millis(300),
        ..EngineConfig::default()
    };
    c
}

fn local(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

async fn status(c: &Client, id: &str) -> TorrentStatus {
    c.list().await.into_iter().find(|t| t.id == id).unwrap()
}

async fn wait_for(
    c: &Client,
    id: &str,
    secs: u64,
    what: &str,
    ok: impl Fn(&TorrentStatus) -> bool,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    loop {
        let s = status(c, id).await;
        if ok(&s) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what}: still {s:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn is_seeding(s: &TorrentStatus) -> bool {
    s.state == TorrentState::Seeding && s.progress >= 1.0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_clients_many_torrents_one_port_each() {
    let (ra, rb) = (temp_dir("A"), temp_dir("B"));
    let (t1, t2, t3) = (torrent("one", 1), torrent("two", 2), torrent("three", 3));
    // A has all three complete.
    for t in [&t1, &t2, &t3] {
        place(t, &ra.join("downloads"));
    }
    let a = Client::start(config(&ra)).await.unwrap();
    let mut ids = Vec::new();
    for t in [&t1, &t2, &t3] {
        ids.push(a.add_torrent(&t.bytes, None, false).await.unwrap());
    }
    for id in &ids {
        wait_for(&a, id, 15, "A seeding", is_seeding).await;
    }

    // B gets one as a .torrent, one as a magnet link (metadata from A),
    // all through A's single port.
    let b = Client::start(config(&rb)).await.unwrap();
    let id1 = b.add_torrent(&t1.bytes, None, false).await.unwrap();
    let magnet = format!("magnet:?xt=urn:btih:{}&dn=two", t2.meta.info_hash);
    let id2 = b.add_magnet(&magnet, None, false).await.unwrap();
    assert_eq!(status(&b, &id2).await.name, "two");
    for id in [&id1, &id2] {
        b.add_peers(id, &[local(a.port())]).await.unwrap();
    }
    for id in [&id1, &id2] {
        wait_for(&b, id, 30, "B complete", is_seeding).await;
    }
    assert!(matches(&t1, &rb.join("downloads")));
    assert!(matches(&t2, &rb.join("downloads")));
    // Seeds show no download speed (not the tail of the last average).
    assert!(b.list().await.iter().all(|s| s.down_rate == 0.0));
    // The magnet's metadata was kept; details now have the file list.
    assert!(
        rb.join("state/torrents")
            .join(format!("{id2}.torrent"))
            .exists()
    );
    let d = b.details(&id2).await.unwrap();
    assert_eq!(d.files.as_ref().unwrap().len(), 4);
    assert!(d.magnet.starts_with("magnet:?xt=urn:btih:"));
    // A uploaded both over incoming connections on its one port. (A's
    // counters refresh on a timer: give them a moment to catch up.)
    let want = t1.meta.info.total_length() + t2.meta.info.total_length();
    let mut up = 0;
    for _ in 0..50 {
        up = a.list().await.iter().map(|t| t.uploaded).sum::<u64>();
        if up >= want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(up >= want, "A uploaded {up} of {want}");
    let g = a.global().await;
    assert_eq!((g.torrents, g.port), (3, a.port()));

    // Duplicates and junk are refused.
    assert!(matches!(
        b.add_torrent(&t1.bytes, None, false).await,
        Err(ClientError::AlreadyAdded(_))
    ));
    assert!(matches!(
        b.add_magnet(&magnet, None, false).await,
        Err(ClientError::AlreadyAdded(_))
    ));
    assert!(matches!(
        b.add_torrent(b"not a torrent", None, false).await,
        Err(ClientError::BadTorrent(_))
    ));
    assert!(matches!(
        b.add_magnet("magnet:?dn=x", None, false).await,
        Err(ClientError::BadMagnet(_))
    ));
    assert!(matches!(b.pause("nope").await, Err(ClientError::NotFound)));
    a.shutdown().await;
    b.shutdown().await;
    std::fs::remove_dir_all(&ra).unwrap();
    std::fs::remove_dir_all(&rb).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_resume_and_restart() {
    let (ra, rb) = (temp_dir("A2"), temp_dir("B2"));
    let (t1, t2) = (torrent("p-one", 4), torrent("p-two", 5));
    place(&t1, &ra.join("downloads"));
    place(&t2, &ra.join("downloads"));
    let a = Client::start(config(&ra)).await.unwrap();
    let a1 = a.add_torrent(&t1.bytes, None, false).await.unwrap();
    let a2 = a.add_torrent(&t2.bytes, None, false).await.unwrap();
    wait_for(&a, &a1, 15, "A seeding", is_seeding).await;
    wait_for(&a, &a2, 15, "A seeding", is_seeding).await;

    let b = Client::start(config(&rb)).await.unwrap();
    // Added paused: nothing happens.
    let id1 = b.add_torrent(&t1.bytes, None, true).await.unwrap();
    let id2 = b.add_torrent(&t2.bytes, None, true).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let s = status(&b, &id1).await;
    assert_eq!((s.state, s.have_bytes), (TorrentState::Paused, 0));
    // Resume one; it completes. The other stays paused.
    b.resume(&id1).await.unwrap();
    b.add_peers(&id1, &[local(a.port())]).await.unwrap();
    wait_for(&b, &id1, 30, "B1 complete", is_seeding).await;
    assert_eq!(status(&b, &id2).await.state, TorrentState::Paused);
    // Pause a seeding torrent: it stops uploading and says so.
    b.pause(&id1).await.unwrap();
    let s = status(&b, &id1).await;
    assert_eq!(s.state, TorrentState::Paused);
    assert_eq!((s.down_rate, s.up_rate, s.peers), (0.0, 0.0, 0));
    assert!(s.progress >= 1.0, "progress kept while paused");
    // And it really stopped: A loses its connection to B.
    wait_for(&a, &a1, 10, "A sees B gone", |s| s.peers == 0).await;
    b.resume(&id1).await.unwrap();
    wait_for(&b, &id1, 15, "B1 seeding again", is_seeding).await;
    b.shutdown().await;
    drop(b);

    // Restart from the same state folder: the same torrents, same pause
    // flags, data recognised without downloading again.
    let b = Client::start(config(&rb)).await.unwrap();
    let list = b.list().await;
    assert_eq!(list.len(), 2);
    wait_for(&b, &id1, 15, "B1 restored", is_seeding).await;
    assert_eq!(status(&b, &id2).await.state, TorrentState::Paused);
    assert_eq!(
        status(&b, &id1).await.downloaded,
        0,
        "nothing re-downloaded"
    );
    // Now resume the second one after the restart.
    b.resume(&id2).await.unwrap();
    b.add_peers(&id2, &[local(a.port())]).await.unwrap();
    wait_for(&b, &id2, 30, "B2 complete", is_seeding).await;
    assert!(matches(&t2, &rb.join("downloads")));
    a.shutdown().await;
    b.shutdown().await;
    std::fs::remove_dir_all(&ra).unwrap();
    std::fs::remove_dir_all(&rb).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_deletes_only_the_torrents_files() {
    let r = temp_dir("rm");
    let t = torrent("keep-or-delete", 6);
    let dl = r.join("downloads");
    place(&t, &dl);
    // Someone else's files: one inside the torrent's folder, one next to it.
    let stranger_inside = dl.join("keep-or-delete").join("sub").join("mine.txt");
    std::fs::write(&stranger_inside, b"not the torrent's").unwrap();
    let stranger_outside = dl.join("other.txt");
    std::fs::write(&stranger_outside, b"also not").unwrap();

    let c = Client::start(config(&r)).await.unwrap();
    let id = c.add_torrent(&t.bytes, None, false).await.unwrap();
    wait_for(&c, &id, 15, "seeding", is_seeding).await;
    // Remove without deleting data: files stay.
    c.remove(&id, false).await.unwrap();
    assert!(matches(&t, &dl));
    assert!(c.list().await.is_empty());
    assert!(
        !r.join("state/torrents")
            .join(format!("{id}.torrent"))
            .exists()
    );
    // Add again and remove with data.
    let id = c.add_torrent(&t.bytes, None, false).await.unwrap();
    wait_for(&c, &id, 15, "seeding again", is_seeding).await;
    c.remove(&id, true).await.unwrap();
    for f in &t.meta.info.files {
        let mut p = dl.join("keep-or-delete");
        for comp in &f.path {
            p.push(comp);
        }
        assert!(!p.exists(), "{} still there", p.display());
    }
    assert!(
        !dl.join("keep-or-delete/sub/deeper").exists(),
        "empty folder left"
    );
    assert!(
        stranger_inside.exists(),
        "deleted a file that isn't the torrent's"
    );
    assert!(stranger_outside.exists());
    assert!(!dl.join("keep-or-delete.diphy-resume").exists());
    c.shutdown().await;
    // After a restart it's still gone.
    let c = Client::start(config(&r)).await.unwrap();
    assert!(c.list().await.is_empty());
    c.shutdown().await;
    std::fs::remove_dir_all(&r).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disk_errors_show_as_an_error_state_and_can_be_retried() {
    let r = temp_dir("err");
    let t = torrent("blocked", 7);
    let c = Client::start(config(&r)).await.unwrap();
    // The save folder is a file: the engine can't create anything there.
    let bad = r.join("not-a-folder");
    std::fs::write(&bad, b"x").unwrap();
    let id = c
        .add_torrent(&t.bytes, Some(bad.clone()), false)
        .await
        .unwrap();
    wait_for(&c, &id, 10, "error", |s| {
        matches!(s.state, TorrentState::Error(_))
    })
    .await;
    // Fix it and retry.
    std::fs::remove_file(&bad).unwrap();
    std::fs::create_dir_all(&bad).unwrap();
    place(&t, &bad);
    c.resume(&id).await.unwrap();
    wait_for(&c, &id, 15, "recovered", is_seeding).await;
    c.shutdown().await;
    std::fs::remove_dir_all(&r).unwrap();
}

// ---- the router on its own ---------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_sends_each_peer_to_its_torrent() {
    let (listeners, port) = listen::bind(0, 1).unwrap();
    let router = Router::start(listeners, Encryption::Prefer, Duration::from_secs(3));
    let hashes = [[1u8; 20], [2u8; 20], [3u8; 20]];
    let mut rxs: Vec<_> = hashes.iter().map(|h| router.register(*h)).collect();

    // Plaintext for torrent 2.
    let mut s = TcpStream::connect(local(port)).await.unwrap();
    s.write_all(&Handshake::new(hashes[1], [9; 20]).encode())
        .await
        .unwrap();
    let (mut conn, _) = tokio::time::timeout(Duration::from_secs(3), rxs[1].recv())
        .await
        .unwrap()
        .unwrap();
    // The engine still gets the whole handshake to read.
    let mut hs = [0u8; 68];
    conn.read_exact(&mut hs).await.unwrap();
    assert_eq!(&hs[28..48], &hashes[1]);
    assert!(!conn.is_encrypted());

    // Encrypted for torrent 3: the info hash never crosses the wire.
    let s = TcpStream::connect(local(port)).await.unwrap();
    let client = tokio::spawn(async move {
        let mut c = mse::initiate(s, &[3u8; 20], CRYPTO_RC4, b"hello")
            .await
            .unwrap();
        c.flush().await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
    });
    let (mut conn, _) = tokio::time::timeout(Duration::from_secs(3), rxs[2].recv())
        .await
        .unwrap()
        .unwrap();
    assert!(conn.is_encrypted());
    let mut got = [0u8; 5];
    conn.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"hello");
    client.await.unwrap();

    // A torrent we don't have: closed, nobody receives it.
    let mut s = TcpStream::connect(local(port)).await.unwrap();
    s.write_all(&Handshake::new([7; 20], [9; 20]).encode())
        .await
        .unwrap();
    let mut b = [0u8; 1];
    let r = tokio::time::timeout(Duration::from_secs(3), s.read(&mut b))
        .await
        .unwrap();
    assert!(matches!(r, Ok(0) | Err(_)), "connection left open");
    // Unregistered torrents stop receiving.
    router.unregister(&hashes[0]);
    let mut s = TcpStream::connect(local(port)).await.unwrap();
    s.write_all(&Handshake::new(hashes[0], [9; 20]).encode())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(500), rxs[0].recv())
            .await
            .map_or(true, |r| r.is_none())
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    let st = router.stats();
    assert_eq!((st.routed_plain, st.routed_encrypted), (1, 1));
    assert!(st.unknown_torrent >= 2, "{st:?}");
    // Garbage and silence don't leak handshake slots.
    for _ in 0..100 {
        let mut s = TcpStream::connect(local(port)).await.unwrap();
        let _ = s.write_all(&[0xAB; 30]).await;
    }
    let mut s = TcpStream::connect(local(port)).await.unwrap();
    s.write_all(&Handshake::new(hashes[2], [9; 20]).encode())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), rxs[2].recv())
            .await
            .unwrap()
            .is_some(),
        "router stopped routing after junk"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_policies() {
    for (policy, plain_ok, enc_ok) in [
        (Encryption::Require, false, true),
        (Encryption::Off, true, false),
    ] {
        let (listeners, port) = listen::bind(0, 1).unwrap();
        let router = Router::start(listeners, policy, Duration::from_secs(3));
        let mut rx = router.register([5; 20]);
        let mut s = TcpStream::connect(local(port)).await.unwrap();
        s.write_all(&Handshake::new([5; 20], [9; 20]).encode())
            .await
            .unwrap();
        let got = tokio::time::timeout(Duration::from_millis(800), rx.recv()).await;
        assert_eq!(got.is_ok(), plain_ok, "{policy:?} plaintext");
        let s = TcpStream::connect(local(port)).await.unwrap();
        let attempt =
            tokio::spawn(async move { mse::initiate(s, &[5; 20], CRYPTO_RC4, b"").await });
        let got = tokio::time::timeout(Duration::from_millis(1500), rx.recv()).await;
        assert_eq!(got.is_ok(), enc_ok, "{policy:?} encrypted");
        let _ = attempt.await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pausing_mid_download_really_stops_it() {
    let (ra, rb) = (temp_dir("A3"), temp_dir("B3"));
    let t = torrent("slow", 8);
    place(&t, &ra.join("downloads"));
    // A uploads slowly, so the download is still going when B pauses.
    let mut ca = config(&ra);
    ca.engine.max_upload_rate = Some(150 * 1024);
    let a = Client::start(ca).await.unwrap();
    let a1 = a.add_torrent(&t.bytes, None, false).await.unwrap();
    wait_for(&a, &a1, 15, "A seeding", is_seeding).await;
    let b = Client::start(config(&rb)).await.unwrap();
    let id = b.add_torrent(&t.bytes, None, false).await.unwrap();
    b.add_peers(&id, &[local(a.port())]).await.unwrap();
    wait_for(&b, &id, 15, "B downloading", |s| s.progress > 0.1).await;
    b.pause(&id).await.unwrap();
    let paused_at = status(&b, &id).await;
    assert!(
        paused_at.progress < 1.0,
        "finished before the pause: test too fast"
    );
    // A loses the connection at once and stops uploading; B's data stops
    // growing. (Checked quickly: the whole download would take ~5 s, after
    // which both sides would disconnect anyway as seeds.)
    wait_for(&a, &a1, 3, "A sees B gone", |s| s.peers == 0).await;
    let up = status(&a, &a1).await.uploaded;
    let have = status(&b, &id).await.have_bytes;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        status(&a, &a1).await.uploaded,
        up,
        "still uploading to a paused peer"
    );
    let s = status(&b, &id).await;
    assert_eq!(s.have_bytes, have, "still downloading while paused");
    assert!(s.progress < 1.0);
    // Resuming continues from where it stopped.
    b.resume(&id).await.unwrap();
    b.add_peers(&id, &[local(a.port())]).await.unwrap();
    wait_for(&b, &id, 30, "B complete", is_seeding).await;
    assert!(matches(&t, &rb.join("downloads")));
    a.shutdown().await;
    b.shutdown().await;
    std::fs::remove_dir_all(&ra).unwrap();
    std::fs::remove_dir_all(&rb).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_peers_in_the_link_survive_pause_and_restart() {
    // The only way B can find A is the `x.pe` address in the magnet link
    // (no trackers, no DHT, no peers added by hand).
    let (ra, rb) = (temp_dir("A4"), temp_dir("B4"));
    let t = torrent("only-xpe", 9);
    place(&t, &ra.join("downloads"));
    let mut ca = config(&ra);
    ca.engine.max_upload_rate = Some(150 * 1024);
    let a = Client::start(ca).await.unwrap();
    let a1 = a.add_torrent(&t.bytes, None, false).await.unwrap();
    wait_for(&a, &a1, 15, "A seeding", is_seeding).await;
    let b = Client::start(config(&rb)).await.unwrap();
    let link = format!(
        "magnet:?xt=urn:btih:{}&x.pe=127.0.0.1:{}",
        t.meta.info_hash,
        a.port()
    );
    let id = b.add_magnet(&link, None, false).await.unwrap();
    wait_for(&b, &id, 20, "B downloading", |s| s.progress > 0.1).await;
    // Paused after the metadata arrived: the restart comes from the saved
    // .torrent, which has no peers in it.
    b.pause(&id).await.unwrap();
    b.resume(&id).await.unwrap();
    wait_for(&b, &id, 20, "B moving again", |s| s.peers > 0).await;
    // And across a restart of the whole client.
    b.shutdown().await;
    drop(b);
    let b = Client::start(config(&rb)).await.unwrap();
    wait_for(&b, &id, 30, "B complete after restart", is_seeding).await;
    assert!(matches(&t, &rb.join("downloads")));
    a.shutdown().await;
    b.shutdown().await;
    std::fs::remove_dir_all(&ra).unwrap();
    std::fs::remove_dir_all(&rb).unwrap();
}
