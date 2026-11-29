//! UDP tracker client against a scriptable fake tracker on loopback.

use diphy_core::{InfoHash, PeerId};
use diphy_tracker::{
    AnnounceRequest, AnyTracker, Event, TrackerError, UdpTracker, UdpTrackerConfig,
};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::UdpSocket;

const CONN_ID: u64 = 0x1122_3344_5566_7788;

#[derive(Clone, Default)]
struct Script {
    drop_first_connects: usize,
    drop_first_announces: usize,
    /// Send a reply with a wrong transaction id before the real one.
    wrong_tid_first: bool,
    /// Answer every announce with an error.
    error: Option<String>,
    /// Never answer.
    silent: bool,
    /// Peers to return (IPv4 6-byte or IPv6 18-byte entries).
    peers: Vec<u8>,
}

#[derive(Default)]
struct Seen {
    connects: usize,
    announces: Vec<Vec<u8>>,
}

async fn fake_tracker(bind: &str, sc: Script) -> Option<(SocketAddr, Arc<Mutex<Seen>>)> {
    let sock = match UdpSocket::bind(bind).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("skipping {bind}: {e}");
            return None;
        }
    };
    let addr = sock.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let s2 = seen.clone();
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (mut dropped_c, mut dropped_a) = (0, 0);
        loop {
            let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                return;
            };
            let b = &buf[..n];
            if sc.silent || n < 16 {
                continue;
            }
            let action = u32::from_be_bytes(b[8..12].try_into().unwrap());
            let tid = &b[12..16];
            let mut out = Vec::new();
            if action == 0 {
                s2.lock().unwrap().connects += 1;
                if dropped_c < sc.drop_first_connects {
                    dropped_c += 1;
                    continue;
                }
                assert_eq!(&b[..8], &0x41727101980u64.to_be_bytes(), "protocol id");
                out.extend_from_slice(&0u32.to_be_bytes());
                out.extend_from_slice(tid);
                out.extend_from_slice(&CONN_ID.to_be_bytes());
            } else if action == 1 {
                s2.lock().unwrap().announces.push(b.to_vec());
                if dropped_a < sc.drop_first_announces {
                    dropped_a += 1;
                    continue;
                }
                if u64::from_be_bytes(b[..8].try_into().unwrap()) != CONN_ID {
                    out.extend_from_slice(&3u32.to_be_bytes());
                    out.extend_from_slice(tid);
                    out.extend_from_slice(b"bad connection id");
                } else if let Some(msg) = &sc.error {
                    out.extend_from_slice(&3u32.to_be_bytes());
                    out.extend_from_slice(tid);
                    out.extend_from_slice(msg.as_bytes());
                } else {
                    out.extend_from_slice(&1u32.to_be_bytes());
                    out.extend_from_slice(tid);
                    out.extend_from_slice(&900u32.to_be_bytes());
                    out.extend_from_slice(&2u32.to_be_bytes());
                    out.extend_from_slice(&7u32.to_be_bytes());
                    out.extend_from_slice(&sc.peers);
                }
            } else {
                continue;
            }
            if sc.wrong_tid_first {
                let mut bogus = out.clone();
                bogus[4] ^= 0xFF;
                let _ = sock.send_to(&bogus, from).await;
            }
            let _ = sock.send_to(&out, from).await;
        }
    });
    Some((addr, seen))
}

fn request() -> AnnounceRequest {
    AnnounceRequest {
        info_hash: InfoHash::V1([0x5A; 20]),
        peer_id: PeerId(*b"-DP0010-udptestpeer1"),
        port: 51413,
        uploaded: 0,
        downloaded: 0,
        left: 1234,
        event: Some(Event::Started),
        numwant: Some(50),
        key: Some(42),
        tracker_id: None,
    }
}

fn client() -> UdpTracker {
    UdpTracker::new(UdpTrackerConfig {
        timeouts: vec![
            Duration::from_millis(250),
            Duration::from_millis(400),
            Duration::from_millis(600),
        ],
        ..UdpTrackerConfig::default()
    })
}

fn v4_peers() -> Vec<u8> {
    let mut p = vec![10, 0, 0, 1, 0x1A, 0xE1];
    p.extend_from_slice(&[10, 0, 0, 2, 0xC8, 0xD5]);
    p
}

#[tokio::test]
async fn announce_success_and_wire_format() {
    let (addr, seen) = fake_tracker(
        "127.0.0.1:0",
        Script {
            peers: v4_peers(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let r = client()
        .announce(&format!("udp://{addr}/announce"), &request())
        .await
        .unwrap();
    assert_eq!(
        r.peers,
        vec![
            "10.0.0.1:6881".parse().unwrap(),
            "10.0.0.2:51413".parse().unwrap()
        ]
    );
    assert_eq!((r.complete, r.incomplete), (Some(7), Some(2)));
    assert_eq!(r.interval, Duration::from_secs(900));
    let seen = seen.lock().unwrap();
    let a = &seen.announces[0];
    assert_eq!(a.len(), 98, "plain /announce sends no BEP 41 data");
    assert_eq!(&a[16..36], &[0x5A; 20]);
    assert_eq!(&a[36..56], b"-DP0010-udptestpeer1");
    assert_eq!(
        u32::from_be_bytes(a[80..84].try_into().unwrap()),
        2,
        "event=started"
    );
    assert_eq!(u16::from_be_bytes([a[96], a[97]]), 51413);
}

#[tokio::test]
async fn reuses_connection_id() {
    let (addr, seen) = fake_tracker("127.0.0.1:0", Script::default())
        .await
        .unwrap();
    let c = client();
    let url = format!("udp://{addr}");
    c.announce(&url, &request()).await.unwrap();
    c.announce(&url, &request()).await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.connects, 1, "connection id should be cached");
    assert_eq!(seen.announces.len(), 2);
}

#[tokio::test]
async fn survives_lost_packets() {
    let sc = Script {
        drop_first_connects: 1,
        drop_first_announces: 1,
        peers: v4_peers(),
        ..Default::default()
    };
    let (addr, seen) = fake_tracker("127.0.0.1:0", sc).await.unwrap();
    let r = client()
        .announce(&format!("udp://{addr}"), &request())
        .await
        .unwrap();
    assert_eq!(r.peers.len(), 2);
    let seen = seen.lock().unwrap();
    assert!(seen.connects >= 2 && seen.announces.len() >= 2);
}

#[tokio::test]
async fn ignores_replies_with_wrong_transaction_id() {
    let sc = Script {
        wrong_tid_first: true,
        peers: v4_peers(),
        ..Default::default()
    };
    let (addr, _) = fake_tracker("127.0.0.1:0", sc).await.unwrap();
    let r = client()
        .announce(&format!("udp://{addr}"), &request())
        .await
        .unwrap();
    assert_eq!(r.peers.len(), 2);
}

#[tokio::test]
async fn tracker_error_is_a_failure_and_not_retried() {
    let sc = Script {
        error: Some("torrent not registered".into()),
        ..Default::default()
    };
    let (addr, seen) = fake_tracker("127.0.0.1:0", sc).await.unwrap();
    let any = AnyTracker::from_parts(
        diphy_tracker::HttpTracker::new(Default::default()).unwrap(),
        client(),
    );
    let delays = [Duration::from_millis(10), Duration::from_millis(10)];
    let (r, attempts) = any
        .announce_with_retry(&format!("udp://{addr}"), &request(), &delays)
        .await;
    assert!(
        matches!(r, Err(TrackerError::Failure(ref m)) if m == "torrent not registered"),
        "{r:?}"
    );
    assert_eq!(attempts, 1);
    assert_eq!(seen.lock().unwrap().announces.len(), 1);
}

#[tokio::test]
async fn silent_tracker_times_out() {
    let (addr, _) = fake_tracker(
        "127.0.0.1:0",
        Script {
            silent: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let t0 = std::time::Instant::now();
    let r = client()
        .announce(&format!("udp://{addr}"), &request())
        .await;
    assert!(matches!(r, Err(TrackerError::Timeout(_))), "{r:?}");
    assert!(t0.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn closed_port_fails_fast_or_times_out() {
    // Grab a free UDP port and close it: nothing is listening.
    let port = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let t0 = std::time::Instant::now();
    let r = client()
        .announce(&format!("udp://127.0.0.1:{port}"), &request())
        .await;
    // Linux/Windows report ICMP "port unreachable" as an error; either way
    // it must fail, transiently, and quickly.
    assert!(
        matches!(
            r,
            Err(TrackerError::Connect(_)) | Err(TrackerError::Timeout(_))
        ),
        "{r:?}"
    );
    assert!(r.unwrap_err().is_transient());
    assert!(t0.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn sends_bep41_url_data_for_passkeys() {
    let (addr, seen) = fake_tracker("127.0.0.1:0", Script::default())
        .await
        .unwrap();
    client()
        .announce(&format!("udp://{addr}/dir/announce?pk=s3cr3t"), &request())
        .await
        .unwrap();
    let a = &seen.lock().unwrap().announces[0];
    let extra = &a[98..];
    assert_eq!(extra[0], 2);
    assert_eq!(&extra[2..2 + extra[1] as usize], b"/dir/announce?pk=s3cr3t");
}

#[tokio::test]
async fn ipv6_tracker_returns_ipv6_peers() {
    let mut peer = vec![0u8; 18];
    peer[0] = 0x20;
    peer[1] = 0x01;
    peer[15] = 9;
    peer[16] = 0x1A;
    peer[17] = 0xE1;
    let Some((addr, _)) = fake_tracker(
        "[::1]:0",
        Script {
            peers: peer,
            ..Default::default()
        },
    )
    .await
    else {
        return; // no IPv6 loopback on this machine
    };
    let r = client()
        .announce(&format!("udp://[::1]:{}", addr.port()), &request())
        .await
        .unwrap();
    assert_eq!(r.peers, vec!["[2001::9]:6881".parse().unwrap()]);
}

#[tokio::test]
async fn hostnames_resolve_and_force_v4_filters() {
    let (addr, seen) = fake_tracker("127.0.0.1:0", Script::default())
        .await
        .unwrap();
    let v4_only = UdpTracker::new(UdpTrackerConfig {
        force_v4: true,
        timeouts: vec![Duration::from_millis(300)],
        ..UdpTrackerConfig::default()
    });
    v4_only
        .announce(
            &format!("udp://localhost:{}/announce", addr.port()),
            &request(),
        )
        .await
        .unwrap();
    assert_eq!(seen.lock().unwrap().announces.len(), 1);

    let r = client()
        .announce("udp://does-not-exist.invalid:1337/announce", &request())
        .await;
    assert!(matches!(r, Err(TrackerError::Connect(_))), "{r:?}");
    let r = client()
        .announce("udp://127.0.0.1/announce", &request())
        .await;
    assert!(
        matches!(r, Err(TrackerError::InvalidUrl { .. })),
        "missing port: {r:?}"
    );
}

#[tokio::test]
async fn any_tracker_dispatches_by_scheme() {
    let (addr, _) = fake_tracker(
        "127.0.0.1:0",
        Script {
            peers: v4_peers(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let any = AnyTracker::new(false).unwrap();
    let r = any
        .announce(&format!("udp://{addr}/announce"), &request())
        .await
        .unwrap();
    assert_eq!(r.peers.len(), 2);
    let r = any
        .announce("wss://tracker.example/announce", &request())
        .await;
    assert!(matches!(r, Err(TrackerError::UnsupportedScheme(_))));
}
