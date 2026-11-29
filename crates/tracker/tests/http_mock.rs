//! End-to-end tests against a tiny fake HTTP tracker on 127.0.0.1.
//!
//! These exercise the real network path (reqwest, timeouts, body limits,
//! redirects) and check what the tracker actually receives on the wire.

use diphy_core::{InfoHash, PeerId};
use diphy_tracker::{AnnounceRequest, Event, HttpTracker, HttpTrackerConfig, TrackerError};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

type Handler = Arc<dyn Fn(&str) -> Option<Vec<u8>> + Send + Sync>;

/// Start a server; `handler` gets the request head and returns the raw HTTP
/// response, or `None` to hang without answering.
async fn serve(handler: Handler) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let handler = handler.clone();
            let seen = seen2.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&buf).into_owned();
                seen.lock().unwrap().push(head.clone());
                match handler(&head) {
                    Some(resp) => {
                        let _ = sock.write_all(&resp).await;
                        let _ = sock.shutdown().await;
                    }
                    None => tokio::time::sleep(Duration::from_secs(30)).await,
                }
            });
        }
    });
    (format!("http://{addr}"), seen)
}

fn http(status: &str, body: &[u8]) -> Vec<u8> {
    let mut r = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    r.extend_from_slice(body);
    r
}

fn request() -> AnnounceRequest {
    // Bytes chosen to include ones that must be escaped: 0x00, space, '%',
    // '&', '?', '#', '+', '/', and high bytes.
    let hash: [u8; 20] = [
        0x00, 0x20, 0x25, 0x26, 0x3f, 0x23, 0x2b, 0x2f, 0xff, 0x80, b'a', b'Z', b'9', b'-', b'.',
        b'_', b'~', 0x7f, 0x0a, 0x0d,
    ];
    AnnounceRequest {
        info_hash: InfoHash::V1(hash),
        peer_id: PeerId(*b"-DP0010-TESTTESTTEST"),
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: 1000,
        event: Some(Event::Started),
        numwant: Some(50),
        key: Some(1),
        tracker_id: None,
    }
}

fn client(timeout_ms: u64) -> HttpTracker {
    HttpTracker::new(HttpTrackerConfig {
        connect_timeout: Duration::from_millis(timeout_ms),
        request_timeout: Duration::from_millis(timeout_ms),
        max_response_bytes: 64 * 1024,
        ..HttpTrackerConfig::default()
    })
    .unwrap()
}

fn query_param<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    let line = head.lines().next()?;
    let target = line.split(' ').nth(1)?;
    let query = target.split_once('?')?.1;
    query
        .split('&')
        .find_map(|kv| kv.strip_prefix(&format!("{name}=")))
}

fn percent_decode(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    let (mut out, mut i) = (Vec::new(), 0);
    while i < b.len() {
        if b[i] == b'%' {
            out.push(
                u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap(), 16).unwrap(),
            );
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    out
}

#[tokio::test]
async fn announce_success_and_wire_format() {
    let mut body = b"d8:completei7e10:incompletei2e8:intervali1800e5:peers12:".to_vec();
    body.extend_from_slice(&[1, 2, 3, 4, 0x1A, 0xE1, 5, 6, 7, 8, 0x00, 0x50]);
    body.push(b'e');
    let resp = http("200 OK", &body);
    let (base, seen) = serve(Arc::new(move |_| Some(resp.clone()))).await;

    let r = client(5000)
        .announce(&format!("{base}/announce"), &request())
        .await
        .unwrap();
    assert_eq!(r.complete, Some(7));
    assert_eq!(r.incomplete, Some(2));
    assert_eq!(
        r.peers,
        vec![
            "1.2.3.4:6881".parse().unwrap(),
            "5.6.7.8:80".parse().unwrap()
        ]
    );

    let heads = seen.lock().unwrap();
    let head = &heads[0];
    assert!(head.starts_with("GET /announce?"), "{head}");
    // The tracker must receive exactly our 20 raw bytes.
    let ih = query_param(head, "info_hash").unwrap();
    assert_eq!(percent_decode(ih), request().info_hash.as_bytes());
    assert_eq!(query_param(head, "peer_id"), Some("-DP0010-TESTTESTTEST"));
    assert_eq!(query_param(head, "port"), Some("6881"));
    assert_eq!(query_param(head, "left"), Some("1000"));
    assert_eq!(query_param(head, "compact"), Some("1"));
    assert_eq!(query_param(head, "event"), Some("started"));
    assert!(
        head.to_ascii_lowercase()
            .contains("user-agent: diphytorrent/"),
        "{head}"
    );
}

#[tokio::test]
async fn failure_reason_with_200() {
    let resp = http("200 OK", b"d14:failure reason17:torrent not founde");
    let (base, _) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    let err = client(5000).announce(&base, &request()).await.unwrap_err();
    assert!(
        matches!(err, TrackerError::Failure(ref m) if m == "torrent not found"),
        "{err}"
    );
}

#[tokio::test]
async fn failure_reason_with_4xx() {
    let resp = http("400 Bad Request", b"d14:failure reason11:bad requeste");
    let (base, _) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    let err = client(5000).announce(&base, &request()).await.unwrap_err();
    assert!(
        matches!(err, TrackerError::Failure(ref m) if m == "bad request"),
        "{err}"
    );
}

#[tokio::test]
async fn html_error_page() {
    let resp = http(
        "502 Bad Gateway",
        b"<html><body><h1>502 Bad Gateway</h1></body></html>",
    );
    let (base, _) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    let err = client(5000).announce(&base, &request()).await.unwrap_err();
    match err {
        TrackerError::Status { status, ref body } => {
            assert_eq!(status, 502);
            assert!(body.contains("502 Bad Gateway"));
        }
        other => panic!("expected Status, got {other}"),
    }
}

#[tokio::test]
async fn html_with_200_is_bad_response() {
    let resp = http("200 OK", b"<html>login required</html>");
    let (base, _) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    let err = client(5000).announce(&base, &request()).await.unwrap_err();
    assert!(matches!(err, TrackerError::BadResponse(_)), "{err}");
    assert!(err.to_string().contains("login required"), "{err}");
}

#[tokio::test]
async fn oversized_body_rejected() {
    let big = vec![b'x'; 200 * 1024];
    let resp = http("200 OK", &big);
    let (base, _) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    let err = client(5000).announce(&base, &request()).await.unwrap_err();
    assert!(matches!(err, TrackerError::TooLarge(_)), "{err}");

    // Same, without a Content-Length header (read until close).
    let mut no_len = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
    no_len.extend_from_slice(&big);
    let (base, _) = serve(Arc::new(move |_| Some(no_len.clone()))).await;
    let err = client(5000).announce(&base, &request()).await.unwrap_err();
    assert!(matches!(err, TrackerError::TooLarge(_)), "{err}");
}

#[tokio::test]
async fn hanging_tracker_times_out() {
    let (base, _) = serve(Arc::new(|_| None)).await;
    let t0 = std::time::Instant::now();
    let err = client(500).announce(&base, &request()).await.unwrap_err();
    assert!(matches!(err, TrackerError::Timeout(_)), "{err}");
    assert!(t0.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn connection_refused() {
    // Grab a free port, then close it so nothing is listening.
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    // Long enough that Windows (which retries a closed port for ~2 s) gets
    // to the real "refused" error.
    let err = client(10_000)
        .announce(&format!("http://127.0.0.1:{port}/announce"), &request())
        .await
        .unwrap_err();
    assert!(matches!(err, TrackerError::Connect(_)), "{err}");
}

#[tokio::test]
async fn connect_timeout_is_a_connect_error() {
    // 10.255.255.1 is a non-routable address: SYNs go nowhere, so the
    // connect itself times out. That must surface as `Connect`, not as a
    // generic request `Timeout`. As in real use, the connect timeout is
    // shorter than the whole-request timeout.
    let client = HttpTracker::new(HttpTrackerConfig {
        connect_timeout: Duration::from_millis(300),
        request_timeout: Duration::from_secs(10),
        ..HttpTrackerConfig::default()
    })
    .unwrap();
    let t0 = std::time::Instant::now();
    let err = client
        .announce("http://10.255.255.1:6969/announce", &request())
        .await
        .unwrap_err();
    assert!(matches!(err, TrackerError::Connect(_)), "{err}");
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "took {:?}",
        t0.elapsed()
    );
}

#[tokio::test]
async fn follows_redirect_keeping_query() {
    let ok_body = b"d8:intervali60e5:peers6:\x01\x02\x03\x04\x1a\xe1e".to_vec();
    let (base, seen) = serve(Arc::new(move |head: &str| {
        if head.starts_with("GET /old?") {
            let target = head.lines().next()?.split(' ').nth(1)?.replacen("/old", "/new", 1);
            Some(
                format!("HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .into_bytes(),
            )
        } else {
            Some(http("200 OK", &ok_body))
        }
    }))
    .await;
    let r = client(5000)
        .announce(&format!("{base}/old"), &request())
        .await
        .unwrap();
    assert_eq!(r.peers.len(), 1);
    let heads = seen.lock().unwrap();
    assert_eq!(heads.len(), 2);
    let ih = query_param(&heads[1], "info_hash").unwrap();
    assert_eq!(percent_decode(ih), request().info_hash.as_bytes());
}

#[tokio::test]
async fn passkey_url_preserved() {
    let resp = http("200 OK", b"d8:intervali60e5:peers0:e");
    let (base, seen) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    client(5000)
        .announce(&format!("{base}/announce?passkey=s3cr3t"), &request())
        .await
        .unwrap();
    let heads = seen.lock().unwrap();
    assert_eq!(query_param(&heads[0], "passkey"), Some("s3cr3t"));
    assert!(query_param(&heads[0], "info_hash").is_some());
}

#[tokio::test]
async fn forced_ipv4_local_address() {
    let resp = http("200 OK", b"d8:intervali60e5:peers0:e");
    let (base, seen) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    let client = HttpTracker::new(HttpTrackerConfig {
        local_address: Some(std::net::Ipv4Addr::UNSPECIFIED.into()),
        ..HttpTrackerConfig::default()
    })
    .unwrap();
    client.announce(&base, &request()).await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn retries_503_then_succeeds() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    let (base, _) = serve(Arc::new(move |_| {
        if c.fetch_add(1, Ordering::SeqCst) < 2 {
            Some(http(
                "503 Service Unavailable",
                b"<html>503 Service Unavailable</html>",
            ))
        } else {
            Some(http(
                "200 OK",
                b"d8:intervali60e5:peers6:\x01\x02\x03\x04\x1a\xe1e",
            ))
        }
    }))
    .await;
    let delays = [Duration::from_millis(50), Duration::from_millis(50)];
    let (res, attempts) = client(5000)
        .announce_with_retry(&base, &request(), &delays)
        .await;
    assert_eq!(res.unwrap().peers.len(), 1);
    assert_eq!(attempts, 3);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn gives_up_after_retries() {
    let resp = http("503 Service Unavailable", b"busy");
    let (base, seen) = serve(Arc::new(move |_| Some(resp.clone()))).await;
    let delays = [Duration::from_millis(20), Duration::from_millis(20)];
    let (res, attempts) = client(5000)
        .announce_with_retry(&base, &request(), &delays)
        .await;
    assert!(matches!(res, Err(TrackerError::Status { status: 503, .. })));
    assert_eq!(attempts, 3);
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn does_not_retry_permanent_errors() {
    for resp in [
        http("404 Not Found", b"nope"),
        http("200 OK", b"d14:failure reason17:torrent not founde"),
        http("200 OK", b"<html>not bencode</html>"),
    ] {
        let (base, seen) = serve(Arc::new(move |_| Some(resp.clone()))).await;
        let delays = [Duration::from_millis(20), Duration::from_millis(20)];
        let (res, attempts) = client(5000)
            .announce_with_retry(&base, &request(), &delays)
            .await;
        assert!(res.is_err());
        assert_eq!(attempts, 1);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }
}

#[test]
fn transient_classification() {
    let status = |s| TrackerError::Status {
        status: s,
        body: String::new(),
    };
    assert!(status(503).is_transient());
    assert!(status(500).is_transient());
    assert!(status(429).is_transient());
    assert!(!status(404).is_transient());
    assert!(!status(403).is_transient());
    assert!(TrackerError::Timeout(5).is_transient());
    assert!(TrackerError::Connect("refused".into()).is_transient());
    assert!(!TrackerError::Failure("unregistered torrent".into()).is_transient());
    assert!(!TrackerError::BadResponse("x".into()).is_transient());
}

#[tokio::test]
async fn errors_do_not_leak_the_announce_url() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let err = client(10_000)
        .announce(
            &format!("http://127.0.0.1:{port}/announce?passkey=TOPSECRET"),
            &request(),
        )
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        !msg.contains("TOPSECRET") && !msg.contains("info_hash"),
        "{msg}"
    );
}
