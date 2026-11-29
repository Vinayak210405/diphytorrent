//! Protocol encryption (MSE/PE) handshakes and streams, end to end.

use diphy_peer::mse::{self, CRYPTO_PLAINTEXT, CRYPTO_RC4, Encryption, MseStream};
use diphy_peer::{Handshake, Message, PeerConn, PeerError};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::net::{TcpListener, TcpStream};

const IH: [u8; 20] = *b"0123456789abcdefghij";
const T: Duration = Duration::from_secs(5);

async fn pair(
    provide: u32,
    allowed: u32,
    initial: &[u8],
) -> (
    Result<MseStream<DuplexStream>, PeerError>,
    Result<MseStream<DuplexStream>, PeerError>,
) {
    let (a, mut b) = duplex(1 << 16);
    let initial = initial.to_vec();
    let ta = tokio::spawn(async move { mse::initiate(a, &IH, provide, &initial).await });
    let tb = tokio::spawn(async move {
        let mut first = vec![0u8; 20];
        b.read_exact(&mut first).await?;
        mse::respond(b, first, &IH, allowed).await
    });
    let (ra, rb) = tokio::join!(ta, tb);
    (ra.unwrap(), rb.unwrap())
}

/// Send a lot of data both ways at once, in odd-sized chunks.
async fn exchange(mut a: MseStream<DuplexStream>, mut b: MseStream<DuplexStream>) {
    let data: Vec<u8> = (0..300_000u32).map(|i| (i * 7 + i / 13) as u8).collect();
    let (d1, d2) = (data.clone(), data.clone());
    let w = tokio::spawn(async move {
        for c in d1.chunks(1777) {
            a.write_all(c).await.unwrap();
        }
        a.flush().await.unwrap();
        let mut back = vec![0u8; d1.len()];
        a.read_exact(&mut back).await.unwrap();
        assert!(back == d1, "B->A data corrupted");
    });
    let mut got = vec![0u8; d2.len()];
    b.read_exact(&mut got).await.unwrap();
    assert!(got == d2, "A->B data corrupted");
    for c in d2.chunks(4093) {
        b.write_all(c).await.unwrap();
    }
    b.flush().await.unwrap();
    w.await.unwrap();
}

#[tokio::test]
async fn every_method_combination() {
    let both = CRYPTO_RC4 | CRYPTO_PLAINTEXT;
    for provide in [CRYPTO_PLAINTEXT, CRYPTO_RC4, both] {
        for allowed in [CRYPTO_PLAINTEXT, CRYPTO_RC4, both] {
            let common = provide & allowed;
            let (a, b) = pair(provide, allowed, b"").await;
            if common == 0 {
                assert!(
                    a.is_err() && b.is_err(),
                    "{provide} vs {allowed} should fail"
                );
                continue;
            }
            let (a, b) = (a.unwrap(), b.unwrap());
            let rc4 = common & CRYPTO_RC4 != 0;
            assert_eq!(a.is_encrypted(), rc4, "{provide} vs {allowed}");
            assert_eq!(b.is_encrypted(), rc4);
            assert!(a.is_obfuscated() && b.is_obfuscated());
            exchange(a, b).await;
        }
    }
}

#[tokio::test]
async fn initial_payload_arrives_first() {
    let ia: Vec<u8> = Handshake::new(IH, *b"-XX0001-initialpaylo")
        .encode()
        .to_vec();
    for allowed in [CRYPTO_RC4, CRYPTO_PLAINTEXT] {
        let (a, b) = pair(CRYPTO_RC4 | CRYPTO_PLAINTEXT, allowed, &ia).await;
        let (mut a, mut b) = (a.unwrap(), b.unwrap());
        // B reads the initial payload, then what A writes next.
        a.write_all(b"after").await.unwrap();
        a.flush().await.unwrap();
        let mut got = vec![0u8; ia.len() + 5];
        b.read_exact(&mut got).await.unwrap();
        assert_eq!(&got[..ia.len()], &ia[..]);
        assert_eq!(&got[ia.len()..], b"after");
    }
}

#[tokio::test]
async fn many_handshakes_with_random_padding() {
    // Padding lengths are random (0-512) on both sides: run enough
    // handshakes to hit short, long and odd pads.
    for _ in 0..40 {
        let (a, b) = pair(CRYPTO_RC4 | CRYPTO_PLAINTEXT, CRYPTO_RC4, b"x").await;
        let (mut a, mut b) = (a.unwrap(), b.unwrap());
        let mut x = [0u8; 1];
        b.read_exact(&mut x).await.unwrap();
        assert_eq!(&x, b"x");
        b.write_all(b"pong").await.unwrap();
        b.flush().await.unwrap();
        let mut p = [0u8; 4];
        a.read_exact(&mut p).await.unwrap();
        assert_eq!(&p, b"pong");
    }
}

#[tokio::test]
async fn wrong_torrent_is_refused() {
    let (a, mut b) = duplex(1 << 16);
    let ta = tokio::spawn(async move { mse::initiate(a, &[9; 20], CRYPTO_RC4, b"").await });
    let mut first = vec![0u8; 20];
    b.read_exact(&mut first).await.unwrap();
    let rb = mse::respond(b, first, &IH, CRYPTO_RC4).await;
    assert!(
        matches!(rb, Err(PeerError::InfoHashMismatch)),
        "{:?}",
        rb.err()
    );
    drop(rb);
    assert!(ta.await.unwrap().is_err());
}

#[tokio::test]
async fn garbage_and_hangups_fail_instead_of_hanging() {
    // Random bytes that never contain the sync pattern: the responder
    // gives up after the padding limit.
    let (mut a, mut b) = duplex(1 << 16);
    let junk: Vec<u8> = (0..2000u32).map(|i| (i * 31 + 17) as u8).collect();
    a.write_all(&junk).await.unwrap();
    let mut first = vec![0u8; 20];
    b.read_exact(&mut first).await.unwrap();
    let r = tokio::time::timeout(T, mse::respond(b, first, &IH, CRYPTO_RC4)).await;
    assert!(
        matches!(r, Ok(Err(PeerError::Encryption(_)))),
        "{r:?}",
        r = r.map(|x| x.err())
    );

    // The other side hangs up mid-handshake.
    let (a, b) = duplex(1 << 16);
    drop(b);
    let r = tokio::time::timeout(T, mse::initiate(a, &IH, CRYPTO_RC4, b"")).await;
    assert!(r.unwrap().is_err());

    // A plaintext peer answering our Ya with its own handshake: spotted
    // at once, not after a timeout.
    let (a, mut b) = duplex(1 << 16);
    tokio::spawn(async move {
        let mut x = [0u8; 68];
        let _ = b.read_exact(&mut x).await;
        let _ = b.write_all(&Handshake::new(IH, [1; 20]).encode()).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
    });
    let started = std::time::Instant::now();
    let r = tokio::time::timeout(T, mse::initiate(a, &IH, CRYPTO_RC4, b"")).await;
    assert!(matches!(r, Ok(Err(PeerError::Encryption(_)))));
    assert!(started.elapsed() < Duration::from_secs(1));
}

/// A TCP proxy that records every byte going each way.
async fn sniffing_proxy(target: SocketAddr) -> (SocketAddr, Arc<Mutex<Vec<u8>>>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    tokio::spawn(async move {
        while let Ok((client, _)) = l.accept().await {
            let server = TcpStream::connect(target).await.unwrap();
            let (mut cr, mut cw) = client.into_split();
            let (mut sr, mut sw) = server.into_split();
            let (l1, l2) = (log.clone(), log.clone());
            tokio::spawn(async move {
                let mut b = [0u8; 4096];
                while let Ok(n) = cr.read(&mut b).await {
                    if n == 0 || sw.write_all(&b[..n]).await.is_err() {
                        break;
                    }
                    l1.lock().unwrap().extend_from_slice(&b[..n]);
                }
            });
            tokio::spawn(async move {
                let mut b = [0u8; 4096];
                while let Ok(n) = sr.read(&mut b).await {
                    if n == 0 || cw.write_all(&b[..n]).await.is_err() {
                        break;
                    }
                    l2.lock().unwrap().extend_from_slice(&b[..n]);
                }
            });
        }
    });
    (addr, seen)
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// A listener that accepts with `policy` and then does a BitTorrent
/// handshake and echoes one message back.
async fn bt_server(policy: Encryption) -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((s, _)) = l.accept().await {
            tokio::spawn(async move {
                let Ok(s) = mse::accept(s, &IH, policy, T).await else {
                    return;
                };
                let ours = Handshake::new(IH, *b"-SV0001-server000000");
                let Ok(mut c) = PeerConn::accept_handshake(s, &ours, 10, T).await else {
                    return;
                };
                while let Ok(m) = c.recv().await {
                    if c.send(&m).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

/// Dial with `policy`, handshake, send a message, get it back.
async fn bt_client(addr: SocketAddr, policy: Encryption) -> Result<bool, PeerError> {
    let s = mse::connect(addr, &IH, policy, T, T).await?;
    let ours = Handshake::new(IH, *b"-CL0001-client000000");
    let mut c = PeerConn::handshake(s, &ours, 10, T).await?;
    let msg = Message::Extended {
        id: 5,
        payload: b"secret BitTorrent protocol payload".to_vec(),
    };
    c.send(&msg).await?;
    assert_eq!(c.recv().await?, msg);
    Ok(c.stream().is_encrypted())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policies_between_client_and_server() {
    use Encryption::*;
    // (client, server) -> Some(encrypted?) or None (no connection).
    let cases = [
        (Prefer, Prefer, Some(true)),
        (Prefer, Require, Some(true)),
        (Require, Prefer, Some(true)),
        (Require, Require, Some(true)),
        (Prefer, Off, Some(false)), // falls back to plaintext
        (Off, Prefer, Some(false)),
        (Off, Off, Some(false)),
        (Off, Require, None),
        (Require, Off, None),
    ];
    for (client, server, want) in cases {
        let addr = bt_server(server).await;
        let got = tokio::time::timeout(Duration::from_secs(20), bt_client(addr, client))
            .await
            .expect("hung");
        match want {
            Some(enc) => match got {
                Ok(e) => assert_eq!(e, enc, "{client:?} -> {server:?}"),
                Err(e) => panic!("{client:?} -> {server:?}: {e}"),
            },
            None => assert!(got.is_err(), "{client:?} -> {server:?} should fail"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_recognisable_on_the_wire() {
    let server = bt_server(Encryption::Require).await;
    let (proxy, seen) = sniffing_proxy(server).await;
    assert!(bt_client(proxy, Encryption::Require).await.unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let wire = seen.lock().unwrap().clone();
    assert!(wire.len() > 200, "{} bytes", wire.len());
    assert!(
        !contains(&wire, b"BitTorrent protocol"),
        "handshake visible"
    );
    assert!(!contains(&wire, &IH), "info hash visible");
    assert!(!contains(&wire, b"secret BitTorrent"), "payload visible");

    // Plaintext for comparison: everything's visible.
    let plain = bt_server(Encryption::Off).await;
    let (proxy, seen) = sniffing_proxy(plain).await;
    assert!(!bt_client(proxy, Encryption::Off).await.unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let wire = seen.lock().unwrap().clone();
    assert!(contains(&wire, b"BitTorrent protocol") && contains(&wire, &IH));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plaintext_only_peer_that_just_hangs_up() {
    // Like many old clients: reads 68 bytes, sees garbage, closes. With
    // Prefer we retry in plaintext; that peer then accepts.
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            tokio::spawn(async move {
                let mut hs = [0u8; 68];
                if s.read_exact(&mut hs).await.is_err() || hs[0] != 19 {
                    return; // not plaintext BitTorrent: hang up
                }
                let _ = s.write_all(&Handshake::new(IH, [7; 20]).encode()).await;
                let _ = s.write_all(&Message::Unchoke.encode()).await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            });
        }
    });
    let s = mse::connect(addr, &IH, Encryption::Prefer, T, T)
        .await
        .unwrap();
    assert!(!s.is_encrypted() && !s.is_obfuscated());
    let mut c = PeerConn::handshake(s, &Handshake::new(IH, [8; 20]), 10, T)
        .await
        .unwrap();
    assert_eq!(c.recv().await.unwrap(), Message::Unchoke);
    assert!(
        mse::connect(addr, &IH, Encryption::Require, T, T)
            .await
            .is_err(),
        "Require must not fall back"
    );
}

// ---- the other side done by hand, straight from the spec ------------------------
//
// Everything below is written independently of `mse.rs` (its own RC4, its
// own DH arithmetic), following the spec text step by step, so a mistake
// made the same way on both sides of our implementation (which the tests
// above can't see) breaks these.

mod spec {
    use num_bigint::BigUint;
    use sha1::{Digest, Sha1};

    pub const P: &str = "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";

    pub fn p() -> BigUint {
        BigUint::parse_bytes(P.as_bytes(), 16).unwrap()
    }

    pub fn bytes96(n: &BigUint) -> Vec<u8> {
        let b = n.to_bytes_be();
        let mut v = vec![0u8; 96 - b.len()];
        v.extend(b);
        v
    }

    pub fn h(parts: &[&[u8]]) -> Vec<u8> {
        let mut s = Sha1::new();
        for p in parts {
            s.update(p);
        }
        s.finalize().to_vec()
    }

    /// Textbook RC4 with the spec's 1024-byte discard.
    pub struct Rc4 {
        s: Vec<u8>,
        i: usize,
        j: usize,
    }

    impl Rc4 {
        pub fn mse(key: &[u8]) -> Rc4 {
            let mut s: Vec<u8> = (0..=255).collect();
            let mut j = 0usize;
            for i in 0..256 {
                j = (j + s[i] as usize + key[i % key.len()] as usize) % 256;
                s.swap(i, j);
            }
            let mut r = Rc4 { s, i: 0, j: 0 };
            r.xor(&mut [0u8; 1024]);
            r
        }

        pub fn xor(&mut self, d: &mut [u8]) {
            for b in d {
                self.i = (self.i + 1) % 256;
                self.j = (self.j + self.s[self.i] as usize) % 256;
                self.s.swap(self.i, self.j);
                *b ^= self.s[(self.s[self.i] as usize + self.s[self.j] as usize) % 256];
            }
        }
    }
}

async fn read_n(s: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    s.read_exact(&mut v).await.unwrap();
    v
}

/// Read until `pat` shows up; returns everything after it.
async fn read_past(s: &mut TcpStream, pat: &[u8]) -> Vec<u8> {
    let mut seen = Vec::new();
    let mut b = [0u8; 1];
    loop {
        s.read_exact(&mut b).await.unwrap();
        seen.push(b[0]);
        if seen.ends_with(pat) {
            return Vec::new();
        }
        assert!(seen.len() < 2000, "pattern never arrived");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn our_initiator_against_a_by_the_book_responder() {
    use num_bigint::BigUint;
    use spec::*;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let b_side = tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let ya = BigUint::from_bytes_be(&read_n(&mut s, 96).await);
        let xb = BigUint::from_bytes_be(&[0x5Au8; 20]);
        let yb = BigUint::from(2u32).modpow(&xb, &p());
        // Packet 2 with a 100-byte PadB.
        let mut out = bytes96(&yb);
        out.extend(vec![0xEEu8; 100]);
        s.write_all(&out).await.unwrap();
        let secret = bytes96(&ya.modpow(&xb, &p()));
        // Packet 3: skip PadA up to HASH('req1', S).
        read_past(&mut s, &h(&[b"req1", &secret])).await;
        let obf = read_n(&mut s, 20).await;
        let want: Vec<u8> = h(&[b"req2", &IH])
            .iter()
            .zip(h(&[b"req3", &secret]))
            .map(|(a, b)| a ^ b)
            .collect();
        assert_eq!(obf, want, "req2 xor req3");
        let mut from_a = Rc4::mse(&h(&[b"keyA", &secret, &IH]));
        let mut head = read_n(&mut s, 14).await;
        from_a.xor(&mut head);
        assert_eq!(&head[..8], &[0u8; 8], "VC");
        assert_eq!(
            &head[8..12],
            &[0, 0, 0, 3],
            "crypto_provide = plaintext | RC4"
        );
        let pad_c = u16::from_be_bytes([head[12], head[13]]) as usize;
        let mut rest = read_n(&mut s, pad_c + 2).await;
        from_a.xor(&mut rest);
        let ia_len = u16::from_be_bytes([rest[pad_c], rest[pad_c + 1]]) as usize;
        let mut ia = read_n(&mut s, ia_len).await;
        from_a.xor(&mut ia);
        assert_eq!(ia, b"IA from A");
        // Packet 4: select RC4, a 3-byte PadD, then payload.
        let mut to_a = Rc4::mse(&h(&[b"keyB", &secret, &IH]));
        let mut p4 = vec![0u8; 8];
        p4.extend([0, 0, 0, 2, 0, 3, 9, 9, 9]);
        p4.extend(b"hello from B");
        to_a.xor(&mut p4);
        s.write_all(&p4).await.unwrap();
        let mut got = read_n(&mut s, 12).await;
        from_a.xor(&mut got);
        assert_eq!(got, b"hello from A");
    });
    let s = TcpStream::connect(addr).await.unwrap();
    let mut a = mse::initiate(s, &IH, CRYPTO_RC4 | CRYPTO_PLAINTEXT, b"IA from A")
        .await
        .unwrap();
    assert!(a.is_encrypted());
    let mut got = [0u8; 12];
    a.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"hello from B");
    a.write_all(b"hello from A").await.unwrap();
    a.flush().await.unwrap();
    b_side.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn our_responder_against_a_by_the_book_initiator() {
    use num_bigint::BigUint;
    use spec::*;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let a_side = tokio::spawn(async move {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let xa = BigUint::from_bytes_be(&[0x33u8; 20]);
        let ya = BigUint::from(2u32).modpow(&xa, &p());
        // Packet 1 with a 37-byte PadA.
        let mut out = bytes96(&ya);
        out.extend(vec![0x11u8; 37]);
        s.write_all(&out).await.unwrap();
        let yb = BigUint::from_bytes_be(&read_n(&mut s, 96).await);
        let secret = bytes96(&yb.modpow(&xa, &p()));
        // Packet 3 with a 5-byte PadC and an initial payload.
        let mut p3 = h(&[b"req1", &secret]);
        p3.extend(
            h(&[b"req2", &IH])
                .iter()
                .zip(h(&[b"req3", &secret]))
                .map(|(a, b)| a ^ b),
        );
        let mut to_b = Rc4::mse(&h(&[b"keyA", &secret, &IH]));
        let mut body = vec![0u8; 8];
        body.extend([0, 0, 0, 3, 0, 5, 0, 0, 0, 0, 0, 0, 3]);
        body.extend(b"IA!");
        body.extend(b"then this");
        to_b.xor(&mut body);
        p3.extend(body);
        s.write_all(&p3).await.unwrap();
        // Packet 4: find the encrypted VC after PadB.
        let mut from_b = Rc4::mse(&h(&[b"keyB", &secret, &IH]));
        let mut vc = vec![0u8; 8];
        from_b.xor(&mut vc);
        read_past(&mut s, &vc).await;
        let mut head = read_n(&mut s, 6).await;
        from_b.xor(&mut head);
        assert_eq!(&head[..4], &[0, 0, 0, 2], "B should pick RC4");
        let pad_d = u16::from_be_bytes([head[4], head[5]]) as usize;
        let mut pad = read_n(&mut s, pad_d).await;
        from_b.xor(&mut pad);
        let mut got = read_n(&mut s, 7).await;
        from_b.xor(&mut got);
        assert_eq!(got, b"from B!");
    });
    let (s, _) = l.accept().await.unwrap();
    let mut b = mse::accept(s, &IH, Encryption::Prefer, T).await.unwrap();
    assert!(b.is_encrypted());
    let mut got = vec![0u8; 12];
    b.read_exact(&mut got).await.unwrap();
    assert_eq!(got, b"IA!then this");
    b.write_all(b"from B!").await.unwrap();
    b.flush().await.unwrap();
    a_side.await.unwrap();
}

/// A by-the-book responder that answers packet 3 with `select` as
/// crypto_select (possibly invalid).
async fn responder_selecting(select: [u8; 4]) -> SocketAddr {
    use num_bigint::BigUint;
    use spec::*;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let ya = BigUint::from_bytes_be(&read_n(&mut s, 96).await);
        let xb = BigUint::from_bytes_be(&[0x77u8; 20]);
        s.write_all(&bytes96(&BigUint::from(2u32).modpow(&xb, &p())))
            .await
            .unwrap();
        let secret = bytes96(&ya.modpow(&xb, &p()));
        read_past(&mut s, &h(&[b"req1", &secret])).await;
        read_n(&mut s, 20 + 14 + 2).await; // req2^req3, VC.., no PadC, len(IA)=0
        let mut to_a = Rc4::mse(&h(&[b"keyB", &secret, &IH]));
        let mut p4 = vec![0u8; 8];
        p4.extend(select);
        p4.extend([0, 0]);
        to_a.xor(&mut p4);
        s.write_all(&p4).await.unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_crypto_select_is_refused() {
    // We offer RC4 only; the peer picks plaintext, both, nothing, or an
    // unknown method.
    for select in [[0, 0, 0, 1], [0, 0, 0, 3], [0, 0, 0, 0], [0, 0, 0, 4]] {
        let addr = responder_selecting(select).await;
        let s = TcpStream::connect(addr).await.unwrap();
        let r = tokio::time::timeout(T, mse::initiate(s, &IH, CRYPTO_RC4, b"")).await;
        assert!(
            matches!(r, Ok(Err(PeerError::Encryption(_)))),
            "select {select:?} accepted"
        );
    }
    // Sanity: the valid choice works.
    let addr = responder_selecting([0, 0, 0, 2]).await;
    let s = TcpStream::connect(addr).await.unwrap();
    assert!(
        mse::initiate(s, &IH, CRYPTO_RC4, b"")
            .await
            .unwrap()
            .is_encrypted()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_verification_constant_is_refused() {
    use num_bigint::BigUint;
    use spec::*;
    for vc in [[0u8; 8], [0, 0, 0, 0, 0, 0, 0, 1]] {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            let mut s = TcpStream::connect(addr).await.unwrap();
            let xa = BigUint::from_bytes_be(&[0x44u8; 20]);
            s.write_all(&bytes96(&BigUint::from(2u32).modpow(&xa, &p())))
                .await
                .unwrap();
            let yb = BigUint::from_bytes_be(&read_n(&mut s, 96).await);
            let secret = bytes96(&yb.modpow(&xa, &p()));
            let mut p3 = h(&[b"req1", &secret]);
            p3.extend(
                h(&[b"req2", &IH])
                    .iter()
                    .zip(h(&[b"req3", &secret]))
                    .map(|(a, b)| a ^ b),
            );
            let mut body = vc.to_vec();
            body.extend([0, 0, 0, 2, 0, 0, 0, 0]);
            Rc4::mse(&h(&[b"keyA", &secret, &IH])).xor(&mut body);
            p3.extend(body);
            s.write_all(&p3).await.unwrap();
            tokio::time::sleep(Duration::from_secs(3)).await;
        });
        let (s, _) = l.accept().await.unwrap();
        let r = mse::accept(s, &IH, Encryption::Require, T).await;
        if vc == [0u8; 8] {
            assert!(r.is_ok(), "valid VC refused: {:?}", r.err());
        } else {
            assert!(
                matches!(r, Err(PeerError::Encryption(_))),
                "bad VC accepted"
            );
        }
    }
}
