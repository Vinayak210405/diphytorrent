//! A scriptable fake seeder, used over in-memory pipes and real TCP
//! (IPv4 and IPv6 loopback) to exercise the peer wire code end to end.

use diphy_peer::message::decode_frame;
use diphy_peer::{
    Bitfield, DownloadConfig, Handshake, Message, PeerConn, PeerError, PieceJob, connect_tcp,
    download_piece,
};
use sha1::{Digest, Sha1};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, duplex};

const INFO_HASH: [u8; 20] = [0xAB; 20];
const OUR_ID: [u8; 20] = *b"-DP0010-ourpeeridxxx";
const THEIR_ID: [u8; 20] = *b"-qB4630-theirpeerid1";
const NUM_PIECES: u32 = 5;
const INDEX: u32 = 2;
// 3 full blocks + 1 short block: exercises the last-block length.
const PIECE_LEN: u32 = 3 * 16384 + 848;

fn piece_data() -> Vec<u8> {
    (0..PIECE_LEN)
        .map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8)
        .collect()
}

fn job() -> PieceJob {
    PieceJob {
        index: INDEX,
        length: PIECE_LEN,
        hash: Sha1::digest(piece_data()).into(),
        num_pieces: NUM_PIECES,
    }
}

fn fast_cfg() -> DownloadConfig {
    DownloadConfig {
        pipeline: 2,
        have_timeout: Duration::from_millis(500),
        unchoke_timeout: Duration::from_millis(500),
        block_timeout: Duration::from_millis(500),
        keepalive_interval: Duration::from_secs(90),
    }
}

#[derive(Clone, Default)]
struct Script {
    /// Write one byte at a time (worst-case TCP fragmentation).
    trickle: bool,
    wrong_info_hash: bool,
    echo_our_id: bool,
    garbage_handshake: bool,
    no_bitfield: bool,
    /// Announce the piece with `have` after a delay instead of in the bitfield.
    have_later: bool,
    lacks_piece: bool,
    bad_bitfield: bool,
    /// Send unknown, extension, port, have, keep-alive and request
    /// messages right after the bitfield.
    noise: bool,
    never_unchoke: bool,
    /// Choke after serving this many blocks, then unchoke again.
    choke_after: Option<usize>,
    corrupt: bool,
    stall_after: Option<usize>,
    oversized_frame: bool,
    second_bitfield: bool,
    /// Send keep-alive, port, an extension message and `have`s *before*
    /// the bitfield (seen from real clients).
    chatter_before_bitfield: bool,
    unsolicited_block: bool,
}

async fn write<S: AsyncWrite + Unpin>(s: &mut S, bytes: &[u8], trickle: bool) {
    if trickle {
        for b in bytes {
            if s.write_all(&[*b]).await.is_err() {
                return;
            }
            let _ = s.flush().await;
        }
    } else {
        let _ = s.write_all(bytes).await;
        let _ = s.flush().await;
    }
}

async fn fake_seeder<S: AsyncRead + AsyncWrite + Unpin>(mut s: S, sc: Script) {
    let mut hs = [0u8; 68];
    if s.read_exact(&mut hs).await.is_err() {
        return;
    }
    if sc.garbage_handshake {
        write(&mut s, &[b'x'; 68], false).await;
        return;
    }
    let mut reply = Handshake::new(INFO_HASH, THEIR_ID);
    reply.reserved[7] = 0x01; // claims DHT support
    reply.reserved[5] = 0x10; // and the extension protocol
    if sc.wrong_info_hash {
        reply.info_hash = [0xCD; 20];
    }
    if sc.echo_our_id {
        reply.peer_id = OUR_ID;
    }
    write(&mut s, &reply.encode(), sc.trickle).await;

    if sc.oversized_frame {
        write(&mut s, &[0x7f, 0xff, 0xff, 0xff, 7], false).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        return;
    }

    let mut bf = Bitfield::full(NUM_PIECES);
    if sc.second_bitfield {
        bf = Bitfield::empty(NUM_PIECES);
        bf.set(0);
    }
    if sc.lacks_piece || sc.have_later {
        bf = Bitfield::empty(NUM_PIECES);
        for i in (0..NUM_PIECES).filter(|&i| i != INDEX) {
            bf.set(i);
        }
    }
    if sc.chatter_before_bitfield {
        let mut n = Vec::new();
        Message::KeepAlive.encode_into(&mut n);
        Message::Port(6881).encode_into(&mut n);
        Message::Unknown {
            id: 20,
            payload: b"d1:md11:ut_metadatai1eee".to_vec(),
        }
        .encode_into(&mut n);
        // The piece we want is announced only by this early `have`; the
        // bitfield below leaves it out. Both must be merged.
        Message::Have(INDEX).encode_into(&mut n);
        write(&mut s, &n, sc.trickle).await;
        bf = Bitfield::empty(NUM_PIECES);
        bf.set(0);
    }
    if !sc.no_bitfield {
        let mut bytes = bf.as_bytes().to_vec();
        if sc.bad_bitfield {
            bytes.push(0);
        }
        write(&mut s, &Message::Bitfield(bytes).encode(), sc.trickle).await;
    }
    if sc.second_bitfield {
        // The first bitfield (above) only had piece 0; this one adds the
        // piece we want. Both must be merged.
        let mut second = Bitfield::empty(NUM_PIECES);
        second.set(INDEX);
        write(
            &mut s,
            &Message::Bitfield(second.as_bytes().to_vec()).encode(),
            false,
        )
        .await;
    }
    if sc.noise {
        let mut n = Vec::new();
        Message::Unknown {
            id: 20,
            payload: b"d1:md11:ut_metadatai1eee".to_vec(),
        }
        .encode_into(&mut n);
        Message::Port(6881).encode_into(&mut n);
        Message::KeepAlive.encode_into(&mut n);
        Message::Have(0).encode_into(&mut n);
        Message::NotInterested.encode_into(&mut n);
        Message::Request {
            index: 0,
            begin: 0,
            length: 16384,
        }
        .encode_into(&mut n);
        write(&mut s, &n, sc.trickle).await;
    }
    if sc.have_later {
        tokio::time::sleep(Duration::from_millis(100)).await;
        write(&mut s, &Message::Have(INDEX).encode(), sc.trickle).await;
    }

    let data = piece_data();
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut served = 0usize;
    let mut choked_once = false;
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
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
        };
        match msg {
            Message::Interested => {
                if sc.lacks_piece {
                    continue;
                }
                if !sc.never_unchoke {
                    if sc.unsolicited_block {
                        let m = Message::Piece {
                            index: 4,
                            begin: 0,
                            data: vec![1; 10],
                        };
                        write(&mut s, &m.encode(), false).await;
                    }
                    write(&mut s, &Message::Unchoke.encode(), sc.trickle).await;
                }
            }
            Message::Request {
                index,
                begin,
                length,
            } => {
                assert_eq!(index, INDEX, "requested the wrong piece");
                assert!(length <= 16384, "block too large: {length}");
                assert!(begin + length <= PIECE_LEN, "request past end of piece");
                if sc.stall_after == Some(served) {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    return;
                }
                if sc.choke_after == Some(served) && !choked_once {
                    choked_once = true;
                    // Choke: all outstanding requests are dropped.
                    write(&mut s, &Message::Choke.encode(), false).await;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    buf.clear(); // forget requests already queued
                    write(&mut s, &Message::Unchoke.encode(), false).await;
                    continue;
                }
                let mut block = data[begin as usize..(begin + length) as usize].to_vec();
                if sc.corrupt {
                    block[0] ^= 0xFF;
                }
                let m = Message::Piece {
                    index,
                    begin,
                    data: block,
                };
                write(&mut s, &m.encode(), sc.trickle).await;
                served += 1;
            }
            _ => {}
        }
    }
}

async fn run(sc: Script) -> Result<Vec<u8>, PeerError> {
    run_with_stats(sc).await.map(|(d, _)| d)
}

async fn run_with_stats(sc: Script) -> Result<(Vec<u8>, diphy_peer::DownloadStats), PeerError> {
    let (client, server) = duplex(64 * 1024);
    tokio::spawn(fake_seeder(server, sc));
    let ours = Handshake::new(INFO_HASH, OUR_ID);
    let mut conn = PeerConn::handshake(client, &ours, NUM_PIECES, Duration::from_secs(2)).await?;
    download_piece(&mut conn, &job(), &fast_cfg()).await
}

#[tokio::test]
async fn downloads_and_verifies() {
    assert_eq!(run(Script::default()).await.unwrap(), piece_data());
}

#[tokio::test]
async fn survives_one_byte_writes() {
    let sc = Script {
        trickle: true,
        noise: true,
        ..Default::default()
    };
    assert_eq!(run(sc).await.unwrap(), piece_data());
}

#[tokio::test]
async fn ignores_unknown_and_extension_messages() {
    let sc = Script {
        noise: true,
        ..Default::default()
    };
    assert_eq!(run(sc).await.unwrap(), piece_data());
}

#[tokio::test]
async fn piece_announced_with_have_later() {
    let sc = Script {
        have_later: true,
        ..Default::default()
    };
    assert_eq!(run(sc).await.unwrap(), piece_data());
}

#[tokio::test]
async fn peer_without_bitfield_then_have() {
    let sc = Script {
        no_bitfield: true,
        have_later: true,
        ..Default::default()
    };
    assert_eq!(run(sc).await.unwrap(), piece_data());
}

#[tokio::test]
async fn recovers_from_choke_mid_piece() {
    let sc = Script {
        choke_after: Some(1),
        ..Default::default()
    };
    assert_eq!(run(sc).await.unwrap(), piece_data());
}

#[tokio::test]
async fn ignores_an_unsolicited_block() {
    let sc = Script {
        unsolicited_block: true,
        ..Default::default()
    };
    assert_eq!(run(sc).await.unwrap(), piece_data());
}

#[tokio::test]
async fn corrupt_data_fails_hash_check() {
    let sc = Script {
        corrupt: true,
        ..Default::default()
    };
    assert!(matches!(run(sc).await, Err(PeerError::HashMismatch(INDEX))));
}

#[tokio::test]
async fn wrong_info_hash_rejected() {
    let sc = Script {
        wrong_info_hash: true,
        ..Default::default()
    };
    assert!(matches!(run(sc).await, Err(PeerError::InfoHashMismatch)));
}

#[tokio::test]
async fn self_connection_rejected() {
    let sc = Script {
        echo_our_id: true,
        ..Default::default()
    };
    assert!(matches!(run(sc).await, Err(PeerError::SelfConnection)));
}

#[tokio::test]
async fn garbage_handshake_rejected() {
    let sc = Script {
        garbage_handshake: true,
        ..Default::default()
    };
    assert!(matches!(run(sc).await, Err(PeerError::BadHandshake(_))));
}

#[tokio::test]
async fn bad_bitfield_rejected() {
    let sc = Script {
        bad_bitfield: true,
        ..Default::default()
    };
    assert!(matches!(run(sc).await, Err(PeerError::Protocol(_))));
}

#[tokio::test]
async fn accepts_chatter_before_bitfield_and_merges_haves() {
    let sc = Script {
        chatter_before_bitfield: true,
        ..Default::default()
    };
    let (data, stats) = run_with_stats(sc).await.unwrap();
    assert_eq!(data, piece_data());
    // Piece 0 from the bitfield + piece INDEX from the earlier `have`.
    assert_eq!(stats.peer_pieces, 2);
}

#[tokio::test]
async fn split_bitfield_is_merged() {
    let sc = Script {
        second_bitfield: true,
        ..Default::default()
    };
    let (data, stats) = run_with_stats(sc).await.unwrap();
    assert_eq!(data, piece_data());
    assert_eq!(stats.bitfields, 2);
    // Piece 0 from the first bitfield + piece INDEX from the second.
    assert_eq!(stats.peer_pieces, 2);
}

#[tokio::test]
async fn oversized_frame_rejected() {
    let sc = Script {
        oversized_frame: true,
        ..Default::default()
    };
    assert!(matches!(
        run(sc).await,
        Err(PeerError::FrameTooLarge { .. })
    ));
}

#[tokio::test]
async fn peer_lacking_piece_detected() {
    let sc = Script {
        lacks_piece: true,
        ..Default::default()
    };
    assert!(matches!(
        run(sc).await,
        Err(PeerError::PeerLacksPiece(INDEX))
    ));
}

#[tokio::test]
async fn never_unchoked_times_out() {
    let sc = Script {
        never_unchoke: true,
        ..Default::default()
    };
    assert!(matches!(run(sc).await, Err(PeerError::Timeout(_))));
}

#[tokio::test]
async fn stalled_transfer_times_out() {
    let sc = Script {
        stall_after: Some(1),
        ..Default::default()
    };
    assert!(matches!(run(sc).await, Err(PeerError::Timeout(_))));
}

#[tokio::test]
async fn handshake_timeout() {
    // The other end accepts but never says anything.
    let (client, _server) = duplex(1024);
    let ours = Handshake::new(INFO_HASH, OUR_ID);
    let r = PeerConn::handshake(client, &ours, NUM_PIECES, Duration::from_millis(200)).await;
    assert!(matches!(r, Err(PeerError::HandshakeTimeout)));
}

#[tokio::test]
async fn peer_closes_during_handshake() {
    let (client, server) = duplex(1024);
    drop(server);
    let ours = Handshake::new(INFO_HASH, OUR_ID);
    let r = PeerConn::handshake(client, &ours, NUM_PIECES, Duration::from_secs(1)).await;
    assert!(r.is_err());
}

#[tokio::test]
async fn records_reserved_bits_and_client() {
    let (client, server) = duplex(64 * 1024);
    tokio::spawn(fake_seeder(server, Script::default()));
    let ours = Handshake::new(INFO_HASH, OUR_ID);
    let conn = PeerConn::handshake(client, &ours, NUM_PIECES, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(conn.remote.supports_dht());
    assert!(conn.remote.supports_extensions());
    assert!(!conn.remote.supports_fast());
    assert_eq!(conn.remote.client_tag(), "-qB4630-");
}

async fn tcp_round_trip(bind: &str) -> Option<Vec<u8>> {
    let listener = match tokio::net::TcpListener::bind(bind).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("skipping {bind}: {e}");
            return None;
        }
    };
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((sock, _)) = listener.accept().await {
            fake_seeder(sock, Script::default()).await;
        }
    });
    let stream = connect_tcp(addr, Duration::from_secs(5)).await.unwrap();
    let ours = Handshake::new(INFO_HASH, OUR_ID);
    let mut conn = PeerConn::handshake(stream, &ours, NUM_PIECES, Duration::from_secs(5))
        .await
        .unwrap();
    Some(
        download_piece(&mut conn, &job(), &fast_cfg())
            .await
            .unwrap()
            .0,
    )
}

#[tokio::test]
async fn real_tcp_ipv4() {
    assert_eq!(tcp_round_trip("127.0.0.1:0").await.unwrap(), piece_data());
}

#[tokio::test]
async fn real_tcp_ipv6() {
    // Skipped (not failed) on machines without IPv6 loopback.
    if let Some(d) = tcp_round_trip("[::1]:0").await {
        assert_eq!(d, piece_data());
    }
}

#[tokio::test]
async fn tcp_refused_is_a_connect_error() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let addr = format!("127.0.0.1:{port}").parse().unwrap();
    // Generous timeout: Windows retries a closed port for ~2 s.
    let r = connect_tcp(addr, Duration::from_secs(10)).await;
    assert!(matches!(r, Err(PeerError::Connect(_))), "{:?}", r.err());
}

#[tokio::test]
async fn accept_handshake_checks_before_replying() {
    // Right torrent: we reply with our handshake.
    let (mut them, us) = duplex(1024);
    let ours = Handshake::new(INFO_HASH, OUR_ID);
    let server = tokio::spawn(async move {
        PeerConn::accept_handshake(us, &ours, NUM_PIECES, Duration::from_secs(2)).await
    });
    them.write_all(&Handshake::new(INFO_HASH, THEIR_ID).encode())
        .await
        .unwrap();
    let mut reply = [0u8; 68];
    them.read_exact(&mut reply).await.unwrap();
    assert_eq!(Handshake::decode(&reply).unwrap().peer_id, OUR_ID);
    assert_eq!(server.await.unwrap().unwrap().remote.peer_id, THEIR_ID);

    // Wrong torrent: rejected, and we never reveal our handshake.
    let (mut them, us) = duplex(1024);
    let ours = Handshake::new(INFO_HASH, OUR_ID);
    let server = tokio::spawn(async move {
        PeerConn::accept_handshake(us, &ours, NUM_PIECES, Duration::from_secs(2)).await
    });
    them.write_all(&Handshake::new([0x11; 20], THEIR_ID).encode())
        .await
        .unwrap();
    assert!(matches!(
        server.await.unwrap(),
        Err(PeerError::InfoHashMismatch)
    ));
    let mut buf = [0u8; 1];
    assert_eq!(
        them.read(&mut buf).await.unwrap(),
        0,
        "must not reply to the wrong torrent"
    );
}
