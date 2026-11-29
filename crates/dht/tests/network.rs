//! Real DHT nodes talking UDP on localhost: whole-network behaviour,
//! packet loss, dead and hostile nodes, and the wire protocol as seen by a
//! raw client.

use bencode::Value;
use diphy_dht::krpc::{Body, Message, NodeInfo, Query, Response, encode_nodes};
use diphy_dht::{Dht, DhtConfig, NodeId};
use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;

fn cfg(bind: &str, nodes: Vec<SocketAddr>, drop_permille: u32) -> DhtConfig {
    let mut c = DhtConfig::new(bind.parse().unwrap());
    c.routers = vec![];
    c.restrict_ips = false; // everyone is 127.0.0.1
    c.nodes = nodes;
    c.query_timeout = Duration::from_millis(800);
    c.soft_timeout = Duration::from_millis(250);
    c.drop_permille = drop_permille;
    c
}

/// `n` nodes; each new node bootstraps from a couple of earlier ones. They
/// start together and bootstrap concurrently.
async fn network(n: usize, drop_permille: u32) -> Vec<Dht> {
    let mut nodes: Vec<Dht> = Vec::new();
    for i in 0..n {
        let boot: Vec<SocketAddr> = match i {
            0 => vec![],
            _ => vec![nodes[0].local_addr(), nodes[i / 2].local_addr()],
        };
        nodes.push(
            Dht::start(cfg("127.0.0.1:0", boot, drop_permille))
                .await
                .unwrap(),
        );
    }
    let mut set = tokio::task::JoinSet::new();
    for (i, d) in nodes.iter().enumerate().skip(1) {
        let d = d.clone();
        set.spawn(async move { (i, d.wait_bootstrapped(Duration::from_secs(15)).await) });
    }
    while let Some(r) = set.join_next().await {
        let (i, ok) = r.unwrap();
        assert!(ok, "node {i} didn't bootstrap");
    }
    // A round of lookups for random ids spreads knowledge around, like
    // normal traffic would.
    let mut set = tokio::task::JoinSet::new();
    for d in &nodes {
        let d = d.clone();
        set.spawn(async move { d.find_node(NodeId::random()).await });
    }
    while set.join_next().await.is_some() {}
    nodes
}

async fn collect(
    d: &Dht,
    info_hash: [u8; 20],
    announce: Option<u16>,
) -> (HashSet<SocketAddr>, usize) {
    let mut l = d.get_peers(info_hash, announce);
    let mut peers = HashSet::new();
    let report = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            tokio::select! {
                Some(p) = l.peers.recv() => { peers.insert(p); }
                r = &mut l.done => return r.unwrap(),
            }
        }
    })
    .await
    .expect("lookup didn't finish");
    while let Ok(p) = l.peers.try_recv() {
        peers.insert(p);
    }
    (peers, report.announced)
}

fn local(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_announced_on_one_node_are_found_from_another() {
    let nodes = network(40, 0).await;
    for d in &nodes {
        let s = d.stats().await;
        assert!(
            s.nodes >= 8,
            "node {:?} knows only {} nodes",
            s.local_addr,
            s.nodes
        );
    }
    let mut h = [0u8; 20];
    getrandom::fill(&mut h).unwrap();
    // Two peers announce from different nodes.
    let (_, announced) = collect(&nodes[7], h, Some(7777)).await;
    assert!(announced >= 4, "announced to only {announced} nodes");
    let (_, announced) = collect(&nodes[21], h, Some(8888)).await;
    assert!(announced >= 4);
    // Everyone else can find both.
    for i in [3, 15, 33, 39] {
        let (peers, _) = collect(&nodes[i], h, None).await;
        assert!(peers.contains(&local(7777)), "node {i} found {peers:?}");
        assert!(peers.contains(&local(8888)), "node {i} found {peers:?}");
    }
    // An info hash nobody announced: no peers, but the lookup finishes.
    let (peers, _) = collect(&nodes[5], [0xAB; 20], None).await;
    assert!(peers.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn works_with_heavy_packet_loss() {
    // 20% of datagrams dropped on arrival at every node: a query and its
    // reply both survive only ~64% of the time.
    let nodes = network(30, 200).await;
    let mut h = [0u8; 20];
    getrandom::fill(&mut h).unwrap();
    // Like the real client: announce, and re-run lookups until found.
    let mut announced = 0;
    for _ in 0..3 {
        announced += collect(&nodes[4], h, Some(6000)).await.1;
    }
    assert!(announced >= 4);
    for i in [11, 22, 29] {
        let mut found = false;
        for _attempt in 0..3 {
            if collect(&nodes[i], h, None).await.0.contains(&local(6000)) {
                found = true;
                break;
            }
        }
        assert!(found, "node {i} never found the peer");
    }
}

/// A port with nothing listening on it.
async fn dead_port() -> SocketAddr {
    let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    s.local_addr().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bootstraps_past_dead_nodes() {
    let live = Dht::start(cfg("127.0.0.1:0", vec![], 0)).await.unwrap();
    let helper = Dht::start(cfg("127.0.0.1:0", vec![live.local_addr()], 0))
        .await
        .unwrap();
    assert!(helper.wait_bootstrapped(Duration::from_secs(5)).await);
    // Most saved nodes are gone (sending to them makes Windows report
    // "connection reset" on the socket: must be harmless).
    let mut boot = Vec::new();
    for _ in 0..10 {
        boot.push(dead_port().await);
    }
    boot.push(live.local_addr());
    let d = Dht::start(cfg("127.0.0.1:0", boot, 0)).await.unwrap();
    assert!(d.wait_bootstrapped(Duration::from_secs(10)).await);
    let s = d.stats().await;
    assert!(s.verified >= 2, "{s:?}");
    // And it keeps working afterwards.
    let r = d.find_node(NodeId::random()).await;
    assert!(r.answered >= 2, "{r:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_to_bootstrap_from_is_not_a_hang() {
    let d = Dht::start(cfg("127.0.0.1:0", vec![], 0)).await.unwrap();
    assert!(!d.wait_bootstrapped(Duration::from_millis(500)).await);
    // A lookup with nobody to ask finishes at once, empty.
    let (peers, _) = collect(&d, [1; 20], Some(1)).await;
    assert!(peers.is_empty());

    // Only dead saved nodes: a lookup requested during bootstrap waits for
    // it to fail (a few query timeouts), then runs, instead of hanging.
    let dead = vec![dead_port().await, dead_port().await, dead_port().await];
    let d = Dht::start(cfg("127.0.0.1:0", dead, 0)).await.unwrap();
    let started = std::time::Instant::now();
    let (peers, _) = collect(&d, [2; 20], None).await;
    assert!(peers.is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

// ---- raw wire protocol --------------------------------------------------------

struct Raw {
    sock: UdpSocket,
    id: NodeId,
}

impl Raw {
    async fn new() -> Raw {
        Raw {
            sock: UdpSocket::bind("127.0.0.1:0").await.unwrap(),
            id: NodeId::random(),
        }
    }

    fn addr(&self) -> SocketAddr {
        self.sock.local_addr().unwrap()
    }

    async fn send_raw(&self, to: SocketAddr, data: &[u8]) {
        self.sock.send_to(data, to).await.unwrap();
    }

    async fn ask(&self, to: SocketAddr, tid: &[u8], q: Query) -> Message {
        let m = Message::query(tid.to_vec(), self.id, q);
        self.send_raw(to, &m.encode()).await;
        self.recv().await.expect("no reply")
    }

    async fn recv(&self) -> Option<Message> {
        let mut buf = [0u8; 4096];
        let (n, _) = tokio::time::timeout(Duration::from_secs(2), self.sock.recv_from(&mut buf))
            .await
            .ok()?
            .ok()?;
        Some(Message::decode(&buf[..n]).expect("node sent invalid KRPC"))
    }

    async fn recv_from(&self) -> Option<(Message, SocketAddr)> {
        let mut buf = [0u8; 4096];
        let (n, from) = tokio::time::timeout(Duration::from_secs(3), self.sock.recv_from(&mut buf))
            .await
            .ok()?
            .ok()?;
        Some((Message::decode(&buf[..n]).ok()?, from))
    }
}

fn expect_response(m: &Message, tid: &[u8]) -> Response {
    assert_eq!(m.tid, tid);
    match &m.body {
        Body::Response { r, .. } => r.clone(),
        other => panic!("expected a response, got {other:?}"),
    }
}

fn expect_error(m: &Message, code: i64) {
    match &m.body {
        Body::Error { code: c, .. } => assert_eq!(*c, code),
        other => panic!("expected error {code}, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serves_the_protocol_to_a_raw_client() {
    let nodes = network(12, 0).await;
    let target = nodes[0].local_addr();
    let me = Raw::new().await;
    let node_id = nodes[0].stats().await.id.unwrap();

    // ping
    let m = me.ask(target, b"p1", Query::Ping).await;
    expect_response(&m, b"p1");
    assert!(matches!(m.body, Body::Response { id, .. } if id == node_id));

    // find_node: up to 8 nodes, sorted by distance to the target.
    let t = NodeId::random();
    let r = expect_response(
        &me.ask(target, b"f1", Query::FindNode { target: t }).await,
        b"f1",
    );
    assert!(r.nodes.len() >= 8, "{} nodes", r.nodes.len());
    let d: Vec<[u8; 20]> = r.nodes.iter().map(|n| n.id.distance(&t)).collect();
    let mut sorted = d.clone();
    sorted.sort();
    assert_eq!(d, sorted);
    assert!(r.nodes6.is_empty(), "an IPv4 node returns IPv4 nodes");

    // get_peers: a token, no values yet.
    let h = NodeId::random();
    let r = expect_response(
        &me.ask(target, b"g1", Query::GetPeers { info_hash: h })
            .await,
        b"g1",
    );
    let token = r.token.expect("get_peers reply without token");
    assert!(r.values.is_empty());

    // announce_peer with a forged token: refused.
    let bad = Query::AnnouncePeer {
        info_hash: h,
        port: 5555,
        implied_port: false,
        token: b"forged".to_vec(),
    };
    expect_error(&me.ask(target, b"a0", bad).await, 203);
    // A token issued to a different IP is refused too (we can only test
    // "different bytes" from one machine; the per-IP binding is unit-tested).
    // The real token works.
    let good = Query::AnnouncePeer {
        info_hash: h,
        port: 5555,
        implied_port: false,
        token: token.clone(),
    };
    expect_response(&me.ask(target, b"a1", good).await, b"a1");
    // implied_port: the UDP source port is used instead.
    let implied = Query::AnnouncePeer {
        info_hash: h,
        port: 1,
        implied_port: true,
        token,
    };
    expect_response(&me.ask(target, b"a2", implied).await, b"a2");
    let r = expect_response(
        &me.ask(target, b"g2", Query::GetPeers { info_hash: h })
            .await,
        b"g2",
    );
    let values: HashSet<SocketAddr> = r.values.into_iter().collect();
    assert!(values.contains(&local(5555)), "{values:?}");
    assert!(values.contains(&me.addr()), "{values:?}");
    assert!(!values.contains(&local(1)));
    assert!(nodes[0].stats().await.stored_peers >= 2);

    // Unknown method: 204. Missing argument: 203, with our tid.
    expect_error(
        &me.ask(target, b"u1", Query::Unknown(b"vote".to_vec()))
            .await,
        204,
    );
    me.send_raw(
        target,
        b"d1:ad2:id20:abcdefghij0123456789e1:q9:find_node1:t2:b11:y1:qe",
    )
    .await;
    let m = me.recv().await.unwrap();
    assert_eq!(m.tid, b"b1");
    expect_error(&m, 203);

    // A query with a tid but no method: error 203.
    me.send_raw(target, b"d1:t2:aa1:y1:qe").await;
    let m = me.recv().await.unwrap();
    assert_eq!(m.tid, b"aa");
    expect_error(&m, 203);
    // Garbage gets no reply and doesn't break anything.
    for junk in [&b"garbage"[..], b"", b"d1:y1:qe", &[0xFF; 3000], b"le"] {
        me.send_raw(target, junk).await;
    }
    expect_response(&me.ask(target, b"p2", Query::Ping).await, b"p2");
    assert!(nodes[0].stats().await.bad_packets >= 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forged_replies_are_ignored() {
    let d = Dht::start(cfg("127.0.0.1:0", vec![], 0)).await.unwrap();
    let genuine = Raw::new().await;
    let spoofer = Raw::new().await;
    d.add_node(genuine.addr());
    let (q, from) = genuine.recv_from().await.expect("no ping");
    assert!(matches!(
        q.body,
        Body::Query {
            query: Query::Ping,
            ..
        }
    ));
    // Someone else answers with the right transaction id: ignored.
    let fake = Message::response(q.tid.clone(), spoofer.id, Response::default());
    spoofer.send_raw(from, &fake.encode()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let s = d.stats().await;
    assert_eq!((s.replies, s.nodes), (0, 0), "forged reply accepted");
    // A reply with an unknown transaction id: ignored.
    let stray = Message::response(b"zz".to_vec(), genuine.id, Response::default());
    genuine.send_raw(from, &stray.encode()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(d.stats().await.replies, 0);
    // The genuine reply counts.
    let real = Message::response(q.tid, genuine.id, Response::default());
    genuine.send_raw(from, &real.encode()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let s = d.stats().await;
    assert_eq!((s.replies, s.nodes, s.verified), (1, 1, 1));
    // Replaying it changes nothing.
    genuine.send_raw(from, &real_again(&genuine)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(d.stats().await.replies, 1);
}

fn real_again(r: &Raw) -> Vec<u8> {
    Message::response(b"\x00\x00".to_vec(), r.id, Response::default()).encode()
}

/// A node that answers every query with 32 made-up nodes "very close" to
/// the target (we only take 16), at addresses where nobody answers, plus
/// fake peers.
async fn liar() -> SocketAddr {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = sock.local_addr().unwrap();
    // The fake nodes point at sockets that stay open but never answer. (A
    // closed port could be reused by a DHT node of another test running in
    // parallel, which would answer and lead lookups into that network.)
    let mut holes = Vec::new();
    for _ in 0..32 {
        holes.push(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    }
    let dead: Vec<SocketAddr> = holes.iter().map(|s| s.local_addr().unwrap()).collect();
    tokio::spawn(async move {
        let _holes = holes;
        let id = NodeId::random();
        let mut buf = [0u8; 4096];
        while let Ok((n, from)) = sock.recv_from(&mut buf).await {
            let Ok(m) = Message::decode(&buf[..n]) else {
                continue;
            };
            let Body::Query { query, .. } = m.body else {
                continue;
            };
            let target = match query {
                Query::FindNode { target } => target,
                Query::GetPeers { info_hash } => info_hash,
                _ => NodeId::random(),
            };
            let nodes: Vec<NodeInfo> = dead
                .iter()
                .map(|a| {
                    let mut id = target;
                    id.0[19] ^= (a.port() & 0xFF) as u8 | 1;
                    NodeInfo { id, addr: *a }
                })
                .collect();
            // Built by hand to send more nodes than an honest node would.
            let mut r = BTreeMap::new();
            r.insert(b"id".to_vec(), Value::Bytes(id.0.to_vec()));
            r.insert(b"nodes".to_vec(), Value::Bytes(encode_nodes(&nodes, false)));
            r.insert(b"token".to_vec(), Value::Bytes(b"x".to_vec()));
            r.insert(
                b"values".to_vec(),
                Value::List(vec![Value::Bytes(vec![10, 9, 9, 9, 0, 1])]),
            );
            let mut d = BTreeMap::new();
            d.insert(b"t".to_vec(), Value::Bytes(m.tid));
            d.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
            d.insert(b"r".to_vec(), Value::Dict(r));
            let _ = sock.send_to(&bencode::encode(&Value::Dict(d)), from).await;
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn liars_slow_lookups_down_but_dont_break_them() {
    let nodes = network(25, 0).await;
    let mut h = [0u8; 20];
    getrandom::fill(&mut h).unwrap();
    collect(&nodes[3], h, Some(4242)).await;
    // A newcomer whose bootstrap list includes three liars.
    let mut boot = vec![liar().await, liar().await, liar().await];
    boot.push(nodes[0].local_addr());
    let d = Dht::start(cfg("127.0.0.1:0", boot, 0)).await.unwrap();
    assert!(d.wait_bootstrapped(Duration::from_secs(10)).await);
    let started = std::time::Instant::now();
    let mut found = false;
    for _ in 0..3 {
        let (peers, _) = collect(&d, h, None).await;
        if peers.contains(&local(4242)) {
            found = true;
            break;
        }
    }
    assert!(found, "real peer not found past the liars");
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
    // None of the made-up nodes made it into the table (they never answered).
    let s = d.stats().await;
    assert!(s.nodes <= 25 + 3, "{s:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incoming_query_floods_are_capped() {
    let mut c = cfg("127.0.0.1:0", vec![], 0);
    c.max_queries_per_sec = 50;
    let d = Dht::start(c).await.unwrap();
    let me = Raw::new().await;
    let ping = Message::query(b"fl".to_vec(), me.id, Query::Ping).encode();
    for _ in 0..400 {
        me.send_raw(d.local_addr(), &ping).await;
    }
    let mut replies = 0;
    while me.recv().await.is_some() {
        replies += 1;
        if replies > 400 {
            break;
        }
    }
    assert!(replies <= 150, "{replies} replies to a flood");
    assert!(replies >= 40, "{replies} replies");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saved_state_restores_identity_and_contacts() {
    let nodes = network(10, 0).await;
    let state = nodes[5].state().await.unwrap();
    assert_eq!(Some(state.id), nodes[5].stats().await.id);
    assert!(state.nodes.len() >= 8);
    let bytes = state.encode();
    let back = diphy_dht::SavedState::decode(&bytes).unwrap();
    let mut c = cfg(
        "127.0.0.1:0",
        back.nodes.iter().map(|n| n.addr).collect(),
        0,
    );
    c.id = Some(back.id);
    let mut nodes = nodes;
    drop(nodes.remove(5)); // the old node is gone; its id lives on
    let d = Dht::start(c).await.unwrap();
    assert!(d.wait_bootstrapped(Duration::from_secs(5)).await);
    assert_eq!(d.stats().await.id, Some(state.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipv6_nodes_find_each_other() {
    // Skip where the machine has no IPv6 loopback.
    let Ok(first) = Dht::start(cfg("[::1]:0", vec![], 0)).await else {
        eprintln!("no IPv6 loopback; skipping");
        return;
    };
    let mut nodes = vec![first];
    for _ in 0..11 {
        let d = Dht::start(cfg("[::1]:0", vec![nodes[0].local_addr()], 0))
            .await
            .unwrap();
        assert!(d.wait_bootstrapped(Duration::from_secs(5)).await);
        nodes.push(d);
    }
    let mut h = [0u8; 20];
    getrandom::fill(&mut h).unwrap();
    let (_, announced) = collect(&nodes[2], h, Some(9999)).await;
    assert!(announced >= 4);
    let (peers, _) = collect(&nodes[9], h, None).await;
    let want: SocketAddr = "[::1]:9999".parse().unwrap();
    assert!(peers.contains(&want), "{peers:?}");
    // The raw protocol uses nodes6 over IPv6.
    let sock = UdpSocket::bind("[::1]:0").await.unwrap();
    let q = Message::query(
        b"v6".to_vec(),
        NodeId::random(),
        Query::FindNode {
            target: NodeId::random(),
        },
    );
    sock.send_to(&q.encode(), nodes[0].local_addr())
        .await
        .unwrap();
    let mut buf = [0u8; 4096];
    let (n, _) = tokio::time::timeout(Duration::from_secs(2), sock.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let r = expect_response(&Message::decode(&buf[..n]).unwrap(), b"v6");
    assert!(r.nodes.is_empty() && r.nodes6.len() >= 8, "{r:?}");
}
