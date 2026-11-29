//! A running DHT node: one UDP socket, one task.
//!
//! The task owns all state (routing table, pending queries, lookups, the
//! peer store), so there are no locks. [`Dht`] is a cheap handle that sends
//! it commands; the node stops when every handle is dropped.
//!
//! One node serves one address family. To be on both the IPv4 and the IPv6
//! DHT (BEP 32), run two nodes, one per socket.

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};

use crate::id::NodeId;
use crate::krpc::{Body, KrpcError, Message, NodeInfo, Query, Response, error_code, usable_addr};
use crate::lookup::Lookup;
use crate::routing::{K, RoutingTable, Seen};
use crate::state::SavedState;
use crate::store::PeerStore;
use crate::token::Tokens;

/// Well-known bootstrap nodes. They only answer find_node/get_peers with
/// other nodes, which is all we need to get in.
pub const DEFAULT_ROUTERS: &[&str] = &[
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
    "dht.aelitis.com:6881",
];

#[derive(Debug, Clone)]
pub struct DhtConfig {
    /// Where to listen, e.g. `0.0.0.0:6881` or `[::]:6881`.
    pub bind: SocketAddr,
    /// Our node id (keep the saved one between runs); random if `None`.
    pub id: Option<NodeId>,
    /// Nodes to start from (e.g. saved last time).
    pub nodes: Vec<SocketAddr>,
    /// Bootstrap routers as `host:port`, resolved in the background.
    pub routers: Vec<String>,
    /// At most one routing-table entry per IP (turn off only for tests on
    /// one machine, where every node is 127.0.0.1).
    pub restrict_ips: bool,
    /// A query unanswered for this long has failed.
    pub query_timeout: Duration,
    /// After this long, a lookup stops waiting for a slow node and asks
    /// another one in parallel.
    pub soft_timeout: Duration,
    /// Answer at most this many incoming queries per second.
    pub max_queries_per_sec: u32,
    /// Testing aid: drop this many incoming datagrams per thousand.
    pub drop_permille: u32,
}

impl DhtConfig {
    pub fn new(bind: SocketAddr) -> Self {
        DhtConfig {
            bind,
            id: None,
            nodes: Vec::new(),
            routers: DEFAULT_ROUTERS.iter().map(|s| s.to_string()).collect(),
            restrict_ips: true,
            query_timeout: Duration::from_secs(4),
            soft_timeout: Duration::from_millis(1200),
            max_queries_per_sec: 500,
            drop_permille: 0,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct DhtStats {
    pub local_addr: Option<SocketAddr>,
    pub id: Option<NodeId>,
    /// Nodes in the routing table / of those, ones that answered us.
    pub nodes: usize,
    pub verified: usize,
    /// True once we know enough nodes to do lookups (a bootstrap lookup
    /// found some, or `K` nodes have answered us).
    pub bootstrapped: bool,
    pub lookups: usize,
    pub queries_sent: u64,
    pub replies: u64,
    pub timeouts: u64,
    pub queries_received: u64,
    pub announces_received: u64,
    pub stored_peers: usize,
    /// Datagrams that weren't valid KRPC.
    pub bad_packets: u64,
}

#[derive(Debug, Clone, Default)]
pub struct LookupReport {
    pub queried: usize,
    pub answered: usize,
    /// Distinct peers found (get_peers only).
    pub peers: usize,
    /// announce_peer messages sent.
    pub announced: usize,
    pub elapsed: Duration,
}

/// A get_peers lookup in progress: peers arrive on `peers` as they're
/// found; `done` fires when the lookup (and any announce) is finished.
pub struct PeerLookup {
    pub peers: mpsc::UnboundedReceiver<SocketAddr>,
    pub done: oneshot::Receiver<LookupReport>,
}

enum Cmd {
    GetPeers {
        info_hash: NodeId,
        announce_port: Option<u16>,
        out: mpsc::UnboundedSender<SocketAddr>,
        done: oneshot::Sender<LookupReport>,
    },
    FindNode {
        target: NodeId,
        done: oneshot::Sender<LookupReport>,
    },
    Ping(SocketAddr),
    Stats(oneshot::Sender<DhtStats>),
    Save(oneshot::Sender<SavedState>),
}

#[derive(Clone)]
pub struct Dht {
    cmd: mpsc::UnboundedSender<Cmd>,
    local_addr: SocketAddr,
}

fn bind_socket(addr: SocketAddr) -> io::Result<UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let domain = if addr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let s = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        // Separate IPv4 and IPv6 nodes, so both can use the same port.
        s.set_only_v6(true)?;
    }
    // Bursts of replies arrive at once during lookups.
    let _ = s.set_recv_buffer_size(1 << 20);
    s.set_nonblocking(true)?;
    s.bind(&addr.into())?;
    UdpSocket::from_std(s.into())
}

impl Dht {
    /// Bind the socket and start the node. Bootstrapping starts right away
    /// in the background.
    pub async fn start(cfg: DhtConfig) -> io::Result<Dht> {
        let sock = Arc::new(bind_socket(cfg.bind)?);
        let local_addr = sock.local_addr()?;
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (router_tx, router_rx) = mpsc::unbounded_channel();
        // Resolve the bootstrap routers without holding anything up.
        let v6 = local_addr.is_ipv6();
        let routers = cfg.routers.clone();
        tokio::spawn(async move {
            for r in routers {
                let found =
                    tokio::time::timeout(Duration::from_secs(5), tokio::net::lookup_host(r)).await;
                if let Ok(Ok(addrs)) = found {
                    let addrs: Vec<SocketAddr> = addrs.filter(|a| a.is_ipv6() == v6).collect();
                    if router_tx.send(addrs).is_err() {
                        return;
                    }
                }
            }
        });
        let actor = Actor::new(cfg, sock, local_addr);
        tokio::spawn(actor.run(cmd_rx, router_rx));
        Ok(Dht {
            cmd: cmd_tx,
            local_addr,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Find peers for `info_hash`. With `announce_port`, also tell the
    /// closest nodes that we're a peer on that (TCP) port.
    pub fn get_peers(&self, info_hash: [u8; 20], announce_port: Option<u16>) -> PeerLookup {
        let (out, peers) = mpsc::unbounded_channel();
        let (done_tx, done) = oneshot::channel();
        let _ = self.cmd.send(Cmd::GetPeers {
            info_hash: NodeId(info_hash),
            announce_port,
            out,
            done: done_tx,
        });
        PeerLookup { peers, done }
    }

    /// Look up the nodes closest to `target` (fills the routing table).
    pub async fn find_node(&self, target: NodeId) -> LookupReport {
        let (tx, rx) = oneshot::channel();
        let _ = self.cmd.send(Cmd::FindNode { target, done: tx });
        rx.await.unwrap_or_default()
    }

    /// Tell the node about another node (e.g. from a peer's PORT message);
    /// it's pinged and added if it answers.
    pub fn add_node(&self, addr: SocketAddr) {
        let _ = self.cmd.send(Cmd::Ping(addr));
    }

    pub async fn stats(&self) -> DhtStats {
        let (tx, rx) = oneshot::channel();
        let _ = self.cmd.send(Cmd::Stats(tx));
        rx.await.unwrap_or_default()
    }

    /// Our id and the nodes worth saving for next time.
    pub async fn state(&self) -> Option<SavedState> {
        let (tx, rx) = oneshot::channel();
        let _ = self.cmd.send(Cmd::Save(tx));
        rx.await.ok()
    }

    /// Wait until bootstrapping found nodes, or `timeout` passes.
    pub async fn wait_bootstrapped(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.stats().await.bootstrapped {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

// ---- the node task --------------------------------------------------------------

enum Purpose {
    Ping,
    Lookup(u64),
    Announce,
}

struct Pending {
    addr: SocketAddr,
    sent: Instant,
    purpose: Purpose,
}

enum JobKind {
    /// Finding nodes near our own id (joins the network).
    Bootstrap,
    FindNode,
    GetPeers {
        out: mpsc::UnboundedSender<SocketAddr>,
        announce_port: Option<u16>,
        seen: HashSet<SocketAddr>,
    },
}

struct Job {
    lookup: Lookup,
    kind: JobKind,
    done: Option<oneshot::Sender<LookupReport>>,
    started: Instant,
    answered: usize,
}

/// Most peers reported per lookup.
const MAX_PEERS_PER_LOOKUP: usize = 2000;
/// Most queries outstanding at once (all lookups together).
const MAX_PENDING: usize = 1000;
/// A get_peers request waits this long for bootstrapping to finish.
const WAIT_FOR_BOOTSTRAP: Duration = Duration::from_secs(10);
/// Bootstrapping again while the table is (nearly) empty: after 2 s, 4 s,
/// 8 s, ... up to this. Quick retries matter on lossy networks, where the
/// first few queries to the only nodes we know can all be lost.
const MAX_BOOTSTRAP_BACKOFF: Duration = Duration::from_secs(30);
const REFRESH_AGE: Duration = Duration::from_secs(15 * 60);

struct Actor {
    cfg: DhtConfig,
    sock: Arc<UdpSocket>,
    local_addr: SocketAddr,
    v6: bool,
    table: RoutingTable,
    tokens: Tokens,
    store: PeerStore,
    pending: HashMap<u16, Pending>,
    next_tid: u16,
    jobs: HashMap<u64, Job>,
    next_job: u64,
    routers: Vec<SocketAddr>,
    /// get_peers requests waiting for bootstrapping.
    parked: Vec<(Instant, Cmd)>,
    bootstrap_job: Option<u64>,
    bootstrapped: bool,
    /// Failed bootstrap attempts in a row, and when to try again.
    bootstrap_failures: u32,
    next_bootstrap: Instant,
    /// Bootstrap router names are still being looked up.
    routers_resolving: bool,
    last_maintenance: Instant,
    rate_window: Instant,
    rate_count: u32,
    rng: u64,
    stats: DhtStats,
}

impl Actor {
    fn new(cfg: DhtConfig, sock: Arc<UdpSocket>, local_addr: SocketAddr) -> Actor {
        let now = Instant::now();
        let id = cfg.id.unwrap_or_else(NodeId::random);
        let mut seed = [0u8; 8];
        getrandom::fill(&mut seed).expect("OS random number generator failed");
        let mut tid = [0u8; 2];
        getrandom::fill(&mut tid).expect("OS random number generator failed");
        Actor {
            table: RoutingTable::new(id, cfg.restrict_ips, now),
            v6: local_addr.is_ipv6(),
            cfg,
            sock,
            local_addr,
            tokens: Tokens::new(now),
            store: PeerStore::default(),
            pending: HashMap::new(),
            next_tid: u16::from_be_bytes(tid),
            jobs: HashMap::new(),
            next_job: 1,
            routers: Vec::new(),
            parked: Vec::new(),
            bootstrap_job: None,
            bootstrapped: false,
            bootstrap_failures: 0,
            next_bootstrap: now,
            routers_resolving: true,
            last_maintenance: now,
            rate_window: now,
            rate_count: 0,
            rng: u64::from_le_bytes(seed) | 1,
            stats: DhtStats::default(),
        }
    }

    fn own(&self) -> NodeId {
        self.table.own_id()
    }

    fn right_family(&self, a: &SocketAddr) -> bool {
        a.is_ipv6() == self.v6 && usable_addr(a) && *a != self.local_addr
    }

    async fn run(
        mut self,
        mut cmd_rx: mpsc::UnboundedReceiver<Cmd>,
        mut router_rx: mpsc::UnboundedReceiver<Vec<SocketAddr>>,
    ) {
        self.start_bootstrap(Instant::now());
        let mut buf = vec![0u8; 4096];
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut routers_open = true;
        loop {
            tokio::select! {
                r = self.sock.recv_from(&mut buf) => {
                    // Errors are ignored: Windows reports an ICMP "port
                    // unreachable" from an earlier send as an error on the
                    // next receive (WSAECONNRESET), harmless for UDP.
                    if let Ok((n, from)) = r {
                        self.on_packet(&buf[..n], from).await;
                    }
                }
                c = cmd_rx.recv() => match c {
                    Some(c) => self.on_cmd(c, Instant::now()).await,
                    None => return, // every handle dropped
                },
                r = router_rx.recv(), if routers_open => match r {
                    Some(addrs) => self.on_routers(addrs).await,
                    None => {
                        routers_open = false;
                        self.routers_resolving = false;
                        if self.bootstrap_job.is_none() && !self.bootstrapped {
                            // Nothing to bootstrap from (yet): don't keep
                            // lookups waiting; maintenance retries later.
                            self.unpark(Instant::now()).await;
                        }
                        self.drive().await;
                    }
                },
                _ = tick.tick() => self.on_tick().await,
            }
        }
    }

    // ---- sending ------------------------------------------------------------

    fn new_tid(&mut self) -> u16 {
        loop {
            self.next_tid = self.next_tid.wrapping_add(1);
            if !self.pending.contains_key(&self.next_tid) {
                return self.next_tid;
            }
        }
    }

    async fn send(&mut self, m: &Message, to: SocketAddr) {
        // Errors (unreachable networks, ...) show up as timeouts later.
        let _ = self.sock.send_to(&m.encode(), to).await;
    }

    async fn query(&mut self, to: SocketAddr, q: Query, purpose: Purpose) -> bool {
        if self.pending.len() >= MAX_PENDING || !self.right_family(&to) {
            return false;
        }
        let tid = self.new_tid();
        let m = Message::query(tid.to_be_bytes().to_vec(), self.own(), q);
        self.pending.insert(
            tid,
            Pending {
                addr: to,
                sent: Instant::now(),
                purpose,
            },
        );
        self.stats.queries_sent += 1;
        self.send(&m, to).await;
        true
    }

    // ---- commands -----------------------------------------------------------

    async fn on_cmd(&mut self, c: Cmd, now: Instant) {
        match c {
            Cmd::GetPeers { .. }
                if !self.bootstrapped
                    && (self.bootstrap_job.is_some() || self.routers_resolving) =>
            {
                // Bootstrapping: a lookup now would only reach the routers.
                self.parked.push((now, c));
            }
            Cmd::GetPeers {
                info_hash,
                announce_port,
                out,
                done,
            } => {
                let kind = JobKind::GetPeers {
                    out,
                    announce_port,
                    seen: HashSet::new(),
                };
                self.start_job(info_hash, kind, Some(done), now).await;
            }
            Cmd::FindNode { target, done } => {
                self.start_job(target, JobKind::FindNode, Some(done), now)
                    .await;
            }
            Cmd::Ping(addr) => {
                let known = self.table.get(&addr).is_some_and(|e| {
                    now.saturating_duration_since(e.last_seen) < Duration::from_secs(60)
                });
                let busy = self.pending.values().any(|p| p.addr == addr);
                if !known && !busy {
                    self.query(addr, Query::Ping, Purpose::Ping).await;
                }
            }
            Cmd::Stats(reply) => {
                let mut s = self.stats.clone();
                s.local_addr = Some(self.local_addr);
                s.id = Some(self.own());
                s.nodes = self.table.len();
                s.verified = self.table.verified_len();
                s.bootstrapped = self.bootstrapped;
                s.lookups = self.jobs.len();
                s.stored_peers = self.store.peers();
                let _ = reply.send(s);
            }
            Cmd::Save(reply) => {
                let _ = reply.send(SavedState {
                    id: self.own(),
                    nodes: self.table.nodes(),
                });
            }
        }
    }

    async fn on_routers(&mut self, addrs: Vec<SocketAddr>) {
        for a in addrs {
            if self.right_family(&a) && !self.routers.contains(&a) {
                self.routers.push(a);
                if let Some(job) = self.bootstrap_job.and_then(|id| self.jobs.get_mut(&id)) {
                    job.lookup.add(None, a);
                }
            }
        }
        if self.bootstrap_job.is_none() && self.table.verified_len() < K {
            self.start_bootstrap(Instant::now());
        }
        self.drive().await;
    }

    fn start_bootstrap(&mut self, now: Instant) {
        let own = self.own();
        let mut lookup = Lookup::new(own, own, K, self.cfg.soft_timeout);
        for n in self.table.closest(&own, K * 2) {
            lookup.add(Some(n.id), n.addr);
        }
        for a in self.cfg.nodes.iter().chain(&self.routers) {
            if self.right_family(a) {
                lookup.add(None, *a);
            }
        }
        let id = self.next_job;
        self.next_job += 1;
        self.jobs.insert(
            id,
            Job {
                lookup,
                kind: JobKind::Bootstrap,
                done: None,
                started: now,
                answered: 0,
            },
        );
        self.bootstrap_job = Some(id);
    }

    async fn start_job(
        &mut self,
        target: NodeId,
        kind: JobKind,
        done: Option<oneshot::Sender<LookupReport>>,
        now: Instant,
    ) {
        let mut lookup = Lookup::new(target, self.own(), K, self.cfg.soft_timeout);
        let seeds = self.table.closest(&target, K * 2);
        let few = seeds.len() < K;
        for n in seeds {
            lookup.add(Some(n.id), n.addr);
        }
        if few {
            // Not much in the table yet: the routers can point the way.
            for a in self.cfg.nodes.iter().chain(&self.routers) {
                if a.is_ipv6() == self.v6 {
                    lookup.add(None, *a);
                }
            }
        }
        let id = self.next_job;
        self.next_job += 1;
        self.jobs.insert(
            id,
            Job {
                lookup,
                kind,
                done,
                started: now,
                answered: 0,
            },
        );
        self.drive().await;
    }

    // ---- receiving ------------------------------------------------------------

    fn rate_ok(&mut self, now: Instant) -> bool {
        if now.saturating_duration_since(self.rate_window) >= Duration::from_secs(1) {
            self.rate_window = now;
            self.rate_count = 0;
        }
        self.rate_count += 1;
        self.rate_count <= self.cfg.max_queries_per_sec
    }

    fn should_drop(&mut self) -> bool {
        if self.cfg.drop_permille == 0 {
            return false;
        }
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        (self.rng % 1000) < self.cfg.drop_permille as u64
    }

    async fn on_packet(&mut self, data: &[u8], from: SocketAddr) {
        if self.should_drop() || !usable_addr(&from) {
            return;
        }
        let now = Instant::now();
        let msg = match Message::decode(data) {
            Ok(m) => m,
            Err(KrpcError::BadQuery { tid, reason }) => {
                self.stats.bad_packets += 1;
                if self.rate_ok(now) {
                    let e = Message::error(tid, error_code::PROTOCOL, &reason);
                    self.send(&e, from).await;
                }
                return;
            }
            Err(KrpcError::Malformed(_)) => {
                self.stats.bad_packets += 1;
                return;
            }
        };
        match msg.body {
            Body::Query { id, query } => {
                if !self.rate_ok(now) {
                    return;
                }
                self.stats.queries_received += 1;
                if !msg.read_only && self.right_family(&from) {
                    self.table.insert(id, from, Seen::Query, now);
                }
                self.answer(msg.tid, query, from, now).await;
            }
            Body::Response { id, r } => {
                self.on_response(&msg.tid, id, r, from, msg.read_only, now)
                    .await;
            }
            Body::Error { .. } => {
                // The node is alive but couldn't help: the lookup moves on.
                if let Some(p) = self.take_pending(&msg.tid, from) {
                    if let Purpose::Lookup(job) = p.purpose {
                        if let Some(j) = self.jobs.get_mut(&job) {
                            j.lookup.on_fail(from);
                        }
                    }
                }
                self.drive().await;
            }
        }
    }

    /// The pending query this message answers, if it really comes from the
    /// node we asked (anyone can forge a transaction id; forging the source
    /// address of a UDP reply is much harder for an off-path attacker).
    fn take_pending(&mut self, tid: &[u8], from: SocketAddr) -> Option<Pending> {
        let tid = u16::from_be_bytes(<[u8; 2]>::try_from(tid).ok()?);
        if self.pending.get(&tid)?.addr != from {
            return None;
        }
        self.pending.remove(&tid)
    }

    async fn answer(&mut self, tid: Vec<u8>, q: Query, from: SocketAddr, now: Instant) {
        let own = self.own();
        let nodes_for = |table: &RoutingTable, target: &NodeId, v6: bool| {
            let n = table.closest(target, K);
            if v6 {
                Response {
                    nodes6: n,
                    ..Response::default()
                }
            } else {
                Response {
                    nodes: n,
                    ..Response::default()
                }
            }
        };
        let reply = match q {
            Query::Ping => Message::response(tid, own, Response::default()),
            Query::FindNode { target } => {
                Message::response(tid, own, nodes_for(&self.table, &target, self.v6))
            }
            Query::GetPeers { info_hash } => {
                let mut r = nodes_for(&self.table, &info_hash, self.v6);
                r.values = self.store.get(&info_hash, self.v6, now);
                r.token = Some(self.tokens.issue(&from.ip()));
                Message::response(tid, own, r)
            }
            Query::AnnouncePeer {
                info_hash,
                port,
                implied_port,
                token,
            } => {
                let port = if implied_port { from.port() } else { port };
                if !self.tokens.check(&from.ip(), &token) {
                    Message::error(tid, error_code::PROTOCOL, "bad token")
                } else if port == 0 {
                    Message::error(tid, error_code::PROTOCOL, "bad port")
                } else {
                    self.stats.announces_received += 1;
                    self.store
                        .add(info_hash, SocketAddr::new(from.ip(), port), now);
                    Message::response(tid, own, Response::default())
                }
            }
            Query::Unknown(_) => Message::error(tid, error_code::METHOD_UNKNOWN, "method unknown"),
        };
        self.send(&reply, from).await;
    }

    async fn on_response(
        &mut self,
        tid: &[u8],
        id: NodeId,
        r: Response,
        from: SocketAddr,
        read_only: bool,
        now: Instant,
    ) {
        let Some(p) = self.take_pending(tid, from) else {
            return; // late, unsolicited or forged
        };
        self.stats.replies += 1;
        if !read_only {
            self.table.insert(id, from, Seen::Response, now);
        }
        // A full bucket's worth of nodes answering is enough to work with;
        // no need to wait for the bootstrap lookup's slowest queries.
        if !self.bootstrapped && self.table.verified_len() >= K {
            self.bootstrapped = true;
            Box::pin(self.unpark(now)).await;
        }
        if let Purpose::Lookup(job_id) = p.purpose {
            let nodes: Vec<NodeInfo> = if self.v6 { r.nodes6 } else { r.nodes }
                .into_iter()
                .filter(|n| self.right_family(&n.addr))
                .collect();
            if let Some(job) = self.jobs.get_mut(&job_id) {
                job.answered += 1;
                job.lookup.on_reply(from, id, &nodes, r.token);
                if let JobKind::GetPeers { out, seen, .. } = &mut job.kind {
                    for v in r.values {
                        if seen.len() < MAX_PEERS_PER_LOOKUP && seen.insert(v) {
                            let _ = out.send(v);
                        }
                    }
                }
            }
        }
        self.drive().await;
    }

    // ---- lookups and maintenance ---------------------------------------------

    /// Send whatever queries the lookups want now; finish completed ones.
    async fn drive(&mut self) {
        let now = Instant::now();
        let ids: Vec<u64> = self.jobs.keys().copied().collect();
        for id in ids {
            let Some(job) = self.jobs.get_mut(&id) else {
                continue; // finished by a nested call
            };
            let target = job.lookup.target();
            let get_peers = matches!(job.kind, JobKind::GetPeers { .. });
            let to_ask = job.lookup.next(now);
            for a in to_ask {
                let q = if get_peers {
                    Query::GetPeers { info_hash: target }
                } else {
                    Query::FindNode { target }
                };
                if !self.query(a, q, Purpose::Lookup(id)).await {
                    if let Some(j) = self.jobs.get_mut(&id) {
                        j.lookup.on_fail(a);
                    }
                }
            }
            let waiting_for_routers = self.routers_resolving
                && self.bootstrap_job == Some(id)
                && self.jobs.get(&id).is_some_and(|j| j.lookup.queries() == 0);
            if !waiting_for_routers && self.jobs.get(&id).is_some_and(|j| j.lookup.is_done(now)) {
                self.finish(id, now).await;
            }
        }
    }

    async fn finish(&mut self, id: u64, now: Instant) {
        let Some(job) = self.jobs.remove(&id) else {
            return;
        };
        let mut report = LookupReport {
            queried: job.lookup.queries(),
            answered: job.answered,
            elapsed: now.saturating_duration_since(job.started),
            ..LookupReport::default()
        };
        match job.kind {
            JobKind::Bootstrap => {
                self.bootstrap_job = None;
                if self.table.verified_len() > 0 {
                    self.bootstrapped = true;
                }
                if self.table.verified_len() >= K {
                    self.bootstrap_failures = 0;
                    self.next_bootstrap = now + MAX_BOOTSTRAP_BACKOFF;
                } else {
                    let backoff = Duration::from_secs(2u64 << self.bootstrap_failures.min(4));
                    self.bootstrap_failures += 1;
                    self.next_bootstrap = now + backoff.min(MAX_BOOTSTRAP_BACKOFF);
                }
                self.unpark(now).await;
            }
            JobKind::FindNode => {}
            JobKind::GetPeers {
                announce_port,
                seen,
                ..
            } => {
                report.peers = seen.len();
                if let Some(port) = announce_port {
                    let target = job.lookup.target();
                    for (node, token) in job.lookup.closest_answered() {
                        let Some(token) = token else { continue };
                        let q = Query::AnnouncePeer {
                            info_hash: target,
                            port,
                            implied_port: false,
                            token,
                        };
                        if self.query(node.addr, q, Purpose::Announce).await {
                            report.announced += 1;
                        }
                    }
                }
            }
        }
        if let Some(done) = job.done {
            let _ = done.send(report);
        }
    }

    /// Start the get_peers requests that waited for bootstrapping (called
    /// when waiting is over: bootstrapped, bootstrap failed, or timed out).
    async fn unpark(&mut self, now: Instant) {
        let parked = std::mem::take(&mut self.parked);
        for (_, c) in parked {
            if let Cmd::GetPeers {
                info_hash,
                announce_port,
                out,
                done,
            } = c
            {
                let kind = JobKind::GetPeers {
                    out,
                    announce_port,
                    seen: HashSet::new(),
                };
                Box::pin(self.start_job(info_hash, kind, Some(done), now)).await;
            }
        }
    }

    async fn on_tick(&mut self) {
        let now = Instant::now();
        // Timeouts.
        let expired: Vec<u16> = self
            .pending
            .iter()
            .filter(|(_, p)| now.saturating_duration_since(p.sent) >= self.cfg.query_timeout)
            .map(|(t, _)| *t)
            .collect();
        for tid in expired {
            let p = self.pending.remove(&tid).expect("pending exists");
            self.stats.timeouts += 1;
            self.table.failed(&p.addr);
            if let Purpose::Lookup(job) = p.purpose {
                if let Some(j) = self.jobs.get_mut(&job) {
                    j.lookup.on_fail(p.addr);
                }
            }
        }
        // Requests that waited too long for bootstrapping go ahead anyway.
        if self
            .parked
            .first()
            .is_some_and(|(t, _)| now.saturating_duration_since(*t) >= WAIT_FOR_BOOTSTRAP)
        {
            if let Some(b) = self.bootstrap_job.take() {
                // Let the bootstrap lookup keep running as a plain lookup.
                if let Some(j) = self.jobs.get_mut(&b) {
                    j.kind = JobKind::FindNode;
                }
            }
            self.unpark(now).await;
        }
        // Lost (or never had) enough of the network: bootstrap again.
        if self.bootstrap_job.is_none()
            && self.table.verified_len() < K
            && now >= self.next_bootstrap
        {
            self.start_bootstrap(now);
        }
        self.drive().await;

        if now.saturating_duration_since(self.last_maintenance) < Duration::from_secs(5) {
            return;
        }
        self.last_maintenance = now;
        self.tokens.maybe_rotate(now);
        self.store.expire(now);
        if self.table.verified_len() > 0 {
            self.bootstrapped = true;
        }
        // Check on nodes we haven't heard from in a while.
        for n in self.table.questionable(now, 2) {
            if !self.pending.values().any(|p| p.addr == n.addr) {
                self.query(n.addr, Query::Ping, Purpose::Ping).await;
            }
        }
        // Refresh one quiet bucket at a time.
        if self.jobs.len() < 4 {
            if let Some(b) = self.table.stale_bucket(now, REFRESH_AGE) {
                self.table.touch_bucket(b, now);
                let target = self.own().random_with_prefix(b);
                self.start_job(target, JobKind::FindNode, None, now).await;
            }
        }
    }
}
