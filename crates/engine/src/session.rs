//! One long-lived connection to one peer: downloading *and* uploading.
//!
//! Downloading: ask the picker for blocks while the peer unchokes us.
//! Uploading: when the choker unchokes the peer, serve its requests for
//! pieces we have, reading blocks from disk.

use diphy_peer::{BLOCK_SIZE, Bitfield, Handshake, Message, PeerConn, PeerError, connect_tcp};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior};

use crate::choker::PeerRates;
use crate::picker::{BlockReq, PeerKey};
use crate::swarm::{Shared, VerifyMsg};

/// Largest block we serve. 16 KiB is standard; a little slack for clients
/// that ask for 32 KiB.
const MAX_UPLOAD_BLOCK: u32 = 32 * 1024;
/// Most requests we queue per peer before calling it abuse.
const MAX_QUEUED_REQUESTS: usize = 512;
/// Blocks served per loop pass, so uploads can't starve receiving.
const SERVE_BATCH: usize = 4;

/// Messages other parts of the engine send to a session.
#[derive(Debug)]
pub enum Ctrl {
    /// Another peer delivered this block first (endgame).
    Cancel(BlockReq),
    /// This peer sent data that failed a hash check.
    Ban,
    /// We just verified this piece: tell the peer.
    Have(u32),
    /// The choker decided: stop / start uploading to this peer.
    Choke,
    Unchoke,
}

/// How the connection started.
pub enum Origin {
    /// We dial the peer.
    Outgoing(SocketAddr),
    /// The peer dialled our listener.
    Incoming(TcpStream, SocketAddr),
}

impl Origin {
    pub fn addr(&self) -> SocketAddr {
        match self {
            Origin::Outgoing(a) | Origin::Incoming(_, a) => *a,
        }
    }
}

/// Why a session ended. Drives reconnect/backoff decisions.
#[derive(Debug)]
pub enum Exit {
    /// Torrent complete (and not seeding) or engine shutting down.
    Finished,
    Error(PeerError),
    /// Requests went unanswered for too long.
    Stalled,
    /// Kept us choked for too long.
    Choked,
    /// Neither side needs anything from the other.
    NotUseful,
    /// Idle connection: no messages at all.
    Silent,
    Banned,
    /// Already connected to this peer over another connection.
    Duplicate,
    /// We're both complete: nothing to exchange.
    BothSeeds,
}

impl Exit {
    pub fn category(&self) -> &'static str {
        match self {
            Exit::Finished => "finished",
            Exit::Error(e) => e.category(),
            Exit::Stalled => "stalled",
            Exit::Choked => "kept us choked",
            Exit::NotUseful => "nothing to exchange",
            Exit::Silent => "silent",
            Exit::Banned => "banned (bad data)",
            Exit::Duplicate => "duplicate connection",
            Exit::BothSeeds => "both seeds",
        }
    }

    /// Never reconnect to this address (this run).
    pub fn is_permanent(&self) -> bool {
        matches!(
            self,
            Exit::Banned
                | Exit::Duplicate
                | Exit::BothSeeds
                | Exit::Error(PeerError::InfoHashMismatch)
                | Exit::Error(PeerError::SelfConnection)
                | Exit::Error(PeerError::BadHandshake(_))
        )
    }
}

#[derive(Debug, Default, Clone)]
pub struct SessionStats {
    pub handshake_ok: bool,
    /// Payload bytes downloaded from this peer.
    pub bytes: u64,
    pub uploaded: u64,
    pub client: String,
}

pub(crate) async fn run(
    origin: Origin,
    key: PeerKey,
    shared: Arc<Shared>,
    ctrl: mpsc::UnboundedReceiver<Ctrl>,
) -> (Exit, SessionStats) {
    let mut stats = SessionStats::default();
    let cfg = &shared.cfg;
    let addr = origin.addr();
    let ours = Handshake::new(shared.info_hash, shared.our_id);
    let n = shared.num_pieces;
    let conn = match origin {
        Origin::Outgoing(addr) => {
            let stream = match connect_tcp(addr, cfg.connect_timeout).await {
                Ok(s) => s,
                Err(e) => return (Exit::Error(e), stats),
            };
            PeerConn::handshake(stream, &ours, n, cfg.handshake_timeout).await
        }
        Origin::Incoming(stream, _) => {
            let _ = stream.set_nodelay(true);
            PeerConn::accept_handshake(stream, &ours, n, cfg.handshake_timeout).await
        }
    };
    let conn = match conn {
        Ok(c) => c,
        Err(e) => return (Exit::Error(e), stats),
    };
    stats.handshake_ok = true;
    stats.client = conn.remote.client_tag();

    // One connection per peer: an incoming and an outgoing connection to the
    // same client would double-count it and waste a slot.
    let remote_id = conn.remote.peer_id;
    if !shared
        .peer_ids
        .lock()
        .expect("peer ids lock")
        .insert(remote_id)
    {
        return (Exit::Duplicate, stats);
    }

    let ipv6 = addr.is_ipv6()
        && !matches!(addr.ip(), std::net::IpAddr::V6(v) if v.to_ipv4_mapped().is_some());
    let counter = if ipv6 {
        &shared.connected_v6
    } else {
        &shared.connected_v4
    };
    counter.fetch_add(1, Ordering::Relaxed);
    let mut s = Session::new(key, shared.clone(), conn, ctrl);
    let exit = s.run().await;
    counter.fetch_sub(1, Ordering::Relaxed);
    stats.bytes = s.bytes;
    stats.uploaded = s.uploaded;

    // Give everything back, whatever the reason we stopped.
    shared
        .peer_ids
        .lock()
        .expect("peer ids lock")
        .remove(&remote_id);
    shared.rates.lock().expect("rates lock").remove(&key);
    {
        let mut p = shared.picker.lock().expect("picker lock");
        p.peer_disconnected(key);
        p.peer_gone(&s.peer_has);
    }
    (exit, stats)
}

struct Session<S> {
    key: PeerKey,
    shared: Arc<Shared>,
    conn: PeerConn<S>,
    ctrl: mpsc::UnboundedReceiver<Ctrl>,
    peer_has: Bitfield,
    // Download side.
    peer_choking: bool,
    am_interested: bool,
    outstanding: Vec<(BlockReq, Instant)>,
    pipeline: usize,
    unsolicited: u32,
    bytes: u64,
    bytes_this_tick: u64,
    // Upload side.
    am_choking: bool,
    peer_interested: bool,
    queue: VecDeque<BlockReq>,
    uploaded: u64,
    up_this_tick: u64,
    down_rate: f64,
    up_rate: f64,
    // Timers.
    last_recv: Instant,
    last_sent: Instant,
    /// When we last had a reason to stay (interest either way).
    useful_since: Instant,
    choked_since: Instant,
    /// Start of the current wait for data: when requests went out with none
    /// outstanding, or when the last block arrived.
    waiting_since: Instant,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Session<S> {
    fn new(
        key: PeerKey,
        shared: Arc<Shared>,
        conn: PeerConn<S>,
        ctrl: mpsc::UnboundedReceiver<Ctrl>,
    ) -> Self {
        let now = Instant::now();
        let n = shared.num_pieces;
        let pipeline = shared.cfg.initial_pipeline;
        Session {
            key,
            shared,
            conn,
            ctrl,
            peer_has: Bitfield::empty(n),
            peer_choking: true,
            am_interested: false,
            outstanding: Vec::new(),
            pipeline,
            unsolicited: 0,
            bytes: 0,
            bytes_this_tick: 0,
            am_choking: true,
            peer_interested: false,
            queue: VecDeque::new(),
            uploaded: 0,
            up_this_tick: 0,
            down_rate: 0.0,
            up_rate: 0.0,
            last_recv: now,
            last_sent: now,
            useful_since: now,
            choked_since: now,
            waiting_since: now,
        }
    }

    async fn run(&mut self) -> Exit {
        // Our bitfield must be the first message after the handshake.
        let have = {
            let p = self.shared.picker.lock().expect("picker lock");
            (p.have_count() > 0).then(|| p.have().as_bytes().to_vec())
        };
        if let Some(bytes) = have {
            if let Err(e) = self.send(&Message::Bitfield(bytes)).await {
                return e;
            }
        }
        self.publish_rates();

        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let serving = !self.am_choking && !self.queue.is_empty();
            let r = tokio::select! {
                c = self.ctrl.recv() => match c {
                    Some(c) => self.on_ctrl(c).await,
                    None => return Exit::Finished, // engine is shutting down
                },
                m = self.conn.recv() => match m {
                    Ok(m) => {
                        self.last_recv = Instant::now();
                        self.on_message(m).await
                    }
                    Err(e) => return Exit::Error(e),
                },
                _ = tick.tick() => self.on_tick().await,
                // Wake up to serve queued requests (e.g. after the upload
                // limiter said "not yet").
                _ = tokio::time::sleep(Duration::from_millis(20)), if serving => Ok(()),
            };
            if let Err(exit) = r {
                return exit;
            }
            if let Err(e) = self.fill_pipeline().await {
                return Exit::Error(e);
            }
            if let Err(exit) = self.serve().await {
                return exit;
            }
        }
    }

    async fn send(&mut self, m: &Message) -> Result<(), Exit> {
        self.last_sent = Instant::now();
        self.conn.send(m).await.map_err(Exit::Error)
    }

    async fn on_ctrl(&mut self, c: Ctrl) -> Result<(), Exit> {
        match c {
            Ctrl::Ban => Err(Exit::Banned),
            Ctrl::Cancel(req) => {
                if let Some(pos) = self.outstanding.iter().position(|(r, _)| *r == req) {
                    self.outstanding.swap_remove(pos);
                    self.send(&Message::Cancel {
                        index: req.index,
                        begin: req.begin,
                        length: req.length,
                    })
                    .await?;
                }
                Ok(())
            }
            Ctrl::Have(i) => {
                if !self.peer_has.has(i) {
                    self.send(&Message::Have(i)).await?;
                }
                // We may no longer need anything from this peer.
                self.update_interest().await
            }
            Ctrl::Choke => {
                if !self.am_choking {
                    self.am_choking = true;
                    // Choking discards the peer's pending requests.
                    self.queue.clear();
                    self.send(&Message::Choke).await?;
                    self.publish_rates();
                }
                Ok(())
            }
            Ctrl::Unchoke => {
                if self.am_choking {
                    self.am_choking = false;
                    self.send(&Message::Unchoke).await?;
                    self.publish_rates();
                }
                Ok(())
            }
        }
    }

    async fn on_message(&mut self, m: Message) -> Result<(), Exit> {
        let n = self.shared.num_pieces;
        match m {
            Message::Bitfield(bytes) => {
                let incoming = Bitfield::from_bytes(&bytes, n).map_err(Exit::Error)?;
                {
                    let mut p = self.shared.picker.lock().expect("picker lock");
                    for i in 0..n {
                        if incoming.has(i) && !self.peer_has.has(i) {
                            self.peer_has.set(i);
                            p.peer_has_piece(i);
                        }
                    }
                }
                self.update_interest().await?;
            }
            Message::Have(i) => {
                if i >= n {
                    return Err(Exit::Error(PeerError::Protocol(format!(
                        "have {i} out of range"
                    ))));
                }
                if !self.peer_has.has(i) {
                    self.peer_has.set(i);
                    let wanted = {
                        let mut p = self.shared.picker.lock().expect("picker lock");
                        p.peer_has_piece(i);
                        p.interesting_piece(i)
                    };
                    if wanted && !self.am_interested {
                        self.send(&Message::Interested).await?;
                        self.am_interested = true;
                        self.useful_since = Instant::now();
                    }
                }
            }
            Message::Choke => {
                if !self.peer_choking {
                    self.peer_choking = true;
                    self.choked_since = Instant::now();
                }
                // A choke discards our outstanding requests on their side.
                self.outstanding.clear();
                self.shared
                    .picker
                    .lock()
                    .expect("picker lock")
                    .release_peer(self.key);
            }
            Message::Unchoke => {
                self.peer_choking = false;
            }
            Message::Interested => {
                self.peer_interested = true;
                self.useful_since = Instant::now();
                self.publish_rates();
            }
            Message::NotInterested => {
                self.peer_interested = false;
                self.publish_rates();
            }
            Message::Piece { index, begin, data } => self.on_block(index, begin, data)?,
            Message::Request {
                index,
                begin,
                length,
            } => self.on_request(index, begin, length)?,
            Message::Cancel {
                index,
                begin,
                length,
            } => {
                let req = BlockReq {
                    index,
                    begin,
                    length,
                };
                self.queue.retain(|r| *r != req);
            }
            Message::KeepAlive | Message::Port(_) | Message::Unknown { .. } => {}
        }
        Ok(())
    }

    fn on_request(&mut self, index: u32, begin: u32, length: u32) -> Result<(), Exit> {
        let n = self.shared.num_pieces;
        let bad = |why: String| Err(Exit::Error(PeerError::Protocol(why)));
        if index >= n {
            return bad(format!("request for piece {index} out of range"));
        }
        if length == 0 || length > MAX_UPLOAD_BLOCK {
            return bad(format!("request for {length} bytes"));
        }
        let size = self.shared.storage.piece_size(index);
        if begin as u64 + length as u64 > size {
            return bad(format!("request past the end of piece {index}"));
        }
        // BEP 3: requests while choked are ignored, not an error (they may
        // have crossed our `choke` on the wire).
        if self.am_choking {
            return Ok(());
        }
        // Not ours to give (maybe they raced our `have`): ignore.
        if !self
            .shared
            .picker
            .lock()
            .expect("picker lock")
            .have()
            .has(index)
        {
            return Ok(());
        }
        let req = BlockReq {
            index,
            begin,
            length,
        };
        if self.queue.contains(&req) {
            return Ok(());
        }
        if self.queue.len() >= MAX_QUEUED_REQUESTS {
            return bad("too many queued requests".into());
        }
        self.queue.push_back(req);
        Ok(())
    }

    /// Serve a few queued requests, within the upload limit.
    async fn serve(&mut self) -> Result<(), Exit> {
        for _ in 0..SERVE_BATCH {
            if self.am_choking {
                return Ok(());
            }
            let Some(req) = self.queue.front().copied() else {
                return Ok(());
            };
            if !self.shared.upload_limit.try_take(req.length as u64) {
                return Ok(()); // the 20 ms wake-up in `run` retries
            }
            self.queue.pop_front();
            let storage = self.shared.storage.clone();
            let data = tokio::task::spawn_blocking(move || {
                storage.read_block(req.index, req.begin, req.length)
            })
            .await
            .map_err(|e| Exit::Error(PeerError::Protocol(format!("disk task failed: {e}"))))?
            .map_err(|e| Exit::Error(PeerError::Io(e)))?;
            let len = data.len() as u64;
            self.send(&Message::Piece {
                index: req.index,
                begin: req.begin,
                data,
            })
            .await?;
            self.uploaded += len;
            self.up_this_tick += len;
            self.shared.uploaded.fetch_add(len, Ordering::Relaxed);
        }
        Ok(())
    }

    fn on_block(&mut self, index: u32, begin: u32, data: Vec<u8>) -> Result<(), Exit> {
        let len = data.len() as u64;
        self.waiting_since = Instant::now();
        let pos = self.outstanding.iter().position(|(r, _)| {
            r.index == index && r.begin == begin && r.length as usize == data.len()
        });
        let Some(pos) = pos else {
            // Late after a cancel/choke, or never requested.
            self.shared.wasted.fetch_add(len, Ordering::Relaxed);
            self.unsolicited += 1;
            if self.unsolicited > 256 {
                return Err(Exit::Error(PeerError::Protocol(
                    "too many unrequested blocks".into(),
                )));
            }
            return Ok(());
        };
        self.outstanding.swap_remove(pos);
        let outcome = self
            .shared
            .picker
            .lock()
            .expect("picker lock")
            .on_block(self.key, index, begin, &data);
        if !outcome.accepted {
            self.shared.wasted.fetch_add(len, Ordering::Relaxed);
            return Ok(());
        }
        self.bytes += len;
        self.bytes_this_tick += len;
        self.useful_since = Instant::now();
        self.shared.downloaded.fetch_add(len, Ordering::Relaxed);
        if !outcome.cancel.is_empty() {
            let req = BlockReq {
                index,
                begin,
                length: data.len() as u32,
            };
            let peers = self.shared.sessions.lock().expect("sessions lock");
            for k in outcome.cancel {
                if let Some(tx) = peers.get(&k) {
                    let _ = tx.send(Ctrl::Cancel(req));
                }
            }
        }
        if let Some(done) = outcome.completed {
            let _ = self.shared.verify_tx.send(VerifyMsg::Piece(done));
        }
        Ok(())
    }

    async fn update_interest(&mut self) -> Result<(), Exit> {
        let wanted = self
            .shared
            .picker
            .lock()
            .expect("picker lock")
            .interesting(&self.peer_has);
        if wanted && !self.am_interested {
            self.send(&Message::Interested).await?;
            self.am_interested = true;
            self.useful_since = Instant::now();
        } else if !wanted && self.am_interested && self.outstanding.is_empty() {
            self.send(&Message::NotInterested).await?;
            self.am_interested = false;
        }
        Ok(())
    }

    /// Tell the choker how this peer is doing.
    fn publish_rates(&self) {
        self.shared.rates.lock().expect("rates lock").insert(
            self.key,
            PeerRates {
                key: self.key,
                interested: self.peer_interested,
                download_rate: self.down_rate,
                upload_rate: self.up_rate,
            },
        );
    }

    async fn on_tick(&mut self) -> Result<(), Exit> {
        let cfg = self.shared.cfg.clone();
        let now = Instant::now();
        let complete = self.shared.complete.load(Ordering::Relaxed);
        if complete && !cfg.seed {
            return Err(Exit::Finished);
        }
        if complete && self.peer_has.count() == self.shared.num_pieces {
            return Err(Exit::BothSeeds);
        }

        // Rates (smoothed) for the choker.
        let down = self.bytes_this_tick as f64;
        let up = self.up_this_tick as f64;
        self.down_rate = self.down_rate * 0.6 + down * 0.4;
        self.up_rate = self.up_rate * 0.6 + up * 0.4;
        self.up_this_tick = 0;
        self.publish_rates();

        // Adapt the pipeline to this peer's speed: ~1.5 s worth of blocks.
        let rate = self.bytes_this_tick;
        self.bytes_this_tick = 0;
        let target = (rate as usize * 3 / 2) / BLOCK_SIZE as usize + 4;
        let target = target.clamp(cfg.initial_pipeline.min(cfg.max_pipeline), cfg.max_pipeline);
        self.pipeline = target.max(self.pipeline * 3 / 4).min(cfg.max_pipeline);

        // Requests outstanding, but no data for too long.
        if !self.outstanding.is_empty()
            && now.duration_since(self.waiting_since) > cfg.request_timeout
        {
            return Err(Exit::Stalled);
        }
        if self.am_interested
            && self.peer_choking
            && now.duration_since(self.choked_since) > cfg.choke_timeout
        {
            return Err(Exit::Choked);
        }
        if now.duration_since(self.last_recv) > cfg.idle_timeout {
            return Err(Exit::Silent);
        }
        // Re-check interest: our needs change as other peers finish pieces.
        self.update_interest().await?;
        if self.am_interested || self.peer_interested {
            self.useful_since = now;
        } else if now.duration_since(self.useful_since) > cfg.not_useful_timeout {
            return Err(Exit::NotUseful);
        }
        if now.duration_since(self.last_sent) > cfg.keepalive_interval {
            self.send(&Message::KeepAlive).await?;
        }
        Ok(())
    }

    async fn fill_pipeline(&mut self) -> Result<(), PeerError> {
        if self.peer_choking || !self.am_interested || self.outstanding.len() >= self.pipeline {
            return Ok(());
        }
        let want = self.pipeline - self.outstanding.len();
        let reqs = self
            .shared
            .picker
            .lock()
            .expect("picker lock")
            .next_requests(self.key, &self.peer_has, want);
        if reqs.is_empty() {
            return Ok(());
        }
        let now = Instant::now();
        if self.outstanding.is_empty() {
            self.waiting_since = now;
        }
        let msgs: Vec<Message> = reqs
            .iter()
            .map(|r| Message::Request {
                index: r.index,
                begin: r.begin,
                length: r.length,
            })
            .collect();
        self.outstanding.extend(reqs.into_iter().map(|r| (r, now)));
        self.last_sent = now;
        self.conn.send_all(&msgs).await
    }
}
