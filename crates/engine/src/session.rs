//! One long-lived connection to one peer.
//!
//! Unlike `diphy_peer::download_piece` (one piece, then done), a session
//! keeps downloading whatever the picker hands it until the torrent is
//! complete, the peer stops being useful, or something goes wrong.

use diphy_peer::{BLOCK_SIZE, Bitfield, Handshake, Message, PeerConn, PeerError, connect_tcp};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior};

use crate::picker::{BlockReq, PeerKey};
use crate::swarm::{Shared, VerifyMsg};

/// Messages other parts of the engine send to a session.
#[derive(Debug)]
pub enum Ctrl {
    /// Another peer delivered this block first (endgame).
    Cancel(BlockReq),
    /// This peer sent data that failed a hash check.
    Ban,
}

/// Why a session ended. Drives reconnect/backoff decisions.
#[derive(Debug)]
pub enum Exit {
    /// Torrent complete or engine shutting down.
    Finished,
    Error(PeerError),
    /// Requests went unanswered for too long.
    Stalled,
    /// Kept us choked for too long.
    Choked,
    /// Has nothing we need.
    NotUseful,
    /// Idle connection: no messages at all.
    Silent,
    Banned,
}

impl Exit {
    pub fn category(&self) -> &'static str {
        match self {
            Exit::Finished => "finished",
            Exit::Error(e) => e.category(),
            Exit::Stalled => "stalled",
            Exit::Choked => "kept us choked",
            Exit::NotUseful => "nothing we need",
            Exit::Silent => "silent",
            Exit::Banned => "banned (bad data)",
        }
    }

    /// Never reconnect to this address.
    pub fn is_permanent(&self) -> bool {
        matches!(
            self,
            Exit::Banned
                | Exit::Error(PeerError::InfoHashMismatch)
                | Exit::Error(PeerError::SelfConnection)
                | Exit::Error(PeerError::BadHandshake(_))
        )
    }
}

#[derive(Debug, Default, Clone)]
pub struct SessionStats {
    pub handshake_ok: bool,
    pub bytes: u64,
    pub client: String,
}

pub(crate) async fn run(
    addr: SocketAddr,
    key: PeerKey,
    shared: Arc<Shared>,
    ctrl: mpsc::UnboundedReceiver<Ctrl>,
) -> (Exit, SessionStats) {
    let mut stats = SessionStats::default();
    let cfg = &shared.cfg;
    let stream = match connect_tcp(addr, cfg.connect_timeout).await {
        Ok(s) => s,
        Err(e) => return (Exit::Error(e), stats),
    };
    let ours = Handshake::new(shared.info_hash, shared.our_id);
    let conn =
        match PeerConn::handshake(stream, &ours, shared.num_pieces, cfg.handshake_timeout).await {
            Ok(c) => c,
            Err(e) => return (Exit::Error(e), stats),
        };
    stats.handshake_ok = true;
    stats.client = conn.remote.client_tag();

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

    // Give everything back, whatever the reason we stopped.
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
    peer_choking: bool,
    am_interested: bool,
    outstanding: Vec<(BlockReq, Instant)>,
    pipeline: usize,
    unsolicited: u32,
    bytes: u64,
    bytes_this_tick: u64,
    last_recv: Instant,
    last_sent: Instant,
    /// When we last had a reason to stay (useful data, or interest).
    useful_since: Instant,
    choked_since: Instant,
    /// Start of the current wait for data: when requests went out with none
    /// outstanding, or when the last block arrived. A slow peer that keeps
    /// delivering is fine; one that delivers nothing for too long is not.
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
            last_recv: now,
            last_sent: now,
            useful_since: now,
            choked_since: now,
            waiting_since: now,
        }
    }

    async fn run(&mut self) -> Exit {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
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
            };
            if let Err(exit) = r {
                return exit;
            }
            if let Err(e) = self.fill_pipeline().await {
                return Exit::Error(e);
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
            Message::Piece { index, begin, data } => self.on_block(index, begin, data)?,
            // We don't upload yet: never unchoke peers, ignore their requests.
            Message::Interested
            | Message::NotInterested
            | Message::Request { .. }
            | Message::Cancel { .. }
            | Message::KeepAlive
            | Message::Port(_)
            | Message::Unknown { .. } => {}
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

    async fn on_tick(&mut self) -> Result<(), Exit> {
        let cfg = self.shared.cfg.clone();
        let now = Instant::now();
        if self.shared.complete.load(Ordering::Relaxed) {
            return Err(Exit::Finished);
        }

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
        if self.am_interested {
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
