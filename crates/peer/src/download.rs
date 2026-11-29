//! Download and verify one piece from one peer.
//!
//! The four per-connection flags (BEP 3), as seen from our side:
//! - `am_choking`: always true for now; we don't upload yet, so any
//!   `request` from the peer is ignored.
//! - `am_interested`: set once we learn the peer has the piece we want.
//! - `peer_choking`: starts true. We may only send `request`s while false.
//!   A `choke` cancels everything we had outstanding, so those blocks go
//!   back in the queue.
//! - `peer_interested`: recorded, unused until we upload.

use sha1::{Digest, Sha1};
use std::collections::VecDeque;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::Instant;

use crate::bitfield::Bitfield;
use crate::conn::PeerConn;
use crate::error::PeerError;
use crate::message::{BLOCK_SIZE, Message};

#[derive(Debug, Clone)]
pub struct PieceJob {
    pub index: u32,
    /// Length of this piece (the last piece is usually shorter).
    pub length: u32,
    pub hash: [u8; 20],
    pub num_pieces: u32,
}

#[derive(Debug, Clone)]
pub struct DownloadConfig {
    /// Requests kept in flight. With 16 KiB blocks, 16 covers ~2.5 MB/s at
    /// 100 ms round trip; adaptive sizing comes with the piece manager.
    pub pipeline: usize,
    /// How long to wait for a peer to show it has the piece (bitfield/have).
    pub have_timeout: Duration,
    /// How long to wait for `unchoke` after sending `interested`.
    pub unchoke_timeout: Duration,
    /// Max silence while we have requests outstanding.
    pub block_timeout: Duration,
    /// Send a keep-alive if we've sent nothing for this long.
    pub keepalive_interval: Duration,
}

impl Default for DownloadConfig {
    fn default() -> Self {
        DownloadConfig {
            pipeline: 16,
            have_timeout: Duration::from_secs(10),
            unchoke_timeout: Duration::from_secs(30),
            block_timeout: Duration::from_secs(30),
            keepalive_interval: Duration::from_secs(90),
        }
    }
}

/// What happened during a download, for reporting.
#[derive(Debug, Clone, Default)]
pub struct DownloadStats {
    pub peer_pieces: u32,
    pub chokes: u32,
    pub unsolicited_blocks: u32,
    pub requests_sent: u32,
}

struct Block {
    begin: u32,
    length: u32,
}

/// Fetch piece `job.index` from `conn`, verify its SHA-1, and return it.
pub async fn download_piece<S: AsyncRead + AsyncWrite + Unpin>(
    conn: &mut PeerConn<S>,
    job: &PieceJob,
    cfg: &DownloadConfig,
) -> Result<(Vec<u8>, DownloadStats), PeerError> {
    if job.length == 0 || job.index >= job.num_pieces {
        return Err(PeerError::Protocol("invalid piece job".into()));
    }
    let blocks: Vec<Block> = (0..job.length.div_ceil(BLOCK_SIZE))
        .map(|i| {
            let begin = i * BLOCK_SIZE;
            Block {
                begin,
                length: BLOCK_SIZE.min(job.length - begin),
            }
        })
        .collect();

    let mut data = vec![0u8; job.length as usize];
    let mut received = vec![false; blocks.len()];
    let mut remaining = blocks.len();
    let mut pending: VecDeque<usize> = (0..blocks.len()).collect();
    let mut outstanding: Vec<usize> = Vec::new();

    let mut peer_has = Bitfield::empty(job.num_pieces);
    let mut peer_choking = true;
    let mut am_interested = false;
    let mut stats = DownloadStats::default();
    let mut bitfield_received = false;
    let mut first_seen: Option<&'static str> = None;

    let mut last_progress = Instant::now();
    let mut last_sent = Instant::now();
    let pipeline = cfg.pipeline.max(1);

    loop {
        // Which timeout applies depends on what we're waiting for.
        let (limit, why) = if !peer_has.has(job.index) {
            (cfg.have_timeout, "peer never announced the piece")
        } else if peer_choking {
            (cfg.unchoke_timeout, "peer kept us choked")
        } else {
            (cfg.block_timeout, "peer stopped sending data")
        };
        let deadline = last_progress + limit;
        let keepalive_at = last_sent + cfg.keepalive_interval;

        let msg = tokio::select! {
            m = conn.recv() => m?,
            _ = tokio::time::sleep_until(deadline) => {
                if !peer_has.has(job.index) {
                    return Err(PeerError::PeerLacksPiece(job.index));
                }
                return Err(PeerError::Timeout(why));
            }
            _ = tokio::time::sleep_until(keepalive_at) => {
                conn.send(&Message::KeepAlive).await?;
                last_sent = Instant::now();
                continue;
            }
        };

        first_seen.get_or_insert(msg_name(&msg));
        match msg {
            Message::KeepAlive => {}
            Message::Choke => {
                if !peer_choking {
                    stats.chokes += 1;
                }
                peer_choking = true;
                // A choke discards all our outstanding requests.
                for b in outstanding.drain(..).rev() {
                    pending.push_front(b);
                }
                last_progress = Instant::now();
            }
            Message::Unchoke => {
                if peer_choking {
                    peer_choking = false;
                    last_progress = Instant::now();
                }
            }
            Message::Interested | Message::NotInterested => {}
            Message::Have(i) => {
                if i >= job.num_pieces {
                    return Err(PeerError::Protocol(format!(
                        "have {i} out of range (torrent has {} pieces)",
                        job.num_pieces
                    )));
                }
                let new_for_us = i == job.index && !peer_has.has(i);
                peer_has.set(i);
                if new_for_us {
                    last_progress = Instant::now();
                }
            }
            // BEP 3 says the bitfield comes first, but real clients sometimes
            // send a keep-alive or `have` before it (seen in the wild). Accept
            // one bitfield at any point, merge earlier `have`s into it, and
            // reject only a second bitfield.
            Message::Bitfield(bytes) => {
                if bitfield_received {
                    return Err(PeerError::Protocol(format!(
                        "second bitfield (first message was {})",
                        first_seen.unwrap_or("?")
                    )));
                }
                bitfield_received = true;
                let mut incoming = Bitfield::from_bytes(&bytes, job.num_pieces)?;
                for i in 0..job.num_pieces {
                    if peer_has.has(i) {
                        incoming.set(i);
                    }
                }
                peer_has = incoming;
                stats.peer_pieces = peer_has.count();
                if peer_has.has(job.index) {
                    last_progress = Instant::now();
                }
            }
            // We never unchoke the peer, so we don't serve requests yet.
            Message::Request { .. } | Message::Cancel { .. } => {}
            Message::Piece {
                index,
                begin,
                data: block,
            } => {
                let pos = outstanding.iter().position(|&b| {
                    index == job.index
                        && blocks[b].begin == begin
                        && blocks[b].length as usize == block.len()
                });
                match pos {
                    Some(p) => {
                        let b = outstanding.swap_remove(p);
                        if !received[b] {
                            let start = begin as usize;
                            data[start..start + block.len()].copy_from_slice(&block);
                            received[b] = true;
                            remaining -= 1;
                        }
                        last_progress = Instant::now();
                    }
                    None => {
                        // Late arrivals after a choke, or blocks we never
                        // asked for. Harmless in small numbers.
                        stats.unsolicited_blocks += 1;
                        if stats.unsolicited_blocks > 64 {
                            return Err(PeerError::Protocol("too many unrequested blocks".into()));
                        }
                    }
                }
                if remaining == 0 {
                    let digest: [u8; 20] = Sha1::digest(&data).into();
                    if digest != job.hash {
                        return Err(PeerError::HashMismatch(job.index));
                    }
                    return Ok((data, stats));
                }
            }
            Message::Port(_) | Message::Unknown { .. } => {}
        }

        // Declare interest as soon as we know the peer has the piece.
        if !am_interested && peer_has.has(job.index) {
            conn.send(&Message::Interested).await?;
            am_interested = true;
            last_sent = Instant::now();
        }

        // Keep the pipeline full while unchoked.
        if !peer_choking && am_interested {
            let mut batch = Vec::new();
            while outstanding.len() < pipeline {
                let Some(b) = pending.pop_front() else { break };
                if received[b] {
                    continue;
                }
                batch.push(Message::Request {
                    index: job.index,
                    begin: blocks[b].begin,
                    length: blocks[b].length,
                });
                outstanding.push(b);
            }
            if !batch.is_empty() {
                stats.requests_sent += batch.len() as u32;
                conn.send_all(&batch).await?;
                last_sent = Instant::now();
            }
        }
    }
}

fn msg_name(m: &Message) -> &'static str {
    match m {
        Message::KeepAlive => "keep-alive",
        Message::Choke => "choke",
        Message::Unchoke => "unchoke",
        Message::Interested => "interested",
        Message::NotInterested => "not interested",
        Message::Have(_) => "have",
        Message::Bitfield(_) => "bitfield",
        Message::Request { .. } => "request",
        Message::Piece { .. } => "piece",
        Message::Cancel { .. } => "cancel",
        Message::Port(_) => "port",
        Message::Unknown { .. } => "an extension message",
    }
}
