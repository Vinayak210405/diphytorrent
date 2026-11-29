//! A peer connection over any async byte stream.
//!
//! Generic over the stream so the same code runs on TCP in real use and on
//! in-memory pipes in tests.

use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::bitfield::bitfield_len;
use crate::error::PeerError;
use crate::handshake::{HANDSHAKE_LEN, Handshake};
use crate::message::{BLOCK_SIZE, Message, decode_frame};

/// Largest message we accept for a torrent with `num_pieces` pieces:
/// a full bitfield, or a piece message carrying up to 8 blocks (some clients
/// send bigger blocks than requested; we still reject them later, but
/// shouldn't drop the connection at the framing layer).
pub fn max_frame_len(num_pieces: u32) -> u32 {
    let bitfield = 1 + bitfield_len(num_pieces) as u32;
    let piece = 9 + 8 * BLOCK_SIZE;
    bitfield.max(piece)
}

/// Open a TCP connection. Works the same for IPv4 and IPv6 addresses.
pub async fn connect_tcp(addr: SocketAddr, timeout: Duration) -> Result<TcpStream, PeerError> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| PeerError::ConnectTimeout)?
        .map_err(PeerError::Connect)?;
    // Requests are small and latency-sensitive: don't let Nagle delay them.
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

pub struct PeerConn<S> {
    stream: S,
    rbuf: Vec<u8>,
    max_frame: u32,
    /// The peer's handshake (reserved bits, peer id).
    pub remote: Handshake,
    /// Messages received so far (used to enforce "bitfield must come first").
    pub received: u64,
}

impl<S: AsyncRead + AsyncWrite + Unpin> PeerConn<S> {
    /// Send our handshake, read theirs, and check it.
    pub async fn handshake(
        mut stream: S,
        ours: &Handshake,
        num_pieces: u32,
        timeout: Duration,
    ) -> Result<Self, PeerError> {
        let exchange = async {
            stream.write_all(&ours.encode()).await?;
            stream.flush().await?;
            let mut buf = [0u8; HANDSHAKE_LEN];
            match stream.read_exact(&mut buf).await {
                Ok(_) => Ok(buf),
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Err(PeerError::Closed),
                Err(e) => Err(PeerError::Io(e)),
            }
        };
        let buf = tokio::time::timeout(timeout, exchange)
            .await
            .map_err(|_| PeerError::HandshakeTimeout)??;
        let remote = Handshake::decode(&buf)?;
        if remote.info_hash != ours.info_hash {
            return Err(PeerError::InfoHashMismatch);
        }
        if remote.peer_id == ours.peer_id {
            return Err(PeerError::SelfConnection);
        }
        Ok(PeerConn {
            stream,
            rbuf: Vec::with_capacity(32 * 1024),
            max_frame: max_frame_len(num_pieces),
            remote,
            received: 0,
        })
    }

    /// Answer an *incoming* connection: read the peer's handshake first,
    /// check it's for our torrent, and only then send ours. (Replying
    /// before checking would tell strangers which torrents we have.)
    pub async fn accept_handshake(
        mut stream: S,
        ours: &Handshake,
        num_pieces: u32,
        timeout: Duration,
    ) -> Result<Self, PeerError> {
        let read = async {
            let mut buf = [0u8; HANDSHAKE_LEN];
            match stream.read_exact(&mut buf).await {
                Ok(_) => Ok(buf),
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Err(PeerError::Closed),
                Err(e) => Err(PeerError::Io(e)),
            }
        };
        let buf = tokio::time::timeout(timeout, read)
            .await
            .map_err(|_| PeerError::HandshakeTimeout)??;
        let remote = Handshake::decode(&buf)?;
        if remote.info_hash != ours.info_hash {
            return Err(PeerError::InfoHashMismatch);
        }
        if remote.peer_id == ours.peer_id {
            return Err(PeerError::SelfConnection);
        }
        tokio::time::timeout(timeout, async {
            stream.write_all(&ours.encode()).await?;
            stream.flush().await
        })
        .await
        .map_err(|_| PeerError::HandshakeTimeout)??;
        Ok(PeerConn {
            stream,
            rbuf: Vec::with_capacity(32 * 1024),
            max_frame: max_frame_len(num_pieces),
            remote,
            received: 0,
        })
    }

    /// The underlying stream (e.g. to ask an [`crate::MseStream`] whether
    /// it's encrypted).
    pub fn stream(&self) -> &S {
        &self.stream
    }

    /// Read the next message. Handles messages split across reads and
    /// several messages arriving in one read.
    pub async fn recv(&mut self) -> Result<Message, PeerError> {
        loop {
            if let Some((msg, used)) = decode_frame(&self.rbuf, self.max_frame)? {
                self.rbuf.drain(..used);
                self.received += 1;
                return Ok(msg);
            }
            let mut tmp = [0u8; 32 * 1024];
            let n = self.stream.read(&mut tmp).await?;
            if n == 0 {
                return Err(PeerError::Closed);
            }
            self.rbuf.extend_from_slice(&tmp[..n]);
        }
    }

    pub async fn send(&mut self, msg: &Message) -> Result<(), PeerError> {
        self.stream.write_all(&msg.encode()).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// Send several messages in one write (e.g. a batch of requests).
    pub async fn send_all(&mut self, msgs: &[Message]) -> Result<(), PeerError> {
        if msgs.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(msgs.len() * 17);
        for m in msgs {
            m.encode_into(&mut buf);
        }
        self.stream.write_all(&buf).await?;
        self.stream.flush().await?;
        Ok(())
    }
}
