use std::io;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PeerError {
    #[error("connect timed out")]
    ConnectTimeout,
    #[error("connect failed: {0}")]
    Connect(io::Error),
    #[error("handshake timed out")]
    HandshakeTimeout,
    #[error("bad handshake: {0}")]
    BadHandshake(String),
    #[error("peer is serving a different torrent")]
    InfoHashMismatch,
    #[error("connected to ourselves")]
    SelfConnection,
    #[error("peer closed the connection")]
    Closed,
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("message length {len} exceeds limit {max}")]
    FrameTooLarge { len: u32, max: u32 },
    #[error("protocol violation: {0}")]
    Protocol(String),
    #[error("peer does not have piece {0}")]
    PeerLacksPiece(u32),
    #[error("timed out: {0}")]
    Timeout(&'static str),
    #[error("piece {0} failed its SHA-1 check")]
    HashMismatch(u32),
    #[error("encryption handshake failed: {0}")]
    Encryption(String),
}

impl PeerError {
    /// Short, stable category for summaries ("12 timeout, 3 refused, ...").
    pub fn category(&self) -> &'static str {
        match self {
            PeerError::ConnectTimeout => "connect timeout",
            PeerError::Connect(e) => match e.kind() {
                io::ErrorKind::ConnectionRefused => "refused",
                io::ErrorKind::NetworkUnreachable | io::ErrorKind::HostUnreachable => "unreachable",
                _ => "connect error",
            },
            PeerError::HandshakeTimeout => "handshake timeout",
            PeerError::BadHandshake(_) => "bad handshake",
            PeerError::InfoHashMismatch => "wrong torrent",
            PeerError::SelfConnection => "self",
            PeerError::Closed => "closed by peer",
            PeerError::Io(_) => "I/O error",
            PeerError::FrameTooLarge { .. } | PeerError::Protocol(_) => "protocol violation",
            PeerError::PeerLacksPiece(_) => "lacks piece",
            PeerError::Timeout(_) => "stalled",
            PeerError::HashMismatch(_) => "bad data",
            PeerError::Encryption(_) => "encryption failed",
        }
    }
}
