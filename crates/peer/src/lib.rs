//! BitTorrent peer wire protocol (BEP 3).
//!
//! Layers, bottom to top:
//! - [`handshake`]: the fixed 68-byte greeting.
//! - [`message`]: length-prefixed messages and a streaming frame decoder.
//! - [`bitfield`]: which pieces a peer has.
//! - [`mse`]: protocol encryption (MSE/PE) under the BitTorrent protocol.
//! - [`conn`]: a connection over any async byte stream (TCP in real use,
//!   in-memory pipes in tests).
//! - [`download`]: the choke/interested state machine that fetches and
//!   verifies one piece with pipelined block requests.

pub mod bitfield;
pub mod conn;
pub mod download;
pub mod error;
pub mod ext;
pub mod handshake;
pub mod message;
pub mod metadata;
pub mod mse;

pub use bitfield::Bitfield;
pub use conn::{PeerConn, connect_tcp, max_frame_len};
pub use download::{DownloadConfig, DownloadStats, PieceJob, download_piece};
pub use error::PeerError;
pub use ext::{ExtHandshake, OurExtensions, Pex};
pub use handshake::Handshake;
pub use message::{BLOCK_SIZE, Message};
pub use metadata::MetadataMsg;
pub use mse::{Encryption, MseStream};
