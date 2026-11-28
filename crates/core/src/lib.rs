//! Diphytorrent engine core.
//!
//! Current scope: `.torrent` metainfo parsing (BitTorrent v1, BEP 3) and
//! peer IDs.

pub mod hash;
pub mod metainfo;
pub mod peer_id;

pub use hash::InfoHash;
pub use metainfo::{FileEntry, Info, Metainfo, MetainfoError};
pub use peer_id::PeerId;
