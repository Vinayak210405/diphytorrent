//! Diphytorrent engine core.
//!
//! Current scope: `.torrent` metainfo parsing (BitTorrent v1, BEP 3),
//! magnet links (BEP 9) and peer IDs.

pub mod hash;
pub mod magnet;
pub mod metainfo;
pub mod peer_id;

pub use hash::InfoHash;
pub use magnet::{Magnet, MagnetError};
pub use metainfo::{FileEntry, Info, Metainfo, MetainfoError};
pub use peer_id::PeerId;
