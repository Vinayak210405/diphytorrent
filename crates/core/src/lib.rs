//! Diphytorrent engine core.
//!
//! Current scope: parsing `.torrent` metainfo files (BitTorrent v1, BEP 3).

pub mod hash;
pub mod metainfo;

pub use hash::InfoHash;
pub use metainfo::{FileEntry, Info, Metainfo, MetainfoError};
