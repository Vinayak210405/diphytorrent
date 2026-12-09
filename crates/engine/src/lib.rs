//! The download engine: turns a torrent plus a stream of peer addresses into
//! verified files on disk.
//!
//! - [`storage`]: pieces <-> files, Windows-safe paths, pre-allocation.
//! - [`resume`]: which pieces are already on disk, saved atomically.
//! - [`picker`]: which block to request from which peer (rarest first,
//!   endgame).
//! - [`session`]: one long-lived connection per peer.
//! - [`swarm`]: runs everything: connections, verification, resume saves.
//! - [`metadata`]: fetching a magnet link's metadata from peers (BEP 9).

pub mod choker;
pub mod listen;
pub mod metadata;
pub mod picker;
pub mod ratelimit;
pub mod resume;
pub mod session;
pub mod storage;
pub mod swarm;

pub use diphy_peer::Encryption;
pub use metadata::{FetchedMetadata, MetadataConfig, MetadataProgress, fetch_metadata};
pub use swarm::{
    DhtLink, EngineConfig, EngineError, Listen, Phase, Progress, Summary, download, download_with,
};

#[cfg(test)]
pub(crate) mod testutil {
    use std::path::PathBuf;

    pub fn temp_dir(tag: &str) -> PathBuf {
        let mut r = [0u8; 8];
        getrandom::fill(&mut r).unwrap();
        let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
        let d = std::env::temp_dir().join(format!("diphy-{tag}-{hex}"));
        std::fs::create_dir_all(&d).unwrap();
        d
    }
}
