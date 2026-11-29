//! Tracker announces.
//!
//! A tracker is an HTTP (or UDP, BEP 15) server that keeps a list of peers per
//! info hash. We "announce" ourselves and get back other peers' addresses.
//!
//! The pure parts (URL building, response parsing) are kept separate from the
//! network code so they can be tested without any I/O.

pub mod any;
pub mod error;
pub mod http;
pub mod request;
pub mod response;
pub mod udp;

pub use any::AnyTracker;
pub use error::TrackerError;
pub use http::{DEFAULT_RETRY_DELAYS, HttpTracker, HttpTrackerConfig};
pub use request::{AnnounceRequest, Event, build_announce_url, percent_encode_bytes};
pub use response::{AnnounceResponse, parse_announce_response};
pub use udp::{UdpTracker, UdpTrackerConfig};

/// The kind of tracker a URL points to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackerKind {
    Http,
    Udp,
    Unsupported,
}

pub fn tracker_kind(url: &str) -> TrackerKind {
    let lower = url.trim().to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        TrackerKind::Http
    } else if lower.starts_with("udp://") {
        TrackerKind::Udp
    } else {
        TrackerKind::Unsupported
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds() {
        assert_eq!(
            tracker_kind("https://torrent.ubuntu.com/announce"),
            TrackerKind::Http
        );
        assert_eq!(tracker_kind("HTTP://x/announce"), TrackerKind::Http);
        assert_eq!(
            tracker_kind("udp://tracker.opentrackr.org:1337/announce"),
            TrackerKind::Udp
        );
        assert_eq!(
            tracker_kind("wss://tracker.webtorrent.dev"),
            TrackerKind::Unsupported
        );
    }
}
