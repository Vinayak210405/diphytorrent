//! What the front ends display, as plain serializable data (JSON for the
//! desktop app's web view, and later for the web UI over HTTP).
//!
//! Field names are `camelCase` in JSON, matching TypeScript conventions.

use diphy_client::{GlobalStatus, Route, TorrentDetails, TorrentState, TorrentStatus};
use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TorrentView {
    pub id: String,
    pub name: String,
    /// metadata | starting | checking | downloading | seeding | completed |
    /// paused | error
    pub state: &'static str,
    pub error: Option<String>,
    /// While checking data on disk: 0.0 to 1.0.
    pub checking: Option<f64>,
    pub total_bytes: u64,
    pub have_bytes: u64,
    pub progress: f64,
    pub down_rate: f64,
    pub up_rate: f64,
    pub peers: usize,
    pub known_peers: usize,
    pub downloaded: u64,
    pub uploaded: u64,
    /// Uploaded / size (what most clients call the share ratio).
    pub ratio: f64,
    pub eta_secs: Option<u64>,
    pub save_dir: String,
    pub added_at: u64,
    pub metadata: Option<MetadataView>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MetadataView {
    pub known_peers: usize,
    pub attempts: usize,
    pub connected: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct FileView {
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TrackerView {
    pub url: String,
    /// "default" or "ipv4"
    pub route: &'static str,
    /// "pending" (not heard from yet), "working" or "error"
    pub status: &'static str,
    pub peers: Option<usize>,
    pub error: Option<String>,
    pub seeders: Option<u64>,
    pub leechers: Option<u64>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DetailsView {
    pub torrent: TorrentView,
    pub files: Option<Vec<FileView>>,
    pub piece_length: Option<u64>,
    pub pieces: Option<u32>,
    pub private: bool,
    pub comment: Option<String>,
    pub magnet: String,
    pub trackers: Vec<TrackerView>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GlobalView {
    pub port: u16,
    pub down_rate: f64,
    pub up_rate: f64,
    pub torrents: usize,
    pub dht: bool,
    pub dht_nodes: usize,
}

impl From<&TorrentStatus> for TorrentView {
    fn from(t: &TorrentStatus) -> Self {
        let (state, error, checking) = match &t.state {
            TorrentState::Metadata => ("metadata", None, None),
            TorrentState::Starting => ("starting", None, None),
            TorrentState::Checking { done, total } => (
                "checking",
                None,
                Some(if *total > 0 {
                    *done as f64 / *total as f64
                } else {
                    0.0
                }),
            ),
            TorrentState::Downloading => ("downloading", None, None),
            TorrentState::Seeding => ("seeding", None, None),
            TorrentState::Completed => ("completed", None, None),
            TorrentState::Paused => ("paused", None, None),
            TorrentState::Error(e) => ("error", Some(e.clone()), None),
        };
        TorrentView {
            id: t.id.clone(),
            name: t.name.clone(),
            state,
            error,
            checking,
            total_bytes: t.total_bytes,
            have_bytes: t.have_bytes,
            progress: t.progress.clamp(0.0, 1.0),
            down_rate: t.down_rate,
            up_rate: t.up_rate,
            peers: t.peers,
            known_peers: t.known_peers,
            downloaded: t.downloaded,
            uploaded: t.uploaded,
            ratio: if t.total_bytes > 0 {
                t.uploaded as f64 / t.total_bytes as f64
            } else {
                0.0
            },
            eta_secs: t.eta_secs,
            save_dir: t.save_dir.to_string_lossy().into_owned(),
            added_at: t.added_at,
            metadata: t.metadata.as_ref().map(|m| MetadataView {
                known_peers: m.known_peers,
                attempts: m.attempts,
                connected: m.connected,
            }),
        }
    }
}

impl From<&TorrentDetails> for DetailsView {
    fn from(d: &TorrentDetails) -> Self {
        DetailsView {
            torrent: TorrentView::from(&d.status),
            files: d.files.as_ref().map(|f| {
                f.iter()
                    .map(|f| FileView {
                        path: f.path.clone(),
                        size: f.size,
                    })
                    .collect()
            }),
            piece_length: d.piece_length,
            pieces: d.pieces,
            private: d.private,
            comment: d.comment.clone(),
            magnet: d.magnet.clone(),
            trackers: d
                .trackers
                .iter()
                .map(|t| TrackerView {
                    url: t.url.clone(),
                    route: match t.route {
                        Route::Default => "default",
                        Route::Ipv4 => "ipv4",
                    },
                    status: match &t.result {
                        None => "pending",
                        Some(Ok(_)) => "working",
                        Some(Err(_)) => "error",
                    },
                    peers: t.result.clone().and_then(Result::ok),
                    error: t.result.clone().and_then(Result::err),
                    seeders: t.seeders,
                    leechers: t.leechers,
                })
                .collect(),
        }
    }
}

impl From<&GlobalStatus> for GlobalView {
    fn from(g: &GlobalStatus) -> Self {
        GlobalView {
            port: g.port,
            down_rate: g.down_rate,
            up_rate: g.up_rate,
            torrents: g.torrents,
            dht: g.dht,
            dht_nodes: g.dht_nodes,
        }
    }
}
