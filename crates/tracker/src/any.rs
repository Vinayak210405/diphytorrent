//! One client for every tracker type: dispatches on the URL scheme.

use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use crate::error::TrackerError;
use crate::http::{HttpTracker, HttpTrackerConfig};
use crate::request::AnnounceRequest;
use crate::response::AnnounceResponse;
use crate::udp::{UdpTracker, UdpTrackerConfig};
use crate::{TrackerKind, tracker_kind};

pub struct AnyTracker {
    http: HttpTracker,
    udp: UdpTracker,
}

impl AnyTracker {
    /// `force_v4`: reach the tracker over IPv4 only. Trackers mostly return
    /// peers of the family you contacted them over, so callers announce
    /// both ways to get IPv4 and IPv6 peers.
    pub fn new(force_v4: bool) -> Result<Self, TrackerError> {
        Ok(AnyTracker {
            http: HttpTracker::new(HttpTrackerConfig {
                connect_timeout: Duration::from_secs(10),
                request_timeout: Duration::from_secs(15),
                local_address: force_v4.then_some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
                ..HttpTrackerConfig::default()
            })?,
            udp: UdpTracker::new(UdpTrackerConfig {
                force_v4,
                ..UdpTrackerConfig::default()
            }),
        })
    }

    pub fn from_parts(http: HttpTracker, udp: UdpTracker) -> Self {
        AnyTracker { http, udp }
    }

    pub async fn announce(
        &self,
        url: &str,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        match tracker_kind(url) {
            TrackerKind::Http => self.http.announce(url, req).await,
            TrackerKind::Udp => self.udp.announce(url, req).await,
            TrackerKind::Unsupported => Err(TrackerError::UnsupportedScheme(url.to_string())),
        }
    }

    /// Retry temporary failures after each delay; returns the result and
    /// how many attempts were made.
    pub async fn announce_with_retry(
        &self,
        url: &str,
        req: &AnnounceRequest,
        delays: &[Duration],
    ) -> (Result<AnnounceResponse, TrackerError>, usize) {
        let mut attempts = 1;
        let mut result = self.announce(url, req).await;
        for delay in delays {
            match &result {
                Err(e) if e.is_transient() => {
                    tokio::time::sleep(*delay).await;
                    attempts += 1;
                    result = self.announce(url, req).await;
                }
                _ => break,
            }
        }
        (result, attempts)
    }
}
