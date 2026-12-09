//! HTTP(S) tracker client.

use std::error::Error as _;
use std::sync::Once;
use std::time::Duration;

use crate::error::TrackerError;
use crate::request::{AnnounceRequest, build_announce_url};
use crate::response::{AnnounceResponse, parse_announce_response, snippet};

/// Default back-off between announce retries: 3 attempts over ~6 s.
pub const DEFAULT_RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(2), Duration::from_secs(4)];

#[derive(Debug, Clone)]
pub struct HttpTrackerConfig {
    /// Time allowed to open the TCP + TLS connection.
    pub connect_timeout: Duration,
    /// Time allowed for the whole request, including reading the body.
    pub request_timeout: Duration,
    /// Responses above this size are rejected. Real announce responses are a
    /// few KB; this stops a broken or hostile tracker from eating memory.
    pub max_response_bytes: usize,
    pub user_agent: String,
    /// Bind outgoing requests to this local address. Use
    /// `Some(Ipv4Addr::UNSPECIFIED.into())` to force IPv4: a tracker mostly
    /// returns peers of the address family you contacted it over, so
    /// announcing over both families gets both kinds of peers.
    pub local_address: Option<std::net::IpAddr>,
}

impl Default for HttpTrackerConfig {
    fn default() -> Self {
        HttpTrackerConfig {
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(20),
            max_response_bytes: 2 * 1024 * 1024,
            user_agent: format!("Diphytorrent/{}", env!("CARGO_PKG_VERSION")),
            local_address: None,
        }
    }
}

pub struct HttpTracker {
    client: reqwest::Client,
    config: HttpTrackerConfig,
}

/// rustls needs a process-wide crypto provider. We pick `ring` explicitly
/// (see the workspace Cargo.toml for why).
// Newer rustls releases deprecate the `ring` provider's constructor (it lacks
// post-quantum key exchange). It's still what we want here: `aws-lc-rs`
// needs CMake/NASM to build on Windows.
#[allow(deprecated)]
fn install_crypto_provider() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // Err just means some other code already installed one: fine.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

impl HttpTracker {
    pub fn new(config: HttpTrackerConfig) -> Result<Self, TrackerError> {
        install_crypto_provider();
        let client = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .user_agent(config.user_agent.clone())
            .redirect(reqwest::redirect::Policy::limited(5))
            .local_address(config.local_address)
            .build()
            .map_err(|e| TrackerError::Http(error_chain(&e)))?;
        Ok(HttpTracker { client, config })
    }

    /// Like [`announce`](Self::announce), but retries temporary failures
    /// (5xx, 429, timeouts, connection errors) after each delay in `delays`.
    /// Returns the last error if every attempt fails, plus how many attempts
    /// were made.
    pub async fn announce_with_retry(
        &self,
        announce_url: &str,
        req: &AnnounceRequest,
        delays: &[Duration],
    ) -> (Result<AnnounceResponse, TrackerError>, usize) {
        let mut attempts = 1;
        let mut result = self.announce(announce_url, req).await;
        for delay in delays {
            match &result {
                Err(e) if e.is_transient() => {
                    tokio::time::sleep(*delay).await;
                    attempts += 1;
                    result = self.announce(announce_url, req).await;
                }
                _ => break,
            }
        }
        (result, attempts)
    }

    /// Announce to one tracker and return its peer list.
    pub async fn announce(
        &self,
        announce_url: &str,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        let url = build_announce_url(announce_url, req)?;
        // `Url::parse` keeps our `%XX` escapes as they are; it does not
        // re-encode them, so the info hash reaches the tracker intact.
        let parsed = reqwest::Url::parse(&url).map_err(|e| TrackerError::InvalidUrl {
            url: announce_url.to_string(),
            reason: e.to_string(),
        })?;

        let resp = self
            .client
            .get(parsed)
            .send()
            .await
            .map_err(|e| self.map_err(e))?;
        let status = resp.status();
        let body = self.read_limited(resp).await?;

        if !status.is_success() {
            // Some trackers send `failure reason` with a 4xx status.
            if let Err(TrackerError::Failure(msg)) = parse_announce_response(&body) {
                return Err(TrackerError::Failure(msg));
            }
            return Err(TrackerError::Status {
                status: status.as_u16(),
                body: snippet(&body),
            });
        }
        parse_announce_response(&body)
    }

    async fn read_limited(&self, mut resp: reqwest::Response) -> Result<Vec<u8>, TrackerError> {
        let limit = self.config.max_response_bytes;
        if resp.content_length().is_some_and(|n| n > limit as u64) {
            return Err(TrackerError::TooLarge(limit));
        }
        let mut body = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| self.map_err(e))? {
            if body.len() + chunk.len() > limit {
                return Err(TrackerError::TooLarge(limit));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }

    fn map_err(&self, e: reqwest::Error) -> TrackerError {
        // Drop the URL from messages: it is long, and on private trackers it
        // contains a passkey that shouldn't end up in logs.
        let e = e.without_url();
        // Check `is_connect` first: a connect *timeout* is both, and should
        // be reported as a connection problem. (On Windows a closed port is
        // retried for ~2 s instead of refused instantly, so this case is
        // common there.)
        if e.is_connect() {
            if e.is_timeout() {
                TrackerError::Connect(format!(
                    "timed out after {} s while connecting",
                    self.config.connect_timeout.as_secs_f64()
                ))
            } else {
                TrackerError::Connect(error_chain(&e))
            }
        } else if e.is_timeout() {
            TrackerError::Timeout(self.config.request_timeout.as_secs())
        } else {
            TrackerError::Http(error_chain(&e))
        }
    }
}

/// reqwest's top-level message is often just "error sending request"; the
/// useful part (DNS failure, TLS error, connection refused) is in the
/// source chain.
fn error_chain(e: &reqwest::Error) -> String {
    let mut msg = e.to_string();
    let mut src = e.source();
    while let Some(s) = src {
        let s_msg = s.to_string();
        if !msg.contains(&s_msg) {
            msg.push_str(": ");
            msg.push_str(&s_msg);
        }
        src = s.source();
    }
    msg
}
