use thiserror::Error;

#[derive(Debug, Error)]
pub enum TrackerError {
    #[error("invalid tracker URL {url:?}: {reason}")]
    InvalidUrl { url: String, reason: String },

    #[error("unsupported tracker scheme in {0:?} (only http:// and https:// for now)")]
    UnsupportedScheme(String),

    #[error("request timed out after {0} s")]
    Timeout(u64),

    #[error("could not connect: {0}")]
    Connect(String),

    #[error("HTTP error: {0}")]
    Http(String),

    #[error("tracker returned HTTP {status}{}", body_hint(.body))]
    Status { status: u16, body: String },

    /// The tracker answered, but refused the announce (`failure reason`).
    #[error("tracker refused announce: {0}")]
    Failure(String),

    #[error("response larger than {0} bytes")]
    TooLarge(usize),

    #[error("malformed tracker response: {0}")]
    BadResponse(String),
}

fn body_hint(body: &str) -> String {
    if body.is_empty() {
        String::new()
    } else {
        format!(": {body}")
    }
}

impl TrackerError {
    /// Worth retrying: the tracker (or the network) may simply be busy.
    /// A `failure reason`, a 4xx, or a malformed response won't change on
    /// retry, so those are permanent.
    pub fn is_transient(&self) -> bool {
        match self {
            TrackerError::Timeout(_) | TrackerError::Connect(_) | TrackerError::Http(_) => true,
            TrackerError::Status { status, .. } => *status >= 500 || *status == 429,
            _ => false,
        }
    }
}

impl From<bencode::Error> for TrackerError {
    fn from(e: bencode::Error) -> Self {
        TrackerError::BadResponse(e.to_string())
    }
}
