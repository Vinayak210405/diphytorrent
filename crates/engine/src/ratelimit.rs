//! A simple token bucket for limiting upload speed.

use std::sync::Mutex;
use std::time::Instant;

pub struct RateLimiter {
    /// Bytes per second; `None` = unlimited.
    rate: Option<f64>,
    state: Mutex<(f64, Instant)>,
}

impl RateLimiter {
    pub fn new(bytes_per_sec: Option<u64>) -> Self {
        let rate = bytes_per_sec.filter(|&r| r > 0).map(|r| r as f64);
        RateLimiter {
            rate,
            state: Mutex::new((rate.unwrap_or(0.0), Instant::now())),
        }
    }

    /// Take `n` bytes of allowance if available right now.
    pub fn try_take(&self, n: u64) -> bool {
        let Some(rate) = self.rate else { return true };
        let mut st = self.state.lock().expect("limiter lock");
        let now = Instant::now();
        let elapsed = now.duration_since(st.1).as_secs_f64();
        // Burst of at most one second's worth (but always room for one block).
        let cap = rate.max(n as f64);
        st.0 = (st.0 + elapsed * rate).min(cap);
        st.1 = now;
        if st.0 >= n as f64 {
            st.0 -= n as f64;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlimited_always_allows() {
        let l = RateLimiter::new(None);
        assert!((0..1000).all(|_| l.try_take(1 << 20)));
        assert!(RateLimiter::new(Some(0)).try_take(1 << 30));
    }

    #[test]
    fn limits_and_refills() {
        let l = RateLimiter::new(Some(32 * 1024));
        assert!(l.try_take(16 * 1024));
        assert!(l.try_take(16 * 1024));
        assert!(!l.try_take(16 * 1024), "bucket should be empty");
        std::thread::sleep(std::time::Duration::from_millis(600));
        assert!(l.try_take(16 * 1024), "should have refilled ~19 KiB");
    }
}
