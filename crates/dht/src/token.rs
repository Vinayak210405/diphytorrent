//! Announce tokens (BEP 5).
//!
//! A `get_peers` reply carries a token; to `announce_peer` to us, a node
//! must send that token back from the same IP address. This stops anyone
//! from announcing *other* people's addresses (which would turn the DHT
//! into a tool for flooding a victim with connections).
//!
//! Token = SHA-1(secret + IP), truncated. The secret changes every five
//! minutes and the previous one is still accepted, so a token stays valid
//! for five to ten minutes. Nothing per-node is stored.

use sha1::{Digest, Sha1};
use std::net::IpAddr;
use std::time::{Duration, Instant};

pub const ROTATE_EVERY: Duration = Duration::from_secs(5 * 60);
const TOKEN_LEN: usize = 8;

pub struct Tokens {
    current: [u8; 16],
    previous: [u8; 16],
    rotated: Instant,
}

fn random_secret() -> [u8; 16] {
    let mut s = [0u8; 16];
    getrandom::fill(&mut s).expect("OS random number generator failed");
    s
}

fn make(secret: &[u8; 16], ip: &IpAddr) -> [u8; TOKEN_LEN] {
    let mut h = Sha1::new();
    h.update(secret);
    match ip {
        IpAddr::V4(v4) => h.update(v4.octets()),
        IpAddr::V6(v6) => h.update(v6.octets()),
    }
    let d = h.finalize();
    d[..TOKEN_LEN].try_into().expect("8 bytes")
}

impl Tokens {
    pub fn new(now: Instant) -> Self {
        Tokens {
            current: random_secret(),
            previous: random_secret(),
            rotated: now,
        }
    }

    pub fn maybe_rotate(&mut self, now: Instant) {
        if now.saturating_duration_since(self.rotated) >= ROTATE_EVERY {
            self.previous = self.current;
            self.current = random_secret();
            self.rotated = now;
        }
    }

    pub fn issue(&self, ip: &IpAddr) -> Vec<u8> {
        make(&self.current, ip).to_vec()
    }

    pub fn check(&self, ip: &IpAddr, token: &[u8]) -> bool {
        token == make(&self.current, ip) || token == make(&self.previous, ip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_per_ip_and_expire() {
        let now = Instant::now();
        let mut t = Tokens::new(now);
        let a: IpAddr = "1.2.3.4".parse().unwrap();
        let b: IpAddr = "1.2.3.5".parse().unwrap();
        let tok = t.issue(&a);
        assert!(t.check(&a, &tok));
        assert!(!t.check(&b, &tok), "token from another IP");
        assert!(!t.check(&a, b"forged!!"));
        assert!(!t.check(&a, &[]));
        // Still valid after one rotation, not after two.
        t.maybe_rotate(now + ROTATE_EVERY);
        assert!(t.check(&a, &tok));
        t.maybe_rotate(now + ROTATE_EVERY * 2);
        assert!(!t.check(&a, &tok));
        // No rotation before it's due.
        let fresh = t.issue(&a);
        t.maybe_rotate(now + ROTATE_EVERY * 2 + Duration::from_secs(1));
        assert_eq!(t.issue(&a), fresh);
    }

    #[test]
    fn ipv6_tokens() {
        let t = Tokens::new(Instant::now());
        let a: IpAddr = "2001:db8::1".parse().unwrap();
        let b: IpAddr = "2001:db8::2".parse().unwrap();
        assert!(t.check(&a, &t.issue(&a)));
        assert!(!t.check(&b, &t.issue(&a)));
    }
}
