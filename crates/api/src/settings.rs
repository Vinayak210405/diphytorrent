//! User settings, kept as `settings.json` in the state folder.
//!
//! A missing or broken file gives the defaults (and a broken field falls
//! back to its default), so a bad edit can never stop the app starting.
//! Changes take effect on the next start: the listening port and DHT are
//! set up once.

use diphy_client::ClientConfig;
use diphy_engine::Encryption;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Settings {
    /// Default folder for new downloads.
    pub download_dir: String,
    pub port: u16,
    pub dht: bool,
    /// "prefer" | "require" | "off"
    pub encryption: String,
    /// Peer connections per torrent.
    pub max_peers: usize,
    /// Upload limit per torrent in KiB/s; 0 = unlimited.
    pub max_upload_kib: u64,
    /// Keep uploading after a download completes.
    pub seed: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            download_dir: String::new(),
            port: 6881,
            dht: true,
            encryption: "prefer".into(),
            max_peers: 50,
            max_upload_kib: 0,
            seed: true,
        }
    }
}

impl Settings {
    /// Settings from `path`; defaults for anything missing or invalid.
    /// `default_download_dir` fills an empty download folder.
    pub fn load(path: &Path, default_download_dir: &Path) -> Settings {
        let mut s: Settings = std::fs::read(path)
            .ok()
            .and_then(|d| serde_json::from_slice(&d).ok())
            .unwrap_or_default();
        if s.download_dir.trim().is_empty() {
            s.download_dir = default_download_dir.to_string_lossy().into_owned();
        }
        if s.validate().is_err() {
            // One bad value shouldn't lose the rest: fix field by field.
            let d = Settings::default();
            if parse_encryption(&s.encryption).is_none() {
                s.encryption = d.encryption;
            }
            if s.max_peers == 0 || s.max_peers > 500 {
                s.max_peers = d.max_peers;
            }
        }
        s
    }

    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(self).expect("serializable"))?;
        std::fs::rename(&tmp, path)
    }

    /// Why these settings can't be used, in words for the settings screen.
    pub fn validate(&self) -> Result<(), String> {
        if self.download_dir.trim().is_empty() {
            return Err("Choose a download folder.".into());
        }
        if parse_encryption(&self.encryption).is_none() {
            return Err("Encryption must be prefer, require or off.".into());
        }
        if self.max_peers == 0 || self.max_peers > 500 {
            return Err("Peers per torrent must be between 1 and 500.".into());
        }
        Ok(())
    }

    pub fn encryption(&self) -> Encryption {
        parse_encryption(&self.encryption).unwrap_or_default()
    }

    /// The client configuration these settings describe.
    pub fn client_config(&self, state_dir: PathBuf) -> ClientConfig {
        let mut c = ClientConfig::new(state_dir, PathBuf::from(&self.download_dir));
        c.port = self.port;
        c.dht = self.dht;
        c.engine.encryption = self.encryption();
        c.engine.max_peers = self.max_peers;
        c.engine.max_upload_rate = (self.max_upload_kib > 0).then(|| self.max_upload_kib * 1024);
        c.engine.seed = self.seed;
        c
    }
}

fn parse_encryption(s: &str) -> Option<Encryption> {
    match s {
        "prefer" => Some(Encryption::Prefer),
        "require" => Some(Encryption::Require),
        "off" => Some(Encryption::Off),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir() -> PathBuf {
        let mut r = [0u8; 6];
        getrandom::fill(&mut r).unwrap();
        let d = std::env::temp_dir().join(format!(
            "diphy-settings-{}",
            r.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn defaults_round_trip_and_bad_files() {
        let d = dir();
        let p = d.join("settings.json");
        let dl = Path::new("/downloads");
        // Missing file: defaults, with the default download folder.
        let s = Settings::load(&p, dl);
        assert_eq!(s.download_dir, "/downloads");
        assert_eq!((s.port, s.dht, s.seed), (6881, true, true));
        // Round trip.
        let mut s2 = s.clone();
        s2.port = 51413;
        s2.encryption = "require".into();
        s2.max_upload_kib = 500;
        s2.save(&p).unwrap();
        assert_eq!(Settings::load(&p, dl), s2);
        // Garbage file: defaults.
        std::fs::write(&p, b"{ not json").unwrap();
        assert_eq!(Settings::load(&p, dl).port, 6881);
        // One bad field and one missing: the rest survives.
        std::fs::write(
            &p,
            br#"{"port": 7000, "encryption": "maybe", "maxPeers": 0}"#,
        )
        .unwrap();
        let s = Settings::load(&p, dl);
        assert_eq!(
            (s.port, s.encryption.as_str(), s.max_peers),
            (7000, "prefer", 50)
        );
        assert!(s.dht, "missing field gets its default");
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn validation_and_client_config() {
        let mut s = Settings {
            download_dir: "/x".into(),
            ..Settings::default()
        };
        assert!(s.validate().is_ok());
        s.encryption = "rc4".into();
        assert!(s.validate().is_err());
        s.encryption = "require".into();
        s.max_peers = 501;
        assert!(s.validate().is_err());
        s.max_peers = 20;
        s.download_dir = "  ".into();
        assert!(s.validate().is_err());
        s.download_dir = "/x".into();
        s.max_upload_kib = 100;
        s.seed = false;
        let c = s.client_config(PathBuf::from("/state"));
        assert_eq!(c.engine.encryption, Encryption::Require);
        assert_eq!(c.engine.max_upload_rate, Some(100 * 1024));
        assert_eq!((c.engine.max_peers, c.engine.seed), (20, false));
        assert_eq!(c.download_dir, PathBuf::from("/x"));
    }
}
