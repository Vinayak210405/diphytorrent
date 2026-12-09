//! The API the Diphytorrent front ends call: the desktop app (through
//! Tauri commands) and, later, the web UI (over HTTP). Every call takes and
//! returns plain data; errors are messages fit to show the user.

pub mod settings;
pub mod views;

use diphy_client::{Client, ClientError};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub use settings::Settings;
pub use views::{DetailsView, FileView, GlobalView, TorrentView, TrackerView};

/// Errors as text for the user.
pub type ApiResult<T> = Result<T, String>;

fn msg(e: ClientError) -> String {
    match e {
        ClientError::AlreadyAdded(_) => "That torrent is already in the list.".into(),
        ClientError::NotFound => "That torrent isn't in the list any more.".into(),
        other => {
            let s = other.to_string();
            let mut c = s.chars();
            match c.next() {
                Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
                None => s,
            }
        }
    }
}

/// What happened when adding several things at once.
#[derive(Debug, Clone, serde::Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AddResult {
    pub added: Vec<String>,
    /// (what, why) for each one that couldn't be added.
    pub failed: Vec<(String, String)>,
}

pub struct Api {
    client: Client,
    state_dir: PathBuf,
    settings: Mutex<Settings>,
    /// The settings the client is running with (changes apply on restart).
    running: Settings,
}

impl Api {
    /// Start the client from the settings in `state_dir`.
    pub async fn start(state_dir: PathBuf, default_download_dir: &Path) -> ApiResult<Api> {
        let settings = Settings::load(&state_dir.join("settings.json"), default_download_dir);
        let client = Client::start(settings.client_config(state_dir.clone()))
            .await
            .map_err(|e| format!("Couldn't start: {e}"))?;
        Ok(Api {
            client,
            state_dir,
            running: settings.clone(),
            settings: Mutex::new(settings),
        })
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    pub async fn list(&self) -> Vec<TorrentView> {
        self.client
            .list()
            .await
            .iter()
            .map(TorrentView::from)
            .collect()
    }

    pub async fn details(&self, id: &str) -> Option<DetailsView> {
        self.client
            .details(id)
            .await
            .as_ref()
            .map(DetailsView::from)
    }

    pub async fn global(&self) -> GlobalView {
        GlobalView::from(&self.client.global().await)
    }

    fn save_dir(&self, dir: Option<String>) -> Option<PathBuf> {
        dir.filter(|d| !d.trim().is_empty()).map(PathBuf::from)
    }

    /// Add torrent files (by path) and magnet links, as dropped, pasted or
    /// opened together. Each one succeeds or fails on its own.
    pub async fn add(
        &self,
        items: Vec<String>,
        save_dir: Option<String>,
        paused: bool,
    ) -> AddResult {
        let dir = self.save_dir(save_dir);
        let mut out = AddResult {
            added: Vec::new(),
            failed: Vec::new(),
        };
        for item in items {
            let item = item.trim().to_string();
            if item.is_empty() {
                continue;
            }
            let r = if item.to_ascii_lowercase().starts_with("magnet:") {
                self.client
                    .add_magnet(&item, dir.clone(), paused)
                    .await
                    .map_err(msg)
            } else {
                match std::fs::read(&item) {
                    Ok(data) => self
                        .client
                        .add_torrent(&data, dir.clone(), paused)
                        .await
                        .map_err(msg),
                    Err(e) => Err(format!("Couldn't read the file: {e}")),
                }
            };
            match r {
                Ok(id) => out.added.push(id),
                Err(e) => out.failed.push((item, e)),
            }
        }
        out
    }

    /// Add a torrent file's contents (e.g. from a browser upload later).
    pub async fn add_torrent_bytes(
        &self,
        data: &[u8],
        save_dir: Option<String>,
        paused: bool,
    ) -> ApiResult<String> {
        self.client
            .add_torrent(data, self.save_dir(save_dir), paused)
            .await
            .map_err(msg)
    }

    pub async fn pause(&self, ids: &[String]) -> ApiResult<()> {
        for id in ids {
            self.client.pause(id).await.map_err(msg)?;
        }
        Ok(())
    }

    pub async fn resume(&self, ids: &[String]) -> ApiResult<()> {
        for id in ids {
            self.client.resume(id).await.map_err(msg)?;
        }
        Ok(())
    }

    pub async fn remove(&self, ids: &[String], delete_data: bool) -> ApiResult<()> {
        for id in ids {
            self.client.remove(id, delete_data).await.map_err(msg)?;
        }
        Ok(())
    }

    pub fn settings(&self) -> Settings {
        self.settings.lock().expect("settings lock").clone()
    }

    /// Save new settings. Returns whether a restart is needed for them to
    /// take effect (anything changed compared to what's running).
    pub fn save_settings(&self, new: Settings) -> ApiResult<bool> {
        new.validate()?;
        new.save(&self.state_dir.join("settings.json"))
            .map_err(|e| format!("Couldn't save the settings: {e}"))?;
        let restart = new != self.running;
        *self.settings.lock().expect("settings lock") = new;
        Ok(restart)
    }

    pub async fn shutdown(&self) {
        self.client.shutdown().await;
    }
}
