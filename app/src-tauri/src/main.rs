//! The Diphytorrent desktop app: a window over `diphy_api`.
//!
//! - Commands: thin wrappers the UI calls; all logic is in `diphy_api`.
//! - `.torrent` files and `magnet:` links opened from Explorer or a
//!   browser arrive as command-line arguments. A second launch hands them to
//!   the running window (single instance) instead of starting another
//!   client on the same port.
//! - Closing the window stops every torrent cleanly (resume data saved)
//!   before exiting.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use diphy_api::{AddResult, Api, DetailsView, GlobalView, Settings, TorrentView};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tauri::menu::{Menu, MenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, RunEvent, State, WindowEvent};
use tauri_plugin_opener::OpenerExt;

type ApiState<'a> = State<'a, Arc<Api>>;

#[tauri::command]
async fn list_torrents(api: ApiState<'_>) -> Result<Vec<TorrentView>, String> {
    Ok(api.list().await)
}

#[tauri::command]
async fn torrent_details(api: ApiState<'_>, id: String) -> Result<Option<DetailsView>, String> {
    Ok(api.details(&id).await)
}

#[tauri::command]
async fn global_status(api: ApiState<'_>) -> Result<GlobalView, String> {
    Ok(api.global().await)
}

#[tauri::command]
async fn add_items(
    api: ApiState<'_>,
    items: Vec<String>,
    save_dir: Option<String>,
    paused: bool,
) -> Result<AddResult, String> {
    Ok(api.add(items, save_dir, paused).await)
}

#[tauri::command]
async fn pause(api: ApiState<'_>, ids: Vec<String>) -> Result<(), String> {
    api.pause(&ids).await
}

#[tauri::command]
async fn resume(api: ApiState<'_>, ids: Vec<String>) -> Result<(), String> {
    api.resume(&ids).await
}

#[tauri::command]
async fn remove(api: ApiState<'_>, ids: Vec<String>, delete_data: bool) -> Result<(), String> {
    api.remove(&ids, delete_data).await
}

#[tauri::command]
fn get_settings(api: ApiState<'_>) -> Settings {
    api.settings()
}

/// Returns whether a restart is needed for the new settings to apply.
#[tauri::command]
fn save_settings(api: ApiState<'_>, settings: Settings) -> Result<bool, String> {
    api.save_settings(settings)
}

/// Show a torrent's data in Explorer (its file or folder, selected).
/// Takes an id, not a path: the UI can only open what belongs to a torrent.
#[tauri::command]
async fn open_torrent_folder(app: AppHandle, api: ApiState<'_>, id: String) -> Result<(), String> {
    let t = api
        .list()
        .await
        .into_iter()
        .find(|t| t.id == id)
        .ok_or("That torrent isn't in the list any more.")?;
    let dir = PathBuf::from(&t.save_dir);
    let content = dir.join(&t.name);
    let opener = app.opener();
    let r = if content.exists() {
        opener.reveal_item_in_dir(&content)
    } else {
        opener.open_path(dir.to_string_lossy(), None::<&str>)
    };
    r.map_err(|e| format!("Couldn't open the folder: {e}"))
}

/// `.torrent` paths and magnet links among command-line arguments.
fn items_in_args(args: &[String]) -> Vec<String> {
    args.iter()
        .skip(1) // the program itself
        .filter(|a| {
            let lower = a.to_ascii_lowercase();
            lower.starts_with("magnet:") || lower.ends_with(".torrent")
        })
        .cloned()
        .collect()
}

/// Add what the app was opened with, and tell the UI how it went.
fn add_from_args(app: &AppHandle, args: Vec<String>) {
    let items = items_in_args(&args);
    if items.is_empty() {
        return;
    }
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        let api = app.state::<Arc<Api>>().inner().clone();
        let result = api.add(items, None, false).await;
        let _ = app.emit("items-added", result);
    });
}

fn show_main(app: &AppHandle) {
    if let Some(w) = app.get_webview_window("main") {
        let _ = w.unminimize();
        let _ = w.show();
        let _ = w.set_focus();
    }
}

/// The user's Downloads folder; if the system doesn't name one,
/// `<home>/Downloads` (never the bare home folder).
fn default_download_dir(app: &AppHandle) -> PathBuf {
    app.path().download_dir().unwrap_or_else(|_| {
        app.path()
            .home_dir()
            .map(|h| h.join("Downloads"))
            .unwrap_or_else(|_| PathBuf::from("Downloads"))
    })
}

fn main() {
    let quitting = Arc::new(AtomicBool::new(false));
    let app = tauri::Builder::default()
        // Must be first: a second launch forwards its arguments here.
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            show_main(app);
            add_from_args(app, args);
        }))
        .plugin(tauri_plugin_deep_link::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .setup(|app| {
            let handle = app.handle().clone();
            let state_dir = handle.path().app_data_dir()?;
            let downloads = default_download_dir(&handle);
            let api = tauri::async_runtime::block_on(Api::start(state_dir, &downloads))?;
            app.manage(Arc::new(api));

            let show = MenuItem::with_id(app, "show", "Show Diphytorrent", true, None::<&str>)?;
            let quit = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&show, &quit])?;
            TrayIconBuilder::with_id("tray")
                .icon(app.default_window_icon().cloned().expect("app icon"))
                .tooltip("Diphytorrent")
                .menu(&menu)
                .show_menu_on_left_click(false)
                .on_menu_event(|app, e| match e.id.as_ref() {
                    "show" => show_main(app),
                    "quit" => {
                        if let Some(w) = app.get_webview_window("main") {
                            let _ = w.close();
                        }
                    }
                    _ => {}
                })
                .on_tray_icon_event(|tray, e| {
                    if let TrayIconEvent::Click {
                        button: MouseButton::Left,
                        button_state: MouseButtonState::Up,
                        ..
                    } = e
                    {
                        show_main(tray.app_handle());
                    }
                })
                .build(app)?;

            add_from_args(&handle, std::env::args().collect());
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            list_torrents,
            torrent_details,
            global_status,
            add_items,
            pause,
            resume,
            remove,
            get_settings,
            save_settings,
            open_torrent_folder,
        ])
        .build(tauri::generate_context!())
        .expect("error while building the app");

    app.run(move |app, event| {
        // Closing the window: stop every torrent cleanly, then exit.
        if let RunEvent::WindowEvent {
            event: WindowEvent::CloseRequested { api: close, .. },
            ..
        } = event
        {
            if quitting.swap(true, Ordering::SeqCst) {
                return; // already shutting down
            }
            close.prevent_close();
            if let Some(w) = app.get_webview_window("main") {
                let _ = w.hide();
            }
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                if let Some(api) = app.try_state::<Arc<Api>>() {
                    api.shutdown().await;
                }
                app.exit(0);
            });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::items_in_args;

    #[test]
    fn picks_torrents_and_magnets_from_args() {
        let args: Vec<String> = [
            "C:\\Program Files\\Diphytorrent\\diphytorrent.exe",
            "D:\\Downloads\\ubuntu.iso.torrent",
            "magnet:?xt=urn:btih:abc",
            "MAGNET:?xt=urn:btih:def",
            "--some-flag",
            "notes.txt",
            "X.TORRENT",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        assert_eq!(
            items_in_args(&args),
            vec![
                "D:\\Downloads\\ubuntu.iso.torrent",
                "magnet:?xt=urn:btih:abc",
                "MAGNET:?xt=urn:btih:def",
                "X.TORRENT"
            ]
        );
        // The executable's own path is never taken, even if it looked like one.
        assert!(items_in_args(&["a.torrent".into()]).is_empty());
    }
}
