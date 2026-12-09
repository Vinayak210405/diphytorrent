//! The API as the front ends use it, including the exact JSON they get.

use bencode::Value;
use diphy_api::{Api, Settings};
use serde_json::json;
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

fn temp_dir(tag: &str) -> PathBuf {
    let mut r = [0u8; 8];
    getrandom::fill(&mut r).unwrap();
    let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
    let d = std::env::temp_dir().join(format!("diphy-api-{tag}-{hex}"));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// A single-file torrent; returns (.torrent bytes, data).
fn torrent(name: &str) -> (Vec<u8>, Vec<u8>) {
    let data: Vec<u8> = (0..100_000u32).map(|i| (i * 3) as u8).collect();
    let pieces: Vec<u8> = data
        .chunks(16384)
        .flat_map(|c| <[u8; 20]>::from(Sha1::digest(c)))
        .collect();
    let mut info = BTreeMap::new();
    info.insert(b"name".to_vec(), Value::from(name));
    info.insert(b"piece length".to_vec(), Value::Int(16384));
    info.insert(b"pieces".to_vec(), Value::Bytes(pieces));
    info.insert(b"length".to_vec(), Value::Int(data.len() as i64));
    let mut root = BTreeMap::new();
    root.insert(
        b"announce".to_vec(),
        Value::from("http://127.0.0.1:1/announce"),
    );
    root.insert(b"info".to_vec(), Value::Dict(info));
    (bencode::encode(&Value::Dict(root)), data)
}

async fn start(root: &Path) -> Api {
    // Settings file first: a free port, no DHT (local test).
    let s = Settings {
        download_dir: root.join("dl").to_string_lossy().into_owned(),
        port: 0,
        dht: false,
        ..Settings::default()
    };
    s.save(&root.join("state/settings.json")).unwrap();
    Api::start(root.join("state"), &root.join("unused"))
        .await
        .unwrap()
}

fn keys(v: &serde_json::Value) -> BTreeSet<String> {
    v.as_object().unwrap().keys().cloned().collect()
}

fn set(k: &[&str]) -> BTreeSet<String> {
    k.iter().map(|s| s.to_string()).collect()
}

async fn wait_state(api: &Api, id: &str, state: &str) {
    for _ in 0..150 {
        if api
            .list()
            .await
            .iter()
            .any(|t| t.id == id && t.state == state)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("never reached {state}: {:?}", api.list().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_app_flow_and_its_json() {
    let root = temp_dir("flow");
    let (tbytes, data) = torrent("song.flac");
    let tpath = root.join("song.torrent");
    std::fs::write(&tpath, &tbytes).unwrap();
    std::fs::create_dir_all(root.join("dl")).unwrap();
    std::fs::write(root.join("dl/song.flac"), &data).unwrap();
    let api = start(&root).await;

    // Add several things at once, as a drop or paste would: one good file,
    // one magnet, one missing file, one bad magnet, and blank lines.
    let r = api
        .add(
            vec![
                tpath.to_string_lossy().into_owned(),
                "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Some%20Album&tr=wss%3A%2F%2Ftracker.example%2Fannounce"
                    .into(),
                root.join("missing.torrent").to_string_lossy().into_owned(),
                "magnet:?dn=no-hash".into(),
                "   ".into(),
            ],
            None,
            false,
        )
        .await;
    assert_eq!(r.added.len(), 2, "{r:?}");
    assert_eq!(r.failed.len(), 2, "{r:?}");
    assert!(r.failed[0].1.starts_with("Couldn't read the file"));
    assert!(
        r.failed[1].1.starts_with("Invalid magnet link"),
        "{}",
        r.failed[1].1
    );
    let (id, magnet_id) = (r.added[0].clone(), r.added[1].clone());
    // Adding the same again: a friendly message.
    let again = api
        .add(vec![tpath.to_string_lossy().into_owned()], None, false)
        .await;
    assert_eq!(again.failed[0].1, "That torrent is already in the list.");

    // Trackers are listed from the start, before any has answered (a dead
    // one can take many seconds to fail, e.g. on Windows); one we can't
    // talk to says so straight away.
    let d = serde_json::to_value(api.details(&id).await.unwrap()).unwrap();
    assert_eq!(
        d["trackers"][0]["url"],
        json!("http://127.0.0.1:1/announce")
    );
    let s = d["trackers"][0]["status"].clone();
    assert!(s == json!("pending") || s == json!("error"), "{s}");
    let d = serde_json::to_value(api.details(&magnet_id).await.unwrap()).unwrap();
    assert_eq!(
        d["trackers"],
        json!([{
            "url": "wss://tracker.example/announce",
            "route": "default",
            "status": "error",
            "peers": null,
            "error": "not supported (only http, https and udp trackers are)",
            "seeders": null,
            "leechers": null
        }])
    );

    wait_state(&api, &id, "seeding").await;
    let list = api.list().await;
    let magnet = list.iter().find(|t| t.id == magnet_id).unwrap();
    assert_eq!(
        (magnet.name.as_str(), magnet.state),
        ("Some Album", "metadata")
    );

    // The JSON the UI reads.
    let v = serde_json::to_value(api.list().await).unwrap();
    let t = v
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == json!(id))
        .unwrap();
    assert_eq!(
        keys(t),
        set(&[
            "id",
            "name",
            "state",
            "error",
            "checking",
            "totalBytes",
            "haveBytes",
            "progress",
            "downRate",
            "upRate",
            "peers",
            "knownPeers",
            "downloaded",
            "uploaded",
            "ratio",
            "etaSecs",
            "saveDir",
            "addedAt",
            "metadata"
        ])
    );
    assert_eq!(t["state"], json!("seeding"));
    assert_eq!(t["progress"], json!(1.0));
    assert_eq!(t["totalBytes"], json!(100_000));
    assert_eq!(t["name"], json!("song.flac"));

    let d = serde_json::to_value(api.details(&id).await.unwrap()).unwrap();
    assert_eq!(
        keys(&d),
        set(&[
            "torrent",
            "files",
            "pieceLength",
            "pieces",
            "private",
            "comment",
            "magnet",
            "trackers"
        ])
    );
    assert_eq!(d["files"], json!([{"path": "song.flac", "size": 100_000}]));
    assert!(
        d["magnet"]
            .as_str()
            .unwrap()
            .starts_with("magnet:?xt=urn:btih:")
    );
    // The tracker (nothing listens there) shows up as failing, with its error.
    for _ in 0..300 {
        if api.details(&id).await.unwrap().trackers[0].status != "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let d = serde_json::to_value(api.details(&id).await.unwrap()).unwrap();
    let tr = &d["trackers"][0];
    assert_eq!(
        keys(tr),
        set(&[
            "url", "route", "status", "peers", "error", "seeders", "leechers"
        ])
    );
    assert_eq!(tr["status"], json!("error"));
    assert!(tr["error"].is_string());
    // The magnet torrent has no files yet.
    let md = serde_json::to_value(api.details(&magnet_id).await.unwrap()).unwrap();
    assert!(md["files"].is_null());

    let g = serde_json::to_value(api.global().await).unwrap();
    assert_eq!(
        keys(&g),
        set(&["port", "downRate", "upRate", "torrents", "dht", "dhtNodes"])
    );
    assert_eq!(
        (g["torrents"].clone(), g["dht"].clone()),
        (json!(2), json!(false))
    );

    // Pause and resume several at once.
    let both = vec![id.clone(), magnet_id.clone()];
    api.pause(&both).await.unwrap();
    assert!(api.list().await.iter().all(|t| t.state == "paused"));
    api.resume(&both).await.unwrap();
    wait_state(&api, &id, "seeding").await;
    assert!(api.pause(&["nope".into()]).await.is_err());

    // Settings: validation, saving, restart needed only when changed.
    let mut s = api.settings();
    assert!(
        !api.save_settings(s.clone()).unwrap(),
        "unchanged: no restart"
    );
    s.encryption = "sometimes".into();
    assert!(
        api.save_settings(s.clone())
            .unwrap_err()
            .contains("Encryption")
    );
    s.encryption = "require".into();
    assert!(api.save_settings(s.clone()).unwrap(), "changed: restart");
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("state/settings.json")).unwrap()).unwrap();
    assert_eq!(saved["encryption"], json!("require"));
    assert_eq!(
        keys(&saved),
        set(&[
            "downloadDir",
            "port",
            "dht",
            "encryption",
            "maxPeers",
            "maxUploadKib",
            "seed"
        ])
    );

    // Remove the magnet (no data) and the file torrent keeping its data.
    api.remove(std::slice::from_ref(&magnet_id), true)
        .await
        .unwrap();
    api.remove(std::slice::from_ref(&id), false).await.unwrap();
    assert!(api.list().await.is_empty());
    assert!(root.join("dl/song.flac").exists(), "kept the data");
    api.shutdown().await;
    std::fs::remove_dir_all(&root).unwrap();
}
