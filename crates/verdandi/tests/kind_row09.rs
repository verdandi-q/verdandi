use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::time::sleep;

const STREAM: &str = "row09";

fn script(arg: &str, gb: &str, port: &str) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy/kind/row09.sh");
    let status = Command::new("bash")
        .arg(path)
        .arg(arg)
        .env("ROW09_DATA_GB", gb)
        .env("ROW09_PORT", port)
        .status()
        .expect("run row09.sh");
    assert!(status.success(), "row09.sh {arg} failed: {status}");
}

struct Cleanup {
    gb: String,
    port: String,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        if std::env::var_os("ROW09_KEEP").is_none() {
            script("down", &self.gb, &self.port);
        }
    }
}

async fn publisher(
    http: Client,
    url: String,
    acked: Arc<Mutex<BTreeMap<String, Value>>>,
    failed: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    p: usize,
) {
    let pad = "x".repeat(2048);
    let mut seq = 0u64;
    while !stop.load(Relaxed) {
        seq += 1;
        let value = json!({ "key": format!("row09:{p}:{seq}"), "pad": pad });
        let reply = http.post(&url).body(value.to_string()).send().await;
        let mut ids = None;
        if let Ok(reply) = reply
            && matches!(reply.status(), StatusCode::OK | StatusCode::CREATED)
            && let Ok(bytes) = reply.bytes().await
            && let Ok(body) = serde_json::from_slice::<Value>(&bytes)
        {
            ids = body["ids"].as_array().cloned();
        }
        match ids {
            Some(ids) => {
                {
                    let mut map = acked.lock().unwrap();
                    for id in ids.iter().filter_map(Value::as_str) {
                        map.insert(id.to_owned(), value.clone());
                    }
                }
                sleep(Duration::from_millis(20)).await;
            }
            None => {
                failed.fetch_add(1, Relaxed);
                sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn read_all(http: &Client, base: &str) -> Result<BTreeMap<String, Value>, String> {
    let mut seen = BTreeMap::new();
    let mut url = format!("{base}/s/{STREAM}?limit=100");
    loop {
        let reply = http
            .get(&url)
            .timeout(Duration::from_secs(60))
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if reply.status() == StatusCode::NO_CONTENT {
            return Ok(seen);
        }
        if reply.status() != StatusCode::OK {
            return Err(format!("read gave {}", reply.status()));
        }
        let bytes = reply.bytes().await.map_err(|e| e.to_string())?;
        let body: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        let messages = body["messages"].as_array().ok_or("no messages array")?;
        if messages.is_empty() {
            return Ok(seen);
        }
        for m in messages {
            if let Some(id) = m["id"].as_str() {
                seen.insert(id.to_owned(), m["value"].clone());
            }
        }
        url = format!("{base}{}", body["next"].as_str().ok_or("no next")?);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn kind_rolling_deploy_of_six_nodes_loses_nothing_and_does_not_roll_back() {
    let gb = std::env::var("ROW09_DATA_GB").unwrap_or_else(|_| "1".into());
    let port = std::env::var("ROW09_PORT").unwrap_or_else(|_| "30080".into());
    eprintln!(
        "ROW09 scale: 6 nodes, {gb} GB data per node (row text: 6 nodes, 20 GB; kind runs on a host with less disk)"
    );
    let run = Instant::now();
    let _cleanup = Cleanup {
        gb: gb.clone(),
        port: port.clone(),
    };
    script("up", &gb, &port);

    let base = format!("http://127.0.0.1:{port}");
    let http = Client::builder()
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(8))
        .build()
        .expect("client");
    let ready = Instant::now();
    loop {
        let up = http.get(format!("{base}/readyz")).send().await;
        if up.is_ok_and(|r| r.status() == StatusCode::OK) {
            break;
        }
        assert!(
            ready.elapsed() < Duration::from_secs(300),
            "the service is not ready in 300 s"
        );
        sleep(Duration::from_secs(2)).await;
    }

    let acked = Arc::new(Mutex::new(BTreeMap::new()));
    let failed = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let tasks: Vec<_> = (0..4)
        .map(|p| {
            tokio::spawn(publisher(
                http.clone(),
                format!("{base}/s/{STREAM}"),
                acked.clone(),
                failed.clone(),
                stop.clone(),
                p,
            ))
        })
        .collect();
    sleep(Duration::from_secs(20)).await;
    let before = acked.lock().unwrap().len();
    assert!(before > 0, "no publish was acked before the rollout");

    let rolled = Instant::now();
    let (g, p) = (gb.clone(), port.clone());
    tokio::task::spawn_blocking(move || script("roll", &g, &p))
        .await
        .expect("roll task");
    eprintln!(
        "ROW09 rollout secs={:.0} acked-before={before}",
        rolled.elapsed().as_secs_f64()
    );
    sleep(Duration::from_secs(20)).await;
    stop.store(true, Relaxed);
    for task in tasks {
        task.await.expect("publisher task");
    }
    let acked = acked.lock().unwrap().clone();
    eprintln!(
        "ROW09 acked={} not-acked-attempts={}",
        acked.len(),
        failed.load(Relaxed)
    );

    let mut seen = Err(String::new());
    for _ in 0..30 {
        seen = read_all(&http, &base).await;
        if seen
            .as_ref()
            .is_ok_and(|s| acked.keys().all(|id| s.contains_key(id)))
        {
            break;
        }
        sleep(Duration::from_secs(5)).await;
    }
    let seen = seen.expect("read the stream back");
    let lost: Vec<&String> = acked.keys().filter(|id| !seen.contains_key(*id)).collect();
    let changed: Vec<&String> = acked
        .iter()
        .filter(|(id, v)| seen.get(*id).is_some_and(|s| s != *v))
        .map(|(id, _)| id)
        .collect();
    eprintln!(
        "ROW09 read={} lost={} body-changed={}",
        seen.len(),
        lost.len(),
        changed.len()
    );
    assert!(
        lost.is_empty(),
        "{} acked messages are not readable, first {:?}",
        lost.len(),
        lost.iter().take(5).collect::<Vec<_>>()
    );
    assert!(
        changed.is_empty(),
        "{} acked messages have another body, first {:?}",
        changed.len(),
        changed.iter().take(5).collect::<Vec<_>>()
    );

    script("check", &gb, &port);
    eprintln!("ROW09 run-secs={:.0}", run.elapsed().as_secs_f64());
}
