use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use reqwest::{Client, StatusCode};
use serde_json::Value;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use verdandi_core::auth::admin_token;
use verdandi_core::keys::fingerprint;

const OLD: &str = "0123456789abcdef0123456789abcdef";
const NEW: &str = "fedcba9876543210fedcba9876543210";
const THIRD: &str = "55555555555555555555555555555555";
const ROTATION: &str = "key rotation is in progress: the backup namespace stays on the current key until the next key is promoted";

static PORT: Mutex<()> = Mutex::new(());

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.kill().ok();
        self.0.wait().ok();
    }
}

fn port() -> MutexGuard<'static, ()> {
    PORT.lock().unwrap_or_else(PoisonError::into_inner)
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

fn scratch() -> TempDir {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
    std::fs::create_dir_all(&root).expect("scratch dir");
    TempDir::new_in(root).expect("temp dir")
}

fn spawn_node(dir: &Path, url: &str, ip: &str, env: &[(&str, &str)]) -> Running {
    let log = std::fs::File::create(dir.join("stderr.log")).expect("log file");
    let child = Command::new(env!("CARGO_BIN_EXE_verdandi"))
        .current_dir(dir)
        .env("VERDANDI_CLUSTER_URL", url)
        .env("POD_IP", ip)
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log))
        .spawn()
        .expect("spawn the binary");
    Running(child)
}

async fn free_port() {
    if TcpListener::bind("0.0.0.0:8080").await.is_err() {
        panic!("ABORTED port 8080 is busy");
    }
}

async fn status(http: &Client, ip: &str, token: &str) -> Option<(u64, Option<u64>, BTreeSet<u64>)> {
    let reply = http
        .get(format!("http://{ip}:8080/s/_vd.status"))
        .bearer_auth(token)
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .ok()?;
    let body: Value = serde_json::from_slice(&reply.bytes().await.ok()?).ok()?;
    let members = body["members"].as_array()?.iter().filter_map(Value::as_u64);
    Some((
        body["id"].as_u64()?,
        body["leader"].as_u64(),
        members.collect(),
    ))
}

async fn ready(http: &Client, ip: &str) -> bool {
    http.get(format!("http://{ip}:8080/readyz"))
        .send()
        .await
        .is_ok_and(|r| r.status() == StatusCode::OK)
}

async fn until<T>(what: &str, secs: u64, mut probe: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        if let Some(found) = probe().await {
            return found;
        }
        assert!(Instant::now() < deadline, "timeout: {what}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn log(dir: &Path) -> String {
    std::fs::read_to_string(dir.join("stderr.log")).unwrap_or_default()
}

#[test]
fn a_node_with_the_next_key_joins_and_serves_both_admin_tokens() {
    let _port = port();
    let rt = runtime();
    rt.block_on(free_port());
    let dirs = [scratch(), scratch()];
    let ips = ["127.0.0.1", "127.0.0.2"];
    let url = format!("http://{}:8080", ips[0]);
    let _a = spawn_node(
        dirs[0].path(),
        &url,
        ips[0],
        &[("VERDANDI_CLUSTER_KEY", OLD)],
    );
    let _b = spawn_node(
        dirs[1].path(),
        &url,
        ips[1],
        &[
            ("VERDANDI_CLUSTER_KEY", OLD),
            ("VERDANDI_NEXT_CLUSTER_KEY", NEW),
        ],
    );
    let client = Client::new();
    let token = admin_token(OLD.as_bytes());
    let _ids = rt.block_on(until("both nodes see two members", 150, async || {
        let a = status(&client, ips[0], &token).await?;
        let b = status(&client, ips[1], &token).await?;
        let set = BTreeSet::from([a.0, b.0]);
        (a.0 != b.0 && a.2 == set && b.2 == set).then_some(set)
    }));
    for key in [OLD, NEW] {
        let reply = rt
            .block_on(
                client
                    .get(format!("http://{}:8080/whoami", ips[1]))
                    .bearer_auth(admin_token(key.as_bytes()))
                    .send(),
            )
            .expect("whoami");
        assert_eq!(reply.status(), StatusCode::OK, "the admin token of {key}");
    }
    let root: Value = rt.block_on(async {
        let reply = client
            .get(format!("http://{}:8080/", ips[1]))
            .bearer_auth(&token)
            .send()
            .await
            .expect("get /");
        serde_json::from_slice(&reply.bytes().await.expect("body")).expect("a JSON body")
    });
    let warnings: Vec<&str> = root["warnings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(warnings.last(), Some(&ROTATION), "{root}");
    let body = root.to_string();
    assert!(!body.contains(OLD), "the root body holds the old key");
    assert!(!body.contains(NEW), "the root body holds the next key");
    let log_b = log(dirs[1].path());
    let (f_old, f_new) = (fingerprint(OLD.as_bytes()), fingerprint(NEW.as_bytes()));
    assert!(
        log_b.contains(&f_old) && log_b.contains(&f_new),
        "the rotation warning names both fingerprints\n{log_b}"
    );
    assert!(
        !log_b.contains(OLD),
        "the stderr holds the old key\n{log_b}"
    );
    assert!(
        !log_b.contains(NEW),
        "the stderr holds the next key\n{log_b}"
    );
    let log_a = log(dirs[0].path());
    assert!(
        !log_a.contains("key rotation"),
        "a node with one key logs no rotation line\n{log_a}"
    );
}

#[test]
fn a_third_key_is_refused() {
    let _port = port();
    let rt = runtime();
    rt.block_on(free_port());
    let dirs = [scratch(), scratch()];
    let ips = ["127.0.0.3", "127.0.0.4"];
    let url = format!("http://{}:8080", ips[0]);
    let _a = spawn_node(
        dirs[0].path(),
        &url,
        ips[0],
        &[("VERDANDI_CLUSTER_KEY", OLD)],
    );
    let _c = spawn_node(
        dirs[1].path(),
        &url,
        ips[1],
        &[("VERDANDI_CLUSTER_KEY", THIRD)],
    );
    let client = Client::new();
    let token = admin_token(OLD.as_bytes());
    let third = admin_token(THIRD.as_bytes());
    let a_id = rt.block_on(until("the first node founds one member", 150, async || {
        let a = status(&client, ips[0], &token).await?;
        (a.1 == Some(a.0) && a.2 == BTreeSet::from([a.0])).then_some(a.0)
    }));
    rt.block_on(until("the third-key node serves", 60, async || {
        ready(&client, ips[1]).await.then_some(())
    }));
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Some(a) = rt.block_on(status(&client, ips[0], &token)) {
            assert_eq!(
                a.2,
                BTreeSet::from([a_id]),
                "a node joined with a third key"
            );
        }
        if let Some(c) = rt.block_on(status(&client, ips[1], &third)) {
            assert!(
                !c.2.contains(&a_id),
                "the third-key node joined the cluster"
            );
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

#[test]
fn a_promoted_node_is_refused_by_an_unpromoted_cluster() {
    let _port = port();
    let rt = runtime();
    rt.block_on(free_port());
    let dirs = [scratch(), scratch()];
    let ips = ["127.0.0.5", "127.0.0.6"];
    let url = format!("http://{}:8080", ips[0]);
    let _a = spawn_node(
        dirs[0].path(),
        &url,
        ips[0],
        &[("VERDANDI_CLUSTER_KEY", OLD)],
    );
    let _c = spawn_node(
        dirs[1].path(),
        &url,
        ips[1],
        &[("VERDANDI_CLUSTER_KEY", NEW)],
    );
    let client = Client::new();
    let token = admin_token(OLD.as_bytes());
    let a_id = rt.block_on(until("the first node founds one member", 150, async || {
        let a = status(&client, ips[0], &token).await?;
        (a.1 == Some(a.0) && a.2 == BTreeSet::from([a.0])).then_some(a.0)
    }));
    rt.block_on(until("the promoted node serves", 60, async || {
        ready(&client, ips[1]).await.then_some(())
    }));
    let promoted = admin_token(NEW.as_bytes());
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Some(a) = rt.block_on(status(&client, ips[0], &token)) {
            assert_eq!(
                a.2,
                BTreeSet::from([a_id]),
                "a promoted node joined the old cluster"
            );
        }
        if let Some(c) = rt.block_on(status(&client, ips[1], &promoted)) {
            assert!(
                !c.2.contains(&a_id),
                "the promoted node is in the old cluster"
            );
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}
