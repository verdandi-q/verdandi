// allow: the acceptance slice shares the c6 harness with the row files
#[allow(dead_code)]
mod c6;

use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use c6::{Cluster, status};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::time::sleep;
use verdandi_core::auth::admin_token;

const WRONG_KEY: &str = "fedcba9876543210fedcba9876543210";
const TWO: Duration = Duration::from_secs(2);

struct Wrong(Child);

impl Drop for Wrong {
    fn drop(&mut self) {
        self.0.kill().ok();
        self.0.wait().ok();
    }
}

fn spawn_wrong(dir: &Path, lb: &str) -> Wrong {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("stderr.log"))
        .expect("log file");
    let child = Command::new(env!("CARGO_BIN_EXE_verdandi"))
        .current_dir(dir)
        .env("VERDANDI_CLUSTER_KEY", WRONG_KEY)
        .env("VERDANDI_CLUSTER_URL", lb)
        .env("POD_IP", "127.0.0.7")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log))
        .spawn()
        .expect("spawn the binary");
    Wrong(child)
}

fn plain() -> Client {
    Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .expect("client")
}

async fn wrong_status(http: &Client, token: &str) -> Option<(u64, BTreeSet<u64>)> {
    let reply = http
        .get("http://127.0.0.7:8080/s/_vd.status")
        .bearer_auth(token)
        .timeout(TWO)
        .send()
        .await
        .ok()?;
    let body: Value = serde_json::from_slice(&reply.bytes().await.ok()?).ok()?;
    let members = body["members"].as_array()?.iter().filter_map(Value::as_u64);
    Some((body["id"].as_u64()?, members.collect()))
}

// allow: one helper drives every confirmed write shape
#[allow(clippy::too_many_arguments)]
async fn confirm(
    client: &Client,
    method: Method,
    ips: &[String],
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
    ok: StatusCode,
    secs: u64,
) -> reqwest::Response {
    let started = Instant::now();
    loop {
        for ip in ips {
            let mut request = client.request(method.clone(), format!("http://{ip}:8080{path}"));
            if let Some(token) = token {
                request = request.bearer_auth(token);
            }
            if let Some(body) = body {
                request = request
                    .header("content-type", "application/json")
                    .body(body.to_owned());
            }
            let reply = request.send().await.expect("a confirmed write");
            let status = reply.status();
            if status == ok {
                return reply;
            }
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path} on {ip}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(secs),
            "{path} never confirmed"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn six_real_nodes_scope_revoke_and_isolate_a_wrong_key() {
    let mut c = Cluster::new("acceptance", 6, false).await;
    c.start_all();
    let joined = c
        .try_members(6, 120)
        .await
        .expect("six members within the join bound");
    c.wait_ready(120).await;
    eprintln!("C6 ACCEPT join={joined:?}");

    let http = plain();
    let admin = c.http.clone();
    let ips: Vec<String> = c.nodes.iter().map(|n| n.ip.clone()).collect();
    let base = format!("http://{}:8080", ips[0]);

    confirm(
        &admin,
        Method::PUT,
        &ips,
        "/roles/writer",
        None,
        Some(&json!({"grants": [{"permission": "Publish", "pattern": "orders*"}]}).to_string()),
        StatusCode::OK,
        30,
    )
    .await;
    confirm(
        &admin,
        Method::PUT,
        &ips,
        "/u/alice",
        None,
        Some(&json!({"roles": ["writer"]}).to_string()),
        StatusCode::OK,
        30,
    )
    .await;
    let reply = confirm(
        &admin,
        Method::POST,
        &ips,
        "/tokens",
        None,
        Some(&json!({"user": "alice"}).to_string()),
        StatusCode::CREATED,
        30,
    )
    .await;
    let minted: Value =
        serde_json::from_slice(&reply.bytes().await.expect("mint body")).expect("a JSON body");
    let token_id = minted["id"].as_str().expect("token id").to_owned();
    let token = minted["token"].as_str().expect("token").to_owned();

    let spread = Instant::now();
    loop {
        let mut ok = true;
        for ip in &ips {
            let reply = http
                .get(format!("http://{ip}:8080/whoami"))
                .bearer_auth(&token)
                .timeout(TWO)
                .send()
                .await;
            ok &= reply.is_ok_and(|r| r.status() == StatusCode::OK);
        }
        if ok {
            break;
        }
        assert!(
            spread.elapsed() < Duration::from_secs(60),
            "the token did not reach every node"
        );
        sleep(Duration::from_millis(250)).await;
    }

    confirm(
        &http,
        Method::POST,
        &ips,
        "/s/orders.1",
        Some(&token),
        Some("1"),
        StatusCode::CREATED,
        30,
    )
    .await;
    let reply = http
        .post(format!("{base}/s/audit"))
        .bearer_auth(&token)
        .body("1")
        .send()
        .await
        .expect("publish audit");
    assert_eq!(reply.status(), StatusCode::FORBIDDEN);
    let reply = http
        .get(format!("{base}/s/audit"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("read audit");
    assert_eq!(reply.status(), StatusCode::NOT_FOUND);
    let reply = http
        .get(format!("{base}/s/orders.1?group=g"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("take orders.1");
    assert_eq!(reply.status(), StatusCode::NOT_FOUND);

    let deadline = Instant::now() + Duration::from_secs(30);
    let revoke_at = 'revoke: loop {
        for ip in &ips {
            let reply = admin
                .delete(format!("http://{ip}:8080/tokens/{token_id}"))
                .send()
                .await
                .expect("revoke");
            match reply.status() {
                StatusCode::NO_CONTENT => break 'revoke Instant::now(),
                StatusCode::NOT_FOUND | StatusCode::SERVICE_UNAVAILABLE => {}
                other => panic!("revoke on {ip}: {other}"),
            }
        }
        assert!(Instant::now() < deadline, "no node accepted the revoke");
        sleep(Duration::from_millis(200)).await;
    };

    let checks: Vec<_> = ips
        .iter()
        .map(|ip| {
            let http = http.clone();
            let token = token.clone();
            let ip = ip.clone();
            tokio::spawn(async move {
                loop {
                    let reply = http
                        .get(format!("http://{ip}:8080/whoami"))
                        .bearer_auth(&token)
                        .timeout(TWO)
                        .send()
                        .await;
                    if reply.is_ok_and(|r| r.status() == StatusCode::UNAUTHORIZED) {
                        return revoke_at.elapsed();
                    }
                    sleep(Duration::from_millis(25)).await;
                }
            })
        })
        .collect();
    let times = tokio::time::timeout(Duration::from_secs(5), async {
        let mut times = Vec::new();
        for check in checks {
            times.push(check.await.expect("whoami task"));
        }
        times
    })
    .await
    .expect("every node locked the token");
    let max = times.iter().copied().max().expect("times");
    eprintln!("C6 ACCEPT revoke-max={max:?}");
    assert!(max < Duration::from_secs(2), "the revoke took {max:?}");

    for ip in &ips {
        let reply = http
            .post(format!("http://{ip}:8080/s/orders.1"))
            .bearer_auth(&token)
            .body("1")
            .send()
            .await
            .expect("publish after revoke");
        assert_eq!(reply.status(), StatusCode::UNAUTHORIZED, "{ip}");
    }

    let reply = confirm(
        &admin,
        Method::POST,
        &ips,
        "/s/marker",
        None,
        Some("1"),
        StatusCode::CREATED,
        30,
    )
    .await;
    let marker: Value =
        serde_json::from_slice(&reply.bytes().await.expect("marker body")).expect("a JSON body");
    let marker_id = marker["ids"][0].as_str().expect("marker id").to_owned();

    let dir = c.root.join("wrong");
    std::fs::create_dir_all(&dir).expect("wrong dir");
    let mut wrong = spawn_wrong(&dir, &c.lb);
    let wrong_admin = admin_token(WRONG_KEY.as_bytes());
    let started = Instant::now();
    let _ = loop {
        if let Some(exit) = wrong.0.try_wait().expect("try wait") {
            panic!("the wrong-key node exited with {exit}");
        }
        if let Some(found) = wrong_status(&http, &wrong_admin).await {
            break found;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the wrong-key node never answered"
        );
        sleep(Duration::from_millis(250)).await;
    };
    let first = started.elapsed();
    sleep(Duration::from_secs(15)).await;
    let fresh = loop {
        if let Some(exit) = wrong.0.try_wait().expect("try wait") {
            panic!("the wrong-key node exited with {exit}");
        }
        if let Some(found) = wrong_status(&http, &wrong_admin).await {
            break found;
        }
        assert!(
            started.elapsed() < first + Duration::from_secs(35),
            "the wrong-key node stopped answering"
        );
        sleep(Duration::from_millis(250)).await;
    };
    let (wrong_id, wrong_members) = fresh;

    let mut real = Vec::new();
    for ip in &ips {
        real.push(status(&admin, ip).await.expect("real status"));
    }
    let ids: BTreeSet<u64> = real.iter().map(|s| s.0).collect();
    assert_eq!(ids.len(), 6, "{real:?}");
    assert!(real.iter().all(|s| s.1 == ids), "{real:?}");
    assert!(!ids.contains(&wrong_id), "{ids:?} holds the wrong node");
    assert!(wrong_members.is_disjoint(&ids), "{wrong_members:?}");
    let reply = http
        .post(format!("http://{}:8080/s/orders.1", ips[0]))
        .bearer_auth(&wrong_admin)
        .body("1")
        .send()
        .await
        .expect("publish with the wrong admin");
    assert_eq!(reply.status(), StatusCode::UNAUTHORIZED);
    let reply = http
        .post(format!("http://{}:8080/s/orders.1", ips[0]))
        .body("1")
        .send()
        .await
        .expect("publish with no token");
    assert_eq!(reply.status(), StatusCode::UNAUTHORIZED);
    let reply = admin
        .get(format!("{base}/s/marker"))
        .send()
        .await
        .expect("marker read");
    assert_eq!(reply.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(&reply.bytes().await.expect("marker read body"))
        .expect("a JSON body");
    let read: Vec<&str> = body["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert_eq!(read, [marker_id.as_str()], "{body}");
    eprintln!(
        "C6 ACCEPT settle-secs=15 real-ids={ids:?} wrong-id={wrong_id} wrong-members={wrong_members:?}"
    );

    wrong.0.kill().expect("kill");
    wrong.0.wait().expect("wait");
    c.clean();
}
