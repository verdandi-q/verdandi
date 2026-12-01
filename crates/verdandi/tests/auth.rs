use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir_in};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use verdandi::runner::{Runner, own_id};
use verdandi_core::auth;
use verdandi_http::Node;
use verdandi_store::engine::{Engine, OsRandom, WallClock};
use verdandi_store::fs::RealFs;

const KEY: &[u8] = b"cluster key";
const BOUND: Duration = Duration::from_secs(120);
const IPS: [&str; 3] = ["127.0.0.1", "127.0.0.2", "127.0.0.3"];

fn tempdir() -> TempDir {
    let root: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/c4t3-dirs");
    std::fs::create_dir_all(&root).unwrap();
    tempdir_in(root).unwrap()
}

async fn member(ip: &str, peers: Vec<(u64, String)>, found: bool, dir: &Path) -> Runner {
    let me = own_id(dir).unwrap();
    let store = dir.join("store");
    std::fs::create_dir_all(&store).unwrap();
    let (engine, handle) =
        Engine::open_as(RealFs, &store, Arc::new(WallClock), Box::new(OsRandom), me)
            .await
            .unwrap();
    tokio::spawn(engine.run());
    let runner = Runner::launch(
        KEY,
        &format!("{ip}:7946"),
        peers,
        found,
        dir.into(),
        None,
        Some(handle.clone()),
    )
    .await
    .unwrap();
    let node = Node::default();
    node.set(handle).ok().unwrap();
    let listener = TcpListener::bind(format!("{ip}:8080")).await.unwrap();
    tokio::spawn(verdandi_http::serve_with(
        listener,
        node,
        Some(Arc::new(runner.cluster(KEY))),
        std::future::pending(),
    ));
    runner
}

async fn status(request: reqwest::RequestBuilder) -> (StatusCode, String) {
    let reply = request.send().await.unwrap();
    (reply.status(), reply.text().await.unwrap())
}

// allow: one helper drives every admin request shape
#[allow(clippy::too_many_arguments)]
async fn settle(
    runners: &[&Runner],
    client: &Client,
    method: Method,
    path: &str,
    token: Option<&str>,
    body: Option<String>,
    ok: StatusCode,
    stop: Instant,
) -> String {
    loop {
        let mut at = None;
        for (ip, runner) in IPS.iter().zip(runners) {
            if runner.leader() == Some(runner.id()) {
                at = Some(*ip);
                break;
            }
        }
        let Some(ip) = at else {
            assert!(Instant::now() < stop, "no leader for {path}");
            sleep(Duration::from_millis(200)).await;
            continue;
        };
        let mut request = client.request(method.clone(), format!("http://{ip}:8080{path}"));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = &body {
            request = request
                .header("content-type", "application/json")
                .body(body.clone());
        }
        let (code, text) = status(request).await;
        if code == ok {
            return text;
        }
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE, "{path}: {text}");
        assert!(Instant::now() < stop, "{path} never confirmed");
        sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn an_admin_scopes_a_token_and_revoking_it_locks_every_node_within_the_bound() {
    if TcpListener::bind("0.0.0.0:8080").await.is_err() {
        panic!("ABORTED port 8080 is busy");
    }
    let dirs = [tempdir(), tempdir(), tempdir()];
    let a = member(IPS[0], Vec::new(), true, dirs[0].path()).await;
    let pa = (a.id(), a.addr().to_owned());
    let b = member(IPS[1], vec![pa.clone()], false, dirs[1].path()).await;
    let pb = (b.id(), b.addr().to_owned());
    let c = member(IPS[2], vec![pa, pb], false, dirs[2].path()).await;
    let runners: [&Runner; 3] = [&a, &b, &c];
    let all: BTreeSet<u64> = [a.id(), b.id(), c.id()].into();
    timeout(BOUND, async {
        while ![&a, &b, &c]
            .iter()
            .all(|r| r.members() == all && r.leader().is_some())
        {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the cluster forms");
    let admin = auth::admin_token(KEY);
    let client = Client::new();
    let role_body =
        json!({"grants": [{"permission": "Publish", "pattern": "orders*"}]}).to_string();
    let user_body = json!({"roles": ["writer"]}).to_string();
    let mint_body = json!({"user": "alice"}).to_string();
    let publish_body = json!({"n": 0}).to_string();
    timeout(BOUND, async move {
        let stop = Instant::now() + BOUND;
        settle(
            &runners,
            &client,
            Method::PUT,
            "/roles/writer",
            Some(&admin),
            Some(role_body),
            StatusCode::OK,
            stop,
        )
        .await;
        settle(
            &runners,
            &client,
            Method::PUT,
            "/u/alice",
            Some(&admin),
            Some(user_body),
            StatusCode::OK,
            stop,
        )
        .await;
        let minted: Value = serde_json::from_str(
            &settle(
                &runners,
                &client,
                Method::POST,
                "/tokens",
                Some(&admin),
                Some(mint_body),
                StatusCode::CREATED,
                stop,
            )
            .await,
        )
        .unwrap();
        let token_id = minted["id"].as_str().unwrap().to_owned();
        let token = minted["token"].as_str().unwrap().to_owned();
        let mut home = None;
        loop {
            for ip in IPS {
                let request = client
                    .request(Method::POST, format!("http://{ip}:8080/s/orders"))
                    .bearer_auth(&token)
                    .header("content-type", "application/json")
                    .body(publish_body.clone());
                let (code, text) = status(request).await;
                if code == StatusCode::CREATED {
                    home = Some(ip);
                    break;
                }
                assert!(
                    code == StatusCode::SERVICE_UNAVAILABLE || code == StatusCode::UNAUTHORIZED,
                    "/s/orders: {text}"
                );
            }
            if home.is_some() {
                break;
            }
            assert!(Instant::now() < stop, "/s/orders never published");
            sleep(Duration::from_millis(500)).await;
        }
        let home = home.unwrap();
        let (code, body) = status(
            client
                .request(Method::POST, format!("http://{home}:8080/s/audit"))
                .bearer_auth(&token)
                .header("content-type", "application/json")
                .body(publish_body),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        let (code, body) = status(
            client
                .request(Method::GET, format!("http://{home}:8080/whoami"))
                .bearer_auth(&token),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{body}");
        let me: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(me["user"], "alice");
        settle(
            &runners,
            &client,
            Method::DELETE,
            &format!("/tokens/{token_id}"),
            Some(&admin),
            None,
            StatusCode::NO_CONTENT,
            stop,
        )
        .await;
        loop {
            let mut locked = true;
            for ip in IPS {
                let (code, _) = status(
                    client
                        .request(Method::GET, format!("http://{ip}:8080/whoami"))
                        .bearer_auth(&token),
                )
                .await;
                if code != StatusCode::UNAUTHORIZED {
                    locked = false;
                }
            }
            if locked {
                break;
            }
            assert!(
                Instant::now() < stop,
                "the revoked token still answers somewhere"
            );
            sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .expect("the auth lifecycle completes");
}
