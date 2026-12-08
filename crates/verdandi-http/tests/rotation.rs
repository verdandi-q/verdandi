// allow: each test target uses a part of the shared kit
#[allow(dead_code)]
mod kit;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use kit::{Node, START_MS, call, scratch, start_cluster, strings};
use reqwest::StatusCode;
use verdandi_core::auth::admin_token;
use verdandi_core::keys::Keys;
use verdandi_http::{AuthView, Cluster};
use verdandi_net::{Hello, Reply, open_members, seal, seal_members};
use verdandi_store::engine::TestClock;

const OLD: &[u8] = b"0123456789abcdef0123456789abcdef";
const NEW: &[u8] = b"fedcba9876543210fedcba9876543210";
const THIRD: &[u8] = b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

const ROTATION: &str = "key rotation is in progress: the backup namespace stays on the current key until the next key is promoted";

fn now_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn sealed(key: &[u8]) -> Vec<u8> {
    let hello = Hello {
        node: 7,
        addr: "10.0.0.7:7946".into(),
        incarnation: 1,
        sent_ms: now_ms(),
        cluster: None,
    };
    seal(key, &hello).unwrap()
}

fn responder() -> Box<dyn Fn(Hello) -> Vec<u8> + Send + Sync> {
    let reply = seal_members(
        OLD,
        &Reply {
            cluster: None,
            members: vec![(1, "10.0.0.1:7946".into(), true)],
        },
    )
    .unwrap();
    Box::new(move |_| reply.clone())
}

type Sealer = Box<dyn Fn(Hello, &[u8]) -> Vec<u8> + Send + Sync>;

fn sealer() -> Sealer {
    Box::new(|_, key| {
        seal_members(
            key,
            &Reply {
                cluster: None,
                members: vec![(1, "10.0.0.1:7946".into(), true)],
            },
        )
        .unwrap()
    })
}

fn cluster() -> Cluster {
    Cluster::new_with_sealer(
        Keys::new(OLD.to_vec(), Some(NEW.to_vec())).unwrap(),
        sealer(),
        Box::new(|| "{}".into()),
    )
}

fn keyed_auth() -> Cluster {
    cluster().with_auth(Box::new(|| AuthView {
        users: Vec::new(),
        roles: Vec::new(),
        tokens: Vec::new(),
    }))
}

fn single() -> Cluster {
    Cluster::new(OLD.to_vec(), responder(), Box::new(|| "{}".into()))
}

fn sealing_cluster() -> Cluster {
    Cluster::new_with_sealer(
        Keys::new(OLD.to_vec(), Some(NEW.to_vec())).unwrap(),
        Box::new(|_, key| {
            seal_members(
                key,
                &Reply {
                    cluster: None,
                    members: vec![(1, "10.0.0.1:7946".into(), true)],
                },
            )
            .unwrap()
        }),
        Box::new(|| "{}".into()),
    )
}

async fn boot(cluster: Cluster) -> (tempfile::TempDir, Node) {
    let dir = scratch();
    let clock = TestClock::new(START_MS);
    let node = start_cluster(dir.path(), &clock, Some(Arc::new(cluster))).await;
    (dir, node)
}

async fn post_hello(node: &Node, body: Vec<u8>) -> StatusCode {
    reqwest::Client::new()
        .post(format!("{}/s/_vd.hello", node.url))
        .header("host", "lb.example")
        .body(body)
        .send()
        .await
        .unwrap()
        .status()
}

async fn post_hello_body(node: &Node, body: Vec<u8>) -> Vec<u8> {
    let reply = reqwest::Client::new()
        .post(format!("{}/s/_vd.hello", node.url))
        .header("host", "lb.example")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    reply.bytes().await.unwrap().to_vec()
}

#[tokio::test]
async fn a_reply_is_sealed_with_the_key_that_opened_the_hello() {
    let (_dir, node) = boot(sealing_cluster()).await;
    for key in [OLD, NEW] {
        let reply = post_hello_body(&node, sealed(key)).await;
        assert!(
            open_members(key, &reply).is_ok(),
            "the sender opens the reply with the key it used"
        );
        let other = if key == OLD { NEW } else { OLD };
        assert!(
            open_members(other, &reply).is_err(),
            "the other key does not open the reply"
        );
    }
    node.stop().await;
}

#[tokio::test]
async fn hello_accepts_the_current_and_the_next_key_and_refuses_a_third() {
    let (_dir, node) = boot(cluster()).await;
    assert_eq!(post_hello(&node, sealed(OLD)).await, StatusCode::OK);
    assert_eq!(post_hello(&node, sealed(NEW)).await, StatusCode::OK);
    assert_eq!(
        post_hello(&node, sealed(THIRD)).await,
        StatusCode::BAD_REQUEST
    );
    node.stop().await;
}

#[tokio::test]
async fn admin_tokens_from_both_keys_pass_and_a_third_key_gets_401() {
    let (_dir, node) = boot(keyed_auth()).await;
    for key in [OLD, NEW] {
        let who =
            call(node.request(reqwest::Method::GET, "/whoami", Some(&admin_token(key)))).await;
        assert_eq!(who.status, StatusCode::OK, "{}", who.body);
        assert_eq!(who.body["user"], "admin", "{}", who.body);
    }
    let third =
        call(node.request(reqwest::Method::GET, "/whoami", Some(&admin_token(THIRD)))).await;
    assert_eq!(third.status, StatusCode::UNAUTHORIZED, "{}", third.body);
    node.stop().await;
}

#[tokio::test]
async fn raw_bearer_keys_from_both_keys_pass_and_a_third_gets_401() {
    let (_dir, node) = boot(cluster()).await;
    for key in [OLD, NEW] {
        let text = String::from_utf8(key.to_vec()).unwrap();
        let reply = call(node.get("/s/_vd.status").bearer_auth(&text)).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    }
    let text = String::from_utf8(THIRD.to_vec()).unwrap();
    let third = call(node.get("/s/_vd.status").bearer_auth(&text)).await;
    assert_eq!(third.status, StatusCode::UNAUTHORIZED, "{}", third.body);
    node.stop().await;
}

#[tokio::test]
async fn root_carries_the_rotation_warning_last_without_key_bytes() {
    let (_dir, node) = boot(cluster()).await;
    let reply = call(node.get("/")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let warnings = strings(&reply.body["warnings"]);
    assert_eq!(warnings.last().map(String::as_str), Some(ROTATION));
    let json = reply.body.to_string();
    for key in [OLD, NEW] {
        let text = String::from_utf8(key.to_vec()).unwrap();
        assert!(!json.contains(&text), "{json}");
    }
    node.stop().await;
}

#[tokio::test]
async fn one_key_cluster_has_no_rotation_warning() {
    let (_dir, node) = boot(single()).await;
    let warnings = strings(&call(node.get("/")).await.body["warnings"]);
    assert!(
        !warnings.iter().any(|warning| warning == ROTATION),
        "{warnings:?}"
    );
    node.stop().await;
}

#[tokio::test]
async fn the_guide_documents_that_namespaces_never_merge() {
    let (_dir, node) = boot(cluster()).await;
    let text = node
        .get("/")
        .header("Accept", "text/plain")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(text.contains("namespaces never merge"), "{text}");
    node.stop().await;
}
