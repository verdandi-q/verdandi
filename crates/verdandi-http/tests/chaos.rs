// allow: each test target uses a part of the shared kit
#[allow(dead_code)]
mod kit;

use std::sync::Arc;

use kit::{Node, START_MS, call, scratch, start_pair_as};
use reqwest::{Method, StatusCode};
use tempfile::TempDir;
use tokio::sync::oneshot;
use verdandi_core::auth::{self, Grant, Pattern, Permission, Role, TokenRecord, User, admin_token};
use verdandi_core::chaos::{Chaos, parse};
use verdandi_http::{AuthView, Cluster, Reply};
use verdandi_store::engine::{OsRandom, TestClock};

const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

fn nodes_auth() -> (AuthView, String) {
    let secret = b"0123456789abcdef01234567";
    let id = "a1b2c3d4e5f60708";
    let token = auth::format(id, secret);
    let view = AuthView {
        users: vec![User {
            name: "alice".to_owned(),
            roles: vec!["operator".to_owned()],
        }],
        roles: vec![Role {
            name: "operator".to_owned(),
            grants: vec![Grant {
                permission: Permission::Nodes,
                pattern: Pattern::parse("_vd.status").expect("a pattern"),
            }],
        }],
        tokens: vec![TokenRecord {
            id: id.to_owned(),
            secret_hash: auth::hash_secret(secret),
            user: "alice".to_owned(),
            grants: Vec::new(),
        }],
    };
    (view, token)
}

async fn pair() -> (TempDir, TempDir, Node, Node, Arc<Chaos>) {
    pair_as(None).await
}

async fn pair_as(auth: Option<AuthView>) -> (TempDir, TempDir, Node, Node, Arc<Chaos>) {
    let dir_a = scratch();
    let dir_b = scratch();
    let clock = TestClock::new(START_MS);
    let chaos_a = Arc::new(Chaos::new(Default::default()));
    let chaos_b = Arc::new(Chaos::new(Default::default()));
    let auth = auth
        .map(|view| (view.users, view.roles, view.tokens))
        .unwrap_or_default();
    let (a, b) = start_pair_as(
        dir_a.path(),
        dir_b.path(),
        &clock,
        &clock,
        Box::new(OsRandom),
        Box::new(OsRandom),
        |me, my_port, other_port, peers| {
            let other = if me == 1 { 2 } else { 1 };
            let (users, roles, tokens) = (auth.0.clone(), auth.1.clone(), auth.2.clone());
            Cluster::new(
                KEY.to_vec(),
                Box::new(|_| Vec::new()),
                Box::new(|| "{}".into()),
            )
            .with_peers(peers)
            .with_http_port(me, my_port)
            .with_http_port(other, other_port)
            .with_auth(Box::new(move || AuthView {
                users: users.clone(),
                roles: roles.clone(),
                tokens: tokens.clone(),
            }))
            .with_ask(Box::new(|_| {
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(Reply::Done);
                rx
            }))
            .with_chaos(if me == 1 {
                chaos_a.clone()
            } else {
                chaos_b.clone()
            })
        },
    )
    .await;
    (dir_a, dir_b, a, b, chaos_a)
}

#[tokio::test]
async fn the_admin_token_reads_an_empty_chaos_spec() {
    let (_dir_a, _dir_b, a, b, _chaos) = pair().await;
    let reply = call(a.request(Method::GET, "/n/1/chaos", Some(&admin_token(KEY)))).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["chaos"], "");
    assert!(reply.body["leader_loss_ms"].is_null(), "{}", reply.body);
    assert_eq!(reply.body["duplicate_percent"], 0.0);
    assert!(reply.body["ack_delay_ms"].is_null(), "{}", reply.body);
    assert_eq!(reply.body["fetch_drop_percent"], 0.0);
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn an_admin_post_arms_the_spec_and_a_get_returns_it() {
    let (_dir_a, _dir_b, a, b, chaos) = pair().await;
    let token = admin_token(KEY);
    let armed = call(
        a.post("/n/1/chaos", "duplicate=1%,leader-loss=3s")
            .bearer_auth(&token),
    )
    .await;
    assert_eq!(armed.status, StatusCode::OK, "{}", armed.body);
    assert_eq!(armed.body["chaos"], "leader-loss=3000ms,duplicate=1%");
    assert_eq!(armed.body["leader_loss_ms"], 3000);
    assert_eq!(armed.body["duplicate_percent"], 1.0);
    assert!(armed.body["ack_delay_ms"].is_null(), "{}", armed.body);
    assert_eq!(armed.body["fetch_drop_percent"], 0.0);
    assert_eq!(
        chaos.spec(),
        parse("duplicate=1%,leader-loss=3s").expect("a spec")
    );
    let read = call(a.request(Method::GET, "/n/1/chaos", Some(&token))).await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.body);
    assert_eq!(read.body, armed.body);
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn an_empty_post_disables_every_fault() {
    let (_dir_a, _dir_b, a, b, _chaos) = pair().await;
    let token = admin_token(KEY);
    call(
        a.post("/n/1/chaos", "duplicate=100%,fetch-drop=50%")
            .bearer_auth(&token),
    )
    .await;
    let cleared = call(a.post("/n/1/chaos", "").bearer_auth(&token)).await;
    assert_eq!(cleared.status, StatusCode::OK, "{}", cleared.body);
    assert_eq!(cleared.body["chaos"], "");
    let read = call(a.request(Method::GET, "/n/1/chaos", Some(&token))).await;
    assert_eq!(read.body["chaos"], "");
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn no_token_or_a_wrong_token_is_401() {
    let (_dir_a, _dir_b, a, b, _chaos) = pair().await;
    let missing = call(a.request(Method::GET, "/n/1/chaos", None)).await;
    assert_eq!(missing.status, StatusCode::UNAUTHORIZED, "{}", missing.body);
    let wrong = call(a.request(Method::GET, "/n/1/chaos", Some("not-a-token"))).await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED, "{}", wrong.body);
    let post = call(
        a.post("/n/1/chaos", "duplicate=1%")
            .bearer_auth("not-a-token"),
    )
    .await;
    assert_eq!(post.status, StatusCode::UNAUTHORIZED, "{}", post.body);
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn a_nodes_token_without_admin_is_403_and_the_admin_token_is_200() {
    let (view, token) = nodes_auth();
    let (_dir_a, _dir_b, a, b, _chaos) = pair_as(Some(view)).await;
    let get = call(a.request(Method::GET, "/n/1/chaos", Some(&token))).await;
    assert_eq!(get.status, StatusCode::FORBIDDEN, "{}", get.body);
    let post = call(a.post("/n/1/chaos", "duplicate=1%").bearer_auth(&token)).await;
    assert_eq!(post.status, StatusCode::FORBIDDEN, "{}", post.body);
    let admin = admin_token(KEY);
    let get = call(a.request(Method::GET, "/n/1/chaos", Some(&admin))).await;
    assert_eq!(get.status, StatusCode::OK, "{}", get.body);
    let post = call(a.post("/n/1/chaos", "duplicate=1%").bearer_auth(&admin)).await;
    assert_eq!(post.status, StatusCode::OK, "{}", post.body);
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn another_node_id_is_404() {
    let (_dir_a, _dir_b, a, b, _chaos) = pair().await;
    let token = admin_token(KEY);
    let read = call(a.request(Method::GET, "/n/2/chaos", Some(&token))).await;
    assert_eq!(read.status, StatusCode::NOT_FOUND, "{}", read.body);
    assert_eq!(read.body["error"], "this node does not know that node");
    let post = call(a.post("/n/2/chaos", "duplicate=1%").bearer_auth(&token)).await;
    assert_eq!(post.status, StatusCode::NOT_FOUND, "{}", post.body);
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn a_bad_spec_is_400_and_the_previous_spec_stays() {
    let (_dir_a, _dir_b, a, b, _chaos) = pair().await;
    let token = admin_token(KEY);
    let armed = call(a.post("/n/1/chaos", "leader-loss=3s").bearer_auth(&token)).await;
    assert_eq!(armed.status, StatusCode::OK, "{}", armed.body);
    let bad = call(a.post("/n/1/chaos", "duplicate=1").bearer_auth(&token)).await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST, "{}", bad.body);
    assert_eq!(bad.body["error"], "duplicate: percent needs a % suffix");
    let read = call(a.request(Method::GET, "/n/1/chaos", Some(&token))).await;
    assert_eq!(read.body["chaos"], "leader-loss=3000ms");
    b.stop().await;
    a.stop().await;
}
