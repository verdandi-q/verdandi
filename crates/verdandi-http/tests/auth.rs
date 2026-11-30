// allow: each test target uses a part of the shared kit
#[allow(dead_code)]
mod kit;

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use kit::{Node, START_MS, call, refused, scratch, start_cluster};
use reqwest::{Method, StatusCode};
use serde_json::json;
use tempfile::TempDir;
use verdandi_core::auth::{self, Grant, Pattern, Permission, Role, TokenRecord, User};
use verdandi_http::{AuthChange, AuthView, Cluster, RandomFn};
use verdandi_store::engine::TestClock;

const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

struct State {
    users: Vec<User>,
    roles: Vec<Role>,
    tokens: Vec<TokenRecord>,
}

impl State {
    fn view(&self) -> AuthView {
        AuthView {
            users: self.users.clone(),
            roles: self.roles.clone(),
            tokens: self.tokens.clone(),
        }
    }

    fn apply(&mut self, change: AuthChange) {
        match change {
            AuthChange::PutUser(user) => {
                self.users.retain(|known| known.name != user.name);
                self.users.push(user);
            }
            AuthChange::PutRole(role) => {
                self.roles.retain(|known| known.name != role.name);
                self.roles.push(role);
            }
            AuthChange::DeleteUser(name) => self.users.retain(|known| known.name != name),
            AuthChange::DeleteRole(name) => self.roles.retain(|known| known.name != name),
            AuthChange::Mint(record) => self.tokens.push(record),
            AuthChange::Revoke(id) => self.tokens.retain(|known| known.id != id),
        }
    }
}

fn state(
    users: Vec<User>,
    roles: Vec<Role>,
    tokens: Vec<TokenRecord>,
) -> Arc<Mutex<State>> {
    Arc::new(Mutex::new(State { users, roles, tokens }))
}

fn filler() -> RandomFn {
    let counter = AtomicU8::new(1);
    Box::new(move |bytes: &mut [u8]| {
        let seed = counter.fetch_add(1, Ordering::SeqCst);
        for (at, byte) in bytes.iter_mut().enumerate() {
            *byte = seed.wrapping_add(at as u8);
        }
    })
}

async fn boot(state: Arc<Mutex<State>>, propose_ok: bool) -> (TempDir, Node) {
    let dir = scratch();
    let for_view = state.clone();
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(|| "{}".to_owned()),
    )
    .with_auth(Box::new(move || for_view.lock().unwrap().view()))
    .with_propose(Box::new(move |change: AuthChange| {
        let result = if propose_ok {
            state.lock().unwrap().apply(change);
            Ok(())
        } else {
            Err("no quorum".to_owned())
        };
        Box::pin(async move { result })
    }))
    .with_random(filler());
    let node = start_cluster(dir.path(), &TestClock::new(START_MS), Some(Arc::new(cluster))).await;
    (dir, node)
}

fn user(name: &str, roles: &[&str]) -> User {
    User {
        name: name.to_owned(),
        roles: roles.iter().map(|role| role.to_string()).collect(),
    }
}

fn role(name: &str, grants: Vec<Grant>) -> Role {
    Role {
        name: name.to_owned(),
        grants,
    }
}

fn grant(permission: Permission, pattern: &str) -> Grant {
    Grant {
        permission,
        pattern: Pattern::parse(pattern).expect("a pattern"),
    }
}

fn token(
    id: &str,
    secret: &[u8; 24],
    user: &str,
    grants: Vec<Grant>,
) -> (String, TokenRecord) {
    let token = auth::format(id, secret);
    let record = TokenRecord {
        id: id.to_owned(),
        secret_hash: auth::hash_secret(secret),
        user: user.to_owned(),
        grants,
    };
    (token, record)
}

#[tokio::test]
async fn the_admin_token_passes_every_client_call() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    let admin = auth::admin_token(KEY);
    refused(
        &call(node.request(Method::POST, "/s/orders", None).body("1")).await,
        StatusCode::UNAUTHORIZED,
    );
    let publish = call(
        node.request(Method::POST, "/s/orders", Some(&admin))
            .body(r#"{"order":1}"#),
    )
    .await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    let take = call(node.request(Method::GET, "/s/orders?group=g", Some(&admin))).await;
    assert_eq!(take.status, StatusCode::OK, "{}", take.body);
    let read = call(node.request(Method::GET, "/s/orders", Some(&admin))).await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.body);
    let put = call(
        node.request(Method::PUT, "/u/alice", Some(&admin))
            .body(r#"{"roles":["writer"]}"#),
    )
    .await;
    assert_eq!(put.status, StatusCode::OK, "{}", put.body);
    let mint = call(
        node.request(Method::POST, "/tokens", Some(&admin))
            .body(r#"{"user":"alice"}"#),
    )
    .await;
    assert_eq!(mint.status, StatusCode::CREATED, "{}", mint.body);
    let tokens = call(node.request(Method::GET, "/tokens", Some(&admin))).await;
    assert_eq!(tokens.status, StatusCode::OK, "{}", tokens.body);
    let view = call(node.request(Method::GET, "/s/_auth", Some(&admin))).await;
    assert_eq!(view.status, StatusCode::OK, "{}", view.body);
    let who = call(node.request(Method::GET, "/whoami", Some(&admin))).await;
    assert_eq!(who.body["user"], "admin", "{}", who.body);
    let delete = call(
        node.request(Method::DELETE, "/s/orders?confirm=orders", Some(&admin)),
    )
    .await;
    assert_eq!(delete.status, StatusCode::OK, "{}", delete.body);
    node.stop().await;
}

#[tokio::test]
async fn a_scoped_token_publishes_its_stream_and_is_hidden_elsewhere() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role(
            "writer",
            vec![
                grant(Permission::Publish, "orders*"),
                grant(Permission::Read, "orders*"),
            ],
        )],
        vec![record],
    );
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    call(
        node.request(Method::POST, "/s/audit", Some(&admin))
            .body("secret"),
    )
    .await;
    let publish = call(
        node.request(Method::POST, "/s/orders.a", Some(&token))
            .body(r#"{"a":1}"#),
    )
    .await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    refused(
        &call(
            node.request(Method::POST, "/s/audit", Some(&token)).body("1"),
        )
        .await,
        StatusCode::FORBIDDEN,
    );
    let own = call(node.request(Method::GET, "/s/orders.a", Some(&token))).await;
    assert_eq!(own.status, StatusCode::OK, "{}", own.body);
    let unread = call(node.request(Method::GET, "/s/audit", Some(&token))).await;
    assert_eq!(unread.status, StatusCode::NOT_FOUND, "{}", unread.body);
    let take = call(node.request(Method::GET, "/s/audit?group=g", Some(&token))).await;
    assert_eq!(take.status, StatusCode::NOT_FOUND, "{}", take.body);
    let unknown = call(node.request(Method::GET, "/g/g", Some(&admin))).await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND, "{}", unknown.body);
    assert_eq!(take.bytes, unknown.bytes, "{} {}", take.body, unknown.body);
    refused(
        &call(node.request(Method::GET, "/s/_auth", Some(&token))).await,
        StatusCode::FORBIDDEN,
    );
    node.stop().await;
}

#[tokio::test]
async fn a_mint_returns_a_working_token_and_a_revoke_kills_it() {
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![grant(Permission::Publish, "orders*")])],
        vec![],
    );
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    let mint = call(
        node.request(Method::POST, "/tokens", Some(&admin)).body(
            r#"{"user":"alice","grants":[{"permission":"Publish","pattern":"orders"}]}"#,
        ),
    )
    .await;
    assert_eq!(mint.status, StatusCode::CREATED, "{}", mint.body);
    let minted = mint.body["token"].as_str().expect("a token").to_owned();
    assert!(minted.starts_with("vdq_pat_"), "{minted}");
    let publish = call(
        node.request(Method::POST, "/s/orders", Some(&minted)).body("1"),
    )
    .await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    refused(
        &call(
            node.request(Method::POST, "/s/audit", Some(&minted)).body("1"),
        )
        .await,
        StatusCode::FORBIDDEN,
    );
    refused(
        &call(node.request(Method::GET, "/tokens", Some(&minted))).await,
        StatusCode::FORBIDDEN,
    );
    let id = mint.body["id"].as_str().expect("an id").to_owned();
    let revoke = call(
        node.request(Method::DELETE, &format!("/tokens/{id}"), Some(&admin)),
    )
    .await;
    assert_eq!(revoke.status, StatusCode::NO_CONTENT, "{}", revoke.body);
    refused(
        &call(
            node.request(Method::POST, "/s/orders", Some(&minted)).body("1"),
        )
        .await,
        StatusCode::UNAUTHORIZED,
    );
    node.stop().await;
}

#[tokio::test]
async fn a_mint_refuses_an_unknown_user_a_bad_permission_a_bad_pattern_and_a_wider_grant() {
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![grant(Permission::Publish, "orders*")])],
        vec![],
    );
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    let mint = |body: &str| {
        node.request(Method::POST, "/tokens", Some(&admin)).body(body.to_owned())
    };
    refused(&call(mint(r#"{"user":"ghost"}"#)).await, StatusCode::BAD_REQUEST);
    refused(
        &call(mint(r#"{"user":"alice","grants":[{"permission":"Steal","pattern":"orders"}]}"#)).await,
        StatusCode::BAD_REQUEST,
    );
    refused(
        &call(mint(r#"{"user":"alice","grants":[{"permission":"Publish","pattern":"a**b"}]}"#)).await,
        StatusCode::BAD_REQUEST,
    );
    refused(
        &call(mint(r#"{"user":"alice","grants":[{"permission":"Publish","pattern":"audit"}]}"#)).await,
        StatusCode::BAD_REQUEST,
    );
    node.stop().await;
}

#[tokio::test]
async fn missing_malformed_and_unknown_tokens_get_401_and_the_open_paths_stay_open() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    for token in [
        None,
        Some(""),
        Some("garbage"),
        Some("vdq_pat_admin_"),
        Some(auth::format("admin", b"wrong-wrong-wrong-wrong-").as_str()),
        Some(auth::format("ffffffffffffffff", b"0123456789abcdef01234567").as_str()),
    ] {
        let publish = call(
            node.request(Method::POST, "/s/orders", token).body("1"),
        )
        .await;
        refused(&publish, StatusCode::UNAUTHORIZED);
    }
    refused(
        &call(node.request(Method::GET, "/whoami", None)).await,
        StatusCode::UNAUTHORIZED,
    );
    assert_eq!(call(node.get("/livez")).await.status, StatusCode::OK);
    assert_eq!(call(node.get("/openapi.json")).await.status, StatusCode::OK);
    let root = call(node.get("/")).await;
    assert_eq!(root.status, StatusCode::OK, "{}", root.body);
    node.stop().await;
}

#[tokio::test]
async fn whoami_and_the_auth_view_show_the_state_without_hashes() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token(
        "a1b2c3d4e5f60708",
        secret,
        "alice",
        vec![grant(Permission::Publish, "orders*")],
    );
    let state = state(
        vec![user("alice", &["writer"]), user("bob", &[])],
        vec![role("writer", vec![grant(Permission::Read, "orders*")])],
        vec![record],
    );
    let (_dir, node) = boot(state, true).await;
    let who = call(node.request(Method::GET, "/whoami", Some(&token))).await;
    assert_eq!(who.status, StatusCode::OK, "{}", who.body);
    assert_eq!(
        who.body,
        json!({"user": "alice", "roles": ["writer"], "grants": [{"permission": "Publish", "pattern": "orders*"}]}),
        "{}",
        who.body
    );
    refused(
        &call(node.request(Method::GET, "/s/_auth", Some(&token))).await,
        StatusCode::FORBIDDEN,
    );
    let admin = auth::admin_token(KEY);
    let view = call(node.request(Method::GET, "/s/_auth", Some(&admin))).await;
    assert_eq!(view.status, StatusCode::OK, "{}", view.body);
    assert_eq!(
        view.body["users"],
        json!([{"name": "alice", "roles": ["writer"]}, {"name": "bob", "roles": []}]),
        "{}",
        view.body
    );
    assert_eq!(
        view.body["roles"],
        json!([{"name": "writer", "grants": [{"permission": "Read", "pattern": "orders*"}]}]),
        "{}",
        view.body
    );
    assert_eq!(view.body["tokens"][0]["id"], "a1b2c3d4e5f60708", "{}", view.body);
    assert_eq!(view.body["tokens"][0]["user"], "alice", "{}", view.body);
    let text = view.body.to_string();
    assert!(!text.contains("secret"), "{text}");
    assert!(!text.contains("hash"), "{text}");
    node.stop().await;
}

#[tokio::test]
async fn users_and_roles_are_created_replaced_and_removed() {
    let state = state(vec![], vec![], vec![]);
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    let put = call(
        node.request(Method::PUT, "/u/alice", Some(&admin))
            .body(r#"{"roles":["writer"]}"#),
    )
    .await;
    assert_eq!(
        put.body,
        json!({"name": "alice", "roles": ["writer"]}),
        "{}",
        put.body
    );
    let patch = call(
        node.request(Method::PATCH, "/u/alice", Some(&admin)).body(r#"{"roles":[]}"#),
    )
    .await;
    assert_eq!(patch.body, json!({"name": "alice", "roles": []}), "{}", patch.body);
    let get = call(node.request(Method::GET, "/u/alice", Some(&admin))).await;
    assert_eq!(get.body, json!({"name": "alice", "roles": [], "grants": []}), "{}", get.body);
    let role = call(
        node.request(Method::PUT, "/roles/writer", Some(&admin)).body(
            r#"{"grants":[{"permission":"Publish","pattern":"orders*"}]}"#,
        ),
    )
    .await;
    assert_eq!(
        role.body,
        json!({"name": "writer", "grants": [{"permission": "Publish", "pattern": "orders*"}]}),
        "{}",
        role.body
    );
    let gone = call(node.request(Method::DELETE, "/u/alice", Some(&admin))).await;
    assert_eq!(gone.body, json!({"deleted": "alice"}), "{}", gone.body);
    refused(
        &call(node.request(Method::GET, "/u/alice", Some(&admin))).await,
        StatusCode::NOT_FOUND,
    );
    let role_gone = call(node.request(Method::DELETE, "/roles/writer", Some(&admin))).await;
    assert_eq!(role_gone.status, StatusCode::OK, "{}", role_gone.body);
    assert_eq!(role_gone.body, json!({"deleted": "writer"}), "{}", role_gone.body);
    refused(
        &call(node.request(Method::DELETE, "/u/ghost", Some(&admin))).await,
        StatusCode::NOT_FOUND,
    );
    node.stop().await;
}

#[tokio::test]
async fn a_propose_failure_answers_503_with_the_unconfirmed_text() {
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![])],
        vec![],
    );
    let (_dir, node) = boot(state, false).await;
    let admin = auth::admin_token(KEY);
    let mint = call(
        node.request(Method::POST, "/tokens", Some(&admin))
            .body(r#"{"user":"alice"}"#),
    )
    .await;
    refused(&mint, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        mint.body["error"],
        json!("the block did not reach enough durable copies"),
        "{}",
        mint.body
    );
    assert_eq!(
        mint.body["next"],
        json!("retry the request: the cluster could not copy the data"),
        "{}",
        mint.body
    );
    node.stop().await;
}

#[tokio::test]
async fn open_mode_has_no_auth() {
    let (_dir, node) = kit::boot().await;
    let publish = call(node.post("/s/orders", "1")).await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    for path in ["/tokens", "/whoami", "/s/_auth"] {
        assert_eq!(call(node.get(path)).await.status, StatusCode::NOT_FOUND, "{path}");
    }
    node.stop().await;
}

#[tokio::test]
async fn cluster_mode_without_the_view_keeps_the_m2_contract() {
    let dir = scratch();
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(|| "{}".to_owned()),
    );
    let node = start_cluster(dir.path(), &TestClock::new(START_MS), Some(Arc::new(cluster))).await;
    let publish = call(node.post("/s/orders", "1")).await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    for path in ["/tokens", "/whoami", "/s/_auth"] {
        assert_eq!(call(node.get(path)).await.status, StatusCode::NOT_FOUND, "{path}");
    }
    let status = call(node.get("/s/_vd.status")).await;
    assert_eq!(status.status, StatusCode::UNAUTHORIZED, "{}", status.body);
    let key = String::from_utf8(KEY.to_vec()).unwrap();
    let opened = call(node.request(Method::GET, "/s/_vd.status", Some(&key))).await;
    assert_eq!(opened.status, StatusCode::OK, "{}", opened.body);
    let doc = call(node.get("/openapi.json")).await;
    assert!(doc.body["paths"]["/tokens"].is_null(), "{}", doc.body);
    node.stop().await;
}

#[tokio::test]
async fn the_openapi_doc_names_the_auth_routes_only_when_auth_is_on() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    let doc = call(node.get("/openapi.json")).await;
    for path in [
        "/tokens",
        "/tokens/{id}",
        "/u/{user}",
        "/roles/{role}",
        "/whoami",
        "/s/_auth",
    ] {
        assert!(doc.body["paths"][path].is_object(), "{path}: {}", doc.body);
    }
    let tokens = doc.body["paths"]["/tokens"]["post"]["responses"]["403"].is_object();
    assert!(tokens, "{}", doc.body);
    node.stop().await;
}
