// allow: each test target uses a part of the shared kit
#[allow(dead_code)]
mod kit;

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kit::{Node, START_MS, call, ids, refused, scratch, start_cluster, taken};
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

fn state(users: Vec<User>, roles: Vec<Role>, tokens: Vec<TokenRecord>) -> Arc<Mutex<State>> {
    Arc::new(Mutex::new(State {
        users,
        roles,
        tokens,
    }))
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
    boot_with(state, propose_ok, None).await
}

type Sink = Arc<Mutex<Vec<String>>>;

async fn boot_with(
    state: Arc<Mutex<State>>,
    propose_ok: bool,
    audit: Option<Sink>,
) -> (TempDir, Node) {
    let dir = scratch();
    let for_view = state.clone();
    let mut cluster = Cluster::new(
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
    if let Some(sink) = audit {
        cluster = cluster.with_audit(Box::new(move |line: String| {
            sink.lock().unwrap().push(line);
        }));
    }
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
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

fn token(id: &str, secret: &[u8; 24], user: &str, grants: Vec<Grant>) -> (String, TokenRecord) {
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
    let delete = call(node.request(Method::DELETE, "/s/orders?confirm=orders", Some(&admin))).await;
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
            node.request(Method::POST, "/s/audit", Some(&token))
                .body("1"),
        )
        .await,
        StatusCode::FORBIDDEN,
    );
    let own = call(node.request(Method::GET, "/s/orders.a", Some(&token))).await;
    assert_eq!(own.status, StatusCode::OK, "{}", own.body);
    let unread = call(node.request(Method::GET, "/s/audit", Some(&token))).await;
    assert_eq!(unread.status, StatusCode::NOT_FOUND, "{}", unread.body);
    let take = call(node.request(Method::GET, "/s/audit?group=audit", Some(&token))).await;
    assert_eq!(take.status, StatusCode::NOT_FOUND, "{}", take.body);
    let real = call(node.request(Method::GET, "/s/orders.a?group=fresh", Some(&admin))).await;
    assert_eq!(real.status, StatusCode::OK, "{}", real.body);
    assert_eq!(taken(&real).len(), 1, "{}", real.body);
    let forget = call(node.request(Method::DELETE, "/g/never", Some(&admin))).await;
    assert_eq!(forget.status, StatusCode::NOT_FOUND, "{}", forget.body);
    assert_eq!(take.bytes, forget.bytes, "{} {}", take.body, forget.body);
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
        node.request(Method::POST, "/tokens", Some(&admin))
            .body(r#"{"user":"alice","grants":[{"permission":"Publish","pattern":"orders*"}]}"#),
    )
    .await;
    assert_eq!(mint.status, StatusCode::CREATED, "{}", mint.body);
    let minted = mint.body["token"].as_str().expect("a token").to_owned();
    assert!(minted.starts_with("vdq_pat_"), "{minted}");
    let publish = call(
        node.request(Method::POST, "/s/orders", Some(&minted))
            .body("1"),
    )
    .await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    refused(
        &call(
            node.request(Method::POST, "/s/audit", Some(&minted))
                .body("1"),
        )
        .await,
        StatusCode::FORBIDDEN,
    );
    refused(
        &call(node.request(Method::GET, "/tokens", Some(&minted))).await,
        StatusCode::FORBIDDEN,
    );
    let id = mint.body["id"].as_str().expect("an id").to_owned();
    let revoke = call(node.request(Method::DELETE, &format!("/tokens/{id}"), Some(&admin))).await;
    assert_eq!(revoke.status, StatusCode::NO_CONTENT, "{}", revoke.body);
    refused(
        &call(
            node.request(Method::POST, "/s/orders", Some(&minted))
                .body("1"),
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
        node.request(Method::POST, "/tokens", Some(&admin))
            .body(body.to_owned())
    };
    refused(
        &call(mint(r#"{"user":"ghost"}"#)).await,
        StatusCode::BAD_REQUEST,
    );
    refused(
        &call(mint(
            r#"{"user":"alice","grants":[{"permission":"Steal","pattern":"orders"}]}"#,
        ))
        .await,
        StatusCode::BAD_REQUEST,
    );
    refused(
        &call(mint(
            r#"{"user":"alice","grants":[{"permission":"Publish","pattern":"a**b"}]}"#,
        ))
        .await,
        StatusCode::BAD_REQUEST,
    );
    refused(
        &call(mint(
            r#"{"user":"alice","grants":[{"permission":"Publish","pattern":"audit"}]}"#,
        ))
        .await,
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
        let publish = call(node.request(Method::POST, "/s/orders", token).body("1")).await;
        refused(&publish, StatusCode::UNAUTHORIZED);
    }
    refused(
        &call(node.request(Method::GET, "/whoami", None)).await,
        StatusCode::UNAUTHORIZED,
    );
    assert_eq!(call(node.get("/livez")).await.status, StatusCode::OK);
    assert_eq!(call(node.get("/openapi.json")).await.status, StatusCode::OK);
    let root = node
        .get("/")
        .header("Accept", "text/plain")
        .send()
        .await
        .expect("send");
    assert_eq!(root.status(), StatusCode::OK);
    let text = root.text().await.expect("body");
    assert!(text.starts_with("VERDANDI GUIDE"), "{text}");
    node.stop().await;
}

#[tokio::test]
async fn the_root_json_needs_nodes_and_the_guide_stays_open() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    refused(&call(node.get("/")).await, StatusCode::UNAUTHORIZED);
    refused(
        &call(node.get("/").header("Accept", "application/json")).await,
        StatusCode::UNAUTHORIZED,
    );
    let admin = auth::admin_token(KEY);
    let json = call(node.request(Method::GET, "/", Some(&admin))).await;
    assert_eq!(json.status, StatusCode::OK, "{}", json.body);
    assert!(json.body["streams"].is_array(), "{}", json.body);
    let guide = node
        .get("/")
        .header("Accept", "text/plain")
        .send()
        .await
        .expect("send");
    assert_eq!(guide.status(), StatusCode::OK);
    assert!(
        guide
            .text()
            .await
            .expect("body")
            .starts_with("VERDANDI GUIDE")
    );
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
    assert_eq!(
        view.body["tokens"][0]["id"], "a1b2c3d4e5f60708",
        "{}",
        view.body
    );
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
        node.request(Method::PATCH, "/u/alice", Some(&admin))
            .body(r#"{"roles":[]}"#),
    )
    .await;
    assert_eq!(
        patch.body,
        json!({"name": "alice", "roles": []}),
        "{}",
        patch.body
    );
    let get = call(node.request(Method::GET, "/u/alice", Some(&admin))).await;
    assert_eq!(
        get.body,
        json!({"name": "alice", "roles": [], "grants": []}),
        "{}",
        get.body
    );
    let role = call(
        node.request(Method::PUT, "/roles/writer", Some(&admin))
            .body(r#"{"grants":[{"permission":"Publish","pattern":"orders*"}]}"#),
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
    assert_eq!(
        role_gone.body,
        json!({"deleted": "writer"}),
        "{}",
        role_gone.body
    );
    refused(
        &call(node.request(Method::DELETE, "/u/ghost", Some(&admin))).await,
        StatusCode::NOT_FOUND,
    );
    node.stop().await;
}

#[tokio::test]
async fn a_grant_on_an_internal_stream_is_refused() {
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![])],
        vec![],
    );
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    let put = call(
        node.request(Method::PUT, "/roles/writer", Some(&admin))
            .body(r#"{"grants":[{"permission":"Read","pattern":"_audit"}]}"#),
    )
    .await;
    refused(&put, StatusCode::BAD_REQUEST);
    assert_eq!(
        put.body["error"],
        json!("the pattern is not valid"),
        "{}",
        put.body
    );
    assert_eq!(
        put.body["next"],
        json!("a pattern is a stream name, or a prefix with one trailing * (for example orders*)"),
        "{}",
        put.body
    );
    let mint = call(
        node.request(Method::POST, "/tokens", Some(&admin))
            .body(r#"{"user":"alice","grants":[{"permission":"Read","pattern":"_audit"}]}"#),
    )
    .await;
    refused(&mint, StatusCode::BAD_REQUEST);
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
    for path in ["/tokens", "/whoami"] {
        assert_eq!(
            call(node.get(path)).await.status,
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
    let view = call(node.get("/s/_auth")).await;
    assert_eq!(view.status, StatusCode::OK, "{}", view.body);
    assert_eq!(taken(&view), Vec::<String>::new(), "{}", view.body);
    node.stop().await;
}

#[tokio::test]
async fn cluster_mode_without_the_view_keeps_the_m2_contract() {
    let dir = scratch();
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(|| "{}".to_owned()),
    )
    .with_ask(Box::new(|_| {
        let (_reply, wait) = tokio::sync::oneshot::channel();
        wait
    }));
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    let publish = call(node.post("/s/orders", "1")).await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    for path in ["/tokens", "/whoami"] {
        assert_eq!(
            call(node.get(path)).await.status,
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
    let view = call(node.get("/s/_auth")).await;
    assert_eq!(view.status, StatusCode::OK, "{}", view.body);
    assert_eq!(taken(&view), Vec::<String>::new(), "{}", view.body);
    let key = String::from_utf8(KEY.to_vec()).unwrap();
    let status = call(node.get("/s/_vd.status")).await;
    refused(&status, StatusCode::UNAUTHORIZED);
    let raw = call(node.get("/s/_vd.status").bearer_auth(&key)).await;
    assert_eq!(raw.status, StatusCode::OK, "{}", raw.body);
    let nodes = call(node.get("/n/1")).await;
    refused(&nodes, StatusCode::UNAUTHORIZED);
    let opened = call(node.get("/n/1").bearer_auth(&key)).await;
    assert_eq!(
        opened.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        opened.body
    );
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

#[tokio::test]
async fn a_scoped_token_cannot_bulk_publish_to_a_stream_outside_its_grant() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token(
        "a1b2c3d4e5f60708",
        secret,
        "alice",
        vec![grant(Permission::Publish, "orders.a")],
    );
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![grant(Permission::Publish, "orders*")])],
        vec![record],
    );
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    let bulk = call(
        node.request(Method::POST, "/bulk", Some(&token))
            .body(r#"[{"stream":"orders.a","value":1},{"stream":"audit","value":2}]"#),
    )
    .await;
    refused(&bulk, StatusCode::FORBIDDEN);
    let own = call(node.request(Method::GET, "/s/orders.a", Some(&admin))).await;
    assert_eq!(taken(&own), Vec::<String>::new(), "{}", own.body);
    let other = call(node.request(Method::GET, "/s/audit", Some(&admin))).await;
    assert_eq!(taken(&other), Vec::<String>::new(), "{}", other.body);
    node.stop().await;
}

#[tokio::test]
async fn a_malformed_bulk_body_without_a_token_gets_400_not_401() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    refused(
        &call(node.request(Method::POST, "/bulk", None).body("not json")).await,
        StatusCode::BAD_REQUEST,
    );
    node.stop().await;
}

#[tokio::test]
async fn a_token_without_users_is_denied_on_every_user_and_role_change() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![grant(Permission::Publish, "orders*")])],
        vec![record],
    );
    let (_dir, node) = boot(state, true).await;
    for request in [
        node.request(Method::PUT, "/u/bob", Some(&token))
            .body(r#"{"roles":[]}"#),
        node.request(Method::PATCH, "/u/bob", Some(&token))
            .body(r#"{"roles":[]}"#),
        node.request(Method::DELETE, "/u/bob", Some(&token)),
        node.request(Method::PUT, "/roles/writer", Some(&token))
            .body(r#"{"grants":[]}"#),
        node.request(Method::PATCH, "/roles/writer", Some(&token))
            .body(r#"{"grants":[]}"#),
        node.request(Method::DELETE, "/roles/writer", Some(&token)),
    ] {
        refused(&call(request).await, StatusCode::FORBIDDEN);
    }
    node.stop().await;
}

#[tokio::test]
async fn a_token_whose_user_is_removed_from_the_view_gets_401() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let state = state(vec![], vec![role("writer", vec![])], vec![record]);
    let (_dir, node) = boot(state, true).await;
    refused(
        &call(node.request(Method::GET, "/whoami", Some(&token))).await,
        StatusCode::UNAUTHORIZED,
    );
    refused(
        &call(
            node.request(Method::POST, "/s/orders", Some(&token))
                .body("1"),
        )
        .await,
        StatusCode::UNAUTHORIZED,
    );
    node.stop().await;
}

#[tokio::test]
async fn the_synthetic_admin_is_never_in_the_stored_token_set() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    let admin = auth::admin_token(KEY);
    refused(
        &call(node.request(Method::DELETE, "/tokens/admin", Some(&admin))).await,
        StatusCode::NOT_FOUND,
    );
    let tokens = call(node.request(Method::GET, "/tokens", Some(&admin))).await;
    assert_eq!(tokens.body, json!({"tokens": []}), "{}", tokens.body);
    node.stop().await;
}

#[tokio::test]
async fn metrics_needs_a_nodes_token_when_tokens_are_on() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    refused(
        &call(node.request(Method::GET, "/metrics", None)).await,
        StatusCode::UNAUTHORIZED,
    );
    let admin = auth::admin_token(KEY);
    let response = node
        .request(Method::GET, "/metrics", Some(&admin))
        .send()
        .await
        .expect("send");
    assert_eq!(response.status(), StatusCode::OK, "{}", response.status());
    node.stop().await;
}

#[tokio::test]
async fn a_wrong_token_gets_401_and_one_denied_record_without_the_secret() {
    let sink = Arc::new(Mutex::new(Vec::new()));
    let (_dir, node) = boot_with(state(vec![], vec![], vec![]), true, Some(sink.clone())).await;
    refused(
        &call(
            node.request(Method::POST, "/s/orders", Some("garbage"))
                .body("1"),
        )
        .await,
        StatusCode::UNAUTHORIZED,
    );
    let records = sink.lock().unwrap().clone();
    assert_eq!(records.len(), 1, "{}", records.join("; "));
    assert!(!records[0].contains("garbage"), "{}", records[0]);
    let line: serde_json::Value = serde_json::from_str(&records[0]).expect("a json line");
    assert_eq!(line["event"], "denied", "{}", records[0]);
    assert!(line["token"].is_null(), "{}", records[0]);
    node.stop().await;
}

#[tokio::test]
async fn denied_records_are_rate_limited_to_one_per_second_per_token() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![grant(Permission::Publish, "orders*")])],
        vec![record],
    );
    let sink = Arc::new(Mutex::new(Vec::new()));
    let (_dir, node) = boot_with(state, true, Some(sink.clone())).await;
    for _ in 0..2 {
        refused(
            &call(node.request(Method::GET, "/s/_auth", Some(&token))).await,
            StatusCode::FORBIDDEN,
        );
    }
    let first = sink.lock().unwrap().clone();
    assert_eq!(first.len(), 1, "{}", first.join("; "));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    refused(
        &call(node.request(Method::GET, "/s/_auth", Some(&token))).await,
        StatusCode::FORBIDDEN,
    );
    let records = sink.lock().unwrap().clone();
    assert_eq!(records.len(), 2, "{}", records.join("; "));
    for line in &records {
        let parsed: serde_json::Value = serde_json::from_str(line).expect("a json line");
        assert_eq!(parsed["event"], "denied", "{}", line);
        assert_eq!(parsed["token"], "a1b2c3d4e5f60708", "{}", line);
        assert!(!line.contains("vdq_pat_"), "{}", line);
    }
    node.stop().await;
}

#[tokio::test]
async fn a_mint_writes_one_record_with_the_id_and_without_the_token_string() {
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", vec![grant(Permission::Publish, "orders*")])],
        vec![],
    );
    let sink = Arc::new(Mutex::new(Vec::new()));
    let (_dir, node) = boot_with(state, true, Some(sink.clone())).await;
    let admin = auth::admin_token(KEY);
    let mint = call(
        node.request(Method::POST, "/tokens", Some(&admin))
            .body(r#"{"user":"alice","grants":[{"permission":"Publish","pattern":"orders*"}]}"#),
    )
    .await;
    assert_eq!(mint.status, StatusCode::CREATED, "{}", mint.body);
    let minted = mint.body["token"].as_str().expect("a token").to_owned();
    let id = mint.body["id"].as_str().expect("an id").to_owned();
    let records = sink.lock().unwrap().clone();
    assert_eq!(records.len(), 1, "{}", records.join("; "));
    assert!(!records[0].contains(&minted), "{}", records[0]);
    let line: serde_json::Value = serde_json::from_str(&records[0]).expect("a json line");
    assert_eq!(line["event"], "mint", "{}", records[0]);
    assert_eq!(line["token"], id, "{}", records[0]);
    node.stop().await;
}

#[tokio::test]
async fn a_client_cannot_publish_to_the_audit_stream() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    let admin = auth::admin_token(KEY);
    let publish = call(
        node.request(Method::POST, "/s/_audit", Some(&admin))
            .body("1"),
    )
    .await;
    assert_eq!(publish.status, StatusCode::BAD_REQUEST, "{}", publish.body);
    assert_eq!(publish.body["error"], "the stream name is not valid");
    assert_eq!(
        publish.body["next"],
        "use dot-separated parts of A-Z, a-z, 0-9, _ and -, at most 200 bytes. A client cannot publish to a name that starts with _, holds .dead. or has dead as its last part."
    );
    node.stop().await;
}

#[tokio::test]
async fn a_users_scoped_token_cannot_change_users_or_roles_but_still_reads_them() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "mallory", vec![]);
    let state = state(
        vec![user("mallory", &["team-agent"]), user("team-alice", &[])],
        vec![
            role("team-agent", vec![grant(Permission::Users, "team-*")]),
            role("writer", vec![grant(Permission::Publish, "orders*")]),
        ],
        vec![record],
    );
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    let put_user = call(
        node.request(Method::PUT, "/u/team-alice", Some(&token))
            .body(r#"{"roles":["writer"]}"#),
    )
    .await;
    refused(&put_user, StatusCode::FORBIDDEN);
    let view = call(node.request(Method::GET, "/s/_auth", Some(&admin))).await;
    assert_eq!(
        view.body["users"],
        json!([{"name": "mallory", "roles": ["team-agent"]}, {"name": "team-alice", "roles": []}]),
        "{}",
        view.body
    );
    let put_role = call(
        node.request(Method::PUT, "/roles/team-power", Some(&token))
            .body(r#"{"grants":[{"permission":"Publish","pattern":"orders*"}]}"#),
    )
    .await;
    refused(&put_role, StatusCode::FORBIDDEN);
    refused(
        &call(node.request(Method::GET, "/roles/team-power", Some(&admin))).await,
        StatusCode::NOT_FOUND,
    );
    refused(
        &call(node.request(Method::DELETE, "/u/team-alice", Some(&token))).await,
        StatusCode::FORBIDDEN,
    );
    let read = call(node.request(Method::GET, "/u/team-alice", Some(&token))).await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.body);
    assert_eq!(
        read.body,
        json!({"name": "team-alice", "roles": [], "grants": []}),
        "{}",
        read.body
    );
    let admin_user = call(
        node.request(Method::PUT, "/u/team-alice", Some(&admin))
            .body(r#"{"roles":["writer"]}"#),
    )
    .await;
    assert_eq!(admin_user.status, StatusCode::OK, "{}", admin_user.body);
    let admin_role = call(
        node.request(Method::PUT, "/roles/team-power", Some(&admin))
            .body(r#"{"grants":[{"permission":"Publish","pattern":"orders*"}]}"#),
    )
    .await;
    assert_eq!(admin_role.status, StatusCode::OK, "{}", admin_role.body);
    node.stop().await;
}

#[tokio::test]
async fn a_q_search_without_a_token_is_401() {
    let (_dir, node) = boot(state(vec![], vec![], vec![]), true).await;
    refused(
        &call(node.request(Method::GET, "/q?stream=orders", None)).await,
        StatusCode::UNAUTHORIZED,
    );
    node.stop().await;
}

#[tokio::test]
async fn a_token_searches_only_the_streams_it_may_read() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let state = state(
        vec![user("alice", &["reader"])],
        vec![role("reader", vec![grant(Permission::Read, "orders*")])],
        vec![record],
    );
    let (_dir, node) = boot(state, true).await;
    let admin = auth::admin_token(KEY);
    let order = ids(&call(
        node.request(Method::POST, "/s/orders.a", Some(&admin))
            .body(r#"{"a":1}"#),
    )
    .await);
    let hidden = ids(&call(
        node.request(Method::POST, "/s/secret", Some(&admin))
            .body(r#"{"b":2}"#),
    )
    .await);
    let own = call(node.request(Method::GET, "/q?stream=orders.a", Some(&token))).await;
    assert_eq!(own.status, StatusCode::OK, "{}", own.body);
    assert_eq!(taken(&own), order, "{}", own.body);
    let all = call(node.request(Method::GET, "/q?stream=*", Some(&token))).await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    assert_eq!(taken(&all), order, "{}", all.body);
    assert!(!taken(&all).contains(&hidden[0]), "{}", all.body);
    refused(
        &call(node.request(Method::GET, "/q?stream=secret", Some(&token))).await,
        StatusCode::NOT_FOUND,
    );
    let admin_secret = call(node.request(Method::GET, "/q?stream=secret", Some(&admin))).await;
    assert_eq!(admin_secret.status, StatusCode::OK, "{}", admin_secret.body);
    assert_eq!(taken(&admin_secret), hidden, "{}", admin_secret.body);
    node.stop().await;
}

#[tokio::test]
async fn a_denied_answer_and_a_bad_handle_get_the_same_404_body() {
    let secret = b"0123456789abcdef01234567";
    let grants = vec![
        grant(Permission::Publish, "s"),
        grant(Permission::Read, "orders*"),
    ];
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", grants.clone());
    let state = state(
        vec![user("alice", &["writer"])],
        vec![role("writer", grants)],
        vec![record],
    );
    let (_dir, node) = boot(state, true).await;
    let publish = call(
        node.request(Method::POST, "/s/s?await=reply", Some(&token))
            .body(r#"{"ask":1}"#),
    )
    .await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    let handle = publish.body["await"].as_str().expect("a handle").to_owned();
    let denied = call(node.request(Method::GET, &format!("/a/{handle}"), Some(&token))).await;
    refused(&denied, StatusCode::NOT_FOUND);
    let garbage = call(node.request(Method::GET, "/a/not-a-handle", Some(&token))).await;
    refused(&garbage, StatusCode::NOT_FOUND);
    assert_eq!(
        denied.bytes, garbage.bytes,
        "{} {}",
        denied.body, garbage.body
    );
    assert_eq!(
        denied.body,
        json!({
            "error": "no answer exists for this handle",
            "next": "read the guide: GET / with Accept: text/plain",
        }),
        "{}",
        denied.body
    );
    let text = String::from_utf8_lossy(&denied.bytes).into_owned();
    assert!(!text.contains(&handle), "{text}");
    assert!(!text.contains("no stream s exists"), "{text}");
    node.stop().await;
}

#[tokio::test]
async fn a_missing_group_and_a_denied_group_get_the_same_404_body() {
    let (orders, orders_record) = token(
        "a1b2c3d4e5f60708",
        b"0123456789abcdef01234567",
        "alice",
        vec![],
    );
    let (other, other_record) = token(
        "b1b2c3d4e5f60708",
        b"1123456789abcdef01234567",
        "bob",
        vec![],
    );
    let state = state(
        vec![user("alice", &["writer"]), user("bob", &[])],
        vec![role(
            "writer",
            vec![
                grant(Permission::Publish, "orders*"),
                grant(Permission::Read, "orders*"),
                grant(Permission::Consume, "orders*"),
            ],
        )],
        vec![orders_record, other_record],
    );
    let (_dir, node) = boot(state, true).await;
    let denied_billing = call(node.request(Method::GET, "/g/billing", Some(&other))).await;
    refused(&denied_billing, StatusCode::NOT_FOUND);
    let denied_missing = call(node.request(Method::GET, "/g/nothere", Some(&other))).await;
    refused(&denied_missing, StatusCode::NOT_FOUND);
    let missing_granted = call(node.request(Method::GET, "/g/nothere", Some(&orders))).await;
    refused(&missing_granted, StatusCode::NOT_FOUND);
    assert_eq!(
        denied_billing.bytes, denied_missing.bytes,
        "{} {}",
        denied_billing.body, denied_missing.body
    );
    assert_eq!(
        denied_missing.bytes, missing_granted.bytes,
        "{} {}",
        denied_missing.body, missing_granted.body
    );
    for reply in [&denied_billing, &denied_missing, &missing_granted] {
        let text = String::from_utf8_lossy(&reply.bytes).into_owned();
        assert!(!text.contains("no stream"), "{text}");
    }
    assert_eq!(
        denied_billing.body,
        json!({
            "error": "no group with this name exists",
            "next": "take as the group to create it: GET /s/{stream}?group={group}",
        }),
        "{}",
        denied_billing.body
    );
    let publish = call(
        node.request(Method::POST, "/s/orders", Some(&orders))
            .body(r#"{"n":1}"#),
    )
    .await;
    assert_eq!(publish.status, StatusCode::CREATED, "{}", publish.body);
    let take = call(node.request(Method::GET, "/s/orders?group=orders", Some(&orders))).await;
    assert_eq!(take.status, StatusCode::OK, "{}", take.body);
    let stats = call(node.request(Method::GET, "/g/orders", Some(&orders))).await;
    assert_eq!(stats.status, StatusCode::OK, "{}", stats.body);
    node.stop().await;
}
