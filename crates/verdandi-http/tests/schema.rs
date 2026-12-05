#[allow(dead_code)]
mod kit;

use std::sync::Arc;

use kit::{START_MS, boot, call, refused, scratch, start_cluster};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use verdandi_core::auth::{self, Grant, Pattern, Permission, Role, TokenRecord, User};
use verdandi_http::{AuthView, Cluster};
use verdandi_store::engine::TestClock;

const KEY: &[u8; 32] = b"0123456789abcdef0123456789abcdef";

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

async fn auth_boot() -> (TempDir, kit::Node, String) {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let users = vec![user("alice", &["reader"])];
    let roles = vec![role("reader", vec![grant(Permission::Read, "orders*")])];
    let records = vec![record];
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(String::new),
    )
    .with_auth(Box::new(move || AuthView {
        users: users.clone(),
        roles: roles.clone(),
        tokens: records.clone(),
    }));
    let dir = scratch();
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    (dir, node, token)
}

fn field<'a>(body: &'a Value, path: &str) -> &'a Value {
    body["fields"]
        .as_array()
        .expect("fields")
        .iter()
        .find(|field| field["path"] == path)
        .unwrap_or_else(|| panic!("no field {path}: {body}"))
}

#[tokio::test]
async fn a_covered_segment_is_not_scanned() {
    let (_dir, node) = boot().await;
    let dead: Vec<Value> = (0..6)
        .map(|_| json!({"amount": 0, "pad": "x".repeat(120)}))
        .collect();
    let published = call(node.post("/s/s", serde_json::to_string(&dead).expect("json"))).await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let deleted = call(node.delete("/s/s?confirm=s")).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    let live = call(node.post("/s/s", r#"[{"amount":1},{"amount":2}]"#)).await;
    assert_eq!(live.status, StatusCode::CREATED, "{}", live.body);
    let before = call(node.get("/s/s/schema")).await;
    assert_eq!(before.status, StatusCode::OK, "{}", before.body);
    assert_eq!(before.body["messages"], 2, "{}", before.body);
    node.clock.advance(31_000);
    node.handle.compact().await.expect("a compaction pass");
    let reply = call(node.get("/s/s/schema")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["source"], "parquet", "{}", reply.body);
    assert_eq!(reply.body["messages"], 2, "{}", reply.body);
    assert_eq!(
        reply.body["fields"], before.body["fields"],
        "{}",
        reply.body
    );
    assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
    node.stop().await;
}

#[tokio::test]
async fn a_schema_reports_types_and_null_rates() {
    let (_dir, node) = boot().await;
    let published =
        call(node.post("/s/s", r#"[{"amount":5},{"amount":null},{"other":"x"}]"#)).await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let reply = call(node.get("/s/s/schema")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["messages"], 3);
    let amount = field(&reply.body, "value.amount");
    assert_eq!(amount["present"], 1);
    assert_eq!(amount["nulls"], 1);
    assert_eq!(amount["missing"], 1);
    assert_eq!(amount["nullRate"], 0.666667);
    assert_eq!(amount["types"], json!(["number"]));
    let other = field(&reply.body, "value.other");
    assert_eq!(other["present"], 1);
    assert_eq!(other["missing"], 2);
    node.stop().await;
}

#[tokio::test]
async fn mixed_types_are_listed() {
    let (_dir, node) = boot().await;
    let published = call(node.post("/s/s", r#"[{"amount":5},{"amount":"x"}]"#)).await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let reply = call(node.get("/s/s/schema")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(
        field(&reply.body, "value.amount")["types"],
        json!(["number", "string"])
    );
    node.stop().await;
}

#[tokio::test]
async fn a_non_json_body_reports_only_headers() {
    let (_dir, node) = boot().await;
    let published = call(
        node.post("/s/s", "hello")
            .header("content-type", "text/plain")
            .header("X-Msg-Tag", "v"),
    )
    .await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let reply = call(node.get("/s/s/schema")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let paths: Vec<&str> = reply.body["fields"]
        .as_array()
        .expect("fields")
        .iter()
        .map(|field| field["path"].as_str().expect("a path"))
        .collect();
    assert!(
        paths.iter().all(|path| !path.starts_with("value")),
        "{paths:?}"
    );
    let tag = field(&reply.body, "header.x-msg-tag");
    assert_eq!(tag["present"], 1);
    node.stop().await;
}

#[tokio::test]
async fn a_deleted_stream_reports_nothing() {
    let (_dir, node) = boot().await;
    let published = call(node.post("/s/s", "[1]")).await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let deleted = call(node.delete("/s/s?confirm=s")).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    let reply = call(node.get("/s/s/schema")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["messages"], 0);
    assert_eq!(reply.body["fields"], json!([]));
    node.stop().await;
}

#[tokio::test]
async fn a_bad_name_and_a_pattern_are_400() {
    let (_dir, node) = boot().await;
    let pattern = call(node.get("/s/*/schema")).await;
    assert_eq!(pattern.status, StatusCode::BAD_REQUEST, "{}", pattern.body);
    let spaced = call(node.get("/s/a b/schema")).await;
    assert_eq!(spaced.status, StatusCode::BAD_REQUEST, "{}", spaced.body);
    node.stop().await;
}

#[tokio::test]
async fn a_schema_needs_a_token() {
    let (_dir, node, _token) = auth_boot().await;
    let reply = call(node.get("/s/orders.a/schema")).await;
    refused(&reply, StatusCode::UNAUTHORIZED);
    node.stop().await;
}

#[tokio::test]
async fn a_token_with_read_sees_the_schema() {
    let (_dir, node, token) = auth_boot().await;
    let admin = auth::admin_token(KEY);
    let published = call(
        node.request(Method::POST, "/s/orders.a", Some(&admin))
            .body("[1]"),
    )
    .await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let reply = call(node.request(Method::GET, "/s/orders.a/schema", Some(&token))).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["messages"], 1, "{}", reply.body);
    node.stop().await;
}

#[tokio::test]
async fn a_token_with_an_exact_read_sees_the_schema() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let users = vec![user("alice", &["reader"])];
    let roles = vec![role("reader", vec![grant(Permission::Read, "orders.a")])];
    let records = vec![record];
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(String::new),
    )
    .with_auth(Box::new(move || AuthView {
        users: users.clone(),
        roles: roles.clone(),
        tokens: records.clone(),
    }));
    let dir = scratch();
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    let admin = auth::admin_token(KEY);
    let published = call(
        node.request(Method::POST, "/s/orders.a", Some(&admin))
            .body("[1]"),
    )
    .await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let reply = call(node.request(Method::GET, "/s/orders.a/schema", Some(&token))).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["messages"], 1, "{}", reply.body);
    node.stop().await;
}

#[tokio::test]
async fn a_token_without_read_gets_404() {
    let (_dir, node, token) = auth_boot().await;
    let admin = auth::admin_token(KEY);
    let published = call(
        node.request(Method::POST, "/s/secret", Some(&admin))
            .body("[1]"),
    )
    .await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let reply = call(node.request(Method::GET, "/s/secret/schema", Some(&token))).await;
    refused(&reply, StatusCode::NOT_FOUND);
    node.stop().await;
}
