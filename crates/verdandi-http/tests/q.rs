// allow: each test target uses a part of the shared kit
#[allow(dead_code)]
mod kit;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kit::{Node, START_MS, boot, call, ids, refused, scratch, start_cluster, start_pair, taken};
use reqwest::header::HeaderMap;
use reqwest::{Method, RequestBuilder, StatusCode};
use serde_json::Value;
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use verdandi_core::auth::{self, Grant, Pattern, Permission, Role, TokenRecord, User};
use verdandi_core::ids::SegmentId;
use verdandi_http::{AuthView, Cluster, Peers};
use verdandi_store::engine::TestClock;

#[cfg(feature = "duckdb")]
use std::hash::{Hash, Hasher};

#[cfg(feature = "duckdb")]
use verdandi_store::engine::IDLE_SEAL_MS;

const KEY: &[u8; 32] = b"0123456789abcdef0123456789abcdef";

async fn raw(request: RequestBuilder) -> (StatusCode, HeaderMap, String) {
    let response = request.send().await.expect("send");
    let status = response.status();
    let headers = response.headers().clone();
    let text = response.text().await.expect("body");
    (status, headers, text)
}

fn content_type(headers: &HeaderMap) -> &str {
    headers
        .get("content-type")
        .expect("content type")
        .to_str()
        .expect("header text")
}

async fn pair_at(clock_a: &TestClock, clock_b: &TestClock) -> (TempDir, TempDir, Node, Node) {
    let dir_a = scratch();
    let dir_b = scratch();
    let (a, b) = start_pair(
        dir_a.path(),
        dir_b.path(),
        clock_a,
        clock_b,
        |me, my_port, other_port, peers| {
            let other = if me == 1 { 2 } else { 1 };
            Cluster::new(
                KEY.to_vec(),
                Box::new(|_| Vec::new()),
                Box::new(String::new),
            )
            .with_peers(peers)
            .with_http_port(me, my_port)
            .with_http_port(other, other_port)
        },
    )
    .await;
    (dir_a, dir_b, a, b)
}

async fn two_nodes() -> (TempDir, TempDir, Node, Node) {
    pair_at(&TestClock::new(START_MS), &TestClock::new(START_MS)).await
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

#[cfg(feature = "duckdb")]
fn hop_headers(me: u64, path: &str) -> HeaderMap {
    use base64::Engine as _;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    Method::GET.as_str().hash(&mut hasher);
    path.hash(&mut hasher);
    let path_id = hasher.finish();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time")
        .as_millis();
    let hello = verdandi_net::Hello {
        node: 0,
        addr: format!("hop:{me}:{path_id:016x}"),
        incarnation: 0,
        sent_ms: u64::try_from(now).expect("time fits"),
        cluster: None,
    };
    let sealed = verdandi_net::seal(KEY, &hello).expect("seal");
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-vd-hop",
        base64::engine::general_purpose::STANDARD
            .encode(sealed)
            .parse()
            .expect("a header"),
    );
    headers.insert(
        "x-vd-hop-path",
        format!("{path_id:016x}").parse().expect("a header"),
    );
    headers
}

#[cfg(feature = "duckdb")]
async fn two_sealed_segments(node: &Node) {
    let first = call(node.post(
        "/s/s",
        r#"[{"amount":1,"kind":"a","n":10},{"amount":2,"kind":"a","n":20}]"#,
    ))
    .await;
    assert_eq!(first.status, StatusCode::CREATED, "{}", first.body);
    node.clock.advance(IDLE_SEAL_MS + 1);
    node.handle.damage().await.expect("a tick");
    let second = call(node.post("/s/s", r#"[{"amount":5,"kind":"b","n":30}]"#)).await;
    assert_eq!(second.status, StatusCode::CREATED, "{}", second.body);
    node.clock.advance(IDLE_SEAL_MS + 1);
    node.handle.damage().await.expect("a tick");
    let owned = node.handle.segments().await.expect("segments");
    assert_eq!(owned.len(), 2, "{owned:?}");
    node.handle
        .lead(owned.into_iter().collect(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    node.handle.compact().await.expect("a compaction pass");
}

#[tokio::test]
async fn search_returns_the_same_messages_as_a_read() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1,2,3]")).await);
    let search = call(node.get("/q?stream=s")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published);
    let read = call(node.get("/s/s")).await;
    assert_eq!(taken(&read), published);
    assert_eq!(search.body["messages"], read.body["messages"]);
    assert_eq!(search.body["asOf"], published[2]);
    assert!(search.body["cost"].as_u64().is_some(), "{}", search.body);
    node.stop().await;
}

#[tokio::test]
async fn two_nodes_answer_each_stream_once() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    let published = ids(&call(a.post("/s/s", "[1,2,3]")).await);
    let search = call(a.get("/q?stream=s")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published);
    assert_eq!(search.body["partial"], json!([]));
    let read = call(a.get("/s/s")).await;
    let newest = read.body["messages"]
        .as_array()
        .expect("messages")
        .last()
        .expect("a message")["id"]
        .clone();
    assert_eq!(search.body["asOf"], newest);
    let from_b = call(b.get("/q?stream=s")).await;
    assert_eq!(from_b.status, StatusCode::OK, "{}", from_b.body);
    assert_eq!(taken(&from_b), published);
    assert_eq!(from_b.body["partial"], json!([]));
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn a_pattern_fans_out_to_a_peer_that_holds_the_stream() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    call(a.post("/s/payments", "[1]")).await;
    let published = ids(&call(b.post("/s/orders.eu", "[2,3]")).await);
    let search = call(a.get("/q?stream=orders*")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published, "{}", search.body);
    let messages = search.body["messages"].as_array().expect("messages");
    assert!(
        !messages.iter().any(|m| m["stream"] == "payments"),
        "{}",
        search.body
    );
    assert_eq!(search.body["partial"], json!([]));
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn a_dead_peer_is_partial() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    let published = ids(&call(a.post("/s/s", "[1,2,3]")).await);
    b.stop().await;
    let search = call(a.get("/q?stream=s")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published);
    let partial = search.body["partial"].as_array().expect("partial");
    assert!(
        partial.iter().any(|p| p["reason"] == "peer"),
        "{}",
        search.body
    );
    a.stop().await;
}

#[tokio::test]
async fn a_timed_out_peer_is_partial_within_the_hop_budget() {
    let blackhole = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let blackhole_port = blackhole.local_addr().expect("address").port();
    let holder = tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((socket, _)) = blackhole.accept().await {
            open.push(socket);
        }
    });
    let dir = scratch();
    let peers = Arc::new(Mutex::new(BTreeMap::new()));
    let seen = peers.clone();
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(String::new),
    )
    .with_peers(Box::new(move || {
        let addrs = seen.lock().unwrap().clone();
        Peers {
            me: 1,
            leaders: addrs.keys().copied().collect(),
            addrs,
        }
    }))
    .with_http_port(2, blackhole_port);
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    {
        let mut addrs = peers.lock().unwrap();
        addrs.insert(
            1,
            node.url.strip_prefix("http://").expect("a url").to_owned(),
        );
        addrs.insert(2, format!("127.0.0.1:{blackhole_port}"));
    }
    let published = ids(&call(node.post("/s/s", "[1]")).await);
    let started = Instant::now();
    let search = call(node.get("/q?stream=s")).await;
    let elapsed = started.elapsed();
    eprintln!("timed-out peer answered in {elapsed:?}");
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published);
    let partial = search.body["partial"].as_array().expect("partial");
    assert!(
        partial.iter().any(|p| p["reason"] == "peer"),
        "{}",
        search.body
    );
    assert!(elapsed < Duration::from_secs(9), "{elapsed:?}");
    holder.abort();
    node.stop().await;
}

#[tokio::test]
async fn a_scoped_token_cannot_search_or_charge_for_a_stream_it_cannot_read() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let users = vec![user("alice", &["reader"])];
    let roles = vec![role("reader", vec![grant(Permission::Read, "orders*")])];
    let records = vec![record];
    let dir_a = scratch();
    let dir_b = scratch();
    let (a, b) = start_pair(
        dir_a.path(),
        dir_b.path(),
        &TestClock::new(START_MS),
        &TestClock::new(START_MS),
        |me, my_port, other_port, peers| {
            let other = if me == 1 { 2 } else { 1 };
            let users = users.clone();
            let roles = roles.clone();
            let records = records.clone();
            Cluster::new(
                KEY.to_vec(),
                Box::new(|_| Vec::new()),
                Box::new(String::new),
            )
            .with_peers(peers)
            .with_http_port(me, my_port)
            .with_http_port(other, other_port)
            .with_auth(Box::new(move || AuthView {
                users: users.clone(),
                roles: roles.clone(),
                tokens: records.clone(),
            }))
        },
    )
    .await;
    let admin = auth::admin_token(KEY);
    let order = ids(&call(
        a.request(Method::POST, "/s/orders.a", Some(&admin))
            .body(r#"{"a":1}"#),
    )
    .await);
    let hidden = ids(&call(
        b.request(Method::POST, "/s/secret", Some(&admin))
            .body(format!("\"{}\"", "x".repeat(10_000))),
    )
    .await);
    let all = call(a.request(Method::GET, "/q?stream=*", Some(&token))).await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    assert_eq!(taken(&all), order, "{}", all.body);
    let messages = all.body["messages"].as_array().expect("messages");
    assert!(
        !messages.iter().any(|m| m["stream"] == "secret"),
        "{}",
        all.body
    );
    assert_eq!(all.body["partial"], json!([]), "{}", all.body);
    let cost = all.body["cost"].as_u64().expect("cost");
    assert!(cost < 10_000, "{cost}");
    refused(
        &call(a.request(Method::GET, "/q?stream=secret", Some(&token))).await,
        StatusCode::NOT_FOUND,
    );
    let secret_row = call(b.request(Method::GET, "/q?stream=secret", Some(&admin))).await;
    assert_eq!(secret_row.status, StatusCode::OK, "{}", secret_row.body);
    assert_eq!(taken(&secret_row), hidden, "{}", secret_row.body);
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn a_filter_selects_on_a_body_field() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", r#"[{"amount":50},{"amount":150}]"#)).await);
    let search = call(node.get("/q?stream=s&where=value.amount%20%3E%20100")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published[1..]);
    node.stop().await;
}

#[tokio::test]
async fn a_pattern_covers_only_matching_streams() {
    let (_dir, node) = boot().await;
    let a1 = ids(&call(node.post("/s/a1", "[1]")).await);
    let a2 = ids(&call(node.post("/s/a2", "[2]")).await);
    call(node.post("/s/b", "[3]")).await;
    let search = call(node.get("/q?stream=a*")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), [a1[0].clone(), a2[0].clone()]);
    node.stop().await;
}

#[tokio::test]
async fn as_of_is_a_full_id() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1,2,3]")).await);
    let search = call(node.get(&format!("/q?stream=s&asOf={}", published[1]))).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published[..2]);
    assert_eq!(search.body["asOf"], published[1]);
    node.stop().await;
}

#[tokio::test]
async fn a_delete_hides_the_messages() {
    let (_dir, node) = boot().await;
    call(node.post("/s/x", "[1,2]")).await;
    assert_eq!(
        call(node.delete("/s/x?confirm=x")).await.status,
        StatusCode::OK
    );
    let search = call(node.get("/q?stream=x")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert!(taken(&search).is_empty(), "{}", search.body);
    assert_eq!(search.body["asOf"], json!(null));
    node.stop().await;
}

#[tokio::test]
async fn cost_is_the_bytes_of_the_runs_read() {
    let (_dir, node) = boot().await;
    ids(&call(node.post("/s/s", "1")).await);
    let first = call(node.get("/q?stream=s")).await;
    let before = first.body["cost"].as_u64().expect("cost");
    assert!(before > 0, "{}", first.body);
    ids(&call(node.post("/s/s", format!("\"{}\"", "v".repeat(200_000)))).await);
    let second = call(node.get("/q?stream=s")).await;
    let after = second.body["cost"].as_u64().expect("cost");
    assert!(after > before, "{before} then {after}");
    node.stop().await;
}

#[tokio::test]
async fn limit_marks_the_answer() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1,2,3]")).await);
    let search = call(node.get("/q?stream=s&limit=2")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published[..2]);
    assert_eq!(
        search.body["partial"],
        json!([{"reason": "limit", "count": 1}])
    );
    node.stop().await;
}

#[tokio::test]
async fn limit_selects_the_smallest_ids_across_streams() {
    let (_dir, node) = boot().await;
    let b = ids(&call(node.post("/s/b", "[1,2,3,4,5,6,7,8,9]")).await);
    let a = ids(&call(node.post("/s/a", "[1,2,3,4,5,6,7,8,9,10,11]")).await);
    assert_eq!(b.len(), 9);
    assert_eq!(a.len(), 11);
    let mut expected = b;
    expected.push(a[0].clone());
    expected.sort();
    let search = call(node.get("/q?stream=*&limit=10")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), expected, "{}", search.body);
    assert_eq!(
        search.body["partial"],
        json!([{"reason": "limit", "count": 1}]),
        "{}",
        search.body
    );
    node.stop().await;
}

#[tokio::test]
async fn limit_is_not_reported_when_the_extra_message_does_not_match() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", r#"[{"amount":150},{"amount":50}]"#)).await);
    let search = call(node.get("/q?stream=s&where=value.amount%20%3E%20100&limit=1")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published[..1], "{}", search.body);
    assert_eq!(search.body["partial"], json!([]), "{}", search.body);
    node.stop().await;
}

#[tokio::test]
async fn ndjson_gives_one_json_object_per_line() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1,2,3]")).await);
    let json = call(node.get("/q?stream=s")).await;
    assert_eq!(json.status, StatusCode::OK, "{}", json.body);
    let (status, headers, text) = raw(node.get("/q?stream=s&format=ndjson")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(content_type(&headers), "application/x-ndjson");
    let lines: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSON line"))
        .collect();
    let messages: Vec<Value> = json.body["messages"].as_array().expect("messages").clone();
    assert_eq!(lines, messages);
    let line_ids: Vec<&str> = lines
        .iter()
        .map(|line| line["id"].as_str().expect("an id"))
        .collect();
    let expected: Vec<&str> = published.iter().map(|id| id.as_str()).collect();
    assert_eq!(line_ids, expected);
    node.stop().await;
}

#[tokio::test]
async fn csv_quotes_a_value_with_a_comma_a_quote_and_a_newline() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "a,b\"c\nz")).await);
    let json = call(node.get("/q?stream=s")).await;
    let at = json.body["messages"][0]["at"].as_str().expect("at");
    let (status, headers, text) = raw(node.get("/q?stream=s&format=csv")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(content_type(&headers), "text/csv; charset=utf-8");
    let mut lines = text.split("\r\n");
    assert_eq!(
        lines.next(),
        Some("id,stream,at,attempt,headers,encoding,value")
    );
    assert_eq!(
        lines.next(),
        Some(format!("{},s,{at},0,{{}},text,\"a,b\"\"c\nz\"", published[0]).as_str())
    );
    assert_eq!(lines.next(), Some(""));
    assert_eq!(lines.next(), None);
    node.stop().await;
}

#[tokio::test]
async fn csv_encodes_a_non_utf8_body_as_base64() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", vec![0xff, 0xfe])).await);
    let json = call(node.get("/q?stream=s")).await;
    let at = json.body["messages"][0]["at"].as_str().expect("at");
    let (status, _headers, text) = raw(node.get("/q?stream=s&format=csv")).await;
    assert_eq!(status, StatusCode::OK);
    let row = text.split("\r\n").nth(1).expect("one row");
    let fields: Vec<&str> = row.split(',').collect();
    assert_eq!(fields[0], published[0]);
    assert_eq!(fields[1], "s");
    assert_eq!(fields[2], at);
    assert_eq!(fields[4], "{}");
    assert_eq!(fields[5], "base64");
    assert_eq!(fields[6], "//4=");
    node.stop().await;
}

#[tokio::test]
async fn the_streamed_formats_carry_as_of_cost_and_partial_headers() {
    let (_dir, node) = boot().await;
    ids(&call(node.post("/s/s", "[1,2]")).await);
    let json = call(node.get("/q?stream=s&limit=1")).await;
    assert_eq!(json.status, StatusCode::OK, "{}", json.body);
    let as_of = json.body["asOf"].as_str().expect("asOf");
    let cost = json.body["cost"].as_u64().expect("cost").to_string();
    assert_eq!(
        json.body["partial"],
        json!([{"reason": "limit", "count": 1}])
    );
    for format in ["ndjson", "csv"] {
        let (status, headers, _) =
            raw(node.get(&format!("/q?stream=s&limit=1&format={format}"))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers.get("verdandi-asof").and_then(|v| v.to_str().ok()),
            Some(as_of)
        );
        assert_eq!(
            headers.get("verdandi-cost").and_then(|v| v.to_str().ok()),
            Some(cost.as_str())
        );
        assert_eq!(
            headers
                .get("verdandi-partial")
                .and_then(|v| v.to_str().ok()),
            Some("peer=0,duplicate=0,held=0,uncovered=0,damaged=0,limit=1")
        );
    }
    node.stop().await;
}

#[tokio::test]
async fn an_unknown_format_is_400() {
    let (_dir, node) = boot().await;
    let reply = call(node.get("/q?stream=s&format=xml")).await;
    refused(&reply, StatusCode::BAD_REQUEST);
    let next = reply.body["next"].as_str().expect("next");
    for name in ["json", "ndjson", "csv"] {
        assert!(next.contains(name), "{next}");
    }
    node.stop().await;
}

#[tokio::test]
async fn a_led_set_answers_only_led_segments() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1]")).await);
    let owned = node.handle.segments().await.expect("segments");
    assert!(!owned.is_empty());
    let elsewhere = BTreeSet::from([SegmentId {
        incarnation: 999,
        seq: 999,
    }]);
    node.handle.lead(elsewhere, u64::MAX).await.expect("lead");
    node.handle.led().await.expect("led");
    let search = call(node.get("/q?stream=s")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert!(taken(&search).is_empty(), "{}", search.body);
    let partial = search.body["partial"].as_array().expect("partial");
    assert!(
        partial
            .iter()
            .any(|p| p["reason"] == "held" && p["count"].as_u64().unwrap_or(0) > 0),
        "{}",
        search.body
    );
    node.handle
        .lead(owned.into_iter().collect(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    let search = call(node.get("/q?stream=s")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published);
    let partial = search.body["partial"].as_array().expect("partial");
    assert!(
        !partial.iter().any(|p| p["reason"] == "held"),
        "{}",
        search.body
    );
    node.stop().await;
}

#[tokio::test]
async fn an_empty_lead_answers_nothing() {
    let (_dir, node) = boot().await;
    ids(&call(node.post("/s/s", "[1]")).await);
    node.handle
        .lead(BTreeSet::new(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    let search = call(node.get("/q?stream=s")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert!(taken(&search).is_empty(), "{}", search.body);
    let partial = search.body["partial"].as_array().expect("partial");
    assert!(
        partial
            .iter()
            .any(|p| p["reason"] == "held" && p["count"].as_u64().unwrap_or(0) > 0),
        "{}",
        search.body
    );
    node.stop().await;
}

#[tokio::test]
async fn a_fresh_engine_leads_all_it_holds() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1]")).await);
    let search = call(node.get("/q?stream=s")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published);
    let partial = search.body["partial"].as_array().expect("partial");
    assert!(
        !partial.iter().any(|p| p["reason"] == "held"),
        "{}",
        search.body
    );
    node.stop().await;
}

#[tokio::test]
async fn now_is_a_valid_until() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1]")).await);
    let search = call(node.get("/q?stream=s&until=now")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert_eq!(taken(&search), published);
    node.stop().await;
}

#[tokio::test]
async fn the_hop_uses_the_askers_window() {
    let (_dir_a, _dir_b, a, b) =
        pair_at(&TestClock::new(START_MS), &TestClock::new(START_MS + 2_000)).await;
    ids(&call(b.post("/s/s", "[1]")).await);
    let search = call(a.get("/q?stream=s&until=now")).await;
    assert_eq!(search.status, StatusCode::OK, "{}", search.body);
    assert!(taken(&search).is_empty(), "{}", search.body);
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn a_bad_parameter_is_400() {
    let (_dir, node) = boot().await;
    for path in [
        "/q",
        "/q?stream=s&where=~~~",
        "/q?stream=s&asOf=notanid",
        "/q?stream=s&since=2027-01-01T00:00:00Z&until=2026-01-01T00:00:00Z",
    ] {
        refused(&call(node.get(path)).await, StatusCode::BAD_REQUEST);
    }
    node.stop().await;
}

#[tokio::test]
async fn an_aggregate_with_limit_is_400() {
    let (_dir, node) = boot().await;
    let reply = call(node.get("/q?stream=s&agg=count&limit=5")).await;
    refused(&reply, StatusCode::BAD_REQUEST);
    node.stop().await;
}

#[tokio::test]
async fn an_aggregate_with_format_is_400() {
    let (_dir, node) = boot().await;
    let reply = call(node.get("/q?stream=s&agg=count&format=csv")).await;
    refused(&reply, StatusCode::BAD_REQUEST);
    node.stop().await;
}

#[tokio::test]
async fn a_bad_aggregate_is_400() {
    let (_dir, node) = boot().await;
    let reply = call(node.get("/q?stream=s&agg=notaterm")).await;
    refused(&reply, StatusCode::BAD_REQUEST);
    node.stop().await;
}

#[cfg(not(feature = "duckdb"))]
#[tokio::test]
async fn an_aggregate_without_the_feature_is_503() {
    let (_dir, node) = boot().await;
    for path in [
        "/q?stream=s&agg=count",
        "/q?stream=s&agg=percentile(value.x,%2099)",
    ] {
        let reply = call(node.get(path)).await;
        refused(&reply, StatusCode::SERVICE_UNAVAILABLE);
    }
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn a_percentile_reads_the_values() {
    let (_dir, node) = boot().await;
    let dead: Vec<Value> = (0..6)
        .map(|_| json!({"n": 0, "kind": "dead", "pad": "x".repeat(120)}))
        .collect();
    let posted = call(node.post("/s/s", serde_json::to_string(&dead).expect("json"))).await;
    assert_eq!(posted.status, StatusCode::CREATED, "{}", posted.body);
    let deleted = call(node.delete("/s/s?confirm=s")).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    for chunk in 0..5 {
        for n in chunk * 20 + 1..=chunk * 20 + 20 {
            let kind = if n <= 50 { "a" } else { "b" };
            let live = call(node.post("/s/s", json!({"n": n, "kind": kind}).to_string())).await;
            assert_eq!(live.status, StatusCode::CREATED, "{}", live.body);
        }
        node.clock.advance(IDLE_SEAL_MS + 1);
        node.handle.damage().await.expect("a tick");
    }
    node.handle.damage().await.expect("a tick");
    node.handle.compact().await.expect("a compaction pass");
    let owned = node.handle.segments().await.expect("segments");
    node.handle
        .lead(owned.into_iter().collect(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    node.handle.compact().await.expect("a compaction pass");
    let schema = call(node.get("/s/s/schema")).await;
    assert_eq!(schema.status, StatusCode::OK, "{}", schema.body);
    assert_eq!(schema.body["source"], "parquet", "{}", schema.body);

    let reply = call(node.get("/q?stream=s&agg=percentile(value.n,50)")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["aggregate"], json!(true), "{}", reply.body);
    assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
    assert!(
        reply.body["cost"].as_u64().is_some_and(|cost| cost > 0),
        "{}",
        reply.body
    );
    let buckets = reply.body["buckets"].as_array().expect("buckets");
    assert_eq!(buckets.len(), 1, "{}", reply.body);
    let median = buckets[0]["values"]["percentile(value.n, 50)"]
        .as_f64()
        .expect("a median");
    assert!((median - 50.0).abs() <= 5.0, "{median}");

    let grouped =
        call(node.get("/q?stream=s&agg=percentile(value.n,50)&group_by=value.kind")).await;
    assert_eq!(grouped.status, StatusCode::OK, "{}", grouped.body);
    let buckets = grouped.body["buckets"].as_array().expect("buckets");
    assert_eq!(buckets.len(), 2, "{}", grouped.body);
    for bucket in buckets {
        let median = bucket["values"]["percentile(value.n, 50)"]
            .as_f64()
            .expect("a median");
        match bucket["group"].as_str().expect("a group") {
            "a" => assert!((median - 25.5).abs() <= 5.0, "{median}"),
            "b" => assert!((median - 75.5).abs() <= 5.0, "{median}"),
            other => panic!("unexpected group {other}"),
        }
    }
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_reads_the_parquet_file() {
    let (_dir, node) = boot().await;
    let dead: Vec<Value> = (0..6)
        .map(|_| json!({"amount": 0, "pad": "x".repeat(120)}))
        .collect();
    let published = call(node.post("/s/s", serde_json::to_string(&dead).expect("json"))).await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let deleted = call(node.delete("/s/s?confirm=s")).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    let live = call(node.post(
        "/s/s",
        r#"[{"amount":1,"kind":"a"},{"amount":2,"kind":"a"},{"amount":5,"kind":"b"}]"#,
    ))
    .await;
    assert_eq!(live.status, StatusCode::CREATED, "{}", live.body);
    let ids = ids(&live);
    node.clock.advance(IDLE_SEAL_MS + 1);
    node.handle.compact().await.expect("a compaction pass");
    let schema = call(node.get("/s/s/schema")).await;
    assert_eq!(schema.status, StatusCode::OK, "{}", schema.body);
    assert_eq!(schema.body["source"], "parquet", "{}", schema.body);

    let reply = call(node.get(
        "/q?stream=s&agg=count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount)",
    ))
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["aggregate"], json!(true), "{}", reply.body);
    assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
    assert!(
        reply.body["cost"].as_u64().is_some_and(|cost| cost > 0),
        "{}",
        reply.body
    );
    let buckets = reply.body["buckets"].as_array().expect("buckets");
    assert_eq!(buckets.len(), 1, "{}", reply.body);
    let bucket = &buckets[0];
    assert_eq!(bucket["group"], Value::Null);
    assert_eq!(bucket["values"]["count"], json!(3));
    assert_eq!(bucket["values"]["sum(value.amount)"], json!(8));
    assert_eq!(bucket["values"]["min(value.amount)"], json!(1));
    assert_eq!(bucket["values"]["max(value.amount)"], json!(5));
    let avg = bucket["values"]["avg(value.amount)"]
        .as_f64()
        .expect("an average");
    assert!((avg - 8.0 / 3.0).abs() < 1e-9, "{avg}");

    let grouped =
        call(node.get("/q?stream=s&agg=count,sum(value.amount)&group_by=value.kind")).await;
    assert_eq!(grouped.status, StatusCode::OK, "{}", grouped.body);
    let buckets = grouped.body["buckets"].as_array().expect("buckets");
    assert_eq!(buckets.len(), 2, "{}", grouped.body);
    for bucket in buckets {
        match bucket["group"].as_str().expect("a group") {
            "a" => {
                assert_eq!(bucket["values"]["count"], json!(2));
                assert_eq!(bucket["values"]["sum(value.amount)"], json!(3));
            }
            "b" => {
                assert_eq!(bucket["values"]["count"], json!(1));
                assert_eq!(bucket["values"]["sum(value.amount)"], json!(5));
            }
            other => panic!("unexpected group {other}"),
        }
    }

    let filtered =
        call(node.get("/q?stream=s&agg=count,sum(value.amount)&where=value.amount%3E1")).await;
    assert_eq!(filtered.status, StatusCode::OK, "{}", filtered.body);
    let bucket = &filtered.body["buckets"][0];
    assert_eq!(bucket["values"]["count"], json!(2));
    assert_eq!(bucket["values"]["sum(value.amount)"], json!(7));

    let horizon = call(node.get(&format!(
        "/q?stream=s&agg=count,sum(value.amount)&asOf={}",
        ids[1]
    )))
    .await;
    assert_eq!(horizon.status, StatusCode::OK, "{}", horizon.body);
    assert_eq!(horizon.body["asOf"], json!(ids[1]));
    let bucket = &horizon.body["buckets"][0];
    assert_eq!(bucket["values"]["count"], json!(2));
    assert_eq!(bucket["values"]["sum(value.amount)"], json!(3));
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn a_missing_parquet_file_is_uncovered_not_an_error() {
    let (_dir, node) = boot().await;
    two_sealed_segments(&node).await;
    let schema = call(node.get("/s/s/schema")).await;
    assert_eq!(schema.body["source"], json!("parquet"), "{}", schema.body);
    let files = node
        .handle
        .parquet_files("s")
        .await
        .expect("the parquet files");
    assert_eq!(files.len(), 2, "{files:?}");
    for info in &files {
        std::fs::remove_file(&info.path).expect("remove the parquet file");
    }
    let reply = call(node.get("/q?stream=s&agg=count,sum(value.amount)")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let partial = reply.body["partial"].as_array().expect("partial");
    assert!(
        partial
            .iter()
            .any(|entry| entry["reason"] == json!("uncovered")
                && entry["count"].as_u64().is_some_and(|count| count >= 1)),
        "{}",
        reply.body
    );
    assert_eq!(reply.body["buckets"][0]["values"]["count"], json!(0));
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_hop_carries_one_partial_for_each_file() {
    let dir = scratch();
    let clock = TestClock::new(START_MS);
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(String::new),
    )
    .with_peers(Box::new(|| Peers {
        me: 1,
        addrs: BTreeMap::new(),
        leaders: BTreeSet::new(),
    }));
    let node = start_cluster(dir.path(), &clock, Some(Arc::new(cluster))).await;
    two_sealed_segments(&node).await;
    let path = "/q?stream=s&agg=count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount),percentile(value.n,50)";
    let plain = call(node.get(path)).await;
    assert_eq!(plain.status, StatusCode::OK, "{}", plain.body);
    assert_eq!(plain.body["aggregate"], json!(true), "{}", plain.body);
    assert!(
        plain.body["buckets"][0]["values"]["percentile(value.n, 50)"]
            .as_f64()
            .is_some(),
        "{}",
        plain.body
    );
    let hop = call(node.get(path).headers(hop_headers(1, path))).await;
    assert_eq!(hop.status, StatusCode::OK, "{}", hop.body);
    assert_eq!(hop.body["aggregate"], json!(true), "{}", hop.body);
    assert!(hop.body.get("buckets").is_none(), "{}", hop.body);
    let segments = hop.body["segments"].as_array().expect("segments");
    assert_eq!(segments.len(), 2, "{}", hop.body);
    let plain_bucket = &plain.body["buckets"][0];
    let mut count = 0u64;
    let mut sum = 0i64;
    let mut min = i64::MAX;
    let mut max = i64::MIN;
    let mut avg_sum = 0i64;
    let mut avg_count = 0u64;
    let mut sketch_count = 0u64;
    for segment in segments {
        assert!(
            segment["segment"].as_str().is_some_and(|id| !id.is_empty()),
            "{}",
            hop.body
        );
        assert_eq!(segment["stream"], json!("s"), "{}", hop.body);
        assert!(segment["asOf"].is_string(), "{}", hop.body);
        let buckets = segment["buckets"].as_array().expect("buckets");
        assert_eq!(buckets.len(), 1, "{}", hop.body);
        assert_eq!(buckets[0]["group"], Value::Null, "{}", hop.body);
        let values = &buckets[0]["values"];
        count += values["count"].as_u64().expect("a count");
        sum += values["sum(value.amount)"].as_i64().expect("a sum");
        min = min.min(values["min(value.amount)"].as_i64().expect("a min"));
        max = max.max(values["max(value.amount)"].as_i64().expect("a max"));
        let avg = &segment["avgs"]["null"]["avg(value.amount)"];
        avg_sum += avg["sum"].as_i64().expect("an exact average sum");
        avg_count += avg["count"].as_u64().expect("an average count");
        let sketch = &segment["sketches"]["null"]["value.n"];
        sketch_count += sketch["n"].as_u64().expect("a sketch count");
        assert!(sketch["c"].is_array(), "{}", hop.body);
        assert!(sketch["w"].is_array(), "{}", hop.body);
    }
    assert_eq!(count, plain_bucket["values"]["count"].as_u64().unwrap());
    assert_eq!(
        sum,
        plain_bucket["values"]["sum(value.amount)"]
            .as_i64()
            .unwrap()
    );
    assert_eq!(
        min,
        plain_bucket["values"]["min(value.amount)"]
            .as_i64()
            .unwrap()
    );
    assert_eq!(
        max,
        plain_bucket["values"]["max(value.amount)"]
            .as_i64()
            .unwrap()
    );
    let expected = avg_sum as f64 / avg_count as f64;
    let answered = plain_bucket["values"]["avg(value.amount)"]
        .as_f64()
        .expect("an average");
    assert!((expected - answered).abs() < 1e-9, "{expected} {answered}");
    assert_eq!(sketch_count, count);
    assert_eq!(hop.body["asOf"], plain.body["asOf"], "{}", hop.body);
    assert_eq!(hop.body["cost"], plain.body["cost"], "{}", hop.body);
    assert!(hop.body.get("partial").is_none(), "{}", hop.body);
    assert!(hop.body["held"].is_array(), "{}", hop.body);
    assert_eq!(hop.body["uncovered"], json!(0), "{}", hop.body);
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_empty_aggregate_range_keeps_the_bucket_shape() {
    let (_dir, node) = boot().await;
    let grouped = call(node.get("/q?stream=s&agg=count&group_by=value.kind&since=now")).await;
    assert_eq!(grouped.status, StatusCode::OK, "{}", grouped.body);
    assert_eq!(grouped.body["buckets"], json!([]), "{}", grouped.body);
    let plain = call(node.get("/q?stream=s&agg=count&since=now")).await;
    assert_eq!(plain.status, StatusCode::OK, "{}", plain.body);
    let buckets = plain.body["buckets"].as_array().expect("buckets");
    assert_eq!(buckets.len(), 1, "{}", plain.body);
    assert_eq!(buckets[0]["group"], Value::Null, "{}", plain.body);
    assert_eq!(buckets[0]["values"]["count"], json!(0), "{}", plain.body);
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_pattern_does_not_answer_an_ungranted_stream() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let users = vec![user("alice", &["reader"])];
    let roles = vec![role("reader", vec![grant(Permission::Read, "orders*")])];
    let records = vec![record];
    let dir = scratch();
    let clock = TestClock::new(START_MS);
    let cluster = Cluster::new(
        KEY.to_vec(),
        Box::new(|_| Vec::new()),
        Box::new(String::new),
    )
    .with_peers(Box::new(|| Peers {
        me: 1,
        addrs: BTreeMap::new(),
        leaders: BTreeSet::new(),
    }))
    .with_auth(Box::new(move || AuthView {
        users: users.clone(),
        roles: roles.clone(),
        tokens: records.clone(),
    }));
    let node = start_cluster(dir.path(), &clock, Some(Arc::new(cluster))).await;
    let admin = auth::admin_token(KEY);
    ids(&call(
        node.request(Method::POST, "/s/orders.a", Some(&admin))
            .body(r#"{"amount":1}"#),
    )
    .await);
    ids(&call(
        node.request(Method::POST, "/s/secret", Some(&admin))
            .body(r#"{"amount":9}"#),
    )
    .await);
    node.clock.advance(IDLE_SEAL_MS + 1);
    node.handle.damage().await.expect("a tick");
    let owned = node.handle.segments().await.expect("segments");
    node.handle
        .lead(owned.into_iter().collect(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    node.handle.compact().await.expect("a compaction pass");
    refused(
        &call(node.request(Method::GET, "/q?stream=secret&agg=count", Some(&token))).await,
        StatusCode::NOT_FOUND,
    );
    let path = "/q?stream=*&agg=count";
    let all = call(node.request(Method::GET, path, Some(&token))).await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    assert_eq!(
        all.body["buckets"][0]["values"]["count"],
        json!(1),
        "{}",
        all.body
    );
    let hop = call(
        node.request(Method::GET, path, Some(&token))
            .headers(hop_headers(1, path)),
    )
    .await;
    assert_eq!(hop.status, StatusCode::OK, "{}", hop.body);
    let segments = hop.body["segments"].as_array().expect("segments");
    assert!(!segments.is_empty(), "{}", hop.body);
    for segment in segments {
        assert_eq!(segment["stream"], json!("orders.a"), "{}", hop.body);
    }
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn one_compacted_file_counts_each_stream_once() {
    let (_dir, node) = boot().await;
    let posted = call(node.post("/s/orders.a", r#"{"amount":1}"#)).await;
    assert_eq!(posted.status, StatusCode::CREATED, "{}", posted.body);
    let posted = call(node.post("/s/secret", r#"{"amount":9}"#)).await;
    assert_eq!(posted.status, StatusCode::CREATED, "{}", posted.body);
    node.clock.advance(IDLE_SEAL_MS + 1);
    node.handle.damage().await.expect("a tick");
    let owned = node.handle.segments().await.expect("segments");
    node.handle
        .lead(owned.into_iter().collect(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    node.handle.compact().await.expect("a compaction pass");
    let reply = call(node.get("/q?stream=*&agg=count")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(
        reply.body["buckets"][0]["values"]["count"],
        json!(2),
        "{}",
        reply.body
    );
    assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
    node.stop().await;
}

#[cfg(feature = "duckdb")]
async fn parquet_stream(node: &Node, stream: &str, live: &str, token: Option<&str>) -> Vec<String> {
    let dead = json!([{"amount": 0, "pad": "x".repeat(120)}]).to_string();
    let posted = call(
        node.request(Method::POST, &format!("/s/{stream}"), token)
            .body(dead),
    )
    .await;
    assert_eq!(posted.status, StatusCode::CREATED, "{}", posted.body);
    let deleted = call(node.request(
        Method::DELETE,
        &format!("/s/{stream}?confirm={stream}"),
        token,
    ))
    .await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    let posted = call(
        node.request(Method::POST, &format!("/s/{stream}"), token)
            .body(live.to_owned()),
    )
    .await;
    assert_eq!(posted.status, StatusCode::CREATED, "{}", posted.body);
    let live_ids = ids(&posted);
    node.clock.advance(IDLE_SEAL_MS + 1);
    node.handle.damage().await.expect("a tick");
    let owned = node.handle.segments().await.expect("segments");
    node.handle
        .lead(owned.into_iter().collect(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    node.handle.compact().await.expect("a compaction pass");
    live_ids
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn a_peer_only_stream_answers_an_aggregate_hop() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    let _ = parquet_stream(
        &b,
        "orders.eu",
        r#"[{"amount":1},{"amount":2},{"amount":5}]"#,
        None,
    )
    .await;
    let reply = call(a.get("/q?stream=orders.eu&agg=count")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["aggregate"], json!(true), "{}", reply.body);
    assert_eq!(reply.body["stream"], json!("orders.eu"), "{}", reply.body);
    assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
    assert_eq!(
        reply.body["buckets"][0]["values"]["count"],
        json!(3),
        "{}",
        reply.body
    );
    a.stop().await;
    b.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_pattern_with_no_local_match_still_asks_the_peer() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    let _ = parquet_stream(
        &b,
        "orders.eu",
        r#"[{"amount":1},{"amount":2},{"amount":5}]"#,
        None,
    )
    .await;
    let reply = call(a.get("/q?stream=orders*&agg=count,sum(value.amount)")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["stream"], json!("orders*"), "{}", reply.body);
    assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
    let values = &reply.body["buckets"][0]["values"];
    assert_eq!(values["count"], json!(3), "{}", reply.body);
    assert_eq!(values["sum(value.amount)"], json!(8), "{}", reply.body);
    a.stop().await;
    b.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_group_and_percentile_cross_the_hop() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    let rows: Vec<Value> = (1..=200)
        .map(|n| json!({"amount": n, "n": n, "kind": if n <= 100 { "a" } else { "b" }}))
        .collect();
    let _ = parquet_stream(
        &b,
        "orders.eu",
        &serde_json::to_string(&rows).expect("json"),
        None,
    )
    .await;
    let path =
        "/q?stream=orders*&agg=count,sum(value.amount),percentile(value.n,50)&group_by=value.kind";
    let from_a = call(a.get(path)).await;
    let from_b = call(b.get(path)).await;
    assert_eq!(from_a.status, StatusCode::OK, "{}", from_a.body);
    assert_eq!(from_b.status, StatusCode::OK, "{}", from_b.body);
    assert_eq!(from_a.body["partial"], json!([]), "{}", from_a.body);
    let buckets = from_a.body["buckets"].as_array().expect("buckets");
    assert_eq!(buckets.len(), 2, "{}", from_a.body);
    let first = buckets
        .iter()
        .find(|bucket| bucket["group"] == json!("a"))
        .expect("the a bucket");
    assert_eq!(first["values"]["count"], json!(100), "{}", from_a.body);
    assert_eq!(
        first["values"]["sum(value.amount)"],
        json!(5050),
        "{}",
        from_a.body
    );
    let peer_buckets = from_b.body["buckets"].as_array().expect("buckets");
    for bucket in buckets {
        let group = bucket["group"].as_str().expect("a group");
        let peer = peer_buckets
            .iter()
            .find(|candidate| candidate["group"].as_str() == Some(group))
            .expect("the peer bucket");
        assert_eq!(bucket["values"]["count"], peer["values"]["count"]);
        assert_eq!(
            bucket["values"]["sum(value.amount)"],
            peer["values"]["sum(value.amount)"]
        );
        let mine = bucket["values"]["percentile(value.n, 50)"]
            .as_f64()
            .expect("a percentile");
        let theirs = peer["values"]["percentile(value.n, 50)"]
            .as_f64()
            .expect("a percentile");
        assert!(
            (mine - theirs).abs() <= theirs.abs() * 0.01 + 1e-9,
            "{mine} {theirs}"
        );
    }
    a.stop().await;
    b.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn a_dead_peer_leaves_the_local_aggregate_and_a_peer_partial() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    let _ = parquet_stream(
        &a,
        "orders.a",
        r#"[{"amount":1},{"amount":2},{"amount":3}]"#,
        None,
    )
    .await;
    b.stop().await;
    let reply = call(a.get("/q?stream=orders*&agg=count")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(
        reply.body["buckets"][0]["values"]["count"],
        json!(3),
        "{}",
        reply.body
    );
    let partial = reply.body["partial"].as_array().expect("partial");
    assert!(
        partial
            .iter()
            .any(|part| part["reason"] == "peer" && part["count"] == json!(1)),
        "{}",
        reply.body
    );
    a.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_as_of_is_the_request_or_the_minimum_responder() {
    let (_dir_a, _dir_b, a, b) = two_nodes().await;
    let a_ids = parquet_stream(
        &a,
        "orders.a",
        r#"[{"amount":1},{"amount":2},{"amount":3}]"#,
        None,
    )
    .await;
    b.clock.advance(5_000);
    let b_ids = parquet_stream(
        &b,
        "orders.b",
        r#"[{"amount":4},{"amount":5},{"amount":6}]"#,
        None,
    )
    .await;
    let path = "/q?stream=orders*&agg=count";
    let hop_a = call(a.get(path).headers(hop_headers(1, path))).await;
    let hop_b = call(b.get(path).headers(hop_headers(2, path))).await;
    assert_eq!(hop_a.status, StatusCode::OK, "{}", hop_a.body);
    assert_eq!(hop_b.status, StatusCode::OK, "{}", hop_b.body);
    let a_as_of = hop_a.body["asOf"].as_str().expect("asOf").to_owned();
    let b_as_of = hop_b.body["asOf"].as_str().expect("asOf").to_owned();
    assert!(a_as_of < b_as_of, "{a_as_of} {b_as_of}");
    let merged = call(a.get(path)).await;
    assert_eq!(merged.status, StatusCode::OK, "{}", merged.body);
    assert_eq!(merged.body["asOf"], json!(a_as_of), "{}", merged.body);
    assert_eq!(
        merged.body["buckets"][0]["values"]["count"],
        json!(3),
        "{}",
        merged.body
    );
    let from_b = call(b.get(path)).await;
    assert_eq!(from_b.status, StatusCode::OK, "{}", from_b.body);
    assert_eq!(from_b.body["asOf"], json!(a_as_of), "{}", from_b.body);
    assert_eq!(
        from_b.body["buckets"][0]["values"]["count"],
        json!(3),
        "{}",
        from_b.body
    );
    let horizon = b_ids.last().expect("an id");
    let capped = call(a.get(&format!("{path}&asOf={horizon}"))).await;
    assert_eq!(capped.status, StatusCode::OK, "{}", capped.body);
    assert_eq!(capped.body["asOf"], json!(a_as_of), "{}", capped.body);
    assert_eq!(
        capped.body["buckets"][0]["values"]["count"],
        json!(3),
        "{}",
        capped.body
    );
    let lower = a_ids.first().expect("an id");
    let below = call(a.get(&format!("{path}&asOf={lower}"))).await;
    assert_eq!(below.status, StatusCode::OK, "{}", below.body);
    assert_eq!(below.body["asOf"], json!(lower), "{}", below.body);
    assert_eq!(
        below.body["buckets"][0]["values"]["count"],
        json!(1),
        "{}",
        below.body
    );
    a.stop().await;
    b.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn a_denied_peer_stream_does_not_reach_the_aggregate_buckets() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let users = vec![user("alice", &["reader"])];
    let roles = vec![role("reader", vec![grant(Permission::Read, "orders*")])];
    let records = vec![record];
    let dir_a = scratch();
    let dir_b = scratch();
    let (a, b) = start_pair(
        dir_a.path(),
        dir_b.path(),
        &TestClock::new(START_MS),
        &TestClock::new(START_MS),
        |me, my_port, other_port, peers| {
            let other = if me == 1 { 2 } else { 1 };
            let users = users.clone();
            let roles = roles.clone();
            let records = records.clone();
            Cluster::new(
                KEY.to_vec(),
                Box::new(|_| Vec::new()),
                Box::new(String::new),
            )
            .with_peers(peers)
            .with_http_port(me, my_port)
            .with_http_port(other, other_port)
            .with_auth(Box::new(move || AuthView {
                users: users.clone(),
                roles: roles.clone(),
                tokens: records.clone(),
            }))
        },
    )
    .await;
    let admin = auth::admin_token(KEY);
    let _ = parquet_stream(
        &b,
        "orders.eu",
        r#"[{"amount":1},{"amount":2}]"#,
        Some(&admin),
    )
    .await;
    let secret_rows: Vec<Value> = (0..5)
        .map(|n| json!({"amount": n, "pad": "x".repeat(120)}))
        .collect();
    let _ = parquet_stream(
        &b,
        "secret",
        &serde_json::to_string(&secret_rows).expect("json"),
        Some(&admin),
    )
    .await;
    let all = call(b.request(Method::GET, "/q?stream=*&agg=count", Some(&admin))).await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    assert_eq!(
        all.body["buckets"][0]["values"]["count"],
        json!(7),
        "{}",
        all.body
    );
    let scoped = call(a.request(Method::GET, "/q?stream=*&agg=count", Some(&token))).await;
    assert_eq!(scoped.status, StatusCode::OK, "{}", scoped.body);
    assert_eq!(
        scoped.body["buckets"][0]["values"]["count"],
        json!(2),
        "{}",
        scoped.body
    );
    assert_eq!(scoped.body["partial"], json!([]), "{}", scoped.body);
    a.stop().await;
    b.stop().await;
}
