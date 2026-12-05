// allow: each test target uses a part of the shared kit
#[allow(dead_code)]
mod kit;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use kit::{Node, Reply, START_MS, boot, call, ids, refused, scratch, start_cluster};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use verdandi_core::auth::{self, Grant, Pattern, Permission, Role, TokenRecord, User};
use verdandi_http::{AuthView, Cluster, Peers};
use verdandi_store::engine::TestClock;

#[cfg(feature = "duckdb")]
use verdandi_store::engine::IDLE_SEAL_MS;

const KEY: &[u8; 32] = b"0123456789abcdef0123456789abcdef";

fn enc(text: &str) -> String {
    url::form_urlencoded::byte_serialize(text.as_bytes()).collect()
}

async fn graphql(node: &Node, query: &str) -> Reply {
    call(
        node.post("/graphql", json!({"query": query}).to_string())
            .header("content-type", "application/json"),
    )
    .await
}

async fn graphql_as(node: &Node, token: &str, query: &str) -> Reply {
    call(
        node.request(Method::POST, "/graphql", Some(token))
            .header("content-type", "application/json")
            .body(json!({"query": query}).to_string()),
    )
    .await
}

fn page_ids(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|message| message["id"].as_str().expect("an id").to_owned())
        .collect()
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

fn auth_cluster(users: Vec<User>, roles: Vec<Role>, tokens: Vec<TokenRecord>) -> Cluster {
    Cluster::new(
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
        tokens: tokens.clone(),
    }))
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

#[tokio::test]
async fn the_explorer_is_open_and_points_at_the_graphql_route() {
    let (_dir, node) = boot().await;
    let response = node.get("/graphql").send().await.expect("send");
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    assert!(content_type.starts_with("text/html"), "{content_type}");
    let body = response.text().await.expect("body");
    assert!(body.contains("GraphQL"), "{body}");
    assert!(body.contains("/graphql"), "{body}");
    node.stop().await;
}

#[tokio::test]
async fn search_matches_the_rest_search_in_order_as_of_cost_and_partial() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1,2,3]")).await);
    let rest = call(node.get("/q?stream=s&limit=100")).await;
    assert_eq!(rest.status, StatusCode::OK, "{}", rest.body);
    let reply = graphql(
        &node,
        r#"{ search(stream: "s") { messages { id stream at } asOf cost partial { reason count } } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let page = &reply.body["data"]["search"];
    assert_eq!(page_ids(page), published);
    assert_eq!(page["asOf"], rest.body["asOf"]);
    assert_eq!(page["cost"], rest.body["cost"]);
    assert_eq!(page["partial"], rest.body["partial"]);
    node.stop().await;
}

#[tokio::test]
async fn a_filter_and_a_window_match_the_rest_search() {
    let (_dir, node) = boot().await;
    let first = ids(&call(node.post("/s/s", r#"{"amount":50}"#)).await);
    node.clock.advance(1_000);
    let second = ids(&call(node.post("/s/s", r#"{"amount":150}"#)).await);
    node.clock.advance(1_000);
    let third = ids(&call(node.post("/s/s", r#"{"amount":250}"#)).await);
    let since = first[0].clone();
    let until = third[0].clone();
    let path = format!(
        "/q?stream=s&where={}&since={}&until={}",
        enc("value.amount > 100"),
        enc(&since),
        enc(&until)
    );
    let rest = call(node.get(&path)).await;
    assert_eq!(rest.status, StatusCode::OK, "{}", rest.body);
    let query = format!(
        r#"{{ search(stream: "s", where: "value.amount > 100", since: "{since}", until: "{until}") {{ messages {{ id }} }} }}"#
    );
    let reply = graphql(&node, &query).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(
        page_ids(&reply.body["data"]["search"]),
        page_ids(&rest.body)
    );
    assert_eq!(page_ids(&rest.body), [second[0].clone(), third[0].clone()]);
    node.stop().await;
}

#[tokio::test]
async fn progress_matches_the_group_stats() {
    let (_dir, node) = boot().await;
    ids(&call(node.post("/s/s", "[1,2,3]")).await);
    node.clock.advance(5_000);
    let taken = call(node.get("/s/s?group=g&limit=2")).await;
    assert_eq!(taken.status, StatusCode::OK, "{}", taken.body);
    let stats = call(node.get("/g/g")).await;
    assert_eq!(stats.status, StatusCode::OK, "{}", stats.body);
    let reply = graphql(
        &node,
        r#"{ progress(group: "g") { pending inFlight dead oldestAgeS drainRate desiredConsumers provisional where push token } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let progress = &reply.body["data"]["progress"];
    for (rest, graphql) in [
        ("pending", "pending"),
        ("in_flight", "inFlight"),
        ("dead", "dead"),
        ("oldest_age_s", "oldestAgeS"),
        ("drain_rate", "drainRate"),
        ("desired_consumers", "desiredConsumers"),
        ("provisional", "provisional"),
        ("where", "where"),
        ("push", "push"),
        ("token", "token"),
    ] {
        assert_eq!(progress[graphql], stats.body[rest], "{rest}");
    }
    node.stop().await;
}

#[tokio::test]
async fn a_scoped_token_sees_only_its_granted_stream_and_hides_the_rest() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let cluster = auth_cluster(
        vec![user("alice", &["reader"])],
        vec![role("reader", vec![grant(Permission::Read, "orders*")])],
        vec![record],
    );
    let dir = scratch();
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    let admin = auth::admin_token(KEY);
    let order = ids(&call(
        node.request(Method::POST, "/s/orders.a", Some(&admin))
            .body(r#"{"a":1}"#),
    )
    .await);
    ids(&call(
        node.request(Method::POST, "/s/secret", Some(&admin))
            .body(r#"{"a":2}"#),
    )
    .await);
    let all = graphql_as(
        &node,
        &token,
        r#"{ search(stream: "orders*") { messages { id stream } } }"#,
    )
    .await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    let page = &all.body["data"]["search"];
    assert_eq!(page_ids(page), order, "{}", all.body);
    assert!(
        page["messages"]
            .as_array()
            .expect("messages")
            .iter()
            .all(|message| message["stream"]
                .as_str()
                .is_some_and(|stream| stream.starts_with("orders"))),
        "{}",
        all.body
    );
    let hidden = graphql_as(
        &node,
        &token,
        r#"{ search(stream: "secret") { messages { id } } }"#,
    )
    .await;
    assert_eq!(hidden.status, StatusCode::OK, "{}", hidden.body);
    let errors = hidden.body["errors"].as_array().expect("errors");
    assert_eq!(errors.len(), 1, "{}", hidden.body);
    let rest = call(node.request(Method::GET, "/q?stream=secret", Some(&token))).await;
    refused(&rest, StatusCode::NOT_FOUND);
    assert_eq!(
        errors[0]["message"].as_str(),
        rest.body["error"].as_str(),
        "{}",
        hidden.body
    );
    assert_eq!(errors[0]["extensions"]["status"], json!(404));
    assert!(
        errors[0]["extensions"]["next"].is_string(),
        "{}",
        hidden.body
    );
    node.stop().await;
}

#[tokio::test]
async fn a_scoped_token_cannot_read_another_groups_progress() {
    let (token, record) = token(
        "a1b2c3d4e5f60708",
        b"0123456789abcdef01234567",
        "alice",
        vec![],
    );
    let cluster = auth_cluster(
        vec![user("alice", &["reader"])],
        vec![role("reader", vec![grant(Permission::Read, "orders*")])],
        vec![record],
    );
    let dir = scratch();
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    let admin = auth::admin_token(KEY);
    ids(&call(
        node.request(Method::POST, "/s/secret", Some(&admin))
            .body(r#"{"a":1}"#),
    )
    .await);
    let taken =
        call(node.request(Method::GET, "/s/secret?group=secret&limit=1", Some(&admin))).await;
    assert_eq!(taken.status, StatusCode::OK, "{}", taken.body);
    let admin_stats = call(node.request(Method::GET, "/g/secret", Some(&admin))).await;
    assert_eq!(admin_stats.status, StatusCode::OK, "{}", admin_stats.body);
    let rest = call(node.request(Method::GET, "/g/secret", Some(&token))).await;
    refused(&rest, StatusCode::NOT_FOUND);
    let reply = graphql_as(
        &node,
        &token,
        r#"{ progress(group: "secret") { pending } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let errors = reply.body["errors"].as_array().expect("errors");
    assert_eq!(errors.len(), 1, "{}", reply.body);
    assert_eq!(
        errors[0]["message"].as_str(),
        rest.body["error"].as_str(),
        "{}",
        reply.body
    );
    assert_eq!(errors[0]["extensions"]["status"], json!(404));
    node.stop().await;
}

#[tokio::test]
async fn a_binary_value_keeps_its_base64_in_graphql() {
    let (_dir, node) = boot().await;
    let published = ids(&call(
        node.post("/s/bin", vec![0xff_u8, 0xfe])
            .header("content-type", "application/octet-stream"),
    )
    .await);
    let rest = call(node.get("/q?stream=bin&limit=100")).await;
    assert_eq!(rest.status, StatusCode::OK, "{}", rest.body);
    assert_eq!(page_ids(&rest.body), published, "{}", rest.body);
    let base64 = rest.body["messages"][0]["value_base64"]
        .as_str()
        .unwrap_or_else(|| panic!("no value_base64: {}", rest.body));
    assert_eq!(base64, "//4=");
    let reply = graphql(
        &node,
        r#"{ search(stream: "bin") { messages { id valueBase64 } } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let messages = reply.body["data"]["search"]["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("no messages: {}", reply.body));
    assert_eq!(messages[0]["id"].as_str(), Some(published[0].as_str()));
    assert_eq!(
        messages[0]["valueBase64"].as_str(),
        Some(base64),
        "{}",
        reply.body
    );
    node.stop().await;
}

#[tokio::test]
async fn a_body_over_64_kib_is_refused_before_the_query_runs() {
    let (_dir, node) = boot().await;
    let body = json!({"query": "{ __typename }", "pad": "x".repeat(64 * 1024)}).to_string();
    assert!(body.len() > 64 * 1024, "{}", body.len());
    let reply = call(
        node.post("/graphql", body)
            .header("content-type", "application/json"),
    )
    .await;
    assert_eq!(
        reply.status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        String::from_utf8_lossy(&reply.bytes)
    );
    let normal = graphql(&node, "{ __typename }").await;
    assert_eq!(normal.status, StatusCode::OK, "{}", normal.body);
    assert_eq!(normal.body["data"]["__typename"], "Query");
    node.stop().await;
}

#[tokio::test]
async fn two_large_searches_are_over_the_complexity_budget() {
    let (_dir, node) = boot().await;
    ids(&call(node.post("/s/s", "[1,2,3]")).await);
    let reply = graphql(
        &node,
        r#"{ a: search(stream: "s", limit: 10000) { messages { id } } b: search(stream: "s", limit: 10000) { messages { id } } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let errors = reply.body["errors"]
        .as_array()
        .unwrap_or_else(|| panic!("no errors: {}", reply.body));
    let message = errors[0]["message"].as_str().expect("a message");
    assert!(
        message.to_ascii_lowercase().contains("complex"),
        "{message}"
    );
    node.stop().await;
}

#[tokio::test]
async fn one_large_search_stays_under_the_complexity_budget() {
    let (_dir, node) = boot().await;
    let published = ids(&call(node.post("/s/s", "[1,2,3]")).await);
    let reply = graphql(
        &node,
        r#"{ search(stream: "s", limit: 10000) { messages { id } } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert!(reply.body["errors"].is_null(), "{}", reply.body);
    assert_eq!(page_ids(&reply.body["data"]["search"]), published);
    node.stop().await;
}

#[tokio::test]
async fn a_post_needs_a_token_and_an_admin_query_answers() {
    let (_, record) = token(
        "a1b2c3d4e5f60708",
        b"0123456789abcdef01234567",
        "alice",
        vec![],
    );
    let cluster = auth_cluster(
        vec![user("alice", &["reader"])],
        vec![role("reader", vec![grant(Permission::Read, "orders*")])],
        vec![record],
    );
    let dir = scratch();
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    let denied = call(
        node.post("/graphql", json!({"query": "{ __typename }"}).to_string())
            .header("content-type", "application/json"),
    )
    .await;
    refused(&denied, StatusCode::UNAUTHORIZED);
    let admin = auth::admin_token(KEY);
    let allowed = graphql_as(&node, &admin, "{ __typename }").await;
    assert_eq!(allowed.status, StatusCode::OK, "{}", allowed.body);
    assert_eq!(allowed.body["data"]["__typename"], "Query");
    node.stop().await;
}

#[tokio::test]
async fn a_query_over_the_complexity_limit_is_a_graphql_error() {
    let (_dir, node) = boot().await;
    let mut query = String::from("{");
    for index in 0..400 {
        query.push_str(&format!(
            r#"a{index}: search(stream: "s") {{ messages {{ id }} }} "#
        ));
    }
    query.push('}');
    let reply = graphql(&node, &query).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let errors = reply.body["errors"].as_array().unwrap_or_else(|| {
        panic!(
            "no errors; data keys {:?}",
            reply.body["data"].as_object().map(|data| data.len())
        )
    });
    let message = errors[0]["message"].as_str().expect("a message");
    assert!(
        message.to_ascii_lowercase().contains("complex"),
        "{message}"
    );
    node.stop().await;
}

#[tokio::test]
async fn a_bad_query_is_a_200_with_an_errors_array() {
    let (_dir, node) = boot().await;
    let reply = graphql(&node, "{ nope }").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert!(
        reply.body["errors"]
            .as_array()
            .is_some_and(|errors| !errors.is_empty()),
        "{}",
        reply.body
    );
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_matches_the_rest_aggregate() {
    let (_dir, node) = boot().await;
    parquet_stream(
        &node,
        "s",
        r#"[{"amount":1,"kind":"a"},{"amount":2,"kind":"a"},{"amount":5,"kind":"b"},{"amount":10,"kind":"b"}]"#,
        None,
    )
    .await;
    let path = "/q?stream=s&agg=count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount)&group_by=value.kind";
    let rest = call(node.get(path)).await;
    assert_eq!(rest.status, StatusCode::OK, "{}", rest.body);
    let reply = graphql(
        &node,
        r#"{ aggregate(stream: "s", agg: "count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount)", groupBy: "value.kind") { stream asOf cost partial { reason count } buckets { group values } } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let page = &reply.body["data"]["aggregate"];
    for field in ["stream", "asOf", "cost", "partial"] {
        assert_eq!(page[field], rest.body[field], "{field}: {}", reply.body);
    }
    assert_eq!(page["buckets"], rest.body["buckets"], "{}", reply.body);
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn an_aggregate_percentile_matches_the_rest_aggregate() {
    let (_dir, node) = boot().await;
    parquet_stream(
        &node,
        "s",
        r#"[{"amount":1,"kind":"a"},{"amount":2,"kind":"a"},{"amount":5,"kind":"b"},{"amount":10,"kind":"b"}]"#,
        None,
    )
    .await;
    let agg = "count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount),percentile(value.amount,50)";
    let path = format!("/q?stream=s&agg={agg}&group_by=value.kind");
    let rest = call(node.get(&path)).await;
    assert_eq!(rest.status, StatusCode::OK, "{}", rest.body);
    let reply = graphql(
        &node,
        &format!(
            r#"{{ aggregate(stream: "s", agg: "{agg}", groupBy: "value.kind") {{ stream asOf cost partial {{ reason count }} buckets {{ group values }} }} }}"#
        ),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let page = &reply.body["data"]["aggregate"];
    for field in ["stream", "asOf", "cost", "partial"] {
        assert_eq!(page[field], rest.body[field], "{field}: {}", reply.body);
    }
    let rest_buckets = rest.body["buckets"].as_array().expect("buckets");
    let page_buckets = page["buckets"].as_array().expect("buckets");
    assert_eq!(page_buckets.len(), rest_buckets.len(), "{}", reply.body);
    for rest_bucket in rest_buckets {
        let group = rest_bucket["group"].clone();
        let page_bucket = page_buckets
            .iter()
            .find(|bucket| bucket["group"] == group)
            .unwrap_or_else(|| panic!("no bucket for {group}: {}", reply.body));
        for key in [
            "count",
            "sum(value.amount)",
            "min(value.amount)",
            "max(value.amount)",
            "avg(value.amount)",
        ] {
            assert_eq!(
                page_bucket["values"][key], rest_bucket["values"][key],
                "{key}: {}",
                reply.body
            );
        }
        let rest_percentile = rest_bucket["values"]["percentile(value.amount, 50)"]
            .as_f64()
            .expect("a percentile");
        let page_percentile = page_bucket["values"]["percentile(value.amount, 50)"]
            .as_f64()
            .expect("a percentile");
        assert!(
            (page_percentile - rest_percentile).abs() <= rest_percentile.abs() * 0.01 + 1e-9,
            "{} {}",
            page_percentile,
            rest_percentile
        );
    }
    node.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn a_scoped_token_aggregate_cannot_read_a_hidden_stream() {
    let secret = b"0123456789abcdef01234567";
    let (token, record) = token("a1b2c3d4e5f60708", secret, "alice", vec![]);
    let cluster = auth_cluster(
        vec![user("alice", &["reader"])],
        vec![role("reader", vec![grant(Permission::Read, "orders*")])],
        vec![record],
    );
    let dir = scratch();
    let node = start_cluster(
        dir.path(),
        &TestClock::new(START_MS),
        Some(Arc::new(cluster)),
    )
    .await;
    let admin = auth::admin_token(KEY);
    ids(&call(
        node.request(Method::POST, "/s/orders.a", Some(&admin))
            .body(r#"[{"amount":1},{"amount":2}]"#),
    )
    .await);
    ids(&call(
        node.request(Method::POST, "/s/secret", Some(&admin))
            .body(r#"[{"amount":9},{"amount":9},{"amount":9}]"#),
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
    let all = graphql_as(
        &node,
        &token,
        r#"{ aggregate(stream: "orders*", agg: "count") { stream buckets { group values } } }"#,
    )
    .await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    let page = &all.body["data"]["aggregate"];
    let buckets = page["buckets"].as_array().expect("buckets");
    assert_eq!(buckets.len(), 1, "{}", all.body);
    assert_eq!(buckets[0]["values"]["count"], json!(2), "{}", all.body);
    let hidden = graphql_as(
        &node,
        &token,
        r#"{ aggregate(stream: "secret", agg: "count") { stream } }"#,
    )
    .await;
    assert_eq!(hidden.status, StatusCode::OK, "{}", hidden.body);
    let errors = hidden.body["errors"].as_array().expect("errors");
    assert_eq!(errors.len(), 1, "{}", hidden.body);
    let rest = call(node.request(Method::GET, "/q?stream=secret&agg=count", Some(&token))).await;
    refused(&rest, StatusCode::NOT_FOUND);
    assert_eq!(
        errors[0]["message"].as_str(),
        rest.body["error"].as_str(),
        "{}",
        hidden.body
    );
    assert_eq!(errors[0]["extensions"]["status"], json!(404));
    node.stop().await;
}

#[cfg(not(feature = "duckdb"))]
#[tokio::test]
async fn an_aggregate_without_the_feature_is_a_graphql_error() {
    let (_dir, node) = boot().await;
    let reply = graphql(
        &node,
        r#"{ aggregate(stream: "s", agg: "count") { stream } }"#,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let errors = reply.body["errors"].as_array().expect("errors");
    assert_eq!(errors.len(), 1, "{}", reply.body);
    assert_eq!(
        errors[0]["extensions"]["status"],
        json!(503),
        "{}",
        reply.body
    );
    assert_eq!(
        errors[0]["message"],
        json!("this build has no query engine"),
        "{}",
        reply.body
    );
    node.stop().await;
}
