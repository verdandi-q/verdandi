#![cfg(feature = "duckdb")]
// allow: this target uses part of the shared kit
#[allow(dead_code)]
mod kit;

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};

use kit::{Node, Reply, START_MS, call, ids, scratch, start_pair_as, start_trio_as};
use reqwest::header::HeaderMap;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use verdandi_core::ids::MessageId;
use verdandi_http::Cluster;
use verdandi_store::engine::{Error, IDLE_SEAL_MS, Random, TestClock};

const KEY: &[u8; 32] = b"0123456789abcdef0123456789abcdef";
const DAY_MS: u64 = 86_340_000;
const AGGS: &str = "count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount),percentile(value.amount,50),percentile(value.amount,90)";

struct Incarnation(u64);

impl Random for Incarnation {
    fn fill(&mut self, bytes: &mut [u8]) -> Result<(), Error> {
        for (byte, value) in bytes
            .iter_mut()
            .zip(self.0.to_le_bytes().into_iter().cycle())
        {
            *byte = value;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Row {
    id: MessageId,
    amount: i64,
    kind: &'static str,
}

struct Expected {
    count: u64,
    sum: i128,
    min: i64,
    max: i64,
    avg: f64,
    median: f64,
    p90: f64,
}

async fn pair(clock: &TestClock) -> (TempDir, TempDir, Node, Node) {
    let dir_a = scratch();
    let dir_b = scratch();
    let (a, b) = start_pair_as(
        dir_a.path(),
        dir_b.path(),
        clock,
        clock,
        Box::new(Incarnation(1)),
        Box::new(Incarnation(1)),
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

fn day_values(day: usize) -> Vec<(i64, &'static str, i64)> {
    (0..20)
        .map(|index| {
            let amount = 100 + (index as i64) * (index as i64) * 7 + (day as i64) * 10;
            let kind = if index % 2 == 0 { "a" } else { "b" };
            (amount, kind, amount * 2 + day as i64)
        })
        .collect()
}

async fn both(a: &Node, b: &Node, path: &str, body: &str) -> Vec<String> {
    let from_a = call(a.post(path, body.to_owned())).await;
    let from_b = call(b.post(path, body.to_owned())).await;
    assert_eq!(from_a.status, StatusCode::CREATED, "{}", from_a.body);
    assert_eq!(from_b.status, StatusCode::CREATED, "{}", from_b.body);
    let first = ids(&from_a);
    let second = ids(&from_b);
    assert_eq!(first, second, "the two nodes share message ids");
    first
}

async fn publish_day(a: &Node, b: &Node, values: &[(i64, &'static str, i64)]) -> Vec<Row> {
    let body = serde_json::to_string(
        &values
            .iter()
            .map(|(amount, kind, n)| json!({"amount": amount, "kind": kind, "n": n}))
            .collect::<Vec<_>>(),
    )
    .expect("json");
    let published = both(a, b, "/s/s", &body).await;
    published
        .into_iter()
        .zip(values)
        .map(|(id, (amount, kind, _))| Row {
            id: id.parse().expect("an id"),
            amount: *amount,
            kind,
        })
        .collect()
}

async fn compact_after_day(a: &Node, b: &Node, day: usize) {
    let dead = json!([{"amount": 0, "pad": "x".repeat(120)}]).to_string();
    both(a, b, "/s/trash", &dead).await;
    for node in [a, b] {
        let deleted = call(node.delete("/s/trash?confirm=trash")).await;
        assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    }
    let live = json!([{"amount": day as i64 + 1, "pad": "y".repeat(120)}]).to_string();
    both(a, b, "/s/trash", &live).await;
    a.clock.advance(IDLE_SEAL_MS + 1);
    for node in [a, b] {
        node.handle.damage().await.expect("a tick");
        let owned = node.handle.segments().await.expect("segments");
        node.handle
            .lead(owned.into_iter().collect(), u64::MAX)
            .await
            .expect("lead");
        node.handle.led().await.expect("led");
        node.handle.compact().await.expect("a compaction pass");
    }
}

fn query(as_of: MessageId) -> String {
    format!("/q?stream=s&agg={AGGS}&group_by=value.kind&since=-8days&until=now&asOf={as_of}")
}

fn percentile(amounts: &[i64], p: f64) -> f64 {
    let count = amounts.len();
    let rank = p / 100.0 * (count - 1) as f64;
    let lower = rank.floor() as usize;
    let upper = rank.ceil() as usize;
    let low = amounts[lower] as f64;
    if lower == upper {
        return low;
    }
    low + (amounts[upper] as f64 - low) * (rank - lower as f64)
}

fn expected(rows: &[Row]) -> BTreeMap<String, Expected> {
    let mut groups: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for row in rows {
        groups
            .entry(row.kind.to_owned())
            .or_default()
            .push(row.amount);
    }
    groups
        .into_iter()
        .map(|(kind, mut amounts)| {
            amounts.sort_unstable();
            let count = amounts.len();
            let sum: i128 = amounts.iter().map(|value| i128::from(*value)).sum();
            let median = percentile(&amounts, 50.0);
            let min = amounts[0];
            let max = amounts[count - 1];
            let avg = sum as f64 / count as f64;
            let p90 = percentile(&amounts, 90.0);
            (
                kind,
                Expected {
                    count: count as u64,
                    sum,
                    min,
                    max,
                    avg,
                    median,
                    p90,
                },
            )
        })
        .collect()
}

fn number(value: &Value) -> i128 {
    if let Some(value) = value.as_i64() {
        i128::from(value)
    } else if let Some(value) = value.as_u64() {
        i128::from(value)
    } else {
        value
            .as_str()
            .unwrap_or_else(|| panic!("not a number: {value}"))
            .parse()
            .expect("an integer")
    }
}

fn check_buckets(buckets: &Value, rows: &[Row], label: &str) {
    let expected = expected(rows);
    let actual = buckets
        .as_array()
        .unwrap_or_else(|| panic!("{label}: buckets are not an array: {buckets}"));
    assert_eq!(
        actual.len(),
        expected.len(),
        "{label}: bucket count: {buckets}"
    );
    for (kind, want) in &expected {
        let bucket = actual
            .iter()
            .find(|bucket| bucket["group"].as_str() == Some(kind))
            .unwrap_or_else(|| panic!("{label}: no {kind} bucket: {buckets}"));
        let values = &bucket["values"];
        assert_eq!(
            values["count"],
            json!(want.count),
            "{label}: count: {values}"
        );
        assert_eq!(
            number(&values["sum(value.amount)"]),
            want.sum,
            "{label}: sum: {values}"
        );
        assert_eq!(
            values["min(value.amount)"].as_i64(),
            Some(want.min),
            "{label}: min: {values}"
        );
        assert_eq!(
            values["max(value.amount)"].as_i64(),
            Some(want.max),
            "{label}: max: {values}"
        );
        let avg = values["avg(value.amount)"]
            .as_f64()
            .unwrap_or_else(|| panic!("{label}: avg: {values}"));
        assert!(
            (avg - want.avg).abs() <= want.avg.abs() * 1e-9 + 1e-9,
            "{label}: avg {avg} != {}",
            want.avg
        );
        let percentile = values["percentile(value.amount, 50)"]
            .as_f64()
            .unwrap_or_else(|| panic!("{label}: percentile: {values}"));
        assert!(
            (percentile - want.median).abs() <= want.median.abs() * 0.05 + 1e-9,
            "{label}: percentile {percentile} != median {}",
            want.median
        );
        let p90 = values["percentile(value.amount, 90)"]
            .as_f64()
            .unwrap_or_else(|| panic!("{label}: percentile 90: {values}"));
        assert!(
            (p90 - want.p90).abs() <= want.p90.abs() * 0.10 + 1e-9,
            "{label}: percentile 90 {p90} != {}",
            want.p90
        );
    }
}

fn assert_cost(reply: &Reply, label: &str) {
    let cost = reply.body["cost"]
        .as_u64()
        .unwrap_or_else(|| panic!("{label}: cost is not a number: {}", reply.body));
    assert!(cost > 0, "{label}: cost is zero: {}", reply.body);
}

fn segments_at<'a>(
    envelope: &'a Value,
    stream: &str,
    bound: MessageId,
    label: &str,
) -> Vec<(MessageId, &'a Value)> {
    let segments = envelope["segments"]
        .as_array()
        .unwrap_or_else(|| panic!("{label}: segments are not an array: {envelope}"));
    assert!(!segments.is_empty(), "{label}: no segments: {envelope}");
    let mut ordered: Vec<(MessageId, &Value)> = segments
        .iter()
        .map(|segment| {
            assert_eq!(
                segment["stream"],
                json!(stream),
                "{label}: a segment from another stream: {segment}"
            );
            let at: MessageId = segment["asOf"]
                .as_str()
                .expect("a segment asOf")
                .parse()
                .expect("an id");
            assert!(
                at <= bound,
                "{label}: segment asOf {at} is above the request bound {bound}: {segment}"
            );
            (at, segment)
        })
        .collect();
    ordered.sort_by_key(|(at, _)| *at);
    let newest = ordered.last().expect("a segment").0;
    assert_eq!(
        newest, bound,
        "{label}: the segment at the bound is capped at it: newest asOf {newest}, bound {bound}"
    );
    ordered
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn seven_days_of_aggregates_agree_with_the_loop_and_across_nodes() {
    let clock = TestClock::new(START_MS);
    let (_dir_a, _dir_b, a, b) = pair(&clock).await;
    let mut rows = Vec::new();
    let mut last = Vec::new();
    for day in 0..7 {
        let recorded = publish_day(&a, &b, &day_values(day)).await;
        let extra = json!([{"amount": 1_000_000, "kind": "a", "n": 0}]).to_string();
        both(&a, &b, "/s/other", &extra).await;
        if day == 6 {
            last = recorded.clone();
        }
        rows.extend(recorded);
        clock.advance(DAY_MS);
        compact_after_day(&a, &b, day).await;
    }
    b.handle
        .lead(BTreeSet::new(), u64::MAX)
        .await
        .expect("lead");
    assert_eq!(b.handle.led().await.expect("led"), Some(BTreeSet::new()));

    let as_of = rows.last().expect("a record").id;
    let all: Vec<Row> = rows.iter().copied().filter(|row| row.id <= as_of).collect();
    let path = query(as_of);
    let from_a = call(a.get(&path)).await;
    let from_b = call(b.get(&path)).await;
    for reply in [&from_a, &from_b] {
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["aggregate"], json!(true), "{}", reply.body);
        assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
        assert_eq!(
            reply.body["asOf"],
            json!(as_of.to_string()),
            "{}",
            reply.body
        );
        assert_cost(reply, "merged");
        check_buckets(&reply.body["buckets"], &all, "merged");
    }
    assert_eq!(from_a.body, from_b.body, "the two nodes agree");

    let hop = call(a.get(&path).headers(hop_headers(1, &path))).await;
    assert_eq!(hop.status, StatusCode::OK, "{}", hop.body);
    assert_cost(&hop, "merged segments");
    let segments = segments_at(&hop.body, "s", as_of, "merged segments");
    let mut previous: Option<MessageId> = None;
    let mut covered = 0usize;
    for (segment_as_of, segment) in &segments {
        let within: Vec<Row> = all
            .iter()
            .copied()
            .filter(|row| previous.is_none_or(|id| row.id > id) && row.id <= *segment_as_of)
            .collect();
        check_buckets(&segment["buckets"], &within, "segment");
        covered += within.len();
        previous = Some(*segment_as_of);
    }
    assert_eq!(
        covered,
        all.len(),
        "the segment id ranges cover every record"
    );

    let no_bound = format!("/q?stream=s&agg={AGGS}&group_by=value.kind&since=-8days&until=now");
    let no_bound_a = call(a.get(&no_bound)).await;
    let no_bound_b = call(b.get(&no_bound)).await;

    let first = last[0].id;
    let second = last[1].id;
    assert_eq!(first.ms(), second.ms(), "one millisecond");
    assert!(first < second, "two counters");
    let at_first = call(a.get(&query(first))).await;
    let at_second = call(a.get(&query(second))).await;
    assert_eq!(at_first.status, StatusCode::OK, "{}", at_first.body);
    assert_eq!(at_second.status, StatusCode::OK, "{}", at_second.body);
    assert_cost(&at_first, "asOf first");
    assert_cost(&at_second, "asOf second");
    assert_eq!(at_first.body["asOf"], json!(first.to_string()));
    assert_eq!(at_second.body["asOf"], json!(second.to_string()));
    let first_rows: Vec<Row> = rows.iter().copied().filter(|row| row.id <= first).collect();
    let second_rows: Vec<Row> = rows
        .iter()
        .copied()
        .filter(|row| row.id <= second)
        .collect();
    assert!(
        first_rows.iter().all(|row| row.id != second),
        "the second id is above the first bound"
    );
    assert_eq!(second_rows.len(), first_rows.len() + 1);
    check_buckets(&at_first.body["buckets"], &first_rows, "asOf first");
    check_buckets(&at_second.body["buckets"], &second_rows, "asOf second");

    let inside = last[5].id;
    let inside_path = query(inside);
    let inside_reply = call(a.get(&inside_path)).await;
    assert_eq!(inside_reply.status, StatusCode::OK, "{}", inside_reply.body);
    assert_eq!(
        inside_reply.body["aggregate"],
        json!(true),
        "{}",
        inside_reply.body
    );
    assert_eq!(
        inside_reply.body["partial"],
        json!([]),
        "{}",
        inside_reply.body
    );
    assert_eq!(
        inside_reply.body["asOf"],
        json!(inside.to_string()),
        "{}",
        inside_reply.body
    );
    assert_cost(&inside_reply, "asOf inside the day");
    let inside_rows: Vec<Row> = rows
        .iter()
        .copied()
        .filter(|row| row.id <= inside)
        .collect();
    check_buckets(
        &inside_reply.body["buckets"],
        &inside_rows,
        "asOf inside the day",
    );

    let inside_hop = call(a.get(&inside_path).headers(hop_headers(1, &inside_path))).await;
    assert_eq!(inside_hop.status, StatusCode::OK, "{}", inside_hop.body);
    assert_cost(&inside_hop, "asOf inside the day segments");
    let inside_segments = segments_at(&inside_hop.body, "s", inside, "asOf inside the day");
    let mut previous: Option<MessageId> = None;
    let mut covered = 0usize;
    for (segment_as_of, segment) in &inside_segments {
        let within: Vec<Row> = all
            .iter()
            .copied()
            .filter(|row| previous.is_none_or(|id| row.id > id) && row.id <= *segment_as_of)
            .collect();
        check_buckets(&segment["buckets"], &within, "asOf inside the day segment");
        covered += within.len();
        previous = Some(*segment_as_of);
    }
    assert_eq!(
        covered,
        inside_rows.len(),
        "the inside-day segments cover every record below the bound"
    );

    let surviving = from_b.body.clone();
    b.stop().await;
    let after = call(a.get(&path)).await;
    assert_eq!(after.status, StatusCode::OK, "{}", after.body);
    assert_cost(&after, "after the leader stops");
    let partial = after.body["partial"].as_array().expect("partial");
    assert_eq!(partial.len(), 1, "{}", after.body);
    assert_eq!(partial[0]["reason"], json!("peer"), "{}", after.body);
    assert_eq!(partial[0]["count"], json!(1), "{}", after.body);
    check_buckets(&after.body["buckets"], &all, "after the leader stops");
    let mut before = surviving.clone();
    let mut later = after.body.clone();
    before.as_object_mut().expect("an object").remove("partial");
    later.as_object_mut().expect("an object").remove("partial");
    assert_eq!(
        later, before,
        "the surviving node agrees with the pre-stop answer"
    );

    a.stop().await;

    let newest = rows.iter().map(|row| row.id).max().expect("a record");
    for reply in [&no_bound_a, &no_bound_b] {
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["aggregate"], json!(true), "{}", reply.body);
        assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
        assert_eq!(
            reply.body["asOf"],
            json!(newest.to_string()),
            "{}",
            reply.body
        );
        assert_cost(reply, "no asOf");
        check_buckets(&reply.body["buckets"], &rows, "no asOf");
    }
    assert_eq!(
        no_bound_a.body, no_bound_b.body,
        "the two nodes agree without a bound"
    );
}

const FULL_DAY_MS: u64 = 86_400_000;
const SKEWED_AGGS: &str =
    "count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount)";

async fn skewed_pair(clock_a: &TestClock, clock_b: &TestClock) -> (TempDir, TempDir, Node, Node) {
    let dir_a = scratch();
    let dir_b = scratch();
    let (a, b) = start_pair_as(
        dir_a.path(),
        dir_b.path(),
        clock_a,
        clock_b,
        Box::new(Incarnation(2)),
        Box::new(Incarnation(3)),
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

fn four_values(day: usize, shift: i64) -> Vec<(i64, &'static str, i64)> {
    (0..4)
        .map(|index| {
            let amount = 10 + (day as i64) * 4 + index as i64 + shift;
            let kind = if index % 2 == 0 { "a" } else { "b" };
            (amount, kind, amount * 3 + day as i64)
        })
        .collect()
}

async fn publish_rows(node: &Node, stream: &str, values: &[(i64, &'static str, i64)]) -> Vec<Row> {
    let body = serde_json::to_string(
        &values
            .iter()
            .map(|(amount, kind, n)| json!({"amount": amount, "kind": kind, "n": n}))
            .collect::<Vec<_>>(),
    )
    .expect("json");
    let reply = call(node.post(&format!("/s/{stream}"), body)).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    let published = ids(&reply);
    assert_eq!(published.len(), values.len(), "{}", reply.body);
    published
        .into_iter()
        .zip(values)
        .map(|(id, (amount, kind, _))| Row {
            id: id.parse().expect("an id"),
            amount: *amount,
            kind,
        })
        .collect()
}

async fn compact_node(node: &Node, day: usize) {
    let dead = json!([{"amount": 0, "pad": "x".repeat(120)}]).to_string();
    let published = call(node.post("/s/trash", dead)).await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    let deleted = call(node.delete("/s/trash?confirm=trash")).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    let live = json!([{"amount": day as i64 + 1, "pad": "y".repeat(120)}]).to_string();
    let published = call(node.post("/s/trash", live)).await;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.body);
    node.clock.advance(IDLE_SEAL_MS + 1);
    node.handle.damage().await.expect("a tick");
    let owned = node.handle.segments().await.expect("segments");
    node.handle
        .lead(owned.into_iter().collect(), u64::MAX)
        .await
        .expect("lead");
    node.handle.led().await.expect("led");
    node.handle.compact().await.expect("a compaction pass");
}

fn skewed_query(bound: MessageId) -> String {
    format!("/q?stream=s&agg={SKEWED_AGGS}&group_by=value.kind&since=-8days&until=now&asOf={bound}")
}

fn check_skewed(buckets: &Value, rows: &[Row], label: &str) {
    let expected = expected(rows);
    let actual = buckets
        .as_array()
        .unwrap_or_else(|| panic!("{label}: buckets are not an array: {buckets}"));
    assert_eq!(
        actual.len(),
        expected.len(),
        "{label}: bucket count: {buckets}"
    );
    for (kind, want) in &expected {
        let bucket = actual
            .iter()
            .find(|bucket| bucket["group"].as_str() == Some(kind))
            .unwrap_or_else(|| panic!("{label}: no {kind} bucket: {buckets}"));
        let values = &bucket["values"];
        assert_eq!(
            values["count"],
            json!(want.count),
            "{label}: count: {values}"
        );
        assert_eq!(
            number(&values["sum(value.amount)"]),
            want.sum,
            "{label}: sum: {values}"
        );
        assert_eq!(
            values["min(value.amount)"].as_i64(),
            Some(want.min),
            "{label}: min: {values}"
        );
        assert_eq!(
            values["max(value.amount)"].as_i64(),
            Some(want.max),
            "{label}: max: {values}"
        );
        let avg = values["avg(value.amount)"]
            .as_f64()
            .unwrap_or_else(|| panic!("{label}: avg: {values}"));
        assert!(
            (avg - want.avg).abs() <= want.avg.abs() * 1e-9 + 1e-9,
            "{label}: avg {avg} != {}",
            want.avg
        );
    }
}

fn check_segment_ranges(
    envelope: &Value,
    rows: &[Row],
    stream: &str,
    bound: MessageId,
    label: &str,
) {
    let ordered = segments_at(envelope, stream, bound, label);
    let mut previous: Option<MessageId> = None;
    let mut covered = 0usize;
    for (segment_as_of, segment) in &ordered {
        let within: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|row| {
                previous.is_none_or(|id| row.id > id) && row.id <= *segment_as_of && row.id <= bound
            })
            .collect();
        check_skewed(&segment["buckets"], &within, label);
        covered += within.len();
        previous = Some(*segment_as_of);
    }
    let kept = rows.iter().filter(|row| row.id <= bound).count();
    assert_eq!(
        covered, kept,
        "{label}: the segment id ranges cover every record below the bound"
    );
}

async fn trio(clock: &TestClock) -> (TempDir, TempDir, TempDir, Node, Node, Node) {
    let dir_a = scratch();
    let dir_b = scratch();
    let dir_c = scratch();
    let (a, b, c) = start_trio_as(
        dir_a.path(),
        dir_b.path(),
        dir_c.path(),
        clock,
        clock,
        clock,
        Box::new(Incarnation(1)),
        Box::new(Incarnation(2)),
        Box::new(Incarnation(3)),
        |_me, ports, peers| {
            let mut cluster = Cluster::new(
                KEY.to_vec(),
                Box::new(|_| Vec::new()),
                Box::new(String::new),
            )
            .with_peers(peers);
            for (node, port) in ports {
                cluster = cluster.with_http_port(*node, *port);
            }
            cluster
        },
    )
    .await;
    (dir_a, dir_b, dir_c, a, b, c)
}

fn short_query(bound: MessageId) -> String {
    format!("/q?stream=s&agg={SKEWED_AGGS}&group_by=value.kind&since=-8days&until=now&asOf={bound}")
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn three_nodes_agree_on_a_short_range() {
    let clock = TestClock::new(START_MS);
    let (_dir_a, _dir_b, _dir_c, a, b, c) = trio(&clock).await;
    let mut rows_a = Vec::new();
    let mut rows_b = Vec::new();
    let mut rows_c = Vec::new();
    for round in 0..3 {
        rows_a.extend(publish_rows(&a, "s", &four_values(round, 0)).await);
        clock.advance(1);
        rows_b.extend(publish_rows(&b, "s", &four_values(round, 100)).await);
        clock.advance(1);
        rows_c.extend(publish_rows(&c, "s", &four_values(round, 200)).await);
        clock.advance(1);
    }
    clock.advance(IDLE_SEAL_MS + 1);
    for node in [&a, &b, &c] {
        node.handle.damage().await.expect("a tick");
        let owned = node.handle.segments().await.expect("segments");
        node.handle
            .lead(owned.into_iter().collect(), u64::MAX)
            .await
            .expect("lead");
        node.handle.led().await.expect("led");
        node.handle.compact().await.expect("a compaction pass");
    }

    let mut union = rows_a.clone();
    union.extend(rows_b.iter().copied());
    union.extend(rows_c.iter().copied());
    let as_of = union.iter().map(|row| row.id).max().expect("a record");
    let horizon = [&rows_a, &rows_b, &rows_c]
        .into_iter()
        .map(|rows| rows.iter().map(|row| row.id).max().expect("a record"))
        .min()
        .expect("a horizon");
    assert!(
        horizon < as_of,
        "the horizon must be below the request bound"
    );
    let kept: Vec<Row> = union
        .iter()
        .copied()
        .filter(|row| row.id <= horizon)
        .collect();

    let path = short_query(as_of);
    let from_a = call(a.get(&path)).await;
    let from_b = call(b.get(&path)).await;
    let from_c = call(c.get(&path)).await;
    for reply in [&from_a, &from_b, &from_c] {
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["aggregate"], json!(true), "{}", reply.body);
        assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
        assert_eq!(
            reply.body["asOf"],
            json!(horizon.to_string()),
            "{}",
            reply.body
        );
        assert_cost(reply, "trio");
        check_skewed(&reply.body["buckets"], &kept, "trio");
    }
    for (left, right, label) in [
        (&from_a, &from_b, "A and B agree"),
        (&from_a, &from_c, "A and C agree"),
    ] {
        assert_eq!(
            left.body["asOf"], right.body["asOf"],
            "{label}: {}",
            left.body
        );
        assert_eq!(
            left.body["partial"], right.body["partial"],
            "{label}: {}",
            left.body
        );
        assert_eq!(
            left.body["buckets"], right.body["buckets"],
            "{label}: {}",
            left.body
        );
    }

    let rows_path = format!("/q?stream=s&limit=1000&since=-8days&until=now&asOf={as_of}");
    let rows = call(a.get(&rows_path)).await;
    assert_eq!(rows.status, StatusCode::OK, "{}", rows.body);
    assert_eq!(
        rows.body["asOf"],
        json!(horizon.to_string()),
        "{}",
        rows.body
    );
    let mut found: Vec<String> = rows.body["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .filter_map(|message| message["id"].as_str().map(ToOwned::to_owned))
        .collect();
    let mut want: Vec<String> = kept.iter().map(|row| row.id.to_string()).collect();
    found.sort();
    want.sort();
    assert_eq!(found, want, "rows and the aggregate share one horizon");

    c.stop().await;
    let after_a = call(a.get(&path)).await;
    let after_b = call(b.get(&path)).await;
    let mut ab = rows_a.clone();
    ab.extend(rows_b.iter().copied());
    let ab_kept: Vec<Row> = ab.into_iter().filter(|row| row.id <= horizon).collect();
    for reply in [&after_a, &after_b] {
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(
            reply.body["asOf"],
            json!(horizon.to_string()),
            "{}",
            reply.body
        );
        let partial = reply.body["partial"].as_array().expect("partial");
        assert_eq!(partial.len(), 1, "{}", reply.body);
        assert_eq!(partial[0]["reason"], json!("peer"), "{}", reply.body);
        assert_eq!(partial[0]["count"], json!(1), "{}", reply.body);
        check_skewed(&reply.body["buckets"], &ab_kept, "after C stops");
    }

    a.stop().await;
    b.stop().await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn two_clock_skewed_nodes_agree_below_the_as_of_bound() {
    let clock_a = TestClock::new(START_MS);
    let clock_b = TestClock::new(START_MS);
    let (_dir_a, _dir_b, a, b) = skewed_pair(&clock_a, &clock_b).await;
    let mut a_rows = Vec::new();
    let mut b_rows = Vec::new();
    let seal = IDLE_SEAL_MS + 1;
    for day in 0..7 {
        a_rows.extend(publish_rows(&a, "s", &four_values(day, 0)).await);
        b_rows.extend(publish_rows(&b, "s", &four_values(day, 1000)).await);
        a.clock.advance(seal);
        compact_node(&a, day).await;
        b.clock.advance(seal);
        compact_node(&b, day).await;
        if day + 1 < 7 {
            a.clock.advance(FULL_DAY_MS - 2 * seal);
            b.clock.advance(FULL_DAY_MS + 5_000 - 2 * seal);
        }
    }

    let bound = MessageId::new(START_MS + 3 * FULL_DAY_MS + 15_000, u64::MAX, u16::MAX)
        .expect("a bound inside the id range");
    let a_kept: Vec<Row> = a_rows
        .iter()
        .copied()
        .filter(|row| row.id <= bound)
        .collect();
    let b_kept: Vec<Row> = b_rows
        .iter()
        .copied()
        .filter(|row| row.id <= bound)
        .collect();
    let mut union = a_kept.clone();
    union.extend(b_kept.iter().copied());
    assert_eq!(a_kept.len(), 4 * 4, "A contributes days 0..3");
    assert_eq!(b_kept.len(), 4 * 4, "B contributes days 0..3");

    let path = skewed_query(bound);
    let from_a = call(a.get(&path)).await;
    let from_b = call(b.get(&path)).await;
    for reply in [&from_a, &from_b] {
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["aggregate"], json!(true), "{}", reply.body);
        assert_eq!(reply.body["partial"], json!([]), "{}", reply.body);
        assert_eq!(
            reply.body["asOf"],
            json!(bound.to_string()),
            "{}",
            reply.body
        );
        assert_eq!(reply.body["stream"], json!("s"), "{}", reply.body);
        assert_cost(reply, "merged");
        check_skewed(&reply.body["buckets"], &union, "merged");
    }
    assert_eq!(
        from_a.body, from_b.body,
        "the two nodes agree below the bound"
    );

    let a_envelope = call(a.get(&path).headers(hop_headers(1, &path))).await;
    assert_eq!(a_envelope.status, StatusCode::OK, "{}", a_envelope.body);
    assert_cost(&a_envelope, "A segments");
    check_segment_ranges(&a_envelope.body, &a_rows, "s", bound, "A segments");
    let b_envelope = call(b.get(&path).headers(hop_headers(2, &path))).await;
    assert_eq!(b_envelope.status, StatusCode::OK, "{}", b_envelope.body);
    assert_cost(&b_envelope, "B segments");
    check_segment_ranges(&b_envelope.body, &b_rows, "s", bound, "B segments");

    b.stop().await;
    let after = call(a.get(&path)).await;
    assert_eq!(after.status, StatusCode::OK, "{}", after.body);
    assert_cost(&after, "after B stops");
    assert_eq!(
        after.body["asOf"],
        json!(bound.to_string()),
        "{}",
        after.body
    );
    let partial = after.body["partial"].as_array().expect("partial");
    assert_eq!(partial.len(), 1, "{}", after.body);
    assert_eq!(partial[0]["reason"], json!("peer"), "{}", after.body);
    assert_eq!(partial[0]["count"], json!(1), "{}", after.body);
    check_skewed(&after.body["buckets"], &a_kept, "after B stops");

    a.stop().await;
}
