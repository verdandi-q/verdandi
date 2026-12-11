#![cfg(feature = "duckdb")]
// allow: this target uses part of the shared kit
#[allow(dead_code)]
mod kit;

use std::time::Instant;

use kit::{Node, START_MS, call, scratch, start_trio_as};
use reqwest::StatusCode;
use serde_json::json;
use tempfile::TempDir;
use verdandi_http::Cluster;
use verdandi_store::engine::{Error, IDLE_SEAL_MS, Random, TestClock};

const KEY: &[u8; 32] = b"0123456789abcdef0123456789abcdef";
const STREAMS: usize = 1_500;
const PER_STREAM: usize = 2;
const AGGS: &str = "count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount)";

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

async fn publish(node: &Node, stream: &str) -> usize {
    let body = serde_json::to_string(
        &(0..PER_STREAM)
            .map(|index| json!({"amount": index + 1, "n": index}))
            .collect::<Vec<_>>(),
    )
    .expect("json");
    let reply = call(node.post(&format!("/s/{stream}"), body)).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    reply.body["ids"].as_array().expect("ids").len()
}

fn wildcard() -> String {
    format!("/q?stream=*&agg={AGGS}&since=-8days&until=now")
}

#[tokio::test]
async fn three_nodes_answer_a_wildcard_over_a_thousand_streams_complete() {
    let clock = TestClock::new(START_MS);
    let (_dir_a, _dir_b, _dir_c, a, b, c) = trio(&clock).await;

    let mut published = 0usize;
    for index in 0..STREAMS {
        published += publish(&a, &format!("s{index}")).await;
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

    let mut pairs = 0usize;
    for index in 0..STREAMS {
        pairs += a
            .handle
            .parquet_files(format!("s{index}"))
            .await
            .expect("files")
            .len();
    }
    assert!(
        pairs >= STREAMS,
        "node A owns {pairs} (stream, segment) pairs, expected at least {STREAMS}"
    );

    let path = wildcard();
    let mut answers = Vec::new();
    for (name, node) in [("A", &a), ("B", &b), ("C", &c)] {
        let started = Instant::now();
        let reply = call(node.get(&path)).await;
        answers.push((name, reply, started.elapsed()));
    }

    let mut problems = Vec::new();
    for (name, reply, elapsed) in &answers {
        let took = elapsed.as_secs_f64();
        if reply.status != StatusCode::OK {
            problems.push(format!(
                "{name}: {} after {took:.2}s: {}",
                reply.status, reply.body
            ));
            continue;
        }
        let partial = reply.body["partial"].as_array().expect("partial");
        if !partial.is_empty() {
            problems.push(format!("{name}: partial after {took:.2}s: {partial:?}"));
        }
        let count = reply.body["buckets"][0]["values"]["count"]
            .as_u64()
            .unwrap_or_else(|| panic!("{name}: no count after {took:.2}s: {}", reply.body));
        if count != published as u64 {
            problems.push(format!(
                "{name}: count {count} != {published} published rows after {took:.2}s: {partial:?}"
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "the wildcard aggregate was not complete on every healthy node:\n{}",
        problems.join("\n")
    );

    a.stop().await;
    b.stop().await;
    c.stop().await;
}
