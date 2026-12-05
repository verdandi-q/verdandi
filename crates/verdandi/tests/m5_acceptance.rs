// allow: the M5 acceptance shares the c6 harness
#[allow(dead_code)]
mod c6;

#[cfg(feature = "duckdb")]
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

use reqwest::header::{AUTHORIZATION, HeaderMap};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use verdandi_core::auth::admin_token;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn client(timeout: Duration) -> Client {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        format!("Bearer {}", admin_token(c6::KEY.as_bytes()))
            .parse()
            .expect("a header value"),
    );
    Client::builder()
        .timeout(timeout)
        .pool_max_idle_per_host(16)
        .default_headers(headers)
        .build()
        .expect("client")
}

fn hardware() -> String {
    let model = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("model name")
                    .map(|rest| rest.trim_start_matches([':', ' ', '\t']).trim().to_owned())
            })
        })
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "unknown".to_owned());
    let threads = std::thread::available_parallelism()
        .map(|count| count.get().to_string())
        .unwrap_or_else(|_| "unknown".to_owned());
    format!("{model} threads={threads}")
}

fn percentile(samples: &mut [u64], percent: usize) -> u64 {
    samples.sort_unstable();
    samples[(samples.len() * percent).div_ceil(100) - 1]
}

fn summary(samples: &mut [u64]) -> (u64, u64, u64) {
    let max = samples.iter().copied().max().unwrap_or(0);
    let p50 = percentile(samples, 50);
    let p99 = percentile(samples, 99);
    (p50, p99, max)
}

async fn post_until(
    http: &Client,
    url: &str,
    body: &str,
    accepted: &[StatusCode],
    secs: u64,
    retries: &mut usize,
) -> Vec<u8> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let reply = http
            .post(url)
            .header("content-type", "application/json")
            .body(body.to_owned())
            .send()
            .await
            .expect("a publish");
        let status = reply.status();
        let bytes = reply.bytes().await.expect("a publish body");
        if accepted.contains(&status) {
            return bytes.to_vec();
        }
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{url}: {status} {}",
            String::from_utf8_lossy(&bytes)
        );
        *retries += 1;
        assert!(
            Instant::now() < deadline,
            "{url} never accepted a publish in {secs} s: {}",
            String::from_utf8_lossy(&bytes)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn progress_calls(http: &Client, url: &str, count: usize) -> Vec<u64> {
    let mut samples = Vec::with_capacity(count);
    for _ in 0..count {
        let started = Instant::now();
        let reply = http.get(url).send().await.expect("a progress reply");
        assert_eq!(reply.status(), StatusCode::OK, "{url}");
        let _ = reply.bytes().await.expect("a progress body");
        samples.push(started.elapsed().as_millis() as u64);
    }
    samples
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progress_p99_under_100_ms() {
    let _serial = SERIAL.lock().await;
    let mut c = c6::Cluster::new("m5_progress", 3, false).await;
    c.start_staged().await;
    c.wait_members(3, 90).await;
    c.wait_ready(90).await;

    let http = client(Duration::from_secs(8));
    let direct = "http://127.0.0.1:8080";

    let mut ids = Vec::new();
    let mut retries = 0usize;
    for batch in 0..100usize {
        let rows: Vec<Value> = (0..10).map(|n| json!({ "n": batch * 10 + n })).collect();
        let bytes = post_until(
            &http,
            &format!("{}/s/m5.progress", c.lb),
            &serde_json::to_string(&rows).expect("a batch body"),
            &[StatusCode::CREATED],
            60,
            &mut retries,
        )
        .await;
        let body: Value = serde_json::from_slice(&bytes).expect("a JSON body");
        ids.extend(
            body["ids"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|id| id.as_str().map(str::to_owned)),
        );
    }
    assert!(ids.len() >= 1000, "published ids: {}", ids.len());
    eprintln!("progress published ids={} retries={retries}", ids.len());

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let reply = http
            .get(format!("{direct}/s/m5.progress?group=g&limit=100"))
            .send()
            .await
            .expect("a take");
        let status = reply.status();
        let _ = reply.bytes().await.expect("a take body");
        if status == StatusCode::OK {
            break;
        }
        assert_eq!(status, StatusCode::NO_CONTENT, "the take");
        assert!(Instant::now() < deadline, "no node served a take in 60 s");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let mut quiet = progress_calls(&http, &format!("{direct}/g/g"), 1000).await;
    let (p50, p99, max) = summary(&mut quiet);
    eprintln!(
        "progress p99={p99} ms p50={p50} ms max={max} ms nodes=3 hardware={} concurrent_wildcard=false",
        hardware()
    );
    assert!(
        p99 < 100,
        "progress p99={p99} ms p50={p50} ms max={max} ms nodes=3 concurrent_wildcard=false fails the 100 ms gate"
    );

    let stop = Arc::new(AtomicBool::new(false));
    let failures = Arc::new(AtomicUsize::new(0));
    let answers = Arc::new(AtomicUsize::new(0));
    let wildcard = tokio::spawn({
        let http = http.clone();
        let stop = Arc::clone(&stop);
        let failures = Arc::clone(&failures);
        let answers = Arc::clone(&answers);
        async move {
            while !stop.load(Relaxed) {
                let reply = http
                    .get(format!("{direct}/q?stream=*&limit=1000"))
                    .send()
                    .await;
                match reply {
                    Ok(reply) => {
                        let status = reply.status();
                        let _ = reply.bytes().await;
                        if status == StatusCode::OK {
                            answers.fetch_add(1, Relaxed);
                        } else {
                            failures.fetch_add(1, Relaxed);
                        }
                    }
                    Err(_) => {
                        failures.fetch_add(1, Relaxed);
                    }
                }
            }
        }
    });

    let mut loaded = progress_calls(&http, &format!("{direct}/g/g"), 1000).await;
    let (p50, p99, max) = summary(&mut loaded);
    eprintln!(
        "progress p99={p99} ms p50={p50} ms max={max} ms nodes=3 hardware={} concurrent_wildcard=true",
        hardware()
    );
    stop.store(true, Relaxed);
    wildcard.await.expect("the wildcard task");
    let failures = failures.load(Relaxed);
    let answers = answers.load(Relaxed);
    assert!(
        failures == 0,
        "progress p99={p99} ms p50={p50} ms max={max} ms nodes=3 concurrent_wildcard=true had {failures} wildcard failures in {answers} answers"
    );
    assert!(answers > 0, "the wildcard task never answered");
    assert!(
        p99 < 100,
        "progress p99={p99} ms p50={p50} ms max={max} ms nodes=3 concurrent_wildcard=true fails the 100 ms gate"
    );

    c.clean();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wildcard_search_at_ten_thousand_streams() {
    let _serial = SERIAL.lock().await;
    let mut c = c6::Cluster::new("m5_wild", 2, false).await;
    c.start_staged().await;
    c.wait_members(2, 90).await;
    c.wait_ready(90).await;

    let http = client(Duration::from_secs(60));
    let pad = "x".repeat(1024);
    let mut retries = 0usize;
    for chunk in 0..20usize {
        let items: Vec<Value> = (0..500)
            .map(|n| {
                json!({
                    "stream": format!("s{}", chunk * 500 + n),
                    "value": { "pad": &pad },
                })
            })
            .collect();
        let _ = post_until(
            &http,
            &format!("{}/bulk", c.lb),
            &serde_json::to_string(&items).expect("a bulk body"),
            &[StatusCode::OK, StatusCode::CREATED],
            60,
            &mut retries,
        )
        .await;
    }
    eprintln!("wildcard published streams=10000 retries={retries}");

    let mut samples = Vec::with_capacity(100);
    for call in 0..100usize {
        let started = Instant::now();
        let reply = http
            .get("http://127.0.0.1:8080/q?stream=s*&limit=100")
            .send()
            .await
            .expect("a wildcard query");
        assert_eq!(reply.status(), StatusCode::OK, "call {call}");
        let body: Value = serde_json::from_slice(&reply.bytes().await.expect("a query body"))
            .expect("a JSON body");
        let rows = body["messages"].as_array().expect("messages").len();
        assert!(rows <= 100, "call {call}: the first page held {rows} rows");
        samples.push(started.elapsed().as_millis() as u64);
    }

    let (p50, p99, max) = summary(&mut samples);
    eprintln!("wildcard p50={p50} ms p99={p99} ms max={max} ms streams=10000");
    eprintln!("wildcard hardware={}", hardware());
    c.clean();
}

#[cfg(feature = "duckdb")]
const AGREE: &str = "m5.agree";
#[cfg(feature = "duckdb")]
const AGREE_AGGS: &str = "count,sum(value.amount),min(value.amount),max(value.amount)";

#[cfg(feature = "duckdb")]
fn agree_rows(body: &Value) -> BTreeMap<String, Option<i64>> {
    body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|message| {
            let id = message["id"].as_str().expect("a message id").to_owned();
            let amount = message["value"]["amount"].as_i64();
            (id, amount)
        })
        .collect()
}

#[cfg(feature = "duckdb")]
fn agree_expect(
    rows: &BTreeMap<String, Option<i64>>,
    bound: &str,
) -> (u64, i128, Option<i64>, Option<i64>) {
    let mut count = 0u64;
    let mut sum = 0i128;
    let mut min: Option<i64> = None;
    let mut max: Option<i64> = None;
    for (id, amount) in rows {
        if id.as_str() > bound {
            continue;
        }
        count += 1;
        if let Some(value) = amount {
            sum += i128::from(*value);
            min = Some(min.map_or(*value, |current| current.min(*value)));
            max = Some(max.map_or(*value, |current| current.max(*value)));
        }
    }
    (count, sum, min, max)
}

#[cfg(feature = "duckdb")]
fn agree_number(value: &Value) -> i128 {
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

#[cfg(feature = "duckdb")]
fn agree_check(body: &Value, rows: &BTreeMap<String, Option<i64>>, bound: &str, label: &str) {
    let buckets = body["buckets"]
        .as_array()
        .unwrap_or_else(|| panic!("{label}: buckets: {body}"));
    assert_eq!(buckets.len(), 1, "{label}: buckets: {body}");
    let values = &buckets[0]["values"];
    let (count, sum, min, max) = agree_expect(rows, bound);
    assert_eq!(values["count"], json!(count), "{label}: count: {values}");
    assert_eq!(
        agree_number(&values["sum(value.amount)"]),
        sum,
        "{label}: sum: {values}"
    );
    if let Some(min) = min {
        assert_eq!(
            agree_number(&values["min(value.amount)"]),
            i128::from(min),
            "{label}: min: {values}"
        );
    }
    if let Some(max) = max {
        assert_eq!(
            agree_number(&values["max(value.amount)"]),
            i128::from(max),
            "{label}: max: {values}"
        );
    }
}

#[cfg(feature = "duckdb")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_real_nodes_agree_on_a_short_range() {
    let _serial = SERIAL.lock().await;
    let mut c = c6::Cluster::new("m5_agree", 3, false).await;
    c.start_staged().await;
    c.wait_members(3, 90).await;
    c.wait_ready(90).await;

    let http = client(Duration::from_secs(30));
    let batch_one = r#"[{"amount":10,"kind":"a"},{"amount":20,"kind":"b"},{"amount":30,"kind":"a"},{"amount":40,"kind":"b"}]"#;
    let batch_two = r#"[{"amount":50,"kind":"a"},{"amount":60,"kind":"b"},{"amount":70,"kind":"a"},{"amount":80,"kind":"b"}]"#;
    let ips: Vec<String> = c.nodes.iter().map(|node| node.ip.clone()).collect();
    let mut recorded = Vec::new();
    let mut retries = 0usize;
    for body in [batch_one, batch_two] {
        for ip in &ips {
            let bytes = post_until(
                &http,
                &format!("http://{ip}:8080/s/{AGREE}"),
                body,
                &[StatusCode::CREATED, StatusCode::OK],
                120,
                &mut retries,
            )
            .await;
            let reply: Value = serde_json::from_slice(&bytes).expect("a publish body");
            recorded.extend(
                reply["ids"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|id| id.as_str().map(str::to_owned)),
            );
        }
        if body == batch_one {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    let newest = recorded.iter().max().cloned().expect("a recorded id");
    eprintln!(
        "agree published={} newest={newest} retries={retries}",
        recorded.len()
    );

    let started = Instant::now();
    let deadline = started + Duration::from_secs(180);
    let mut last = Vec::new();
    let (rows, expected) = loop {
        last.clear();
        let mut maps = Vec::new();
        for ip in &ips {
            let reply = http
                .get(format!("http://{ip}:8080/q?stream={AGREE}&limit=100"))
                .send()
                .await;
            match reply {
                Ok(reply) => {
                    let status = reply.status();
                    let bytes = reply.bytes().await.expect("a row body");
                    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                    last.push(format!("{ip} rows: {status} {body}"));
                    if status == StatusCode::OK {
                        maps.push(agree_rows(&body));
                    }
                }
                Err(error) => last.push(format!("{ip} rows: {error}")),
            }
        }
        let keys: Vec<Vec<String>> = maps
            .iter()
            .map(|map| map.keys().cloned().collect())
            .collect();
        let agreed = maps.len() == ips.len() && keys.windows(2).all(|pair| pair[0] == pair[1]);
        let mut union = BTreeMap::new();
        if agreed {
            for map in &maps {
                union.extend(map.clone());
            }
        }
        let expected = u64::try_from(union.len()).expect("a row count");
        let mut ready = agreed;
        for ip in &ips {
            let reply = http
                .get(format!(
                    "http://{ip}:8080/q?stream={AGREE}&agg=count&since=-1h"
                ))
                .send()
                .await;
            match reply {
                Ok(reply) => {
                    let status = reply.status();
                    let bytes = reply.bytes().await.expect("an aggregate body");
                    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                    last.push(format!("{ip} agg: {status} {body}"));
                    if status != StatusCode::OK
                        || body["partial"] != json!([])
                        || !body["cost"].as_u64().is_some_and(|cost| cost > 0)
                        || body["buckets"][0]["values"]["count"].as_u64() != Some(expected)
                    {
                        ready = false;
                    }
                }
                Err(error) => {
                    last.push(format!("{ip} agg: {error}"));
                    ready = false;
                }
            }
        }
        if ready {
            break (union, expected);
        }
        assert!(
            Instant::now() < deadline,
            "the aggregate count never matched the row count in 180 s\n{}\n{}",
            last.join("\n"),
            c.logs()
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    eprintln!(
        "agree rows={expected} newest={newest} published={} retries={retries}",
        recorded.len()
    );
    let compacted = started.elapsed();

    let plain_path = format!("/q?stream={AGREE}&agg={AGREE_AGGS}&since=-1h");
    let mut plain = Vec::new();
    for ip in &ips {
        let reply = http
            .get(format!("http://{ip}:8080{plain_path}"))
            .send()
            .await
            .expect("an aggregate query");
        let status = reply.status();
        let bytes = reply.bytes().await.expect("an aggregate body");
        let body: Value = serde_json::from_slice(&bytes).expect("a JSON body");
        assert_eq!(status, StatusCode::OK, "{ip}: {body}");
        plain.push(body);
    }
    for body in &plain {
        assert_eq!(body["partial"], json!([]), "{body}");
    }
    let plain_as_of = plain[0]["asOf"].as_str().expect("an asOf").to_owned();
    for body in &plain {
        assert_eq!(body["asOf"], json!(plain_as_of), "{body}");
        agree_check(body, &rows, &plain_as_of, "no asOf");
    }

    let bound_path = format!("/q?stream={AGREE}&agg={AGREE_AGGS}&since=-1h&asOf={newest}");
    let mut explicit = Vec::new();
    for ip in &ips {
        let reply = http
            .get(format!("http://{ip}:8080{bound_path}"))
            .send()
            .await
            .expect("an aggregate query");
        let status = reply.status();
        let bytes = reply.bytes().await.expect("an aggregate body");
        let body: Value = serde_json::from_slice(&bytes).expect("a JSON body");
        assert_eq!(status, StatusCode::OK, "{ip}: {body}");
        explicit.push(body);
    }
    for body in &explicit {
        assert_eq!(body["aggregate"], json!(true), "{body}");
        assert_eq!(body["partial"], json!([]), "{body}");
        assert_eq!(body["asOf"], json!(plain_as_of), "{body}");
        agree_check(body, &rows, &plain_as_of, "explicit asOf");
    }
    for body in explicit.iter().skip(1) {
        assert_eq!(body["buckets"], explicit[0]["buckets"], "{body}");
        assert_eq!(body["cost"], explicit[0]["cost"], "{body}");
    }

    c.nodes[2].kill9();
    let mut after = Vec::new();
    for ip in &ips[..2] {
        let reply = http
            .get(format!("http://{ip}:8080{bound_path}"))
            .send()
            .await
            .expect("an aggregate query");
        let status = reply.status();
        let bytes = reply.bytes().await.expect("an aggregate body");
        let body: Value = serde_json::from_slice(&bytes).expect("a JSON body");
        assert_eq!(status, StatusCode::OK, "{ip}: {body}");
        after.push(body);
    }
    for body in &after {
        assert_eq!(body["asOf"], json!(plain_as_of), "{body}");
        let partial = body["partial"].as_array().expect("partial");
        assert_eq!(
            partial
                .iter()
                .filter(|part| part["reason"] == "peer")
                .count(),
            1,
            "{body}"
        );
        let peer = partial
            .iter()
            .find(|part| part["reason"] == "peer")
            .expect("a peer partial");
        assert_eq!(peer["count"], json!(1), "{body}");
    }
    assert_eq!(after[0]["buckets"], after[1]["buckets"], "{after:?}");
    assert_eq!(after[0]["cost"], after[1]["cost"], "{after:?}");

    eprintln!(
        "agree compaction={} s nodes=3 rows={expected} newest={newest} as_of={plain_as_of}",
        compacted.as_secs()
    );
    c.clean();
}
