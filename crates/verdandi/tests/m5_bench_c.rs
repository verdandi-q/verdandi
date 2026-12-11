// allow: the Benchmark C harness shares the c6 cluster helper
#[allow(dead_code)]
mod c6;

use std::collections::BTreeSet;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::header::{AUTHORIZATION, HeaderMap};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio::time::sleep;
use verdandi_core::auth::admin_token;

const STREAMS: usize = 1000;
const TASKS: usize = 8;
const ROWS_URL: &str = "http://127.0.0.1:8080/q?stream=b*&limit=1000";
const AGG_URL: &str = "http://127.0.0.1:8080/q?stream=b*&agg=count,sum(value.amount)&since=-1h";
const SEED_CHECK: &str = "http://127.0.0.1:8080/q?stream=b*&agg=count&since=-1h";

#[derive(Debug)]
struct Run {
    published: u64,
    acked: u64,
    elapsed: Duration,
    rows: u64,
    aggs: u64,
    agg_times: Vec<Duration>,
    agg_partial: BTreeSet<String>,
    row_error: String,
    agg_error: String,
}

impl Run {
    fn published_rate(&self) -> f64 {
        self.published as f64 / self.elapsed.as_secs_f64()
    }

    fn acked_rate(&self) -> f64 {
        self.acked as f64 / self.elapsed.as_secs_f64()
    }
}

fn admin_client() -> Client {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        format!("Bearer {}", admin_token(c6::KEY.as_bytes()))
            .parse()
            .expect("a header value"),
    );
    Client::builder()
        .timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(64)
        .default_headers(headers)
        .build()
        .expect("client")
}

async fn publisher(
    http: Client,
    lb: String,
    shard: usize,
    stop: Arc<AtomicBool>,
    published: Arc<AtomicU64>,
) {
    let pad = "x".repeat(1000);
    let mut seq = 0u64;
    let mut n = shard;
    while !stop.load(Relaxed) {
        let mut items = Vec::with_capacity(10);
        for _ in 0..10 {
            seq += 1;
            items.push(json!({
                "stream": format!("b{n}"),
                "value": { "pad": &pad, "n": seq, "amount": seq % 1000 },
            }));
            n = (n + TASKS) % STREAMS;
        }
        let reply = http
            .post(format!("{lb}/bulk"))
            .body(Value::Array(items).to_string())
            .send()
            .await;
        match reply {
            Ok(reply) => {
                let ok = matches!(reply.status(), StatusCode::OK | StatusCode::CREATED);
                let _ = reply.bytes().await;
                if ok {
                    published.fetch_add(10, Relaxed);
                } else {
                    sleep(Duration::from_millis(20)).await;
                }
            }
            Err(_) => sleep(Duration::from_millis(20)).await,
        }
    }
}

async fn consumer(
    http: Client,
    lb: String,
    shard: usize,
    stop: Arc<AtomicBool>,
    acked: Arc<AtomicU64>,
) {
    let mut n = shard;
    while !stop.load(Relaxed) {
        let stream = n;
        n = (n + TASKS) % STREAMS;
        let reply = http
            .get(format!("{lb}/s/b{stream}?group=g&limit=100&lease=30"))
            .send()
            .await;
        let Ok(reply) = reply else {
            sleep(Duration::from_millis(20)).await;
            continue;
        };
        match reply.status() {
            StatusCode::OK => {
                let Ok(bytes) = reply.bytes().await else {
                    sleep(Duration::from_millis(20)).await;
                    continue;
                };
                let Ok(body) = serde_json::from_slice::<Value>(&bytes) else {
                    sleep(Duration::from_millis(20)).await;
                    continue;
                };
                let Some(receipt) = body["receipt"].as_str() else {
                    continue;
                };
                let ids: Vec<&str> = body["messages"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|message| message["id"].as_str())
                    .collect();
                if ids.is_empty() {
                    sleep(Duration::from_millis(5)).await;
                    continue;
                }
                let settle = http
                    .post(format!("{lb}/r/{receipt}"))
                    .body(json!({ "ack": ids }).to_string())
                    .send()
                    .await;
                match settle {
                    Ok(settle) => {
                        let ok = settle.status() == StatusCode::OK;
                        let _ = settle.bytes().await;
                        if ok {
                            acked.fetch_add(ids.len() as u64, Relaxed);
                        } else {
                            sleep(Duration::from_millis(20)).await;
                        }
                    }
                    Err(_) => sleep(Duration::from_millis(20)).await,
                }
            }
            StatusCode::NO_CONTENT => {
                let _ = reply.bytes().await;
                sleep(Duration::from_millis(5)).await;
            }
            _ => {
                let _ = reply.bytes().await;
                sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

async fn quarry(
    http: Client,
    url: String,
    stop: Arc<AtomicBool>,
    answered: Arc<AtomicU64>,
    last: Arc<Mutex<String>>,
    partials: Option<Arc<Mutex<BTreeSet<String>>>>,
    times: Option<Arc<Mutex<Vec<Duration>>>>,
) {
    while !stop.load(Relaxed) {
        let started = Instant::now();
        let reply = http.get(&url).send().await;
        let elapsed = started.elapsed();
        match reply {
            Ok(reply) => {
                let status = reply.status();
                match reply.bytes().await {
                    Ok(bytes) => {
                        if status == StatusCode::OK {
                            let mut counted = true;
                            if let Some(partials) = &partials {
                                match serde_json::from_slice::<Value>(&bytes) {
                                    Ok(body) => {
                                        partials.lock().unwrap().extend(truncated(&body));
                                    }
                                    Err(error) => {
                                        *last.lock().unwrap() =
                                            format!("unreadable aggregate body: {error}");
                                        counted = false;
                                    }
                                }
                            }
                            if counted {
                                answered.fetch_add(1, Relaxed);
                                if let Some(times) = &times {
                                    times.lock().unwrap().push(elapsed);
                                }
                            }
                        } else {
                            *last.lock().unwrap() =
                                format!("{status} {}", String::from_utf8_lossy(&bytes));
                        }
                    }
                    Err(error) => *last.lock().unwrap() = error.to_string(),
                }
            }
            Err(error) => *last.lock().unwrap() = error.to_string(),
        }
        let target = next_start(started, Instant::now());
        sleep(target.saturating_duration_since(Instant::now())).await;
    }
}

async fn load(c: &c6::Cluster, http: &Client, secs: u64, queries: bool) -> Run {
    let published = Arc::new(AtomicU64::new(0));
    let acked = Arc::new(AtomicU64::new(0));
    let rows = Arc::new(AtomicU64::new(0));
    let aggs = Arc::new(AtomicU64::new(0));
    let agg_times = Arc::new(Mutex::new(Vec::new()));
    let agg_partial = Arc::new(Mutex::new(BTreeSet::new()));
    let row_error = Arc::new(Mutex::new(String::new()));
    let agg_error = Arc::new(Mutex::new(String::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for shard in 0..TASKS {
        tasks.push(tokio::spawn(publisher(
            http.clone(),
            c.lb.clone(),
            shard,
            stop.clone(),
            published.clone(),
        )));
    }
    for shard in 0..TASKS {
        tasks.push(tokio::spawn(consumer(
            http.clone(),
            c.lb.clone(),
            shard,
            stop.clone(),
            acked.clone(),
        )));
    }
    if queries {
        tasks.push(tokio::spawn(quarry(
            http.clone(),
            ROWS_URL.to_owned(),
            stop.clone(),
            rows.clone(),
            row_error.clone(),
            None,
            None,
        )));
        tasks.push(tokio::spawn(quarry(
            http.clone(),
            AGG_URL.to_owned(),
            stop.clone(),
            aggs.clone(),
            agg_error.clone(),
            Some(agg_partial.clone()),
            Some(agg_times.clone()),
        )));
    }
    sleep(Duration::from_secs(secs)).await;
    stop.store(true, Relaxed);
    for task in tasks {
        task.await.expect("a load task");
    }
    Run {
        published: published.load(Relaxed),
        acked: acked.load(Relaxed),
        elapsed: started.elapsed(),
        rows: rows.load(Relaxed),
        aggs: aggs.load(Relaxed),
        agg_times: agg_times.lock().unwrap().clone(),
        agg_partial: agg_partial.lock().unwrap().clone(),
        row_error: row_error.lock().unwrap().clone(),
        agg_error: agg_error.lock().unwrap().clone(),
    }
}

fn clip(text: &str) -> String {
    if text.is_empty() {
        "none".to_owned()
    } else {
        text.chars().take(160).collect()
    }
}

fn nearest_rank(sorted: &[Duration], rank: f64) -> Option<Duration> {
    if sorted.is_empty() {
        return None;
    }
    let index = (rank * sorted.len() as f64).ceil() as usize;
    let index = index.clamp(1, sorted.len()) - 1;
    Some(sorted[index])
}

fn millis(value: Option<Duration>) -> String {
    value.map_or_else(
        || "none".to_owned(),
        |duration| format!("{:.1}", duration.as_secs_f64() * 1000.0),
    )
}

fn next_start(start: Instant, now: Instant) -> Instant {
    let period = Duration::from_secs(1);
    start + period.max(now.duration_since(start))
}

fn truncated(reply: &Value) -> Vec<String> {
    reply["partial"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| {
            entry["reason"]
                .as_str()
                .map_or_else(|| "unknown".to_owned(), str::to_owned)
        })
        .collect()
}

fn partial_list(partials: &BTreeSet<String>) -> String {
    let reasons: Vec<&str> = partials.iter().map(String::as_str).collect();
    format!("[{}]", reasons.join(","))
}

fn truncating_reason(reason: &str) -> bool {
    matches!(reason, "peer" | "stale" | "damaged")
}

fn truncating(partials: &BTreeSet<String>) -> bool {
    partials.iter().any(|reason| truncating_reason(reason))
}

fn answered(rows: u64, aggs: u64, row_error: &str, agg_error: &str) -> bool {
    rows > 0 && aggs > 0 && row_error.is_empty() && agg_error.is_empty()
}

fn run_line(label: &str, run: &Run) -> String {
    let agg_per_s = run.aggs as f64 / run.elapsed.as_secs_f64();
    let row_per_s = run.rows as f64 / run.elapsed.as_secs_f64();
    format!(
        "bench_c {label} published={:.1}/s acked={:.1}/s elapsed={:.1}s row200={} agg200={} agg_partial={} agg_per_s={agg_per_s:.1} row_per_s={row_per_s:.1} row_error={} agg_error={}",
        run.published_rate(),
        run.acked_rate(),
        run.elapsed.as_secs_f64(),
        run.rows,
        run.aggs,
        partial_list(&run.agg_partial),
        clip(&run.row_error),
        clip(&run.agg_error),
    )
}

fn say(report: &mut Vec<String>, line: String) {
    eprintln!("{line}");
    report.push(line);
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

fn utc_stamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0);
    let days = i64::try_from(secs / 86_400).unwrap_or(0);
    let rem = secs % 86_400;
    let (hour, minute, second) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn write_report(lines: &[String], secs: u64, seed_secs: u64) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/m5-bench-c.txt");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let mut text = format!(
        "# utc={} nodes=3 secs={secs} seed={seed_secs}\n",
        utc_stamp()
    );
    for line in lines {
        text.push_str(line);
        text.push('\n');
    }
    match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        Ok(mut file) => {
            if let Err(error) = file.write_all(text.as_bytes()) {
                eprintln!("bench_c report write failed: {error}");
            }
        }
        Err(error) => eprintln!("bench_c report open failed: {error}"),
    }
}

#[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn benchmark_c_under_a_ten_percent_drop() {
    let secs: u64 = std::env::var("M5_BENCH_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);
    let seed_secs: u64 = std::env::var("M5_BENCH_SEED_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);

    let mut c = c6::Cluster::new("m5_bench_c", 3, false).await;
    c.start_staged().await;
    c.wait_members(3, 90).await;
    c.wait_ready(90).await;
    let http = admin_client();
    let mut report = Vec::new();

    let seed = load(&c, &http, seed_secs, false).await;
    say(&mut report, run_line("seed", &seed));

    let deadline = Instant::now() + Duration::from_secs(240);
    let mut last: Vec<String> = Vec::new();
    let mut seed_partial = String::from("null");
    let mut compacted = false;
    loop {
        let mut ready = false;
        match http.get(SEED_CHECK).send().await {
            Ok(reply) => {
                let status = reply.status();
                let bytes = reply.bytes().await.unwrap_or_default();
                let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                last.push(format!("{status} {}", String::from_utf8_lossy(&bytes)));
                if last.len() > 8 {
                    last.remove(0);
                }
                seed_partial = body["partial"].to_string();
                let count = body["buckets"][0]["values"]["count"].as_u64().unwrap_or(0);
                ready = status == StatusCode::OK
                    && body["cost"].as_u64().is_some_and(|cost| cost > 0)
                    && count > 0;
            }
            Err(error) => last.push(error.to_string()),
        }
        if ready {
            compacted = true;
            break;
        }
        if Instant::now() >= deadline {
            break;
        }
        sleep(Duration::from_secs(2)).await;
    }
    say(&mut report, format!("bench_c seed_partial={seed_partial}"));
    if !compacted {
        let message = format!("the pre-seed never compacted in 240 s\n{}", last.join("\n"));
        write_report(&report, secs, seed_secs);
        c.clean();
        panic!("{message}");
    }

    let mut pairs: Vec<(Run, Run)> = Vec::new();
    for index in 1..=3 {
        let r1 = load(&c, &http, secs, false).await;
        say(&mut report, run_line(&format!("pair{index}.r1"), &r1));
        sleep(Duration::from_secs(5)).await;
        let r2 = load(&c, &http, secs, true).await;
        say(&mut report, run_line(&format!("pair{index}.r2"), &r2));
        pairs.push((r1, r2));
        sleep(Duration::from_secs(5)).await;
    }

    let mut deltas = Vec::with_capacity(pairs.len());
    for (index, (r1, r2)) in pairs.iter().enumerate() {
        let delta = (r1.acked_rate() - r2.acked_rate()) / r1.acked_rate();
        deltas.push(delta);
        say(
            &mut report,
            format!(
                "bench_c pair{} r1_acked={:.1}/s r2_acked={:.1}/s delta={delta:.6}",
                index + 1,
                r1.acked_rate(),
                r2.acked_rate()
            ),
        );
    }

    let mut sorted = deltas.clone();
    sorted.sort_by(f64::total_cmp);
    let median = sorted[1];
    let spread: Vec<f64> = if median == 0.0 || !median.is_finite() {
        vec![f64::INFINITY; deltas.len()]
    } else {
        deltas
            .iter()
            .map(|delta| (delta - median).abs() / median.abs())
            .collect()
    };
    let queries_ok = pairs.iter().all(|(_, r2)| {
        answered(r2.rows, r2.aggs, &r2.row_error, &r2.agg_error) && !truncating(&r2.agg_partial)
    });
    let result = if !queries_ok {
        "NOT RUN - the query phase failed"
    } else if median < 0.10 {
        "PASS"
    } else {
        "FAIL"
    };
    let agg_partial: BTreeSet<String> = pairs
        .iter()
        .flat_map(|(_, r2)| r2.agg_partial.iter().cloned())
        .collect();
    let mut agg_times: Vec<Duration> = pairs
        .iter()
        .flat_map(|(_, r2)| r2.agg_times.iter().copied())
        .collect();
    agg_times.sort();
    let agg_p50 = nearest_rank(&agg_times, 0.50);
    let agg_p99 = nearest_rank(&agg_times, 0.99);
    say(
        &mut report,
        format!(
            "bench_c summary deltas={deltas:?} median={median:.6} spread={spread:?} agg_p50_ms={} agg_p99_ms={} agg_partial={} gate=0.10 result={result} nodes=3 hardware={}",
            millis(agg_p50),
            millis(agg_p99),
            partial_list(&agg_partial),
            hardware()
        ),
    );

    write_report(&report, secs, seed_secs);
    c.clean();

    let dropped: BTreeSet<String> = agg_partial
        .iter()
        .filter(|reason| truncating_reason(reason))
        .cloned()
        .collect();
    if !dropped.is_empty() {
        panic!(
            "NOT RUN - the aggregate answer was truncated: agg_partial={} (peer, stale or damaged dropped data), see plans/h10-aggregate-batching.md",
            partial_list(&dropped)
        );
    }
    if !queries_ok {
        let errors: Vec<String> = pairs
            .iter()
            .map(|(_, r2)| {
                format!(
                    "row200={} agg200={} row_error={} agg_error={}",
                    r2.rows,
                    r2.aggs,
                    clip(&r2.row_error),
                    clip(&r2.agg_error)
                )
            })
            .collect();
        panic!("NOT RUN - the query phase failed: {errors:?}");
    }
    if median >= 0.10 {
        let rates: Vec<(f64, f64)> = pairs
            .iter()
            .map(|(r1, r2)| (r1.acked_rate(), r2.acked_rate()))
            .collect();
        panic!(
            "benchmark C delta {median} is not under the 0.10 A4 gate (decided 10 December 2026, plans/h8-a4-gate.md): pairs={rates:?} deltas={deltas:?} median={median}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{nearest_rank, next_start, truncated, truncating};
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::time::{Duration, Instant};

    fn set(reasons: &[&str]) -> BTreeSet<String> {
        reasons.iter().map(|reason| (*reason).to_owned()).collect()
    }

    #[test]
    fn the_query_loop_paces_to_one_request_per_second() {
        let start = Instant::now();
        assert_eq!(
            next_start(start, start + Duration::from_millis(200)),
            start + Duration::from_millis(1000)
        );
        assert_eq!(
            next_start(start, start + Duration::from_millis(1500)),
            start + Duration::from_millis(1500)
        );
    }

    #[test]
    fn a_truncating_partial_is_not_an_answer() {
        assert!(!truncating(&set(&[])));
        assert!(!truncating(&set(&["held"])));
        assert!(!truncating(&set(&["uncovered", "held"])));
        assert!(truncating(&set(&["peer"])));
        assert!(truncating(&set(&["stale"])));
        assert!(truncating(&set(&["damaged"])));
        assert!(truncating(&set(&["peer", "held"])));
        let body = json!({ "buckets": [], "partial": [{ "reason": "peer", "count": 1 }] });
        assert_eq!(truncated(&body), vec!["peer".to_owned()]);
        assert!(truncated(&json!({ "buckets": [] })).is_empty());
        assert_eq!(
            truncated(&json!({ "partial": [{}] })),
            vec!["unknown".to_owned()]
        );
    }

    #[test]
    fn the_percentile_helper_uses_nearest_rank() {
        assert_eq!(nearest_rank(&[], 0.50), None);
        let one = [Duration::from_millis(7)];
        assert_eq!(nearest_rank(&one, 0.50), Some(Duration::from_millis(7)));
        let mut samples: Vec<Duration> = (1..=100).map(Duration::from_millis).collect();
        samples.sort();
        assert_eq!(
            nearest_rank(&samples, 0.50),
            Some(Duration::from_millis(50))
        );
        assert_eq!(
            nearest_rank(&samples, 0.99),
            Some(Duration::from_millis(99))
        );
    }
}
