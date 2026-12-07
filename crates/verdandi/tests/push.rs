// allow: the push proof shares the c6 harness with the acceptance file
#[allow(dead_code)]
mod c6;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use c6::Cluster;
use reqwest::header::CONTENT_TYPE;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;

#[derive(Clone, Debug)]
struct Hit {
    path: String,
    headers: Vec<(String, String)>,
    body: String,
}

type Records = Arc<Mutex<Vec<Hit>>>;

async fn target() -> (u16, Records, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.9:0")
        .await
        .expect("the target address 127.0.0.9:0 must be free");
    let port = listener.local_addr().expect("the target address").port();
    let records: Records = Arc::default();
    let acked = Arc::new(AtomicUsize::new(0));
    let nacks = Arc::new(AtomicUsize::new(0));
    let (nacked, task_records, task_acked, task_nacks) = (
        Arc::new(AtomicBool::new(false)),
        records.clone(),
        acked.clone(),
        nacks.clone(),
    );
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(serve(
                stream,
                task_records.clone(),
                nacked.clone(),
                task_acked.clone(),
                task_nacks.clone(),
            ));
        }
    });
    (port, records, acked, nacks)
}

async fn serve(
    stream: TcpStream,
    records: Records,
    nacked: Arc<AtomicBool>,
    acked: Arc<AtomicUsize>,
    nacks: Arc<AtomicUsize>,
) {
    let mut stream = stream;
    let Some(request) = one_request(&mut stream).await else {
        return;
    };
    let n4 = ids_with_n(&request.body, 4);
    let n5 = ids_with_n(&request.body, 5);
    let (status, reply) = if request.path != "/hook" {
        ("404 Not Found", String::new())
    } else if let Some(id) = n4.first() {
        if nacked.swap(true, Relaxed) {
            ("200 OK", String::new())
        } else {
            ("200 OK", format!("{{\"nack\":[\"{id}\"]}}"))
        }
    } else if !n5.is_empty() {
        ("500 Internal Server Error", "boom".to_owned())
    } else {
        ("200 OK", String::new())
    };
    records.lock().unwrap().push(request);
    if status == "200 OK" && reply.is_empty() {
        acked.fetch_add(1, Relaxed);
    }
    if status == "200 OK" && !reply.is_empty() {
        nacks.fetch_add(1, Relaxed);
    }
    answer(&mut stream, status, &reply).await;
}

async fn one_request(stream: &mut TcpStream) -> Option<Hit> {
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 8192];
    let head = loop {
        let got = stream.read(&mut chunk).await.ok()?;
        bytes.extend_from_slice(&chunk[..got]);
        if let Some(at) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        if got == 0 || bytes.len() > 1 << 20 {
            return None;
        }
    };
    let text = String::from_utf8_lossy(&bytes[..head]).into_owned();
    let mut lines = text.split("\r\n");
    let mut parts = lines.next()?.split_whitespace();
    let _method = parts.next()?;
    let path = parts.next()?.to_owned();
    let mut headers = Vec::new();
    let mut length = 0usize;
    for entry in lines {
        let Some((name, value)) = entry.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim().to_owned();
        if name == "content-length" {
            length = value.parse().ok()?;
        }
        headers.push((name, value));
    }
    let mut rest = bytes.split_off(head + 4);
    while rest.len() < length {
        let got = stream.read(&mut chunk).await.ok()?;
        if got == 0 {
            return None;
        }
        rest.extend_from_slice(&chunk[..got]);
    }
    rest.truncate(length);
    let body = String::from_utf8_lossy(&rest).into_owned();
    Some(Hit {
        path,
        headers,
        body,
    })
}

async fn answer(stream: &mut TcpStream, status: &str, body: &str) {
    let head = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    if !body.is_empty() {
        let _ = stream.write_all(body.as_bytes()).await;
    }
    let _ = stream.shutdown().await;
}

fn hooked(records: &Records) -> Vec<Hit> {
    records
        .lock()
        .unwrap()
        .iter()
        .filter(|hit| hit.path == "/hook")
        .cloned()
        .collect()
}

fn header_time(header: &str) -> Option<u64> {
    let (time, _) = header.split_once(",v1=")?;
    time.strip_prefix("t=")?.parse().ok()
}

fn assert_signed(records: &Records) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after the epoch")
        .as_secs();
    let seen = records
        .lock()
        .unwrap()
        .iter()
        .filter(|hit| !hit.body.is_empty())
        .inspect(|hit| {
            let header = hit
                .headers
                .iter()
                .find(|(key, _)| key == "x-verdandi-signature")
                .map(|(_, value)| value.as_str())
                .unwrap_or_else(|| panic!("a pushed batch carried no signature header: {hit:?}"));
            let t = header_time(header)
                .unwrap_or_else(|| panic!("the signature header has no timestamp: {header}"));
            assert!(
                verdandi_core::push::verify(b"push-secret", header, hit.body.as_bytes(), t),
                "the signature did not verify at its own timestamp {t}: {hit:?}"
            );
            assert!(
                t.abs_diff(now) <= verdandi_core::push::WINDOW_S,
                "the signature timestamp {t} is stale against the clock {now}: {hit:?}"
            );
        })
        .count();
    assert!(seen > 0, "no signed delivery was recorded");
}

fn ids(body: &str) -> BTreeSet<String> {
    let batch = serde_json::from_str::<Value>(body).unwrap_or(Value::Null);
    batch["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| m["id"].as_str().map(str::to_owned))
        .collect()
}

fn ids_with_n(body: &str, n: u64) -> Vec<String> {
    let batch = serde_json::from_str::<Value>(body).unwrap_or(Value::Null);
    batch["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["value"]["n"].as_u64() == Some(n))
        .filter_map(|m| m["id"].as_str().map(str::to_owned))
        .collect()
}

async fn publish(c: &Cluster, n: u64) -> String {
    publish_with(c, n, "").await
}

async fn publish_with(c: &Cluster, n: u64, extra: &str) -> String {
    let started = Instant::now();
    loop {
        let reply = c
            .http
            .post(format!("{}/s/s", c.lb))
            .header(CONTENT_TYPE, "application/json")
            .header("Idempotency-Key", format!("push-{n}"))
            .body(format!("{{\"n\":{n}{extra}}}"))
            .send()
            .await
            .expect("publish to stream s");
        let status = reply.status();
        if status == StatusCode::OK || status == StatusCode::CREATED {
            let body: Value =
                serde_json::from_slice(&reply.bytes().await.expect("a publish reply"))
                    .expect("a JSON body");
            return body["ids"][0].as_str().expect("a published id").to_owned();
        }
        assert!(
            matches!(
                status,
                StatusCode::SERVICE_UNAVAILABLE | StatusCode::CONFLICT
            ),
            "publish n={n}: {status} after {:?}",
            started.elapsed()
        );
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "publish n={n} never settled within 30 s: {status} after {:?}",
            started.elapsed()
        );
        sleep(Duration::from_millis(200)).await;
    }
}

async fn write_ok(
    http: &Client,
    method: Method,
    url: String,
    body: Option<String>,
    secs: u64,
    what: &str,
) -> Value {
    let started = Instant::now();
    loop {
        let mut request = http.request(method.clone(), &url);
        if let Some(text) = &body {
            request = request
                .header(CONTENT_TYPE, "application/json")
                .body(text.clone());
        }
        match request.send().await {
            Ok(reply) if reply.status() == StatusCode::OK => {
                let bytes = reply.bytes().await.expect("a reply body");
                return serde_json::from_slice(&bytes).expect("a JSON body");
            }
            Ok(reply) => {
                let status = reply.status();
                assert!(
                    matches!(
                        status,
                        StatusCode::SERVICE_UNAVAILABLE | StatusCode::CONFLICT
                    ),
                    "{what}: {status}"
                );
            }
            Err(_) => {}
        }
        assert!(
            started.elapsed() < Duration::from_secs(secs),
            "{what} never settled within {secs} s"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn push_delivers_matches_acks_a_nack_and_dead_letters_to_a_real_target() {
    let mut c = Cluster::new("push", 3, false).await;
    c.start_all();
    let joined = c
        .try_members(3, 60)
        .await
        .expect("three members within the join bound");
    c.wait_ready(60).await;
    eprintln!("PUSH join={joined:?}");

    let (port, records, acked, nacks) = target().await;
    let hook = format!("http://127.0.0.9:{port}/hook");
    let base = "http://127.0.0.1:8080".to_owned();

    let _ = write_ok(
        &c.http,
        Method::PUT,
        format!("{base}/g/pushy"),
        Some(json!({"from": "-1d"}).to_string()),
        60,
        "PUT /g/pushy",
    )
    .await;
    let config = write_ok(
        &c.http,
        Method::PATCH,
        format!("{base}/g/pushy"),
        Some(
            json!({"where": "value.n > 1", "push": hook, "token": "s3cret", "secret": "push-secret"})
                .to_string(),
        ),
        60,
        "PATCH /g/pushy",
    )
    .await;
    assert_eq!(
        config["token"],
        json!(true),
        "the config reply does not confirm the token: {config}"
    );
    assert!(
        !config.to_string().contains("s3cret"),
        "the config reply echoed the token: {config}"
    );
    assert_eq!(
        config["secret"],
        json!(true),
        "the config reply does not confirm the secret: {config}"
    );
    assert!(
        !config.to_string().contains("push-secret"),
        "the config reply echoed the secret: {config}"
    );
    eprintln!("PUSH config={config}");

    let mut published = BTreeMap::new();
    for n in [1u64, 2, 3] {
        let id = if n == 2 {
            publish_with(&c, n, ",\"s\":\"é\"").await
        } else {
            publish(&c, n).await
        };
        published.insert(n, id);
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    let recorded = loop {
        let taken = hooked(&records);
        let mut seen = BTreeSet::new();
        for hit in &taken {
            seen.extend(ids(&hit.body));
        }
        if seen.contains(&published[&2]) && seen.contains(&published[&3]) {
            break taken.len();
        }
        assert!(
            Instant::now() < deadline,
            "n=2 and n=3 were not pushed within 30 s, pushed so far {seen:?}\nrecords {taken:?}"
        );
        sleep(Duration::from_millis(250)).await;
    };
    for hit in hooked(&records) {
        assert!(
            !ids(&hit.body).contains(&published[&1]),
            "the filtered-out message {} was pushed: {hit:?}",
            published[&1]
        );
    }
    sleep(Duration::from_secs(5)).await;
    for hit in hooked(&records).into_iter().skip(recorded) {
        let seen = ids(&hit.body);
        assert!(
            !seen.contains(&published[&2]) && !seen.contains(&published[&3]),
            "an acked message was pushed again: {hit:?}"
        );
    }
    eprintln!("PUSH filter ok acks={}", acked.load(Relaxed));

    let delivered: Vec<Hit> = hooked(&records)
        .into_iter()
        .filter(|hit| !ids(&hit.body).is_empty())
        .collect();
    assert!(!delivered.is_empty(), "no delivery request was recorded");
    for hit in &delivered {
        let header = |name: &str| {
            hit.headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        };
        assert_eq!(
            header("authorization"),
            Some("Bearer s3cret"),
            "the bearer did not arrive: {hit:?}"
        );
        assert_eq!(
            header("content-type"),
            Some("application/json"),
            "the content type was wrong: {hit:?}"
        );
        assert_eq!(
            header("user-agent"),
            Some("verdandi-push"),
            "the user agent was wrong: {hit:?}"
        );
        let batch: Value = serde_json::from_str(&hit.body).expect("a JSON batch");
        assert_eq!(
            batch["group"],
            json!("pushy"),
            "the batch group was wrong: {hit:?}"
        );
    }
    assert_signed(&records);

    publish(&c, 4).await;
    let deadline = Instant::now() + Duration::from_secs(40);
    let (mut count, id4) = loop {
        let taken: Vec<Hit> = hooked(&records)
            .into_iter()
            .filter(|hit| !ids_with_n(&hit.body, 4).is_empty())
            .collect();
        if taken.len() >= 2 {
            break (taken.len(), ids_with_n(&taken[0].body, 4)[0].clone());
        }
        assert!(
            Instant::now() < deadline,
            "the nacked message was not redelivered within 40 s, {} deliveries so far\nrecords {taken:?}",
            taken.len()
        );
        sleep(Duration::from_millis(250)).await;
    };
    let quiet_deadline = Instant::now() + Duration::from_secs(60);
    let mut quiet = 0u32;
    while quiet < 8 {
        sleep(Duration::from_secs(1)).await;
        let grown = hooked(&records)
            .into_iter()
            .filter(|hit| !ids_with_n(&hit.body, 4).is_empty())
            .count();
        if grown != count {
            count = grown;
            quiet = 0;
        } else {
            quiet += 1;
        }
        assert!(
            Instant::now() < quiet_deadline,
            "the nacked message {id4} kept being delivered, {count} deliveries so far\nrecords {:?}",
            hooked(&records)
        );
    }
    eprintln!("PUSH nack={id4} redelivered and stopped");

    publish(&c, 5).await;
    let deadline = Instant::now() + Duration::from_secs(120);
    let id5 = loop {
        let taken = hooked(&records);
        let five: Vec<String> = taken
            .iter()
            .filter_map(|hit| ids_with_n(&hit.body, 5).into_iter().next())
            .collect();
        if let Some(id) = five.first() {
            break id.clone();
        }
        assert!(
            Instant::now() < deadline,
            "the failing message was not pushed within 120 s\nrecords {taken:?}"
        );
        sleep(Duration::from_millis(250)).await;
    };
    let warn_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut warned = false;
        for ip in c.running() {
            let reply = c.http.get(format!("http://{ip}:8080/")).send().await;
            if let Ok(reply) = reply
                && reply.status() == StatusCode::OK
            {
                let body: Value =
                    serde_json::from_slice(&reply.bytes().await.expect("a root body"))
                        .expect("a JSON body");
                warned = body["warnings"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .any(|warning| warning.starts_with("push target failing: "));
                if warned {
                    break;
                }
            }
        }
        if warned {
            break;
        }
        assert!(
            Instant::now() < warn_deadline,
            "GET / did not warn about the failing push target\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(500)).await;
    }
    loop {
        let mut buried = false;
        for ip in c.running() {
            let reply = c
                .http
                .get(format!("http://{ip}:8080/s/s.dead.pushy?from=-1d"))
                .send()
                .await;
            if let Ok(reply) = reply
                && reply.status() == StatusCode::OK
            {
                let body: Value =
                    serde_json::from_slice(&reply.bytes().await.expect("a dead read body"))
                        .expect("a JSON body");
                buried = body["messages"].as_array().into_iter().flatten().any(|m| {
                    m["id"].as_str() == Some(id5.as_str())
                        || m["original"]["id"].as_str() == Some(id5.as_str())
                });
            }
            if buried {
                break;
            }
        }
        if buried {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the dead stream s.dead.pushy did not hold {id5} within 120 s\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(500)).await;
    }

    for refused in ["http://169.254.169.254/hook", "http://[fe80::1]/hook"] {
        let reply = c
            .http
            .patch(format!("{base}/g/pushy"))
            .header(CONTENT_TYPE, "application/json")
            .body(json!({"push": refused}).to_string())
            .send()
            .await
            .expect("a refused PATCH");
        assert_eq!(
            reply.status(),
            StatusCode::BAD_REQUEST,
            "PATCH push {refused} was not refused"
        );
    }

    assert_signed(&records);

    eprintln!(
        "PUSH OK delivered={} nacked={} dead={id5} bearer=true",
        acked.load(Relaxed),
        nacks.load(Relaxed)
    );
    c.clean();
}

#[test]
#[should_panic(expected = "no signed delivery")]
fn a_call_with_no_hits_fails() {
    assert_signed(&Records::default());
}

#[tokio::test]
async fn a_body_split_mid_character_is_read_whole() {
    let listener = TcpListener::bind("127.0.0.9:0")
        .await
        .expect("the target address 127.0.0.9:0 must be free");
    let addr = listener.local_addr().expect("the target address");
    let body = "{\"s\":\"é\"}";
    let at = body.find('é').expect("the multibyte character") + 1;
    let head = format!(
        "POST /hook HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        stream.write_all(head.as_bytes()).await.expect("the head");
        stream
            .write_all(&body.as_bytes()[..at])
            .await
            .expect("the first part");
        sleep(Duration::from_millis(50)).await;
        stream
            .write_all(&body.as_bytes()[at..])
            .await
            .expect("the second part");
    });
    let mut stream = TcpStream::connect(addr).await.expect("a connection");
    let hit = one_request(&mut stream).await.expect("one request");
    assert_eq!(hit.path, "/hook");
    assert_eq!(hit.body, body);
}
