// allow: the M4 acceptance shares the c6 harness
#[allow(dead_code)]
mod c6;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use c6::Cluster;
use reqwest::header::CONTENT_TYPE;
use reqwest::{Method, StatusCode};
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
    let rest = bytes.split_off(head + 4);
    let mut body = String::from_utf8_lossy(&rest).into_owned();
    while body.len() < length {
        let got = stream.read(&mut chunk).await.ok()?;
        if got == 0 {
            return None;
        }
        body.push_str(&String::from_utf8_lossy(&chunk[..got]));
    }
    body.truncate(length);
    Some(Hit {
        path,
        headers,
        body,
    })
}

async fn answer(stream: &mut TcpStream, status: u16, body: &str) {
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        _ => "Internal Server Error",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    if !body.is_empty() {
        let _ = stream.write_all(body.as_bytes()).await;
    }
    let _ = stream.shutdown().await;
}

fn route(request: &Hit) -> (u16, String) {
    match request.path.as_str() {
        "/hook" => {
            let batch = serde_json::from_str::<Value>(&request.body).unwrap_or(Value::Null);
            let fifth = batch["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|m| m["value"]["n"].as_u64() == Some(5));
            if fifth {
                (500, "boom".to_owned())
            } else {
                (200, String::new())
            }
        }
        "/hook2" => (200, String::new()),
        _ => (404, String::new()),
    }
}

async fn serve(listener: Arc<TcpListener>, records: Records) {
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let records = records.clone();
        tokio::spawn(async move {
            if let Some(request) = one_request(&mut stream).await {
                let (status, reply) = route(&request);
                records.lock().unwrap().push(request);
                answer(&mut stream, status, &reply).await;
            }
        });
    }
}

fn hooked(records: &Records, path: &str) -> Vec<Hit> {
    records
        .lock()
        .unwrap()
        .iter()
        .filter(|hit| hit.path == path)
        .cloned()
        .collect()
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

async fn write_ok(
    c: &Cluster,
    method: Method,
    url: String,
    body: Option<String>,
    secs: u64,
    what: &str,
) -> Value {
    let started = Instant::now();
    loop {
        let mut request = c.http.request(method.clone(), &url);
        if let Some(text) = &body {
            request = request
                .header(CONTENT_TYPE, "application/json")
                .body(text.clone());
        }
        match request.send().await {
            Ok(reply) if reply.status() == StatusCode::OK => {
                let bytes = reply.bytes().await.expect("a reply body");
                break serde_json::from_slice(&bytes).expect("a JSON body");
            }
            Ok(reply) => {
                let status = reply.status();
                assert!(
                    matches!(
                        status,
                        StatusCode::SERVICE_UNAVAILABLE | StatusCode::CONFLICT
                    ),
                    "{what}: {status}\n{}",
                    c.logs()
                );
            }
            Err(_) => {}
        }
        assert!(
            started.elapsed() < Duration::from_secs(secs),
            "{what} never confirmed within {secs} s\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(200)).await;
    }
}

async fn publish(c: &Cluster, n: u64) -> String {
    let started = Instant::now();
    loop {
        let reply = c
            .http
            .post(format!("{}/s/s", c.lb))
            .header(CONTENT_TYPE, "application/json")
            .header("Idempotency-Key", format!("m4-{n}"))
            .body(format!("{{\"n\":{n}}}"))
            .send()
            .await;
        match reply {
            Ok(reply)
                if reply.status() == StatusCode::OK || reply.status() == StatusCode::CREATED =>
            {
                let body: Value =
                    serde_json::from_slice(&reply.bytes().await.expect("a publish reply"))
                        .expect("a JSON publish reply");
                break body["ids"][0].as_str().expect("a published id").to_owned();
            }
            Ok(reply) => {
                let status = reply.status();
                assert!(
                    matches!(
                        status,
                        StatusCode::SERVICE_UNAVAILABLE | StatusCode::CONFLICT
                    ),
                    "publish n={n}: {status}\n{}",
                    c.logs()
                );
            }
            Err(_) => {}
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "publish n={n} never confirmed within 30 s\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn m4_accepts_a_filtered_push_group_and_an_answer_after_a_restart() {
    let mut c = Cluster::new("m4", 6, false).await;
    c.start_all();
    let joined = c
        .try_members(6, 120)
        .await
        .expect("six members within the join bound");
    c.wait_ready(120).await;
    eprintln!("M4 join={joined:?}");

    let listener = Arc::new(
        TcpListener::bind("127.0.0.9:0")
            .await
            .expect("bind the target on 127.0.0.9:0"),
    );
    let port = listener.local_addr().expect("the target address").port();
    let records: Records = Arc::default();
    tokio::spawn(serve(listener.clone(), records.clone()));

    let base = "http://127.0.0.1:8080".to_owned();
    write_ok(
        &c,
        Method::PUT,
        format!("{base}/g/g"),
        Some(json!({"from": "-1d"}).to_string()),
        60,
        "PUT /g/g",
    )
    .await;
    let hook = format!("http://127.0.0.9:{port}/hook");
    let config = write_ok(
        &c,
        Method::PATCH,
        format!("{base}/g/g"),
        Some(json!({"where": "value.n > 1", "push": hook, "token": "s3cret"}).to_string()),
        60,
        "PATCH /g/g",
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
    eprintln!("M4 config={config}");

    let mut published = BTreeMap::new();
    for n in [1u64, 2, 3, 4] {
        published.insert(n, publish(&c, n).await);
    }
    eprintln!("M4 published={published:?}");

    let want: BTreeSet<String> = [2u64, 3, 4].iter().map(|n| published[n].clone()).collect();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let seen: BTreeSet<String> = hooked(&records, "/hook")
            .iter()
            .flat_map(|hit| ids(&hit.body))
            .collect();
        if want.is_subset(&seen) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the target never received n=2..4: have {seen:?}\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(250)).await;
    }
    for hit in hooked(&records, "/hook") {
        assert!(
            !ids(&hit.body).contains(&published[&1]),
            "the filtered-out message {} was pushed: {hit:?}",
            published[&1]
        );
    }
    let quiet_deadline = Instant::now() + Duration::from_secs(30);
    let mut count = records.lock().unwrap().len();
    let mut quiet = 0u32;
    while quiet < 6 {
        sleep(Duration::from_millis(500)).await;
        let grown = records.lock().unwrap().len();
        if grown != count {
            count = grown;
            quiet = 0;
        } else {
            quiet += 1;
        }
        assert!(
            Instant::now() < quiet_deadline,
            "the deliveries of n=2..4 never went quiet\n{}",
            c.logs()
        );
    }
    published.insert(5, publish(&c, 5).await);
    eprintln!("M4 published 5={}", published[&5]);

    let id5 = published[&5].clone();
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut last = 0u64;
    let mut settled = 0u32;
    loop {
        let mut buried = false;
        for ip in c.running() {
            let reply = c
                .http
                .get(format!("http://{ip}:8080/s/s.dead.g?from=-1d"))
                .send()
                .await;
            if let Ok(reply) = reply
                && reply.status() == StatusCode::OK
            {
                let body: Value =
                    serde_json::from_slice(&reply.bytes().await.expect("a dead read body"))
                        .expect("a JSON dead body");
                buried |= body["messages"].as_array().into_iter().flatten().any(|m| {
                    m["original"]["id"].as_str() == Some(id5.as_str())
                        || m["id"].as_str() == Some(id5.as_str())
                });
            }
        }
        let view = match c.http.get(format!("{base}/g/g")).send().await {
            Ok(reply) if reply.status() == StatusCode::OK => Some(
                serde_json::from_slice::<Value>(&reply.bytes().await.expect("the group view body"))
                    .expect("a JSON group view"),
            ),
            _ => None,
        };
        let dead = view.as_ref().map_or(0, |v| v["dead"].as_u64().unwrap_or(0));
        if buried && dead >= 1 && dead == last {
            settled += 1;
            if settled >= 6 {
                break;
            }
        } else {
            settled = 0;
        }
        last = dead;
        assert!(
            Instant::now() < deadline,
            "the dead letter never settled: buried={buried} dead={dead} view={view:?}\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(500)).await;
    }
    eprintln!("M4 dead={id5} copies={last}");

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let seen: BTreeSet<String> = hooked(&records, "/hook")
            .iter()
            .flat_map(|hit| ids(&hit.body))
            .collect();
        if want.is_subset(&seen) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the target never received n=2..4: have {seen:?}\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(250)).await;
    }

    let quiet_deadline = Instant::now() + Duration::from_secs(60);
    let mut count = records.lock().unwrap().len();
    let mut quiet = 0u32;
    while quiet < 8 {
        sleep(Duration::from_secs(1)).await;
        let grown = records.lock().unwrap().len();
        if grown != count {
            count = grown;
            quiet = 0;
        } else {
            quiet += 1;
        }
        assert!(
            Instant::now() < quiet_deadline,
            "the target never went quiet, {count} requests so far\n{}",
            c.logs()
        );
    }
    for hit in hooked(&records, "/hook") {
        assert!(
            !ids(&hit.body).contains(&published[&1]),
            "the filtered-out message {} was pushed: {hit:?}",
            published[&1]
        );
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
            json!("g"),
            "the batch group was wrong: {hit:?}"
        );
    }
    eprintln!("M4 push quiet with {count} requests");

    let notify = format!("http://127.0.0.9:{port}/hook2");
    tokio::spawn(serve(listener, records.clone()));
    let deadline = Instant::now() + Duration::from_secs(30);
    let awaited_publish: Value = loop {
        let reply = c
            .http
            .post(format!("{}/s/approvals?await=reply&notify={notify}", c.lb))
            .body(r#"{"refund":1234}"#)
            .send()
            .await;
        match reply {
            Ok(reply) if reply.status() == StatusCode::CREATED => {
                let bytes = reply.bytes().await.expect("the publish body");
                break serde_json::from_slice::<Value>(&bytes).expect("a JSON publish body");
            }
            Ok(reply) if reply.status() == StatusCode::SERVICE_UNAVAILABLE => {}
            Ok(reply) => panic!("the awaited publish: {}\n{}", reply.status(), c.logs()),
            Err(_) => {}
        }
        assert!(
            Instant::now() < deadline,
            "the awaited publish never confirmed\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(250)).await;
    };
    let handle = awaited_publish["await"]
        .as_str()
        .expect("the publish reply carries the handle")
        .to_owned();
    assert!(handle.starts_with("a_"), "{awaited_publish}");
    let awaited = awaited_publish["ids"][0]
        .as_str()
        .expect("one id")
        .to_owned();
    eprintln!("M4 await handle={handle}");

    for node in &mut c.nodes {
        node.kill9();
    }
    c.start_all();
    let rejoined = c
        .try_members(6, 120)
        .await
        .expect("six members after the restart");
    c.wait_ready(120).await;
    eprintln!("M4 restarted rejoin={rejoined:?}");

    let deadline = Instant::now() + Duration::from_secs(60);
    let (receipt, prefix) = loop {
        let reply = c
            .http
            .get(format!(
                "{base}/s/approvals?group=answers&limit=10&lease=60"
            ))
            .send()
            .await;
        let body = match reply {
            Ok(reply) if reply.status() == StatusCode::OK => {
                let bytes = reply.bytes().await.expect("the take body");
                serde_json::from_slice::<Value>(&bytes).expect("a JSON take body")
            }
            Ok(reply)
                if reply.status() == StatusCode::NO_CONTENT
                    || reply.status() == StatusCode::SERVICE_UNAVAILABLE =>
            {
                assert!(
                    Instant::now() < deadline,
                    "the awaited message was never taken\n{}",
                    c.logs()
                );
                sleep(Duration::from_millis(250)).await;
                continue;
            }
            Ok(reply) => panic!("the take: {}\n{}", reply.status(), c.logs()),
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "the awaited message was never taken\n{}",
                    c.logs()
                );
                sleep(Duration::from_millis(250)).await;
                continue;
            }
        };
        let message = body["messages"]
            .as_array()
            .expect("messages")
            .iter()
            .find(|m| m["id"].as_str() == Some(awaited.as_str()));
        if let Some(message) = message {
            let receipt = body["receipt"]
                .as_str()
                .expect("the take reply carries a receipt")
                .to_owned();
            let prefix = message["headers"]["vd-await"]
                .as_str()
                .expect("the taken message carries vd-await")
                .to_owned();
            break (receipt, prefix);
        }
        assert!(
            Instant::now() < deadline,
            "the take never handed out {awaited}\n{body}\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(
        format!("{prefix}{awaited}"),
        handle,
        "the stored header is the handle prefix"
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let reply = c
            .http
            .post(format!("{}/r/{receipt}", c.lb))
            .header(CONTENT_TYPE, "application/json")
            .body(json!({"ack": [awaited], "reply": {"approved": true}}).to_string())
            .send()
            .await;
        match reply {
            Ok(reply) if reply.status() == StatusCode::OK => break,
            Ok(reply) if reply.status() == StatusCode::SERVICE_UNAVAILABLE => {}
            Ok(reply) => panic!(
                "the settle with the reply: {}\n{}",
                reply.status(),
                c.logs()
            ),
            Err(_) => {}
        }
        assert!(
            Instant::now() < deadline,
            "the settle never confirmed\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(250)).await;
    }
    let settled_at = Instant::now();

    let ips: Vec<String> = c.nodes.iter().map(|n| n.ip.clone()).collect();
    for ip in &ips {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let reply = c
                .http
                .get(format!("http://{ip}:8080/a/{handle}?wait=10"))
                .send()
                .await;
            match reply {
                Ok(reply) if reply.status() == StatusCode::OK => {
                    let body: Value =
                        serde_json::from_slice(&reply.bytes().await.expect("the answer body"))
                            .expect("a JSON answer body");
                    assert_eq!(body["answered"], true, "{ip}: {body}");
                    assert_eq!(
                        body["message"]["value"],
                        json!({"approved": true}),
                        "{ip}: {body}"
                    );
                    break;
                }
                Ok(reply)
                    if reply.status() == StatusCode::NO_CONTENT
                        || reply.status() == StatusCode::NOT_FOUND
                        || reply.status() == StatusCode::SERVICE_UNAVAILABLE => {}
                Ok(reply) => panic!("GET /a on {ip}: {}\n{}", reply.status(), c.logs()),
                Err(_) => {}
            }
            assert!(
                Instant::now() < deadline,
                "node {ip} never answered\n{}",
                c.logs()
            );
            sleep(Duration::from_millis(250)).await;
        }
    }

    loop {
        let got = records
            .lock()
            .unwrap()
            .iter()
            .any(|hit| hit.path == "/hook2" && hit.body.contains("approved"));
        if got {
            break;
        }
        assert!(
            settled_at.elapsed() < Duration::from_secs(30),
            "the notify target received no reply\n{}",
            c.logs()
        );
        sleep(Duration::from_millis(250)).await;
    }

    println!("M4 ACCEPT push=3 dead={last} answered=6 notify=1");
    c.clean();
}
