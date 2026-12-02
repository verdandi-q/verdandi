// allow: the answers proof shares the c6 harness with the row files
#[allow(dead_code)]
mod c6;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use c6::Cluster;
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;

const TWO_HUNDRED: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

struct Hook {
    path: String,
    body: String,
}

async fn serve(listener: TcpListener, hooks: Arc<Mutex<Vec<Hook>>>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let hooks = hooks.clone();
        tokio::spawn(async move {
            let _ = handle(stream, hooks).await;
        });
    }
}

async fn handle(mut stream: TcpStream, hooks: Arc<Mutex<Vec<Hook>>>) -> Option<()> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        let found = buf.windows(4).position(|w| w == b"\r\n\r\n");
        if let Some(found) = found {
            break found;
        }
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]);
    let mut lines = head.lines();
    let path = lines.next()?.split_whitespace().nth(1)?.to_owned();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let want = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < want {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    hooks.lock().unwrap().push(Hook {
        path,
        body: String::from_utf8_lossy(&body[..want.min(body.len())]).into_owned(),
    });
    stream.write_all(TWO_HUNDRED).await.ok()?;
    stream.shutdown().await.ok()?;
    Some(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn an_awaited_message_survives_a_full_restart_and_is_answered() {
    let mut c = Cluster::new("answers", 3, false).await;
    c.start_all();
    c.try_members(3, 60)
        .await
        .expect("three members in the first start");
    c.wait_ready(60).await;

    let listener = TcpListener::bind("127.0.0.9:0")
        .await
        .expect("bind the notify target");
    let target = listener.local_addr().expect("the notify target address");
    let hooks: Arc<Mutex<Vec<Hook>>> = Arc::default();
    tokio::spawn(serve(listener, hooks.clone()));
    let notify = format!("http://{target}/hook");

    let deadline = Instant::now() + Duration::from_secs(30);
    let published: Value = loop {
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
    let handle = published["await"]
        .as_str()
        .expect("the publish reply carries the handle")
        .to_owned();
    assert!(handle.starts_with("a_"), "{published}");
    let id = published["ids"][0].as_str().expect("one id").to_owned();
    assert_eq!(
        published["ids"].as_array().expect("ids").len(),
        1,
        "{published}"
    );

    for node in &mut c.nodes {
        node.kill9();
    }
    c.start_all();
    let rejoined = c
        .try_members(3, 60)
        .await
        .expect("three members after the restart");
    c.wait_ready(60).await;
    eprintln!("ANSWERS restarted rejoin={rejoined:?}");

    let deadline = Instant::now() + Duration::from_secs(30);
    let (receipt, vd_await) = loop {
        let reply = c
            .http
            .get(format!("{}/s/approvals?group=g&limit=10&lease=60", c.lb))
            .send()
            .await;
        let body = match reply {
            Ok(reply) if reply.status() == StatusCode::OK => {
                let bytes = reply.bytes().await.expect("the take body");
                serde_json::from_slice::<Value>(&bytes).expect("a JSON take body")
            }
            _ => {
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
            .find(|m| m["id"].as_str() == Some(id.as_str()));
        if let Some(message) = message {
            let receipt = body["receipt"]
                .as_str()
                .expect("the take reply carries a receipt")
                .to_owned();
            let vd_await = message["headers"]["vd-await"]
                .as_str()
                .expect("the taken message carries vd-await")
                .to_owned();
            break (receipt, vd_await);
        }
        assert!(
            Instant::now() < deadline,
            "the take never handed out {id}\n{body}",
        );
        sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(
        format!("{vd_await}{id}"),
        handle,
        "the stored header is the handle prefix"
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    let settled_at = loop {
        let reply = c
            .http
            .post(format!("{}/r/{receipt}", c.lb))
            .header("content-type", "application/json")
            .body(json!({"ack": [id], "reply": {"approved": true}}).to_string())
            .send()
            .await;
        match reply {
            Ok(reply) if reply.status() == StatusCode::OK => break Instant::now(),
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
    };

    let ips: Vec<String> = c.nodes.iter().map(|n| n.ip.clone()).collect();
    for ip in &ips {
        let deadline = Instant::now() + Duration::from_secs(30);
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
                Ok(reply) if reply.status() == StatusCode::NO_CONTENT => {}
                Ok(reply) if reply.status() == StatusCode::NOT_FOUND => {
                    let body = reply.text().await.unwrap_or_default();
                    eprintln!("ANSWERS {ip} 404: {body}");
                }
                Ok(reply) => panic!("GET /a on {ip}: {}", reply.status()),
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
        let got = hooks
            .lock()
            .unwrap()
            .iter()
            .any(|hook| hook.path == "/hook" && hook.body.contains("approved"));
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

    println!("ANSWERS OK handle={handle} restarted=true notify=1");
    c.clean();
}
