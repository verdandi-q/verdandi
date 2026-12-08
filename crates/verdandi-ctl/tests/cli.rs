// allow: each test target uses a part of the shared kit
#[allow(dead_code)]
mod kit;

use std::io::{Read, Write};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use kit::node::{canned_ask, start, start_auth, start_auth_ask, state};
use verdandi_core::auth::admin_token;

const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_verdandictl"));
    command
        .env_remove("VERDANDI_URL")
        .env_remove("VERDANDI_TOKEN")
        .env_remove("VERDANDI_CLUSTER_KEY")
        .env_remove("HTTP_PROXY")
        .env_remove("HTTPS_PROXY")
        .env_remove("ALL_PROXY")
        .env_remove("http_proxy")
        .env_remove("https_proxy")
        .env_remove("all_proxy");
    command
}

fn run(args: &[&str]) -> Output {
    command().args(args).output().expect("run verdandictl")
}

fn run_env(args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut command = command();
    command.args(args);
    for (name, value) in envs {
        command.env(name, value);
    }
    command.output().expect("run verdandictl")
}

fn silent_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            std::thread::sleep(Duration::from_secs(10));
        }
    });
    format!("http://{addr}")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

fn run_with_key(args: &[&str], cluster_key: &str) -> Output {
    command()
        .args(args)
        .env("VERDANDI_CLUSTER_KEY", cluster_key)
        .output()
        .expect("run verdandictl")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_prints_the_warnings_of_an_open_node() {
    let node = start().await;
    let output = run(&["--url", node.url.as_str(), "status"]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("open mode"), "{text}");
    let last = text.lines().last().expect("a status line");
    assert_eq!(
        last, "copies ack_count=1 target=1 floor=1 (one node)",
        "{text}"
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_prints_an_id_and_a_read_finds_the_message() {
    let node = start().await;
    let output = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "{\"n\":1}",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert_eq!(text.lines().count(), 1, "{text}");
    let id = text.trim();
    assert!(!id.is_empty(), "{text}");
    let body = reqwest::get(format!("{}/s/orders", node.url))
        .await
        .expect("get")
        .text()
        .await
        .expect("body");
    let read: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(read["messages"][0]["id"], id, "{read}");

    let plain = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "notes",
        "--value",
        "hello",
    ]);
    assert!(plain.status.success(), "stderr: {}", stderr(&plain));
    let body = reqwest::get(format!("{}/s/notes", node.url))
        .await
        .expect("get")
        .text()
        .await
        .expect("body");
    let read: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(read["messages"][0]["value"], "hello", "{read}");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn take_prints_the_receipt_and_the_id_and_ack_settles() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));
    let id = stdout(&published).trim().to_owned();
    assert!(!id.is_empty());

    let taken = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(taken.status.success(), "stderr: {}", stderr(&taken));
    let text = stdout(&taken);
    let mut lines = text.lines();
    let first = lines.next().expect("the receipt line");
    let receipt = first.strip_prefix("receipt ").expect("a receipt prefix");
    assert_eq!(lines.next(), Some(id.as_str()), "{text}");

    let acked = run(&["--url", node.url.as_str(), "ack", receipt]);
    assert!(acked.status.success(), "stderr: {}", stderr(&acked));
    assert_eq!(stdout(&acked).trim(), "ok");

    let again = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(again.status.success(), "stderr: {}", stderr(&again));
    assert_eq!(stdout(&again), "", "the second take is empty");

    let empty = run(&[
        "--url",
        node.url.as_str(),
        "--json",
        "take",
        "orders",
        "--group",
        "g",
    ]);
    assert!(empty.status.success(), "stderr: {}", stderr(&empty));
    assert_eq!(
        empty.stdout,
        Vec::<u8>::new(),
        "no newline for an empty body"
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_with_ids_leaves_the_other_ids_leased() {
    let node = start().await;
    for value in ["1", "2"] {
        let published = run(&[
            "--url",
            node.url.as_str(),
            "publish",
            "orders",
            "--value",
            value,
        ]);
        assert!(published.status.success(), "stderr: {}", stderr(&published));
    }

    let taken = run(&[
        "--url",
        node.url.as_str(),
        "take",
        "orders",
        "--group",
        "g",
        "--limit",
        "2",
        "--lease",
        "1",
    ]);
    assert!(taken.status.success(), "stderr: {}", stderr(&taken));
    let text = stdout(&taken);
    let mut lines = text.lines();
    let receipt = lines
        .next()
        .expect("the receipt line")
        .strip_prefix("receipt ")
        .expect("a receipt prefix")
        .to_owned();
    let ids = lines.collect::<Vec<_>>();
    assert_eq!(ids.len(), 2, "{text}");

    let acked = run(&["--url", node.url.as_str(), "ack", receipt.as_str(), ids[0]]);
    assert!(acked.status.success(), "stderr: {}", stderr(&acked));

    node.clock.advance(2_000);
    let again = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(again.status.success(), "stderr: {}", stderr(&again));
    let text = stdout(&again);
    let mut lines = text.lines();
    let receipt = lines
        .next()
        .expect("the second receipt line")
        .strip_prefix("receipt ")
        .expect("a receipt prefix")
        .to_owned();
    assert_eq!(lines.next(), Some(ids[1]), "{text}");

    let settled = run(&[
        "--url",
        node.url.as_str(),
        "settle",
        receipt.as_str(),
        "--ack",
        ids[1],
    ]);
    assert!(settled.status.success(), "stderr: {}", stderr(&settled));
    assert_eq!(stdout(&settled).trim(), "ok");

    let empty = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(empty.status.success(), "stderr: {}", stderr(&empty));
    assert_eq!(stdout(&empty), "", "the second take is empty");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settle_ack_settles_a_taken_message() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));
    let id = stdout(&published).trim().to_owned();

    let taken = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(taken.status.success(), "stderr: {}", stderr(&taken));
    let text = stdout(&taken);
    let mut lines = text.lines();
    let receipt = lines
        .next()
        .expect("the receipt line")
        .strip_prefix("receipt ")
        .expect("a receipt prefix");

    let usage = run(&[
        "--url",
        node.url.as_str(),
        "settle",
        receipt,
        "--extend",
        "0",
    ]);
    assert_eq!(usage.status.code(), Some(2), "stderr: {}", stderr(&usage));

    let delay = run(&[
        "--url",
        node.url.as_str(),
        "settle",
        receipt,
        "--delay",
        "5",
    ]);
    assert_eq!(delay.status.code(), Some(2), "stderr: {}", stderr(&delay));

    let settled = run(&[
        "--url",
        node.url.as_str(),
        "settle",
        receipt,
        "--ack",
        id.as_str(),
        "--extend",
        "30",
    ]);
    assert!(settled.status.success(), "stderr: {}", stderr(&settled));
    assert_eq!(stdout(&settled).trim(), "ok");

    let again = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(again.status.success(), "stderr: {}", stderr(&again));
    assert_eq!(stdout(&again), "", "the second take is empty");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_output_is_the_server_body() {
    let node = start().await;
    let output = run(&[
        "--url",
        node.url.as_str(),
        "--json",
        "publish",
        "orders",
        "--value",
        "{\"n\":1}",
        "--idempotency-key",
        "same",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));

    let direct = reqwest::Client::new()
        .post(format!("{}/s/orders", node.url))
        .header("Idempotency-Key", "same")
        .body("{\"n\":1}")
        .send()
        .await
        .expect("post");
    let want = direct.bytes().await.expect("body").to_vec();
    assert_eq!(output.stdout, want);
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_take_without_a_group_exits_2() {
    let node = start().await;
    let output = run(&["--url", node.url.as_str(), "take", "orders"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    assert!(!stderr(&output).is_empty());
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_prints_the_message_objects() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "{\"n\":1}",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));
    let id = stdout(&published).trim().to_owned();

    let output = run(&["--url", node.url.as_str(), "read", "orders"]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert_eq!(text.lines().count(), 1, "{text}");
    let message: serde_json::Value =
        serde_json::from_str(text.lines().next().expect("a line")).expect("json");
    assert_eq!(message["id"], id, "{text}");
    assert_eq!(message["value"]["n"], 1, "{text}");

    let empty = run(&["--url", node.url.as_str(), "read", "missing"]);
    assert!(empty.status.success(), "stderr: {}", stderr(&empty));
    assert_eq!(stdout(&empty), "", "an empty reply prints nothing");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_prints_the_ids_and_read_finds_each_stream() {
    let node = start().await;
    let file = node.dir.path().join("bulk.json");
    std::fs::write(
        &file,
        r#"[{"stream":"a","value":{"n":1}},{"stream":"b","value":{"n":2}}]"#,
    )
    .expect("write the bulk file");

    let output = run(&[
        "--url",
        node.url.as_str(),
        "bulk",
        "--file",
        file.to_str().expect("a path"),
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    let ids = text.lines().collect::<Vec<_>>();
    assert_eq!(ids.len(), 2, "{text}");

    for (stream, id) in [("a", ids[0]), ("b", ids[1])] {
        let read = run(&["--url", node.url.as_str(), "read", stream]);
        assert!(read.status.success(), "stderr: {}", stderr(&read));
        let text = stdout(&read);
        let message: serde_json::Value =
            serde_json::from_str(text.lines().next().expect("a line")).expect("json");
        assert_eq!(message["id"], id, "{text}");
    }
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_removes_the_stream_and_a_bad_confirm_exits_2() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));

    let output = run(&[
        "--url",
        node.url.as_str(),
        "delete",
        "orders",
        "--confirm",
        "orders",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.starts_with("deleted orders up_to "), "{text}");

    let gone = reqwest::get(format!("{}/s/orders", node.url))
        .await
        .expect("get");
    assert_eq!(gone.status(), 200, "the read route stays");
    let body = gone.text().await.expect("body");
    let body: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(
        body["messages"],
        serde_json::json!([]),
        "the stream is gone"
    );

    let kept = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "kept",
        "--value",
        "1",
    ]);
    assert!(kept.status.success(), "stderr: {}", stderr(&kept));
    let refused = run(&[
        "--url",
        node.url.as_str(),
        "delete",
        "kept",
        "--confirm",
        "other",
    ]);
    assert_eq!(
        refused.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&refused)
    );
    let still = reqwest::get(format!("{}/s/kept", node.url))
        .await
        .expect("get");
    assert_eq!(still.status(), 200, "the stream remains");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_patch_show_and_delete() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));
    let taken = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(taken.status.success(), "stderr: {}", stderr(&taken));

    let file = node.dir.path().join("where.json");
    std::fs::write(&file, r#"{"where":"value.n > 1"}"#).expect("write the patch file");
    let patched = run(&[
        "--url",
        node.url.as_str(),
        "group",
        "patch",
        "g",
        "--file",
        file.to_str().expect("a path"),
    ]);
    assert!(patched.status.success(), "stderr: {}", stderr(&patched));
    assert_eq!(
        stdout(&patched).trim(),
        "where value.n > 1, push null, token false, secret false"
    );

    let shown = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert!(shown.status.success(), "stderr: {}", stderr(&shown));
    assert!(
        stdout(&shown).contains("where value.n > 1"),
        "{}",
        stdout(&shown)
    );

    let deleted = run(&["--url", node.url.as_str(), "group", "delete", "g"]);
    assert!(deleted.status.success(), "stderr: {}", stderr(&deleted));
    assert_eq!(stdout(&deleted).trim(), "ok");

    let absent = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert_eq!(absent.status.code(), Some(1), "stderr: {}", stderr(&absent));
    assert!(
        stderr(&absent).contains("no group"),
        "stderr: {}",
        stderr(&absent)
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_show_prints_secret_presence_and_json_keeps_the_body() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));
    let taken = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(taken.status.success(), "stderr: {}", stderr(&taken));

    let file = node.dir.path().join("push.json");
    std::fs::write(&file, r#"{"push":"http://127.0.0.1:9/hook"}"#).expect("write the patch file");
    let patched = run(&[
        "--url",
        node.url.as_str(),
        "group",
        "patch",
        "g",
        "--file",
        file.to_str().expect("a path"),
    ]);
    assert!(patched.status.success(), "stderr: {}", stderr(&patched));
    assert_eq!(
        stdout(&patched).trim(),
        "where null, push http://127.0.0.1:9/hook, token false, secret false"
    );

    let shown = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert!(shown.status.success(), "stderr: {}", stderr(&shown));
    assert!(
        stdout(&shown).contains("secret false"),
        "{}",
        stdout(&shown)
    );

    std::fs::write(
        &file,
        r#"{"push":"http://127.0.0.1:9/hook","secret":"s3cret"}"#,
    )
    .expect("write the patch file");
    let patched = run(&[
        "--url",
        node.url.as_str(),
        "group",
        "patch",
        "g",
        "--file",
        file.to_str().expect("a path"),
    ]);
    assert!(patched.status.success(), "stderr: {}", stderr(&patched));
    assert_eq!(
        stdout(&patched).trim(),
        "where null, push http://127.0.0.1:9/hook, token false, secret true"
    );

    let shown = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert!(shown.status.success(), "stderr: {}", stderr(&shown));
    assert!(stdout(&shown).contains("secret true"), "{}", stdout(&shown));

    let direct = reqwest::get(format!("{}/g/g", node.url))
        .await
        .expect("get");
    let want = direct.bytes().await.expect("body").to_vec();

    let json = run(&["--url", node.url.as_str(), "--json", "group", "show", "g"]);
    assert!(json.status.success(), "stderr: {}", stderr(&json));
    assert_eq!(json.stdout, want, "--json is the server body");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_rewind_makes_an_acked_message_pending_again() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));

    let taken = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(taken.status.success(), "stderr: {}", stderr(&taken));
    let receipt = stdout(&taken)
        .lines()
        .next()
        .expect("the receipt line")
        .strip_prefix("receipt ")
        .expect("a receipt prefix")
        .to_owned();
    let acked = run(&["--url", node.url.as_str(), "ack", receipt.as_str()]);
    assert!(acked.status.success(), "stderr: {}", stderr(&acked));

    let shown = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert!(shown.status.success(), "stderr: {}", stderr(&shown));
    assert!(stdout(&shown).contains("pending 0,"), "{}", stdout(&shown));

    let rewound = run(&[
        "--url",
        node.url.as_str(),
        "group",
        "rewind",
        "g",
        "--from",
        "-1d",
    ]);
    assert!(rewound.status.success(), "stderr: {}", stderr(&rewound));
    assert_eq!(stdout(&rewound).trim(), "ok");

    let shown = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert!(shown.status.success(), "stderr: {}", stderr(&shown));
    assert!(stdout(&shown).contains("pending 1,"), "{}", stdout(&shown));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_redrive_makes_a_dead_message_pending_again() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));

    let taken = run(&["--url", node.url.as_str(), "take", "orders", "--group", "g"]);
    assert!(taken.status.success(), "stderr: {}", stderr(&taken));
    let text = stdout(&taken);
    let mut lines = text.lines();
    let receipt = lines
        .next()
        .expect("the receipt line")
        .strip_prefix("receipt ")
        .expect("a receipt prefix")
        .to_owned();
    let id = lines.next().expect("the message id").to_owned();
    let settled = run(&[
        "--url",
        node.url.as_str(),
        "settle",
        receipt.as_str(),
        "--dead",
        id.as_str(),
    ]);
    assert!(settled.status.success(), "stderr: {}", stderr(&settled));

    let shown = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert!(shown.status.success(), "stderr: {}", stderr(&shown));
    assert!(stdout(&shown).contains("dead 1,"), "{}", stdout(&shown));

    let redriven = run(&["--url", node.url.as_str(), "group", "redrive", "g"]);
    assert!(redriven.status.success(), "stderr: {}", stderr(&redriven));
    assert_eq!(stdout(&redriven).trim(), "ok");

    let shown = run(&["--url", node.url.as_str(), "group", "show", "g"]);
    assert!(shown.status.success(), "stderr: {}", stderr(&shown));
    assert!(stdout(&shown).contains("pending 1,"), "{}", stdout(&shown));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_prints_the_rows_in_the_requested_format() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "{\"n\":1}",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));
    let id = stdout(&published).trim().to_owned();

    let output = run(&[
        "--url",
        node.url.as_str(),
        "query",
        "--stream",
        "orders",
        "--format",
        "ndjson",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert_eq!(text.lines().count(), 1, "{text}");
    let row: serde_json::Value =
        serde_json::from_str(text.lines().next().expect("a line")).expect("json");
    assert_eq!(row["id"], id, "{text}");

    let plain = run(&["--url", node.url.as_str(), "query", "--stream", "orders"]);
    assert!(plain.status.success(), "stderr: {}", stderr(&plain));
    let body: serde_json::Value = serde_json::from_slice(&plain.stdout).expect("json");
    assert_eq!(body["messages"][0]["id"], id, "{body}");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_prints_the_source_and_a_value_field() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "{\"n\":1}",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));

    let output = run(&["--url", node.url.as_str(), "schema", "orders"]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.starts_with("source scan, "), "{text}");
    assert!(
        text.lines().any(|line| line.starts_with("value.n ")),
        "{text}"
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graphql_prints_the_pretty_reply() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));
    let id = stdout(&published).trim().to_owned();

    let output = run(&[
        "--url",
        node.url.as_str(),
        "graphql",
        "{ search(stream: \"orders\") { messages { id } } }",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains(&format!("\"id\": \"{id}\"")), "{text}");
    let value: serde_json::Value = serde_json::from_str(&text).expect("pretty JSON");
    assert_eq!(value["data"]["search"]["messages"][0]["id"], id, "{text}");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_url_exits_3() {
    let url = silent_server();
    let output = run(&["--url", &url, "--timeout", "1", "status"]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_error_exits_1_and_prints_the_error() {
    let node = start().await;
    let url = format!("{}/nope", node.url);
    let output = run(&["--url", &url, "status"]);
    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("no route has this path"),
        "stderr: {}",
        stderr(&output)
    );
    node.stop().await;
}

fn write(node: &kit::node::Node, name: &str, text: &str) -> String {
    let path = node.dir.path().join(name);
    std::fs::write(&path, text).expect("write the body");
    path.to_str().expect("a path").to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn whoami_prints_the_admin_user() {
    let node = start_auth(KEY, state()).await;
    let admin = admin_token(KEY);
    let output = run(&["--url", node.url.as_str(), "--token", &admin, "whoami"]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim(), "user admin roles - grants 0");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_set_show_and_delete() {
    let node = start_auth(KEY, state()).await;
    let admin = admin_token(KEY);
    let file = write(&node, "user.json", r#"{"roles":["writer"]}"#);
    let set = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "set",
        "alice",
        "--file",
        &file,
    ]);
    assert!(set.status.success(), "stderr: {}", stderr(&set));
    assert_eq!(stdout(&set).trim(), "user alice roles writer");

    let show = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "show",
        "alice",
    ]);
    assert!(show.status.success(), "stderr: {}", stderr(&show));
    assert_eq!(stdout(&show).trim(), "user alice roles writer");

    let deleted = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "delete",
        "alice",
    ]);
    assert!(deleted.status.success(), "stderr: {}", stderr(&deleted));
    assert_eq!(stdout(&deleted).trim(), "ok");

    let absent = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "show",
        "alice",
    ]);
    assert_eq!(absent.status.code(), Some(1), "stderr: {}", stderr(&absent));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_set_and_show_the_grants() {
    let node = start_auth(KEY, state()).await;
    let admin = admin_token(KEY);
    let file = write(
        &node,
        "role.json",
        r#"{"grants":[{"permission":"Read","pattern":"orders"}]}"#,
    );
    let set = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "role",
        "set",
        "writer",
        "--file",
        &file,
    ]);
    assert!(set.status.success(), "stderr: {}", stderr(&set));
    assert_eq!(stdout(&set).trim(), "role writer grants 1");

    let show = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "role",
        "show",
        "writer",
    ]);
    assert!(show.status.success(), "stderr: {}", stderr(&show));
    assert_eq!(stdout(&show).trim(), "role writer grants 1");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_mint_list_and_revoke() {
    let node = start_auth(KEY, state()).await;
    let admin = admin_token(KEY);
    let role = write(
        &node,
        "role.json",
        r#"{"grants":[{"permission":"Read","pattern":"orders"}]}"#,
    );
    let set_role = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "role",
        "set",
        "writer",
        "--file",
        &role,
    ]);
    assert!(set_role.status.success(), "stderr: {}", stderr(&set_role));

    let user = write(&node, "user.json", r#"{"roles":["writer"]}"#);
    let set_user = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "set",
        "alice",
        "--file",
        &user,
    ]);
    assert!(set_user.status.success(), "stderr: {}", stderr(&set_user));

    let minted = write(
        &node,
        "token.json",
        r#"{"user":"alice","grants":[{"permission":"Read","pattern":"orders"}]}"#,
    );
    let mint = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "token",
        "mint",
        "--file",
        &minted,
    ]);
    assert!(mint.status.success(), "stderr: {}", stderr(&mint));
    let text = stdout(&mint);
    let mut lines = text.lines();
    let id = lines
        .next()
        .expect("the id line")
        .strip_prefix("id ")
        .expect("an id prefix")
        .to_owned();
    assert!(!id.is_empty(), "{text}");
    let token = lines
        .next()
        .expect("the token line")
        .strip_prefix("token ")
        .expect("a token prefix");
    assert!(token.starts_with("vdq_"), "{text}");

    let list = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "token",
        "list",
    ]);
    assert!(list.status.success(), "stderr: {}", stderr(&list));
    assert!(
        stdout(&list).contains(&format!("{id} alice grants=1")),
        "{}",
        stdout(&list)
    );

    let revoked = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "token",
        "revoke",
        &id,
    ]);
    assert!(revoked.status.success(), "stderr: {}", stderr(&revoked));
    assert_eq!(stdout(&revoked).trim(), "ok");

    let list = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "token",
        "list",
    ]);
    assert!(list.status.success(), "stderr: {}", stderr(&list));
    assert!(!stdout(&list).contains(&id), "{}", stdout(&list));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_show_drain_and_accept_loss() {
    let node = start_auth_ask(KEY, state(), canned_ask()).await;
    let admin = admin_token(KEY);
    let show = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "node",
        "show",
        "1",
    ]);
    assert!(show.status.success(), "stderr: {}", stderr(&show));
    assert_eq!(
        stdout(&show).trim(),
        "node 1 127.0.0.1:7000 member=true live=true draining=false stopping=false segments=3"
    );

    let drain = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "node",
        "drain",
        "1",
    ]);
    assert!(drain.status.success(), "stderr: {}", stderr(&drain));
    assert_eq!(stdout(&drain).trim(), "drain started");

    let accept = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "node",
        "accept-loss",
        "1",
        "--confirm",
        "1",
    ]);
    assert!(accept.status.success(), "stderr: {}", stderr(&accept));
    assert_eq!(stdout(&accept).trim(), "accepted 1");

    let refused = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "node",
        "accept-loss",
        "1",
        "--confirm",
        "2",
    ]);
    assert_eq!(
        refused.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&refused)
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_token_derives_the_token_and_never_the_key() {
    let key = std::str::from_utf8(KEY).expect("the key is text");
    let want = admin_token(KEY);
    let output = run(&["admin-token", "--key", key]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim(), want);
    assert!(!stdout(&output).contains(key), "{}", stdout(&output));
    assert!(!stderr(&output).contains(key), "{}", stderr(&output));

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
    std::fs::create_dir_all(&root).expect("scratch dir");
    let dir = tempfile::tempdir_in(&root).expect("temp dir");
    let file = dir.path().join("key");
    std::fs::write(&file, format!("VERDANDI_CLUSTER_KEY={key}\n")).expect("write the key file");
    let from_file = run(&["admin-token", "--key-file", file.to_str().expect("a path")]);
    assert!(from_file.status.success(), "stderr: {}", stderr(&from_file));
    assert_eq!(stdout(&from_file).trim(), want);
    assert!(!stdout(&from_file).contains(key), "{}", stdout(&from_file));

    let other = "fedcba9876543210fedcba9876543210";
    let key_over_env = run_with_key(&["admin-token", "--key", key], other);
    assert!(
        key_over_env.status.success(),
        "stderr: {}",
        stderr(&key_over_env)
    );
    assert_eq!(stdout(&key_over_env).trim(), want);

    let missing = run(&["admin-token"]);
    assert_eq!(
        missing.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&missing)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explicit_key_file_beats_the_environment() {
    let key = std::str::from_utf8(KEY).expect("the key is text");
    let other = "fedcba9876543210fedcba9876543210";
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
    std::fs::create_dir_all(&root).expect("scratch dir");
    let dir = tempfile::tempdir_in(&root).expect("temp dir");
    let file = dir.path().join("key");
    std::fs::write(&file, key).expect("write the key file");

    let output = run_with_key(
        &["admin-token", "--key-file", file.to_str().expect("a path")],
        other,
    );
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim(), admin_token(KEY));
    assert_ne!(stdout(&output).trim(), admin_token(other.as_bytes()));
}

#[test]
fn a_malformed_url_exits_2() {
    let output = run(&["--url", "not-a-url", "status"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    assert!(!stderr(&output).is_empty());
}

#[test]
fn a_server_that_never_answers_exits_3_within_the_timeout() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            std::thread::sleep(Duration::from_secs(10));
        }
    });

    let started = Instant::now();
    let output = run(&[
        "--url",
        &format!("http://{addr}"),
        "--timeout",
        "1",
        "status",
    ]);
    let elapsed = started.elapsed();
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(!stderr(&output).is_empty());
    assert!(elapsed < Duration::from_secs(5), "elapsed {elapsed:?}");
}

#[test]
fn a_redirect_exits_3_and_is_not_followed() {
    let target = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    target.set_nonblocking(true).expect("nonblocking");
    let target_addr = target.local_addr().expect("address");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let reply = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://{target_addr}/next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(reply.as_bytes());
        }
    });

    let output = run(&["--url", &format!("http://{addr}"), "status"]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("redirect"),
        "stderr: {}",
        stderr(&output)
    );
    assert!(target.accept().is_err(), "the client followed the redirect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_environment_supplies_the_url_and_the_flag_beats_it() {
    let node = start().await;
    let by_env = run_env(&["status"], &[("VERDANDI_URL", node.url.as_str())]);
    assert!(by_env.status.success(), "stderr: {}", stderr(&by_env));
    assert!(stdout(&by_env).contains("open mode"), "{}", stdout(&by_env));

    let dead = silent_server();

    let by_flag = run_env(
        &["--url", node.url.as_str(), "status"],
        &[("VERDANDI_URL", dead.as_str())],
    );
    assert!(by_flag.status.success(), "stderr: {}", stderr(&by_flag));

    let by_dead_env = run_env(
        &["--timeout", "1", "status"],
        &[("VERDANDI_URL", dead.as_str())],
    );
    assert_eq!(
        by_dead_env.status.code(),
        Some(3),
        "stderr: {}",
        stderr(&by_dead_env)
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_environment_supplies_the_token_and_the_flag_beats_it() {
    let node = start_auth(KEY, state()).await;
    let admin = admin_token(KEY);
    let by_env = run_env(
        &["token", "list"],
        &[
            ("VERDANDI_URL", node.url.as_str()),
            ("VERDANDI_TOKEN", admin.as_str()),
        ],
    );
    assert!(by_env.status.success(), "stderr: {}", stderr(&by_env));

    let by_flag = run_env(
        &["--token", admin.as_str(), "token", "list"],
        &[
            ("VERDANDI_URL", node.url.as_str()),
            ("VERDANDI_TOKEN", "wrong-secret"),
        ],
    );
    assert!(by_flag.status.success(), "stderr: {}", stderr(&by_flag));
    node.stop().await;
}

#[test]
fn missing_input_files_exit_2() {
    for args in [
        vec!["publish", "orders", "--file", "/does/not/exist"],
        vec!["bulk", "--file", "/does/not/exist"],
        vec!["user", "set", "alice", "--file", "/does/not/exist"],
        vec!["role", "set", "writer", "--file", "/does/not/exist"],
        vec!["graphql", "--file", "/does/not/exist"],
    ] {
        let output = run(&args);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?} stderr: {}",
            stderr(&output)
        );
        assert!(!stderr(&output).is_empty(), "{args:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_receipt_exits_1_and_prints_the_server_error() {
    let node = start().await;
    let output = run(&[
        "--url",
        node.url.as_str(),
        "settle",
        "r_00000000000000000000000000000000",
        "--ack",
        "000000000001-0000000000000001-0001",
    ]);
    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(!stderr(&output).is_empty());
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_is_never_printed_by_an_error_or_by_whoami() {
    let node = start_auth(KEY, state()).await;
    let wrong = "wrong-secret";
    let refused = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        wrong,
        "token",
        "list",
    ]);
    assert_eq!(
        refused.status.code(),
        Some(1),
        "stderr: {}",
        stderr(&refused)
    );
    assert!(!stderr(&refused).is_empty());
    assert!(!stdout(&refused).contains(wrong), "{}", stdout(&refused));
    assert!(!stderr(&refused).contains(wrong), "{}", stderr(&refused));

    let admin = admin_token(KEY);
    let who = run(&["--url", node.url.as_str(), "--token", &admin, "whoami"]);
    assert!(who.status.success(), "stderr: {}", stderr(&who));
    assert!(!stdout(&who).contains(&admin), "{}", stdout(&who));
    assert!(!stderr(&who).contains(&admin), "{}", stderr(&who));

    let missing = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "show",
        "nobody",
    ]);
    assert_eq!(
        missing.status.code(),
        Some(1),
        "stderr: {}",
        stderr(&missing)
    );
    assert!(!stdout(&missing).contains(&admin), "{}", stdout(&missing));
    assert!(!stderr(&missing).contains(&admin), "{}", stderr(&missing));
    node.stop().await;
}

#[test]
fn help_lists_every_command_and_exits_0() {
    let output = run(&["--help"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(stderr(&output), "");
    let text = stdout(&output);
    for word in [
        "status",
        "publish",
        "take",
        "read",
        "ack",
        "settle",
        "group",
        "query",
        "schema",
        "graphql",
        "token",
        "user",
        "role",
        "whoami",
        "bulk",
        "delete",
        "node",
        "admin-token",
    ] {
        assert!(text.contains(word), "help lacks {word}\n{text}");
    }
}

#[test]
fn version_prints_the_binary_name_and_the_package_version() {
    let output = run(&["--version"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(
        stdout(&output).trim(),
        format!("verdandictl {}", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn no_arguments_exits_2_and_prints_usage() {
    let output = run(&[]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output), "", "usage goes to stderr");
    let text = stderr(&output);
    assert!(
        text.contains("verdandictl [GLOBAL] <COMMAND> [ARGS]"),
        "{text}"
    );
    assert!(text.contains("status"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_keeps_the_response_body_unchanged_in_both_modes() {
    let node = start().await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "{\"n\":1}",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));

    let direct = reqwest::get(format!("{}/q?stream=orders", node.url))
        .await
        .expect("get")
        .bytes()
        .await
        .expect("body")
        .to_vec();

    let plain = run(&["--url", node.url.as_str(), "query", "--stream", "orders"]);
    assert!(plain.status.success(), "stderr: {}", stderr(&plain));
    assert_eq!(plain.stdout, direct);

    let json = run(&[
        "--url",
        node.url.as_str(),
        "--json",
        "query",
        "--stream",
        "orders",
    ]);
    assert!(json.status.success(), "stderr: {}", stderr(&json));
    assert_eq!(json.stdout, direct);
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_rejects_a_stream_with_a_fragment() {
    let node = start().await;
    let output = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders#x",
        "--value",
        "1",
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    let read = run(&["--url", node.url.as_str(), "read", "orders"]);
    assert!(read.status.success(), "stderr: {}", stderr(&read));
    assert_eq!(stdout(&read), "", "no orders stream was created");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_rejects_a_stream_with_a_query() {
    let node = start().await;
    let output = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders?delay=5",
        "--value",
        "1",
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_rejects_a_stream_with_a_fragment() {
    let node = start().await;
    let output = run(&["--url", node.url.as_str(), "schema", "orders#x"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn take_rejects_a_selector_with_a_query() {
    let node = start().await;
    let output = run(&["--url", node.url.as_str(), "take", "s?x=1", "--group", "g"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_rejects_a_path_traversal_stream() {
    let node = start().await;
    let output = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "../../n/1/drain",
        "--value",
        "1",
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_delete_rejects_a_fragment_name() {
    let node = start_auth(KEY, state()).await;
    let admin = admin_token(KEY);
    let file = write(&node, "user.json", r#"{"roles":["writer"]}"#);
    let set = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "set",
        "alice",
        "--file",
        &file,
    ]);
    assert!(set.status.success(), "stderr: {}", stderr(&set));

    let deleted = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "delete",
        "alice#x",
    ]);
    assert_eq!(
        deleted.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&deleted)
    );
    let shown = run(&[
        "--url",
        node.url.as_str(),
        "--token",
        &admin,
        "user",
        "show",
        "alice",
    ]);
    assert!(
        shown.status.success(),
        "alice still exists: {}",
        stderr(&shown)
    );

    let backslash = run(&["user", "delete", "a\\b"]);
    assert_eq!(
        backslash.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&backslash)
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_receipt_exits_2() {
    let node = start().await;
    let output = run(&["--url", node.url.as_str(), "ack", "not-a-receipt"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    node.stop().await;
}

#[test]
fn a_url_without_a_scheme_exits_2() {
    let output = run(&["--url", "localhost:8080", "status"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
}

#[test]
fn a_url_with_a_query_exits_2() {
    let output = run(&["--url", "http://h?x=1", "status"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
}

#[test]
fn node_accept_loss_sends_the_canonical_node_id_and_confirm() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 2048];
            let n = stream.read(&mut buf).unwrap_or(0);
            let text = String::from_utf8_lossy(&buf[..n]).into_owned();
            let line = text.lines().next().unwrap_or("").to_owned();
            let _ = tx.send(line);
            let _ = stream.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"accepted\":7}",
            );
        }
    });

    let output = run(&[
        "--url",
        &format!("http://{addr}"),
        "node",
        "accept-loss",
        "007",
        "--confirm",
        "007",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim(), "accepted 7");
    let line = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the request line");
    assert_eq!(line, "POST /n/7/accept-loss?confirm=7 HTTP/1.1");
}

#[test]
fn a_header_value_with_a_newline_exits_2() {
    let token = run(&["--token", "bad\ntoken", "status"]);
    assert_eq!(token.status.code(), Some(2), "stderr: {}", stderr(&token));

    let key = run(&[
        "publish",
        "orders",
        "--value",
        "1",
        "--idempotency-key",
        "bad\nkey",
    ]);
    assert_eq!(key.status.code(), Some(2), "stderr: {}", stderr(&key));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_take_wait_uses_a_timeout_past_the_default() {
    let node = start().await;
    let url = node.url.clone();
    let take = std::thread::spawn(move || {
        run(&[
            "--url",
            &url,
            "--timeout",
            "2",
            "take",
            "orders",
            "--group",
            "g",
            "--wait",
            "5",
        ])
    });
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let published = run(&[
        "--url",
        node.url.as_str(),
        "publish",
        "orders",
        "--value",
        "1",
    ]);
    assert!(published.status.success(), "stderr: {}", stderr(&published));

    let output = take.join().expect("the take thread");
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    let mut lines = text.lines();
    assert!(
        lines
            .next()
            .is_some_and(|line| line.starts_with("receipt ")),
        "{text}"
    );
    assert!(lines.next().is_some(), "{text}");
    node.stop().await;
}

#[test]
fn an_empty_admin_key_exits_2() {
    let direct = run(&["admin-token", "--key", ""]);
    assert_eq!(direct.status.code(), Some(2), "stderr: {}", stderr(&direct));

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
    std::fs::create_dir_all(&root).expect("scratch dir");
    let dir = tempfile::tempdir_in(&root).expect("temp dir");

    let empty = dir.path().join("empty");
    std::fs::write(&empty, "").expect("write the empty key");
    let from_empty = run(&["admin-token", "--key-file", empty.to_str().expect("a path")]);
    assert_eq!(
        from_empty.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&from_empty)
    );

    let blank = dir.path().join("blank");
    std::fs::write(&blank, "   \n").expect("write the blank key");
    let from_blank = run(&["admin-token", "--key-file", blank.to_str().expect("a path")]);
    assert_eq!(
        from_blank.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&from_blank)
    );
}

#[test]
fn a_value_that_starts_with_two_dashes_is_missing() {
    let output = run(&["publish", "s", "--value", "--stdin"]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
}

#[test]
fn a_file_body_over_16_mib_exits_2() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
    std::fs::create_dir_all(&root).expect("scratch dir");
    let dir = tempfile::tempdir_in(&root).expect("temp dir");
    let big = dir.path().join("big");
    let file = std::fs::File::create(&big).expect("create the big file");
    file.set_len(16 * 1024 * 1024 + 1)
        .expect("make a sparse big file");
    let path = big.to_str().expect("a path");

    for args in [
        vec!["publish", "orders", "--file", path],
        vec!["bulk", "--file", path],
    ] {
        let output = run(&args);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?} stderr: {}",
            stderr(&output)
        );
    }
}

#[test]
fn a_stdin_body_over_16_mib_exits_2() {
    let mut child = command()
        .args(["publish", "orders", "--stdin"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn verdandictl");
    let mut stdin = child.stdin.take().expect("piped stdin");
    let chunk = vec![b'x'; 1024 * 1024];
    for _ in 0..16 {
        stdin.write_all(&chunk).expect("write 16 MiB");
    }
    stdin.write_all(b"x").expect("write the last byte");
    drop(stdin);
    let output = child.wait_with_output().expect("wait for verdandictl");
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
}

fn reply_server(body: &'static str) -> (String, std::sync::mpsc::Receiver<String>) {
    let reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut request = String::new();
            loop {
                let mut chunk = [0u8; 1024];
                let n = match stream.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(_) => break,
                };
                request.push_str(&String::from_utf8_lossy(&chunk[..n]));
                if let Some(end) = request.find("\r\n\r\n") {
                    let head = request[..end].to_lowercase();
                    let length = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            let _ = tx.send(request);
            let _ = stream.write_all(reply.as_bytes());
        }
    });
    (format!("http://{addr}"), rx)
}

#[test]
fn node_chaos_get_reaches_the_path_and_prints_the_spec() {
    let (url, request) = reply_server(r#"{"chaos":"duplicate=1%"}"#);
    let output = run(&["--url", &url, "node", "chaos", "7"]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim(), "chaos duplicate=1%");
    let request = request
        .recv_timeout(Duration::from_secs(5))
        .expect("the request");
    assert!(
        request.starts_with("GET /n/7/chaos HTTP/1.1\r\n"),
        "{request}"
    );
}

#[test]
fn node_chaos_post_sends_the_raw_spec_and_prints_off() {
    let (url, request) = reply_server(r#"{"chaos":""}"#);
    let output = run(&["--url", &url, "node", "chaos", "007", "duplicate=1%"]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim(), "chaos off");
    let request = request
        .recv_timeout(Duration::from_secs(5))
        .expect("the request");
    assert!(
        request.starts_with("POST /n/7/chaos HTTP/1.1\r\n"),
        "{request}"
    );
    let lower = request.to_lowercase();
    assert!(lower.contains("content-type: text/plain\r\n"), "{request}");
    assert!(request.ends_with("\r\n\r\nduplicate=1%"), "{request}");
}

#[test]
fn node_chaos_without_an_id_or_with_extras_exits_2() {
    let no_id = run(&["node", "chaos"]);
    assert_eq!(no_id.status.code(), Some(2), "stderr: {}", stderr(&no_id));
    let extras = run(&["node", "chaos", "7", "duplicate=1%", "extra"]);
    assert_eq!(extras.status.code(), Some(2), "stderr: {}", stderr(&extras));
}

#[test]
fn node_chaos_refuses_a_path_injection_id_before_any_request() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    listener.set_nonblocking(true).expect("nonblocking");
    let output = run(&[
        "--url",
        &format!("http://{addr}"),
        "node",
        "chaos",
        "../../n/1/drain",
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr: {}", stderr(&output));
    assert!(listener.accept().is_err(), "a request was made");
}
