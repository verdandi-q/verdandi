use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, HeaderMap};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir_in};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use verdandi::runner::{Runner, own_id};
use verdandi_core::Timing;
use verdandi_core::auth::admin_token;
use verdandi_http::Node;
use verdandi_store::engine::{Engine, Error, Handle, NewMessage, OsRandom, WallClock};
use verdandi_store::fs::RealFs;

const KEY: &[u8] = b"cluster key";
const BOUND: Duration = Duration::from_secs(120);

struct Member {
    runner: Runner,
    http: SocketAddr,
    client: Client,
    handle: Handle,
    engine: JoinHandle<Result<(), Error>>,
}

fn auth_client() -> Client {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        format!("Bearer {}", admin_token(KEY))
            .parse()
            .expect("a header value"),
    );
    Client::builder().default_headers(headers).build().unwrap()
}

impl Member {
    async fn start(
        peers: Vec<(u64, String)>,
        found: bool,
        dir: &Path,
        serves_data: bool,
        bind: &str,
    ) -> Member {
        let me = own_id(dir).unwrap();
        let store = dir.join(if serves_data { "store" } else { "empty" });
        std::fs::create_dir_all(&store).unwrap();
        let (engine, handle) =
            Engine::open_as(RealFs, &store, Arc::new(WallClock), Box::new(OsRandom), me)
                .await
                .unwrap();
        let engine = tokio::spawn(engine.run());
        let runner = Runner::launch(
            KEY,
            bind,
            peers,
            found,
            dir.into(),
            None,
            serves_data.then(|| handle.clone()),
        )
        .await
        .unwrap();
        let node = Node::default();
        node.set(handle.clone()).ok().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = listener.local_addr().unwrap();
        tokio::spawn(verdandi_http::serve_with(
            listener,
            node,
            Some(Arc::new(runner.cluster(KEY))),
            std::future::pending(),
        ));
        Member {
            runner,
            http,
            client: auth_client(),
            handle,
            engine,
        }
    }

    fn peer(&self) -> (u64, String) {
        (self.runner.id(), self.runner.addr().to_owned())
    }

    async fn readyz(&self) -> (StatusCode, String) {
        let reply = reqwest::get(format!("http://{}/readyz", self.http))
            .await
            .unwrap();
        (reply.status(), reply.text().await.unwrap())
    }

    async fn crash(self) {
        self.runner.stop().await;
        self.engine.abort();
    }
}

struct Cluster {
    members: [Option<Member>; 3],
    dirs: [TempDir; 3],
}

fn tempdir() -> TempDir {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/hardening-dirs");
    std::fs::create_dir_all(&root).unwrap();
    tempdir_in(root).unwrap()
}

fn message(size: usize) -> NewMessage {
    NewMessage {
        stream: "s".to_owned(),
        headers: Vec::new(),
        value: vec![b'x'; size],
        timing: Timing::default(),
    }
}

impl Cluster {
    fn at(&self, i: usize) -> &Member {
        self.members[i].as_ref().unwrap()
    }

    async fn form_with_a_segment_written_by_the_first_node(
        messages: usize,
        size: usize,
    ) -> Cluster {
        let dirs = [tempdir(), tempdir(), tempdir()];
        let a = Member::start(Vec::new(), true, dirs[0].path(), true, "127.0.0.1:0").await;
        let b = Member::start(vec![a.peer()], false, dirs[1].path(), true, "127.0.0.1:0").await;
        let c = Member::start(
            vec![a.peer(), b.peer()],
            false,
            dirs[2].path(),
            true,
            "127.0.0.1:0",
        )
        .await;
        let all: BTreeSet<u64> = [&a, &b, &c].map(|m| m.runner.id()).into();
        timeout(BOUND, async {
            while ![&a, &b, &c]
                .iter()
                .all(|m| m.runner.members() == all && m.runner.leader().is_some())
            {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the cluster forms");
        for _ in 0..messages {
            timeout(BOUND, async {
                while a.handle.publish(vec![message(size)], None).await.is_err() {
                    sleep(Duration::from_millis(500)).await;
                }
            })
            .await
            .expect("two durable copies");
        }
        Cluster {
            members: [Some(a), Some(b), Some(c)],
            dirs,
        }
    }

    async fn the_other_holder(&self) -> usize {
        timeout(BOUND, async {
            loop {
                for i in [1, 2] {
                    if !self.at(i).handle.segments().await.unwrap().is_empty() {
                        return i;
                    }
                }
                sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .expect("a second node holds a copy")
    }

    async fn crash(&mut self, i: usize) {
        self.members[i].take().unwrap().crash().await;
    }

    async fn restart_unable_to_receive_data(&mut self, i: usize, bind: String) {
        let peer = self.at(0).peer();
        let back = Member::start(vec![peer], false, self.dirs[i].path(), false, &bind).await;
        self.members[i] = Some(back);
    }

    async fn readyz_until(&self, on: usize, wanted: StatusCode) -> String {
        timeout(BOUND, async {
            loop {
                let (status, body) = self.at(on).readyz().await;
                if status == wanted {
                    return body;
                }
                sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("/readyz never answered {wanted}"))
    }

    async fn take(&self, on: usize) -> (String, String) {
        let url = format!("http://{}/s/s?group=g&limit=1&lease=600", self.at(on).http);
        let body = timeout(BOUND, async {
            loop {
                let reply = self.at(on).client.get(&url).send().await.unwrap();
                if reply.status() == StatusCode::OK {
                    return reply.bytes().await.unwrap();
                }
                sleep(Duration::from_millis(500)).await;
            }
        })
        .await
        .expect("a take");
        let taken: Value = serde_json::from_slice(&body).unwrap();
        (
            taken["receipt"].as_str().unwrap().to_owned(),
            taken["messages"][0]["id"].as_str().unwrap().to_owned(),
        )
    }

    async fn settle(&self, on: usize, receipt: &str, id: &str) -> StatusCode {
        self.at(on)
            .client
            .post(format!("http://{}/r/{receipt}", self.at(on).http))
            .header("content-type", "application/json")
            .body(json!({ "ack": [id] }).to_string())
            .send()
            .await
            .unwrap()
            .status()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn readyz_answers_503_while_a_restarted_holder_lacks_a_segment_that_meta_named_at_boot() {
    let mut c = Cluster::form_with_a_segment_written_by_the_first_node(1, 1).await;
    let x = c.the_other_holder().await;
    assert_eq!(c.at(x).readyz().await.0, StatusCode::OK);

    let again = c.at(x).runner.addr().to_string();
    c.crash(x).await;
    c.restart_unable_to_receive_data(x, again).await;

    let body = c.readyz_until(x, StatusCode::SERVICE_UNAVAILABLE).await;
    assert!(
        body.contains("does not yet hold every segment"),
        "unexpected 503 body: {body}"
    );
    assert_eq!(c.at(0).readyz().await.0, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_settle_answers_503_while_a_dead_isr_member_is_in_meta_and_200_after_meta_drops_it() {
    let mut c = Cluster::form_with_a_segment_written_by_the_first_node(8, 1).await;
    let x = c.the_other_holder().await;
    c.crash(x).await;
    let (receipt, id) = c.take(0).await;
    assert_eq!(
        c.settle(0, &receipt, &id).await,
        StatusCode::SERVICE_UNAVAILABLE,
        "the settle right after the crash"
    );

    let mut answers = Vec::new();
    for _ in 0..6 {
        let (receipt, id) = c.take(0).await;
        answers.push(c.settle(0, &receipt, &id).await);
        if answers.last() == Some(&StatusCode::OK) {
            break;
        }
    }
    assert_eq!(
        answers.last(),
        Some(&StatusCode::OK),
        "no settle answered 200 after Meta should drop the dead member: {answers:?}"
    );
    assert!(
        answers[..answers.len() - 1]
            .iter()
            .all(|a| *a == StatusCode::SERVICE_UNAVAILABLE),
        "{answers:?}"
    );
}
