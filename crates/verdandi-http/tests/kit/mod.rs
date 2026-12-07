use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use reqwest::header::HeaderMap;
use reqwest::{Body, Client, Method, RequestBuilder, StatusCode};
use serde_json::Value;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tracing::Level;
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::fmt::MakeWriter;
use verdandi_http::{Cluster, Peers};
use verdandi_store::engine::{Engine, Error, Handle, OsRandom, Random, TestClock};
use verdandi_store::fs::{Fs, FsStat, RealFs};

pub const START_MS: u64 = 1_790_000_000_000;

pub struct Node {
    pub url: String,
    pub clock: TestClock,
    pub handle: Handle,
    http: Client,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    server: JoinHandle<std::io::Result<()>>,
    engine: JoinHandle<Result<(), Error>>,
}

pub struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub bytes: Vec<u8>,
    pub body: Value,
}

pub fn scratch() -> TempDir {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
    std::fs::create_dir_all(&root).expect("scratch dir");
    TempDir::new_in(root).expect("temp dir")
}

pub async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    (listener, url)
}

pub async fn start(dir: &Path, clock: &TestClock) -> Node {
    start_on(RealFs, dir, clock).await
}

pub async fn start_on<F: Fs + Clone>(fs: F, dir: &Path, clock: &TestClock) -> Node {
    start_as(fs, dir, clock, Box::new(OsRandom)).await
}

pub async fn start_as<F: Fs + Clone>(
    fs: F,
    dir: &Path,
    clock: &TestClock,
    random: Box<dyn Random>,
) -> Node {
    let (listener, url) = listen().await;
    start_open(fs, listener, url, dir, clock, random, None).await
}

pub async fn start_cluster(dir: &Path, clock: &TestClock, cluster: Option<Arc<Cluster>>) -> Node {
    start_full(dir, clock, cluster).await
}

pub async fn start_on_cluster<F: Fs + Clone>(
    fs: F,
    dir: &Path,
    clock: &TestClock,
    cluster: Option<Arc<Cluster>>,
) -> Node {
    let (listener, url) = listen().await;
    start_open(fs, listener, url, dir, clock, Box::new(OsRandom), cluster).await
}

#[derive(Clone)]
pub struct Ephemeral<F>(pub F);

impl<F: Fs> Fs for Ephemeral<F> {
    type File = F::File;

    fn create(&self, path: &Path) -> io::Result<Self::File> {
        self.0.create(path)
    }

    fn open(&self, path: &Path) -> io::Result<Self::File> {
        self.0.open(path)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.0.sync_dir(dir)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.0.rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.0.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.0.list(dir)
    }

    fn statfs(&self, path: &Path) -> io::Result<FsStat> {
        let mut stat = self.0.statfs(path)?;
        stat.ephemeral = true;
        Ok(stat)
    }
}

async fn start_full(dir: &Path, clock: &TestClock, cluster: Option<Arc<Cluster>>) -> Node {
    let (listener, url) = listen().await;
    start_on_listener(listener, url, dir, clock, cluster).await
}

async fn start_on_listener(
    listener: TcpListener,
    url: String,
    dir: &Path,
    clock: &TestClock,
    cluster: Option<Arc<Cluster>>,
) -> Node {
    start_open(
        RealFs,
        listener,
        url,
        dir,
        clock,
        Box::new(OsRandom),
        cluster,
    )
    .await
}

async fn start_open<F: Fs + Clone>(
    fs: F,
    listener: TcpListener,
    url: String,
    dir: &Path,
    clock: &TestClock,
    random: Box<dyn Random>,
    cluster: Option<Arc<Cluster>>,
) -> Node {
    let (engine, handle) = Engine::open(fs, dir, Arc::new(clock.clone()), random)
        .await
        .expect("open");
    let engine = tokio::spawn(engine.run());
    let probe = handle.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(verdandi_http::serve_with(
        listener,
        Arc::new(OnceLock::from(handle)),
        cluster,
        async move {
            let _ = stopped.await;
        },
    ));
    Node {
        url,
        clock: clock.clone(),
        handle: probe,
        http: Client::new(),
        stop: Some(stop),
        server,
        engine,
    }
}

pub async fn start_pair<F>(
    dir_a: &Path,
    dir_b: &Path,
    clock_a: &TestClock,
    clock_b: &TestClock,
    build: F,
) -> (Node, Node)
where
    F: Fn(u64, u16, u16, Box<dyn Fn() -> Peers + Send + Sync>) -> Cluster,
{
    let (listener_a, url_a) = listen().await;
    let (listener_b, url_b) = listen().await;
    let port_a = listener_a.local_addr().expect("address").port();
    let port_b = listener_b.local_addr().expect("address").port();
    let addrs = Arc::new(Mutex::new(BTreeMap::new()));
    let cluster_a = build(1, port_a, port_b, peers_of(1, addrs.clone()));
    let cluster_b = build(2, port_b, port_a, peers_of(2, addrs.clone()));
    {
        let mut addrs = addrs.lock().unwrap();
        addrs.insert(1, format!("127.0.0.1:{port_a}"));
        addrs.insert(2, format!("127.0.0.1:{port_b}"));
    }
    let a = start_on_listener(listener_a, url_a, dir_a, clock_a, Some(Arc::new(cluster_a))).await;
    let b = start_on_listener(listener_b, url_b, dir_b, clock_b, Some(Arc::new(cluster_b))).await;
    (a, b)
}

pub async fn start_pair_as<F>(
    dir_a: &Path,
    dir_b: &Path,
    clock_a: &TestClock,
    clock_b: &TestClock,
    random_a: Box<dyn Random>,
    random_b: Box<dyn Random>,
    build: F,
) -> (Node, Node)
where
    F: Fn(u64, u16, u16, Box<dyn Fn() -> Peers + Send + Sync>) -> Cluster,
{
    let (listener_a, url_a) = listen().await;
    let (listener_b, url_b) = listen().await;
    let port_a = listener_a.local_addr().expect("address").port();
    let port_b = listener_b.local_addr().expect("address").port();
    let addrs = Arc::new(Mutex::new(BTreeMap::new()));
    let cluster_a = build(1, port_a, port_b, peers_of(1, addrs.clone()));
    let cluster_b = build(2, port_b, port_a, peers_of(2, addrs.clone()));
    {
        let mut addrs = addrs.lock().unwrap();
        addrs.insert(1, format!("127.0.0.1:{port_a}"));
        addrs.insert(2, format!("127.0.0.1:{port_b}"));
    }
    let a = start_open(
        RealFs,
        listener_a,
        url_a,
        dir_a,
        clock_a,
        random_a,
        Some(Arc::new(cluster_a)),
    )
    .await;
    let b = start_open(
        RealFs,
        listener_b,
        url_b,
        dir_b,
        clock_b,
        random_b,
        Some(Arc::new(cluster_b)),
    )
    .await;
    (a, b)
}

// allow: three nodes each need a directory, a clock and a random source
#[allow(clippy::too_many_arguments)]
pub async fn start_trio_as<F>(
    dir_a: &Path,
    dir_b: &Path,
    dir_c: &Path,
    clock_a: &TestClock,
    clock_b: &TestClock,
    clock_c: &TestClock,
    random_a: Box<dyn Random>,
    random_b: Box<dyn Random>,
    random_c: Box<dyn Random>,
    build: F,
) -> (Node, Node, Node)
where
    F: Fn(u64, &BTreeMap<u64, u16>, Box<dyn Fn() -> Peers + Send + Sync>) -> Cluster,
{
    let (listener_a, url_a) = listen().await;
    let (listener_b, url_b) = listen().await;
    let (listener_c, url_c) = listen().await;
    let ports = BTreeMap::from([
        (1, listener_a.local_addr().expect("address").port()),
        (2, listener_b.local_addr().expect("address").port()),
        (3, listener_c.local_addr().expect("address").port()),
    ]);
    let addrs = Arc::new(Mutex::new(BTreeMap::new()));
    let cluster_a = build(1, &ports, peers_of(1, addrs.clone()));
    let cluster_b = build(2, &ports, peers_of(2, addrs.clone()));
    let cluster_c = build(3, &ports, peers_of(3, addrs.clone()));
    {
        let mut addrs = addrs.lock().unwrap();
        for (id, port) in &ports {
            addrs.insert(*id, format!("127.0.0.1:{port}"));
        }
    }
    let a = start_open(
        RealFs,
        listener_a,
        url_a,
        dir_a,
        clock_a,
        random_a,
        Some(Arc::new(cluster_a)),
    )
    .await;
    let b = start_open(
        RealFs,
        listener_b,
        url_b,
        dir_b,
        clock_b,
        random_b,
        Some(Arc::new(cluster_b)),
    )
    .await;
    let c = start_open(
        RealFs,
        listener_c,
        url_c,
        dir_c,
        clock_c,
        random_c,
        Some(Arc::new(cluster_c)),
    )
    .await;
    (a, b, c)
}

fn peers_of(
    me: u64,
    addrs: Arc<Mutex<BTreeMap<u64, String>>>,
) -> Box<dyn Fn() -> Peers + Send + Sync> {
    Box::new(move || {
        let addrs = addrs.lock().unwrap().clone();
        Peers {
            me,
            leaders: addrs.keys().copied().collect(),
            addrs,
        }
    })
}

pub async fn boot() -> (TempDir, Node) {
    let dir = scratch();
    let node = start(dir.path(), &TestClock::new(START_MS)).await;
    (dir, node)
}

impl Node {
    pub fn get(&self, path: &str) -> RequestBuilder {
        self.http.get(format!("{}{path}", self.url))
    }

    pub fn post(&self, path: &str, body: impl Into<Body>) -> RequestBuilder {
        self.http.post(format!("{}{path}", self.url)).body(body)
    }

    pub fn put(&self, path: &str, body: impl Into<Body>) -> RequestBuilder {
        self.http.put(format!("{}{path}", self.url)).body(body)
    }

    pub fn delete(&self, path: &str) -> RequestBuilder {
        self.http.delete(format!("{}{path}", self.url))
    }

    pub fn request(&self, method: Method, path: &str, token: Option<&str>) -> RequestBuilder {
        let mut request = self.http.request(method, format!("{}{path}", self.url));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        request
    }

    pub async fn stop(mut self) {
        drop(self.http);
        drop(self.handle);
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let served = tokio::time::timeout(Duration::from_secs(10), self.server)
            .await
            .expect("the server stops");
        served.expect("join").expect("clean stop");
        let stopped = tokio::time::timeout(Duration::from_secs(10), self.engine)
            .await
            .expect("the engine stops when the server goes");
        stopped.expect("join").expect("clean stop");
    }
}

pub async fn call(request: RequestBuilder) -> Reply {
    let response = request.send().await.expect("send");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.bytes().await.expect("body").to_vec();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|e| panic!("a JSON body: {e:?}: {}", String::from_utf8_lossy(&bytes)))
    };
    Reply {
        status,
        headers,
        bytes,
        body,
    }
}

pub fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("an array")
        .iter()
        .map(|v| v.as_str().expect("a string").to_owned())
        .collect()
}

pub fn ids(reply: &Reply) -> Vec<String> {
    strings(&reply.body["ids"])
}

pub fn taken(reply: &Reply) -> Vec<String> {
    reply.body["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|m| m["id"].as_str().expect("an id").to_owned())
        .collect()
}

pub fn refused(reply: &Reply, status: StatusCode) {
    assert_eq!(reply.status, status, "body: {}", reply.body);
    assert!(reply.body["error"].is_string(), "no error: {}", reply.body);
    assert!(reply.body["next"].is_string(), "no next: {}", reply.body);
}

pub async fn read_until(node: &Node, path: &str, count: usize) -> Reply {
    let found = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = call(node.get(path)).await;
            if taken(&reply).len() >= count {
                return reply;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    found.expect("the messages did not appear")
}

#[derive(Clone, Default)]
pub struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl LogBuffer {
    pub fn lines(&self) -> Vec<String> {
        let bytes = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        String::from_utf8_lossy(&bytes)
            .lines()
            .map(|line| line.trim_start().to_owned())
            .collect()
    }
}

impl io::Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl MakeWriter<'_> for LogBuffer {
    type Writer = LogBuffer;

    fn make_writer(&self) -> LogBuffer {
        self.clone()
    }
}

pub fn capture_log() -> (DefaultGuard, LogBuffer) {
    let buffer = LogBuffer::default();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(Level::INFO)
            .without_time()
            .with_writer(buffer.clone())
            .finish(),
    );
    (guard, buffer)
}
