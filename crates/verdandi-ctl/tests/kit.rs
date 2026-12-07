// allow: the kit is compiled as its own test target and shared by the others
#[allow(dead_code)]
pub mod node {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::Duration;

    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use verdandi_core::auth::{Role, TokenRecord, User};
    use verdandi_http::{Ask, AuthChange, AuthView, Cluster, NodeInfo, Op, Peers, RandomFn, Reply};
    use verdandi_store::engine::{Engine, Error, OsRandom, TestClock};
    use verdandi_store::fs::RealFs;

    pub const START_MS: u64 = 1_790_000_000_000;

    pub struct State {
        pub users: Vec<User>,
        pub roles: Vec<Role>,
        pub tokens: Vec<TokenRecord>,
    }

    impl State {
        pub fn view(&self) -> AuthView {
            AuthView {
                users: self.users.clone(),
                roles: self.roles.clone(),
                tokens: self.tokens.clone(),
            }
        }

        pub fn apply(&mut self, change: AuthChange) {
            match change {
                AuthChange::PutUser(user) => {
                    self.users.retain(|known| known.name != user.name);
                    self.users.push(user);
                }
                AuthChange::PutRole(role) => {
                    self.roles.retain(|known| known.name != role.name);
                    self.roles.push(role);
                }
                AuthChange::DeleteUser(name) => self.users.retain(|known| known.name != name),
                AuthChange::DeleteRole(name) => self.roles.retain(|known| known.name != name),
                AuthChange::Mint(record) => self.tokens.push(record),
                AuthChange::Revoke(id) => self.tokens.retain(|known| known.id != id),
            }
        }
    }

    pub fn state() -> Arc<Mutex<State>> {
        Arc::new(Mutex::new(State {
            users: Vec::new(),
            roles: Vec::new(),
            tokens: Vec::new(),
        }))
    }

    fn filler() -> RandomFn {
        let counter = AtomicU8::new(1);
        Box::new(move |bytes: &mut [u8]| {
            let seed = counter.fetch_add(1, Ordering::SeqCst);
            for (at, byte) in bytes.iter_mut().enumerate() {
                *byte = seed.wrapping_add(at as u8);
            }
        })
    }

    pub fn canned_ask() -> Ask {
        Box::new(|op| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let reply = match op {
                Op::Info(id) => Reply::Info(Some(NodeInfo {
                    id,
                    address: "127.0.0.1:7000".to_owned(),
                    member: true,
                    live: true,
                    draining: false,
                    stopping: false,
                    segments: 3,
                })),
                Op::Drain => Reply::Done,
                Op::Accept(_) => Reply::Accept {
                    ok: true,
                    quorum: true,
                },
            };
            let _ = tx.send(reply);
            rx
        })
    }

    fn cluster(key: &[u8], state: Arc<Mutex<State>>, ask: Option<Ask>) -> Arc<Cluster> {
        let for_view = state.clone();
        let mut cluster = Cluster::new(
            key.to_vec(),
            Box::new(|_| Vec::new()),
            Box::new(|| "{}".to_owned()),
        )
        .with_auth(Box::new(move || for_view.lock().unwrap().view()))
        .with_propose(Box::new(move |change: AuthChange| {
            state.lock().unwrap().apply(change);
            Box::pin(async { Ok::<(), String>(()) })
        }))
        .with_random(filler());
        if let Some(ask) = ask {
            cluster = cluster.with_ask(ask).with_peers(Box::new(|| Peers {
                me: 1,
                addrs: BTreeMap::new(),
                leaders: BTreeSet::new(),
            }));
        }
        Arc::new(cluster)
    }

    pub struct Node {
        pub url: String,
        pub clock: TestClock,
        pub dir: TempDir,
        stop: Option<tokio::sync::oneshot::Sender<()>>,
        server: JoinHandle<std::io::Result<()>>,
        engine: JoinHandle<Result<(), Error>>,
    }

    pub async fn start() -> Node {
        boot(None).await
    }

    pub async fn start_auth(key: &[u8], state: Arc<Mutex<State>>) -> Node {
        boot(Some(cluster(key, state, None))).await
    }

    pub async fn start_auth_ask(key: &[u8], state: Arc<Mutex<State>>, ask: Ask) -> Node {
        boot(Some(cluster(key, state, Some(ask)))).await
    }

    async fn boot(cluster: Option<Arc<Cluster>>) -> Node {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&root).expect("scratch dir");
        let dir = TempDir::new_in(root).expect("temp dir");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("address"));
        let clock = TestClock::new(START_MS);
        let (engine, handle) = Engine::open(
            RealFs,
            dir.path(),
            Arc::new(clock.clone()),
            Box::new(OsRandom),
        )
        .await
        .expect("open");
        let engine = tokio::spawn(engine.run());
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
            clock,
            dir,
            stop: Some(stop),
            server,
            engine,
        }
    }

    impl Node {
        pub async fn stop(mut self) {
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
}
