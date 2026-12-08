use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tempfile::{TempDir, tempdir_in};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use verdandi::runner::Runner;
use verdandi_core::Timing;
use verdandi_core::chaos::parse;
use verdandi_store::engine::{Engine, Error, Handle, Key, NewMessage, OsRandom, WallClock};
use verdandi_store::fs::RealFs;

const KEY: &[u8] = b"cluster key";
const BOUND: Duration = Duration::from_secs(60);

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/chaos-dirs")
}

fn tempdir() -> TempDir {
    std::fs::create_dir_all(root()).unwrap();
    tempdir_in(root()).unwrap()
}

fn message(value: &str) -> NewMessage {
    NewMessage {
        stream: "s".to_owned(),
        headers: Vec::new(),
        value: value.as_bytes().to_vec(),
        timing: Timing::default(),
    }
}

async fn until<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    timeout(BOUND, async {
        loop {
            if let Some(found) = check().await {
                return found;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out: {what}"))
}

struct Member {
    runner: Runner,
    handle: Handle,
    engine: JoinHandle<Result<(), Error>>,
}

async fn member(peers: Vec<(u64, String)>, found: bool, dir: &Path) -> Member {
    let store = dir.join("store");
    std::fs::create_dir_all(&store).unwrap();
    let (engine, handle) = Engine::open(RealFs, &store, Arc::new(WallClock), Box::new(OsRandom))
        .await
        .unwrap();
    let engine = tokio::spawn(engine.run());
    let runner = Runner::launch(
        KEY,
        "127.0.0.1:0",
        peers,
        found,
        dir.into(),
        None,
        Some(handle.clone()),
    )
    .await
    .unwrap();
    Member {
        runner,
        handle,
        engine,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicated_frames_still_deliver_one_message() {
    let dirs = [tempdir(), tempdir()];
    let a = member(Vec::new(), true, dirs[0].path()).await;
    let pa = (a.runner.id(), a.runner.addr().to_owned());
    let b = member(vec![pa], false, dirs[1].path()).await;
    let all: BTreeSet<u64> = [a.runner.id(), b.runner.id()].into();
    until("the cluster forms", async || {
        [&a, &b]
            .iter()
            .all(|m| m.runner.members() == all && m.runner.leader().is_some())
            .then_some(())
    })
    .await;
    for m in [&a, &b] {
        m.runner.set_chaos(parse("duplicate=100%").unwrap());
    }
    let key = Key {
        scope: "s".to_owned(),
        key: "one".to_owned(),
    };
    let published = until("a publish succeeds", async || {
        a.handle
            .publish(vec![message("one")], Some(key.clone()))
            .await
            .ok()
    })
    .await;
    assert_eq!(published.count, 1);
    for _ in 0..2 {
        for member in [&a, &b] {
            let rows = until("each node reads the message once", async || {
                let rows = member
                    .handle
                    .scan("s".to_owned(), Bound::Unbounded, 10)
                    .await
                    .ok()?;
                (!rows.is_empty()).then_some(rows)
            })
            .await;
            assert_eq!(rows.len(), 1, "a duplicate frame made a second message");
            assert_eq!(
                rows[0].handed.id, published.first,
                "a duplicate frame made a second id"
            );
        }
        sleep(Duration::from_millis(500)).await;
    }
    for m in [a, b] {
        m.engine.abort();
        drop(m.handle);
        drop(m.runner);
    }
    std::fs::remove_dir(root()).ok();
}
