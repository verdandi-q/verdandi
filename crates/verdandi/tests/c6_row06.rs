// allow: each row uses part of the harness
#[allow(dead_code)]
mod c6;

use c6::{Ack, Cluster, Load, below_bar, below_floor, no_loss};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::time::sleep;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn ten_nodes_cold_started_at_once_join_in_ten_seconds_and_no_write_is_below_the_floor() {
    let run = Instant::now();
    let mut c = Cluster::new("row06", 10, false).await;
    let load = Load::start(&c, 4, 2, 0, 10);
    c.start_all();
    let joined = c.try_members(10, 60).await;
    eprintln!("C6 ROW6 join={joined:?} restarts={}", c.restarts());
    sleep(Duration::from_secs(15)).await;
    let (rec, acks) = load.stop_acks().await;
    eprintln!(
        "C6 ROW6 sent={} acked={} settled={}",
        rec.sent,
        rec.acked.len(),
        rec.settled.len()
    );
    assert!(!rec.acked.is_empty());
    let low = below_floor(&c, &rec);
    assert!(
        low.is_empty(),
        "below the floor on disk: {} {:?}",
        low.len(),
        &low[..low.len().min(5)]
    );
    let mut seen: BTreeMap<(u32, u32, usize), usize> = BTreeMap::new();
    for a in &acks {
        *seen.entry((a.copies, a.floor, a.live)).or_default() += 1;
    }
    eprintln!("C6 ROW6 acks (copies, floor, live)=count: {seen:?}");
    let short = below_bar(&acks);
    assert!(
        short.is_empty(),
        "acked below min(floor, live members): {} of {} {:?}",
        short.len(),
        acks.len(),
        &short[..short.len().min(5)]
    );
    no_loss(&mut c, &rec).await;
    eprintln!("C6 ROW6 run-secs={:.0}", run.elapsed().as_secs_f64());
    let joined = joined.expect("every node joins");
    assert!(joined <= Duration::from_secs(10), "join took {joined:?}");
    c.clean();
}

fn ack(copies: u32, floor: u32, live: usize) -> Ack {
    Ack {
        key: "0:1".to_owned(),
        copies,
        floor,
        live,
    }
}

#[test]
fn an_ack_with_fewer_copies_than_the_floor_is_below_the_bar() {
    assert_eq!(below_bar(&[ack(3, 4, 10)]).len(), 1);
}

#[test]
fn an_ack_with_fewer_copies_than_the_live_members_allow_is_below_the_bar() {
    assert_eq!(below_bar(&[ack(1, 4, 2)]).len(), 1);
}

#[test]
fn an_ack_at_the_smaller_of_the_floor_and_the_live_members_is_not_below_the_bar() {
    assert!(below_bar(&[ack(4, 4, 10), ack(2, 4, 2), ack(5, 4, 10)]).is_empty());
}
