use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc::Receiver;
use tokio::time::{sleep, timeout};
use verdandi_core::chaos::{Chaos, Spec, parse};
use verdandi_net::{Net, Wire};
use verdandi_node::Msg;

const KEY: &[u8] = b"cluster key";
const BOUND: Duration = Duration::from_secs(1);

const W: Wire = Wire {
    sent_ms: 5,
    version: 9,
};

type Rx = Receiver<(u64, Wire, Msg)>;

async fn node(id: u64) -> (Net, Rx) {
    Net::start(KEY, "127.0.0.1:0", id).await.unwrap()
}

fn spec(text: &str) -> Spec {
    parse(text).unwrap()
}

async fn recv(rx: &mut Rx) -> (u64, Msg) {
    recv_within(rx, BOUND).await
}

async fn recv_within(rx: &mut Rx, limit: Duration) -> (u64, Msg) {
    let (from, wire, msg) = timeout(limit, rx.recv()).await.unwrap().unwrap();
    assert_eq!(wire, W);
    (from, msg)
}

#[tokio::test]
async fn duplicate_100_sends_the_same_frame_twice() {
    let (a, _ra) = node(1).await;
    let (b, mut rb) = node(2).await;
    a.connect(2, b.addr());
    a.set_chaos(Arc::new(Chaos::new(spec("duplicate=100%"))));
    a.send(2, Msg::Lose(7), W);
    let first = recv(&mut rb).await;
    let second = recv(&mut rb).await;
    assert_eq!(first.0, 1);
    assert_eq!(second.0, 1);
    assert!(matches!(first.1, Msg::Lose(7)));
    assert_eq!(format!("{:?}", first.1), format!("{:?}", second.1));
}

#[tokio::test]
async fn duplicate_0_delivers_exactly_one_frame() {
    let (a, _ra) = node(1).await;
    let (b, mut rb) = node(2).await;
    a.connect(2, b.addr());
    a.set_chaos(Arc::new(Chaos::new(spec("duplicate=0%"))));
    a.send(2, Msg::Lose(7), W);
    assert!(matches!(recv(&mut rb).await.1, Msg::Lose(7)));
    assert!(
        timeout(Duration::from_millis(200), rb.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn fetch_drop_100_discards_until_the_spec_is_cleared() {
    let (a, _ra) = node(1).await;
    let (b, mut rb) = node(2).await;
    a.connect(2, b.addr());
    let chaos = Arc::new(Chaos::new(spec("fetch-drop=100%")));
    a.set_chaos(chaos.clone());
    assert!(Arc::ptr_eq(&a.chaos(), &chaos));
    a.send(2, Msg::SegAsk(1, 2), W);
    assert!(
        timeout(Duration::from_millis(300), rb.recv())
            .await
            .is_err()
    );
    chaos.set(Spec::default());
    a.send(2, Msg::SegAsk(1, 2), W);
    assert!(matches!(recv(&mut rb).await.1, Msg::SegAsk(1, 2)));
}

#[tokio::test]
async fn ack_delay_500_holds_the_ack_for_half_a_second() {
    let (a, _ra) = node(1).await;
    let (b, mut rb) = node(2).await;
    a.connect(2, b.addr());
    a.set_chaos(Arc::new(Chaos::new(spec("ack-delay=500ms"))));
    a.send(2, Msg::Ack(1, 2, 3, 4), W);
    assert!(
        timeout(Duration::from_millis(300), rb.recv())
            .await
            .is_err()
    );
    assert!(matches!(
        recv_within(&mut rb, Duration::from_millis(700)).await.1,
        Msg::Ack(1, 2, 3, 4)
    ));
}

#[tokio::test]
async fn leader_loss_cuts_only_the_leader_inside_the_window() {
    let (a, _ra) = node(1).await;
    let (b, mut rb) = node(2).await;
    a.connect(2, b.addr());
    let chaos = Arc::new(Chaos::with_period(
        spec("leader-loss=500ms"),
        Duration::from_secs(1),
    ));
    b.set_chaos(chaos.clone());
    chaos.leader(1);
    a.send(2, Msg::Lose(7), W);
    assert!(
        timeout(Duration::from_millis(300), rb.recv())
            .await
            .is_err()
    );
    sleep(Duration::from_millis(600)).await;
    a.send(2, Msg::Lose(7), W);
    assert!(matches!(recv(&mut rb).await.1, Msg::Lose(7)));
    chaos.leader(3);
    a.send(2, Msg::Lose(8), W);
    assert!(matches!(recv(&mut rb).await.1, Msg::Lose(8)));
}
