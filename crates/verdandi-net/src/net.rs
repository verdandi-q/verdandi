use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::Result;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use verdandi_core::chaos::{Chaos, Spec};
use verdandi_core::keys::Keys;
use verdandi_node::Msg;

use crate::link::{Link, Reader, Writer};
use crate::{ClusterId, MAX_FRAME};

pub const FRAME_VERSION: u8 = 0xFF;
const PREFIX_FROM: u8 = 2;

const QUEUE: usize = 1024;
const INBOUND: usize = 4096;
const MAX_PEERS: usize = 256;
const STEP: Duration = Duration::from_secs(5);
const PING: Duration = Duration::from_secs(1);
const RETRY_MIN: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wire {
    pub sent_ms: u64,
    pub version: u64,
}

#[derive(Clone, Serialize, Deserialize)]
enum Env {
    Direct(Option<ClusterId>, Wire, Msg),
    Relay(Option<ClusterId>, u64, u64, Wire, Msg),
    Ping,
}

#[derive(Default)]
struct Queue {
    items: VecDeque<Env>,
    head: u64,
}

#[derive(Default)]
struct Retry {
    at: Option<Instant>,
    delay: Duration,
}

struct Active {
    serial: u64,
    opener: u64,
    close: Arc<Notify>,
}

#[derive(Default)]
struct Peer {
    queue: Mutex<Queue>,
    wake: Notify,
    addr: Mutex<Option<String>>,
    active: Mutex<Option<Active>>,
    retry: Mutex<Retry>,
    dialing: AtomicBool,
}

impl Peer {
    fn linked(&self) -> bool {
        self.active.lock().unwrap().is_some()
    }

    fn backing_off(&self) -> bool {
        self.retry
            .lock()
            .unwrap()
            .at
            .is_some_and(|at| Instant::now() < at)
    }

    fn failed(&self) {
        let mut retry = self.retry.lock().unwrap();
        retry.delay = (retry.delay * 2).clamp(RETRY_MIN, RETRY_MAX);
        retry.at = Some(Instant::now() + retry.delay);
    }

    fn proved(&self, good: &AtomicBool) {
        if !good.swap(true, Relaxed) {
            *self.retry.lock().unwrap() = Retry::default();
        }
    }

    fn idle(&self) -> bool {
        self.addr.lock().unwrap().is_none()
            && !self.linked()
            && self.queue.lock().unwrap().items.is_empty()
    }
}

struct Inner {
    keys: Keys,
    me: u64,
    addr: String,
    peers: Mutex<HashMap<u64, Arc<Peer>>>,
    versions: Mutex<BTreeMap<u64, u8>>,
    blocked: Mutex<HashSet<u64>>,
    dropped: AtomicU64,
    foreign: AtomicU64,
    cluster: Mutex<Option<ClusterId>>,
    serials: AtomicU64,
    accept: Mutex<Option<JoinHandle<()>>>,
    chaos: Mutex<Armed>,
    tx: mpsc::Sender<(u64, Wire, Msg)>,
}

struct Armed {
    chaos: Arc<Chaos>,
    start: Instant,
}

#[derive(Clone)]
pub struct Net(Arc<Inner>);

impl Net {
    pub async fn start(
        key: &[u8],
        listen: &str,
        me: u64,
    ) -> Result<(Net, mpsc::Receiver<(u64, Wire, Msg)>)> {
        Self::start_keys(Keys::single(key.to_vec()), listen, me).await
    }

    pub async fn start_keys(
        keys: Keys,
        listen: &str,
        me: u64,
    ) -> Result<(Net, mpsc::Receiver<(u64, Wire, Msg)>)> {
        let listener = TcpListener::bind(listen).await?;
        let (tx, rx) = mpsc::channel(INBOUND);
        let net = Net(Arc::new(Inner {
            keys,
            me,
            addr: listener.local_addr()?.to_string(),
            peers: Mutex::default(),
            versions: Mutex::default(),
            blocked: Mutex::default(),
            dropped: AtomicU64::new(0),
            foreign: AtomicU64::new(0),
            cluster: Mutex::default(),
            serials: AtomicU64::new(0),
            accept: Mutex::default(),
            chaos: Mutex::new(Armed {
                chaos: Arc::new(Chaos::new(Spec::default())),
                start: Instant::now(),
            }),
            tx,
        }));
        let accepting = net.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let net = accepting.clone();
                tokio::spawn(async move {
                    let (keys, me, addr) = (&net.0.keys, net.0.me, &net.0.addr);
                    if let Ok(Ok(link)) =
                        timeout(STEP, Link::accept_any(keys, stream, me, addr)).await
                    {
                        net.run(link, false);
                    }
                });
            }
        });
        *net.0.accept.lock().unwrap() = Some(handle);
        Ok((net, rx))
    }

    pub fn stop(&self) {
        if let Some(handle) = self.0.accept.lock().unwrap().take() {
            handle.abort();
        }
        let ids: Vec<u64> = self.0.peers.lock().unwrap().keys().copied().collect();
        for id in ids {
            self.kill(id);
        }
    }

    pub fn addr(&self) -> &str {
        &self.0.addr
    }

    pub fn connect(&self, id: u64, addr: &str) {
        if let Some(peer) = self.0.peer(id) {
            *peer.addr.lock().unwrap() = Some(addr.to_owned());
        }
    }

    pub fn dropped(&self) -> u64 {
        self.0.dropped.load(Relaxed)
    }

    pub fn foreign(&self) -> u64 {
        self.0.foreign.load(Relaxed)
    }

    pub fn set_cluster(&self, id: Option<ClusterId>) {
        *self.0.cluster.lock().unwrap() = id;
    }

    pub fn set_version(&self, id: u64, version: u8) {
        self.0.versions.lock().unwrap().insert(id, version);
    }

    pub fn version(&self, id: u64) -> u8 {
        self.0.version(id)
    }

    pub fn set_chaos(&self, chaos: Arc<Chaos>) {
        *self.0.chaos.lock().unwrap() = Armed {
            chaos,
            start: Instant::now(),
        };
    }

    pub fn chaos(&self) -> Arc<Chaos> {
        self.0.chaos.lock().unwrap().chaos.clone()
    }

    pub fn linked(&self, id: u64) -> bool {
        self.0.linked_peer(id).is_some()
    }

    pub fn block(&self, id: u64) {
        self.0.blocked.lock().unwrap().insert(id);
        self.kill(id);
    }

    pub fn kill(&self, id: u64) {
        if let Some(peer) = self.0.peers.lock().unwrap().get(&id)
            && let Some(active) = peer.active.lock().unwrap().as_ref()
        {
            active.close.notify_one();
        }
    }

    pub fn send(&self, to: u64, msg: Msg, wire: Wire) {
        let peer = self.0.peers.lock().unwrap().get(&to).cloned();
        let Some(peer) = peer.filter(|p| {
            !self.0.is_blocked(to)
                && (p.linked() || (p.addr.lock().unwrap().is_some() && !p.backing_off()))
        }) else {
            self.0.relay(to, msg, wire);
            return;
        };
        let chaos = self.chaos();
        if self.0.chaos_cut(to) {
            return;
        }
        if fetch_kind(&msg) && chaos.fetch_drop() {
            return;
        }
        let cluster = *self.0.cluster.lock().unwrap();
        let delay = if ack_kind(&msg) {
            chaos.ack_delay()
        } else {
            None
        };
        let again = chaos.duplicate();
        let env = Env::Direct(cluster, wire, msg);
        if let Some(delay) = delay {
            let net = self.clone();
            tokio::spawn(async move {
                sleep(delay).await;
                net.0.push(&peer, env.clone());
                if again {
                    net.0.push(&peer, env);
                }
                if !peer.linked() {
                    net.dial(to, peer.clone());
                }
            });
            return;
        }
        self.0.push(&peer, env.clone());
        if again {
            self.0.push(&peer, env);
        }
        if !peer.linked() {
            self.dial(to, peer);
        }
    }

    fn dial(&self, to: u64, peer: Arc<Peer>) {
        if peer.dialing.swap(true, Relaxed) {
            return;
        }
        let net = self.clone();
        tokio::spawn(async move {
            let wait = peer.retry.lock().unwrap().at;
            if let Some(at) = wait {
                tokio::time::sleep_until(at.into()).await;
            }
            let linked = net.dial_once(to, &peer).await;
            if !linked {
                peer.failed();
            }
            peer.dialing.store(false, Relaxed);
            if !linked && !peer.linked() {
                let lost: Vec<Env> = peer.queue.lock().unwrap().items.drain(..).collect();
                for env in lost {
                    if let Env::Direct(_, wire, msg) = env {
                        net.0.relay(to, msg, wire);
                    }
                }
            }
        });
    }

    async fn dial_once(&self, to: u64, peer: &Peer) -> bool {
        let addr = peer.addr.lock().unwrap().clone();
        let Some(addr) = addr.filter(|_| !self.0.is_blocked(to)) else {
            return false;
        };
        let (keys, me, mine) = (&self.0.keys, self.0.me, &self.0.addr);
        match timeout(STEP, Link::connect_any(keys, addr, me, mine)).await {
            Ok(Ok(link)) if link.peer().0 == to => self.run(link, true),
            _ => false,
        }
    }

    fn run(&self, link: Link, dialed: bool) -> bool {
        let (id, addr) = link.peer();
        if id == self.0.me || self.0.is_blocked(id) {
            return false;
        }
        let Some(peer) = self.0.peer(id) else {
            return false;
        };
        if !addr.is_empty() {
            let mut known = peer.addr.lock().unwrap();
            if known
                .as_ref()
                .is_some_and(|known| !known.is_empty() && known != addr)
            {
                return false;
            }
            known.get_or_insert_with(|| addr.to_owned());
        }
        let opener = if dialed { self.0.me } else { id };
        let low = self.0.me.min(id);
        let serial = self.0.serials.fetch_add(1, Relaxed);
        let close = Arc::new(Notify::new());
        let good = Arc::new(AtomicBool::new(false));
        let kept = {
            let mut active = peer.active.lock().unwrap();
            let loses = active
                .as_ref()
                .is_some_and(|cur| cur.opener == low && opener != low);
            if !loses {
                if let Some(cur) = active.as_ref() {
                    cur.close.notify_one();
                }
                *active = Some(Active {
                    serial,
                    opener,
                    close: close.clone(),
                });
            }
            !loses
        };
        let (rd, wr) = link.split();
        let net = self.clone();
        if !kept {
            drop(wr);
            tokio::spawn(async move { net.0.read_loop(id, rd, &peer, &good).await });
            return true;
        }
        tokio::spawn(async move {
            let mut read = std::pin::pin!(net.0.read_loop(id, rd, &peer, &good));
            let write = async {
                tokio::select! {
                    () = close.notified() => true,
                    () = net.0.write_loop(id, &peer, wr, &good) => false,
                }
            };
            tokio::select! {
                () = &mut read => net.gone(id, serial, &peer, &good),
                graceful = write => {
                    net.gone(id, serial, &peer, &good);
                    if graceful {
                        read.await;
                    }
                }
            }
        });
        true
    }

    fn gone(&self, id: u64, serial: u64, peer: &Arc<Peer>, good: &AtomicBool) {
        {
            let mut active = peer.active.lock().unwrap();
            if active.as_ref().is_none_or(|a| a.serial != serial) {
                return;
            }
            *active = None;
        }
        if !good.load(Relaxed) {
            peer.failed();
        }
        if !peer.queue.lock().unwrap().items.is_empty() {
            self.dial(id, peer.clone());
        } else if peer.idle() {
            let mut peers = self.0.peers.lock().unwrap();
            if peers
                .get(&id)
                .is_some_and(|p| Arc::ptr_eq(p, peer) && p.idle())
            {
                peers.remove(&id);
            }
        }
    }
}

impl Inner {
    fn peer(&self, id: u64) -> Option<Arc<Peer>> {
        let mut peers = self.peers.lock().unwrap();
        if !peers.contains_key(&id) && peers.len() >= MAX_PEERS {
            return None;
        }
        Some(peers.entry(id).or_default().clone())
    }

    fn linked_peer(&self, id: u64) -> Option<Arc<Peer>> {
        self.peers
            .lock()
            .unwrap()
            .get(&id)
            .filter(|p| p.linked())
            .cloned()
    }

    fn chaos_cut(&self, peer: u64) -> bool {
        let armed = self.chaos.lock().unwrap();
        armed.chaos.cut_at(peer, armed.start.elapsed())
    }

    fn version(&self, id: u64) -> u8 {
        self.versions.lock().unwrap().get(&id).copied().unwrap_or(1)
    }

    fn is_blocked(&self, id: u64) -> bool {
        self.blocked.lock().unwrap().contains(&id)
    }

    fn push(&self, peer: &Peer, env: Env) {
        {
            let mut queue = peer.queue.lock().unwrap();
            if queue.items.len() >= QUEUE {
                queue.items.pop_front();
                queue.head += 1;
                self.dropped.fetch_add(1, Relaxed);
            }
            queue.items.push_back(env);
        }
        peer.wake.notify_one();
    }

    fn relay(&self, to: u64, msg: Msg, wire: Wire) {
        let via: Vec<Arc<Peer>> = if msg.relayable() {
            self.peers
                .lock()
                .unwrap()
                .iter()
                .filter(|(id, p)| **id != to && p.linked())
                .map(|(_, p)| p.clone())
                .collect()
        } else {
            Vec::new()
        };
        let cluster = *self.cluster.lock().unwrap();
        if via.is_empty() {
            self.dropped.fetch_add(1, Relaxed);
        }
        for peer in via {
            self.push(&peer, Env::Relay(cluster, self.me, to, wire, msg.clone()));
        }
    }

    async fn read_loop(&self, from: u64, mut rd: Reader, peer: &Peer, good: &AtomicBool) {
        while let Ok(bytes) = rd.recv_bytes(MAX_FRAME).await {
            peer.proved(good);
            if !self.inbound(from, &bytes).await {
                return;
            }
        }
    }

    async fn write_loop(&self, id: u64, peer: &Peer, mut wr: Writer, good: &AtomicBool) {
        loop {
            let version = self.version(id);
            let next = {
                let queue = peer.queue.lock().unwrap();
                queue.items.front().map(|env| {
                    (
                        frame(
                            &postcard::to_allocvec(env).expect("an Env always encodes"),
                            version,
                        ),
                        queue.head,
                    )
                })
            };
            let Some((bytes, head)) = next else {
                tokio::select! {
                    () = peer.wake.notified() => {}
                    () = sleep(PING) => {
                        let ping = frame(
                            &postcard::to_allocvec(&Env::Ping).expect("an Env always encodes"),
                            self.version(id),
                        );
                        if wr.send_bytes(&ping).await.is_err() {
                            return;
                        }
                        peer.proved(good);
                    }
                }
                continue;
            };
            if bytes.len() > MAX_FRAME {
                self.dropped.fetch_add(1, Relaxed);
            } else if wr.send_bytes(&bytes).await.is_err() {
                return;
            } else {
                peer.proved(good);
            }
            let mut queue = peer.queue.lock().unwrap();
            if queue.head == head {
                queue.items.pop_front();
                queue.head += 1;
            }
        }
    }

    async fn inbound(&self, from: u64, bytes: &[u8]) -> bool {
        let env = match postcard::from_bytes::<Env>(bytes) {
            Ok(env) => env,
            Err(_) => match unframe(bytes).map(postcard::from_bytes::<Env>) {
                Some(Ok(env)) => env,
                _ => return false,
            },
        };
        if matches!(env, Env::Direct(..)) && self.chaos_cut(from) {
            return true;
        }
        let theirs = match &env {
            Env::Direct(c, ..) | Env::Relay(c, ..) => *c,
            Env::Ping => None,
        };
        let mine = *self.cluster.lock().unwrap();
        if mine.is_some() && theirs.is_some() && mine != theirs {
            self.foreign.fetch_add(1, Relaxed);
            return true;
        }
        match env {
            Env::Ping => true,
            Env::Direct(_, wire, msg) => self.tx.send((from, wire, msg)).await.is_ok(),
            Env::Relay(_, origin, to, wire, msg) if to == self.me => {
                !msg.relayable() || self.tx.send((origin, wire, msg)).await.is_ok()
            }
            Env::Relay(cluster, origin, to, wire, msg) => {
                if msg.relayable()
                    && let Some(peer) = self.linked_peer(to)
                {
                    self.push(&peer, Env::Relay(cluster, origin, to, wire, msg));
                }
                true
            }
        }
    }
}

fn frame(bytes: &[u8], version: u8) -> Vec<u8> {
    if version >= PREFIX_FROM {
        let mut framed = Vec::with_capacity(bytes.len() + 1);
        framed.push(FRAME_VERSION);
        framed.extend_from_slice(bytes);
        framed
    } else {
        bytes.to_vec()
    }
}

fn unframe(bytes: &[u8]) -> Option<&[u8]> {
    bytes.strip_prefix(&[FRAME_VERSION])
}

fn ack_kind(msg: &Msg) -> bool {
    matches!(msg, Msg::Ack(..) | Msg::Acked(..) | Msg::Confirm(..))
}

fn fetch_kind(msg: &Msg) -> bool {
    matches!(
        msg,
        Msg::Block { .. }
            | Msg::BlockOk { .. }
            | Msg::Ctl { .. }
            | Msg::Seg(..)
            | Msg::SegAsk(..)
            | Msg::Records(..)
            | Msg::RecordsAsk(..)
            | Msg::MarksAsk
            | Msg::MarksIs(..)
            | Msg::Copied(..)
            | Msg::VoteAsk(..)
            | Msg::Vote(..)
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use raft::eraftpb::Message;
    use verdandi_core::cluster::view::{Head, State};
    use verdandi_node::{Known, Marks};

    use super::*;

    fn head() -> Head {
        Head {
            restart: 0,
            heartbeat: 0,
            state: State::Alive,
        }
    }

    fn block() -> Msg {
        Msg::Block {
            id: 1,
            segment: (0, 0),
            offset: 0,
            bytes: Vec::new(),
        }
    }

    #[test]
    fn ack_kind_matches_only_ack_acked_and_confirm() {
        for msg in [
            Msg::Ack(1, 2, 3, 4),
            Msg::Acked(1, true, 2),
            Msg::Confirm(1, 2, 3, 4),
        ] {
            assert!(ack_kind(&msg), "{msg:?}");
        }
        for msg in [
            Msg::Ping(head()),
            Msg::Beat(1, 2),
            block(),
            Msg::IsrAsk(1, 2, 3, BTreeSet::new()),
        ] {
            assert!(!ack_kind(&msg), "{msg:?}");
        }
    }

    #[test]
    fn fetch_kind_matches_exactly_the_fetch_messages() {
        for msg in [
            block(),
            Msg::BlockOk { id: 1, offset: 0 },
            Msg::Ctl {
                id: 1,
                offset: 0,
                bytes: Vec::new(),
            },
            Msg::Seg(1, None, Known::Unknown),
            Msg::SegAsk(1, 2),
            Msg::Records(Vec::new(), Marks::new(), false),
            Msg::RecordsAsk(Marks::new(), None),
            Msg::MarksAsk,
            Msg::MarksIs(Marks::new(), Marks::new(), BTreeSet::new()),
            Msg::Copied(1, 2, 3, false),
            Msg::VoteAsk(1),
            Msg::Vote(BTreeSet::new(), 1),
        ] {
            assert!(fetch_kind(&msg), "{msg:?}");
        }
        for msg in [
            Msg::Ack(1, 2, 3, 4),
            Msg::Acked(1, true, 2),
            Msg::Confirm(1, 2, 3, 4),
            Msg::Ping(head()),
            Msg::Raft(Message::default()),
        ] {
            assert!(!fetch_kind(&msg), "{msg:?}");
        }
    }

    #[test]
    fn a_v1_frame_is_unchanged() {
        let bytes =
            postcard::to_allocvec(&Env::Direct(None, Wire::default(), block())).expect("encodes");
        assert_eq!(frame(&bytes, 1), bytes);
    }

    #[test]
    fn a_v2_frame_round_trips() {
        let bytes =
            postcard::to_allocvec(&Env::Direct(None, Wire::default(), block())).expect("encodes");
        let framed = frame(&bytes, 2);
        assert_eq!(framed[0], FRAME_VERSION);
        assert_eq!(unframe(&framed), Some(bytes.as_slice()));
        assert!(postcard::from_bytes::<Env>(&framed).is_err());
    }

    #[test]
    fn the_prefix_cannot_be_mistaken_for_a_ping() {
        let ping = postcard::to_allocvec(&Env::Ping).expect("encodes");
        assert_eq!(ping, [2]);
        assert_eq!(frame(&ping, 1), ping);
        assert_eq!(frame(&ping, 2)[0], FRAME_VERSION);
    }

    #[test]
    fn an_unknown_peer_still_decodes_a_prefixed_frame() {
        let env = Env::Direct(None, Wire::default(), block());
        let bytes = postcard::to_allocvec(&env).expect("encodes");
        let framed = frame(&bytes, 2);
        assert!(postcard::from_bytes::<Env>(&framed).is_err());
        let raw = unframe(&framed).expect("a prefixed frame strips");
        assert!(matches!(
            postcard::from_bytes::<Env>(raw).expect("the payload decodes"),
            Env::Direct(..)
        ));
    }
}
