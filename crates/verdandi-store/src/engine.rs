use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ring::rand::{SecureRandom, SystemRandom};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::MissedTickBehavior;
use verdandi_core::filter::{Document, Filter, Scalar};
use verdandi_core::group::{Body, Config, GroupStats, Handed, Push, TakeOutcome, TakeRequest};
use verdandi_core::ids::{Address, MessageId, SegmentId};
use verdandi_core::lease::{Receipt, Settle, SettleError};
use verdandi_core::{
    Action, Core, DeadCopy, Generation, Reason, Record, Timing, WaiterId, names, nth_id, retention,
};

use crate::block::{
    BLOCK_HEADER_LEN, BlockHeader, FILE_HEADER_LEN, FileHeader, FileKind, MAX_BLOCK, PAGE,
    SEGMENT_BYTES, align, decode_bytes, encode_block,
};
use crate::compaction::{Compactor, Input, Job, Keep, Output, Report, Scanned};
use crate::fields::Fields;
use crate::fs::{Fs, FsFile, FsStat};
use crate::index::{self, Index, Location, ReadError, Run};
use crate::log::{
    self, Committed, Log, SealPoint, Written, fits, next_offset, seal_at, segment_file_name,
};
use crate::records::{self, Control, Damage, Message, Origin, RunEntry};
use crate::recovery::{Warning, cmp_epoch, recover};
use crate::retention::{FileInfo, Holding, RESCAN_MS, SWEEP_MS, carries, select};

pub const IDLE_SEAL_MS: u64 = 30_000;
pub const KEY_MS: u64 = 24 * 3600 * 1000;
pub const CHANNEL: usize = 1024;
pub const BULK: &str = "/bulk";
pub const DEAD_PER_PASS: usize = 16;
const COPY_CHUNK: usize = 4 << 20;
pub const PRESSURE_HOLD_MS: u64 = 10_000;
pub const CONFIG_STRING_MAX: usize = 65535;

const TICK: Duration = Duration::from_millis(100);
const SCRATCH: &str = "duckdb-scratch";
const PRUNE_MS: u64 = 60_000;
const RATE_MS: u64 = 60_000;
pub const DRAIN_S: u64 = 60;
const BLOCK_CAP: usize = MAX_BLOCK - BLOCK_HEADER_LEN;
const EMPTY_BODY: usize = 4;
const EARLY_CAP: usize = 1024;
const EARLY_MS: u64 = 10_000;
const QUEUE_CAP: usize = 64 << 20;
const TAKE_QUEUE_CAP: usize = 64;
const FIELD_BYTES: u64 = 64 << 20;
const WALKS: usize = 8;
const WALK_TTL: Duration = Duration::from_secs(300);
const WALK_ENTRIES: usize = 262_144;

pub trait Clock: Send + Sync + 'static {
    fn now_ms(&self) -> u64;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WallClock;

impl Clock for WallClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64)
    }
}

pub trait Random: Send + 'static {
    fn fill(&mut self, bytes: &mut [u8]) -> Result<(), Error>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct OsRandom;

impl Random for OsRandom {
    fn fill(&mut self, bytes: &mut [u8]) -> Result<(), Error> {
        SystemRandom::new().fill(bytes).map_err(|_| Error::Random)
    }
}

#[derive(Clone, Debug, Default)]
pub struct TestClock(Arc<AtomicU64>);

impl TestClock {
    pub fn new(ms: u64) -> Self {
        Self(Arc::new(AtomicU64::new(ms)))
    }

    pub fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::SeqCst);
    }

    pub fn advance(&self, ms: u64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("no space left on the device")]
    NoSpace,
    #[error("the node stopped after an I/O error")]
    Stopped,
    #[error("the stored records of one request are over the 32 MiB block cap")]
    TooLarge,
    #[error("a publish holds no message")]
    Empty,
    #[error("the stream name is not valid")]
    BadName,
    #[error(
        "a header, an idempotency key or a config string is over 65,535 bytes, or a message has over 65,535 headers"
    )]
    TooLong,
    #[error("the settle was refused: {0:?}")]
    Refused(SettleError),
    #[error("the system random source failed")]
    Random,
    #[error("the block did not reach enough durable copies")]
    Unconfirmed,
    #[error("the node has no copy group with two or more reachable holders for a write")]
    NotWritable,
    #[error("a run of the log could not be read: {0}")]
    Unreadable(String),
    #[error("no group with this name exists")]
    NoGroup,
    #[error("a replay of this group waits for its block")]
    Replaying,
    #[error("the reply would answer more than one message")]
    ReplyAmbiguous,
    #[error("the message to answer was not published with await=reply")]
    ReplyWithoutAwait,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewMessage {
    pub stream: String,
    pub headers: Vec<(String, String)>,
    pub value: Vec<u8>,
    pub timing: Timing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Key {
    pub scope: String,
    pub key: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Published {
    pub first: MessageId,
    pub count: u32,
    pub copies: u32,
    pub repeat: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Take {
    pub group: String,
    pub selector: String,
    pub limit: usize,
    pub lease_ms: u64,
    pub wait: bool,
}

#[derive(Clone)]
pub struct Delivery {
    pub handed: Handed,
    pub location: Option<Location>,
}

pub enum Taken {
    Leased {
        receipt: Receipt,
        until: u64,
        messages: Vec<Delivery>,
    },
    Waiting {
        waiter: WaiterId,
        woken: oneshot::Receiver<()>,
    },
    Empty,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SettleBy {
    Ids(Settle),
    All,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalkCursor {
    pub walk: u64,
    pub slot: usize,
    pub at: Address,
    pub id: MessageId,
}

pub struct Candidates {
    pub runs: Vec<Location>,
    pub uncovered: Vec<SegmentId>,
    pub next: Option<WalkCursor>,
    pub tombstones: BTreeMap<String, MessageId>,
}

type Reply<T> = oneshot::Sender<Result<T, Error>>;
type Done = Box<dyn FnOnce(Result<(), Error>, u32) + Send>;
type Cached = Option<(Address, Result<Vec<Message>, String>)>;
type Leased = BTreeMap<MessageId, (Address, String)>;

enum Command {
    Publish {
        messages: Vec<NewMessage>,
        key: Option<Key>,
        reply: Reply<Published>,
    },
    Writes {
        open: bool,
        reply: Reply<()>,
    },
    Take {
        take: Take,
        reply: Reply<Taken>,
    },
    Config {
        group: String,
        filter: Option<String>,
        push: Option<Push>,
        reply: Reply<Config>,
    },
    ConfigOf {
        group: String,
        reply: Reply<Option<Config>>,
    },
    PushTargets {
        reply: Reply<Vec<(String, Push)>>,
    },
    Settle {
        receipt: Receipt,
        by: SettleBy,
        reply: Reply<()>,
    },
    SettleReply {
        receipt: Receipt,
        by: SettleBy,
        body: Vec<u8>,
        reply: Reply<Option<String>>,
    },
    Release {
        receipt: Receipt,
        ids: Vec<MessageId>,
        reply: Reply<()>,
    },
    Cancel(WaiterId),
    Lead(BTreeSet<SegmentId>, u64),
    Lease {
        segments: BTreeSet<SegmentId>,
        token: Arc<()>,
        reply: Reply<()>,
    },
    Open(BTreeSet<SegmentId>),
    Stored(BTreeSet<SegmentId>),
    Replay {
        group: String,
        from: Option<Bound<MessageId>>,
        reply: Reply<()>,
    },
    Redrive {
        group: String,
        reply: Reply<()>,
    },
    Forget {
        group: String,
        reply: Reply<()>,
    },
    DeleteStream {
        stream: String,
        reply: Reply<MessageId>,
    },
    Damaged(Address, u64),
    Damage(Reply<(Vec<Damage>, Vec<Warning>)>),
    Dirty(Reply<BTreeSet<SegmentId>>),
    Dropped(Reply<Vec<DeadCopy>>),
    Holding(Reply<Holding>),
    Led(Reply<Option<BTreeSet<SegmentId>>>),
    Status(Reply<Status>),
    Compact(Reply<()>),
    AllStats(Reply<Vec<(String, GroupStats)>>),
    Stats {
        group: String,
        reply: Reply<Option<GroupStats>>,
    },
    Scan {
        stream: String,
        from: Bound<MessageId>,
        limit: usize,
        reply: Reply<Vec<Delivery>>,
    },
    Issued(Reply<MessageId>),
    Subscribe(Reply<UnboundedReceiver<Committed>>, bool),
    Confirm {
        segment: SegmentId,
        offset: u64,
        copies: u32,
    },
    Replicate {
        segment: SegmentId,
        offset: u64,
        bytes: Vec<u8>,
        reply: Reply<()>,
    },
    Controls {
        offset: u64,
        bytes: Vec<u8>,
        reply: Reply<()>,
    },
    Blocks {
        segment: SegmentId,
        from: u64,
        reply: Reply<Vec<(u64, Vec<u8>)>>,
    },
    Segments(Reply<Vec<SegmentId>>),
    Streamable(Reply<Vec<SegmentId>>),
    Sealed(Reply<Vec<SegmentId>>),
    Settling(Reply<usize>),
    Streams(Reply<Vec<String>>),
    Schema {
        stream: String,
        reply: Reply<SchemaStats>,
    },
    Files {
        stream: String,
        reply: Reply<Vec<ParquetInfo>>,
    },
    FilesMany {
        streams: Vec<String>,
        reply: Reply<BTreeMap<String, Vec<ParquetInfo>>>,
    },
    Candidates {
        streams: Vec<String>,
        since_ms: u64,
        until_ms: u64,
        filter: Option<Filter>,
        cursor: Option<WalkCursor>,
        batch: usize,
        reply: Reply<Candidates>,
    },
    Snapshot(Reply<Vec<u8>>),
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub disk: Option<FsStat>,
    pub write_bytes_per_s: u64,
    pub streams: Vec<String>,
    pub groups: Vec<(String, bool)>,
    pub damage: Vec<Damage>,
    pub damaged: BTreeMap<SegmentId, Vec<String>>,
    pub unmapped: Vec<Warning>,
    pub dropped: Vec<DeadCopy>,
}

pub struct Lease {
    // allow: the token is held only for its strong count; it is never read
    #[allow(dead_code)]
    token: Arc<()>,
}

#[derive(Clone)]
pub struct Handle {
    tx: mpsc::Sender<Command>,
    clock: Arc<dyn Clock>,
    applied: watch::Receiver<(u64, Vec<String>)>,
    dir: PathBuf,
}

impl Handle {
    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    pub fn data_dir(&self) -> PathBuf {
        self.dir.clone()
    }

    async fn call<T>(&self, command: impl FnOnce(Reply<T>) -> Command) -> Result<T, Error> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(command(reply))
            .await
            .map_err(|_| Error::Stopped)?;
        rx.await.unwrap_or(Err(Error::Stopped))
    }

    pub async fn subscribe(&self) -> Result<UnboundedReceiver<Committed>, Error> {
        self.call(|reply| Command::Subscribe(reply, false)).await
    }

    pub async fn subscribe_held(&self) -> Result<UnboundedReceiver<Committed>, Error> {
        self.call(|reply| Command::Subscribe(reply, true)).await
    }

    pub async fn confirm(&self, segment: SegmentId, offset: u64, copies: u32) -> Result<(), Error> {
        self.tx
            .send(Command::Confirm {
                segment,
                offset,
                copies,
            })
            .await
            .map_err(|_| Error::Stopped)
    }

    pub async fn replicate(
        &self,
        segment: SegmentId,
        offset: u64,
        bytes: Vec<u8>,
    ) -> Result<(), Error> {
        self.call(|reply| Command::Replicate {
            segment,
            offset,
            bytes,
            reply,
        })
        .await
    }

    pub async fn blocks(
        &self,
        segment: SegmentId,
        from: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>, Error> {
        self.call(|reply| Command::Blocks {
            segment,
            from,
            reply,
        })
        .await
    }

    pub async fn controls(&self, offset: u64, bytes: Vec<u8>) -> Result<(), Error> {
        self.call(|reply| Command::Controls {
            offset,
            bytes,
            reply,
        })
        .await
    }

    pub async fn publish(
        &self,
        messages: Vec<NewMessage>,
        key: Option<Key>,
    ) -> Result<Published, Error> {
        self.call(|reply| Command::Publish {
            messages,
            key,
            reply,
        })
        .await
    }

    pub async fn writes(&self, open: bool) -> Result<(), Error> {
        self.call(|reply| Command::Writes { open, reply }).await
    }

    pub async fn take(&self, take: Take) -> Result<Taken, Error> {
        (names::valid_group(&take.group)
            && (names::valid_pattern(&take.selector) || names::valid_name(&take.selector)))
        .then_some(())
        .ok_or(Error::BadName)?;
        self.call(|reply| Command::Take { take, reply }).await
    }

    pub async fn configure(
        &self,
        group: String,
        filter: Option<String>,
        push: Option<Push>,
    ) -> Result<Config, Error> {
        group_name(&group)?;
        self.call(|reply| Command::Config {
            group,
            filter,
            push,
            reply,
        })
        .await
    }

    pub async fn config(&self, group: String) -> Result<Option<Config>, Error> {
        group_name(&group)?;
        self.call(|reply| Command::ConfigOf { group, reply }).await
    }

    pub async fn push_targets(&self) -> Result<Vec<(String, Push)>, Error> {
        self.call(|reply| Command::PushTargets { reply }).await
    }

    pub async fn settle(&self, receipt: Receipt, by: SettleBy) -> Result<(), Error> {
        self.call(|reply| Command::Settle { receipt, by, reply })
            .await
    }

    pub async fn settle_reply(
        &self,
        receipt: Receipt,
        by: SettleBy,
        body: Vec<u8>,
    ) -> Result<Option<String>, Error> {
        self.call(|reply| Command::SettleReply {
            receipt,
            by,
            body,
            reply,
        })
        .await
    }

    pub async fn release(&self, receipt: Receipt, ids: Vec<MessageId>) -> Result<(), Error> {
        self.call(|reply| Command::Release {
            receipt,
            ids,
            reply,
        })
        .await
    }

    pub async fn lead(&self, segments: BTreeSet<SegmentId>, until_ms: u64) -> Result<(), Error> {
        self.tx
            .send(Command::Lead(segments, until_ms))
            .await
            .map_err(|_| Error::Stopped)
    }

    pub async fn lease(&self, segments: BTreeSet<SegmentId>) -> Result<Lease, Error> {
        let token = Arc::new(());
        let held = Arc::clone(&token);
        self.call(move |reply| Command::Lease {
            segments,
            token: held,
            reply,
        })
        .await?;
        Ok(Lease { token })
    }

    pub async fn open_foreign(&self, segments: BTreeSet<SegmentId>) -> Result<(), Error> {
        self.tx
            .send(Command::Open(segments))
            .await
            .map_err(|_| Error::Stopped)
    }

    pub async fn stored(&self, segments: BTreeSet<SegmentId>) -> Result<(), Error> {
        self.tx
            .send(Command::Stored(segments))
            .await
            .map_err(|_| Error::Stopped)
    }

    pub async fn segments(&self) -> Result<Vec<SegmentId>, Error> {
        self.call(Command::Segments).await
    }

    pub async fn streamable(&self) -> Result<Vec<SegmentId>, Error> {
        self.call(Command::Streamable).await
    }

    pub async fn led(&self) -> Result<Option<BTreeSet<SegmentId>>, Error> {
        self.call(Command::Led).await
    }

    pub async fn streams(&self) -> Result<Vec<String>, Error> {
        self.call(Command::Streams).await
    }

    pub async fn schema_stats(&self, stream: impl Into<String>) -> Result<SchemaStats, Error> {
        self.call(|reply| Command::Schema {
            stream: stream.into(),
            reply,
        })
        .await
    }

    pub async fn parquet_files(
        &self,
        stream: impl Into<String>,
    ) -> Result<Vec<ParquetInfo>, Error> {
        self.call(|reply| Command::Files {
            stream: stream.into(),
            reply,
        })
        .await
    }

    pub async fn parquet_files_many(
        &self,
        streams: Vec<String>,
    ) -> Result<BTreeMap<String, Vec<ParquetInfo>>, Error> {
        self.call(|reply| Command::FilesMany { streams, reply })
            .await
    }

    pub async fn sealed(&self) -> Result<Vec<SegmentId>, Error> {
        self.call(Command::Sealed).await
    }

    pub async fn settling(&self) -> Result<usize, Error> {
        self.call(Command::Settling).await
    }

    pub async fn snapshot(&self) -> Result<Vec<u8>, Error> {
        self.call(Command::Snapshot).await
    }

    pub async fn cancel(&self, waiter: WaiterId) -> Result<(), Error> {
        self.tx
            .send(Command::Cancel(waiter))
            .await
            .map_err(|_| Error::Stopped)
    }

    pub async fn replay(&self, group: String, from: Bound<MessageId>) -> Result<(), Error> {
        group_name(&group)?;
        self.call(|reply| Command::Replay {
            group,
            from: Some(from),
            reply,
        })
        .await
    }

    pub async fn replay_now(&self, group: String) -> Result<(), Error> {
        group_name(&group)?;
        self.call(|reply| Command::Replay {
            group,
            from: None,
            reply,
        })
        .await
    }

    pub async fn redrive(&self, group: String) -> Result<(), Error> {
        group_name(&group)?;
        self.call(|reply| Command::Redrive { group, reply }).await
    }

    pub async fn forget(&self, group: String) -> Result<(), Error> {
        group_name(&group)?;
        self.call(|reply| Command::Forget { group, reply }).await
    }

    pub async fn delete_stream(&self, stream: String) -> Result<MessageId, Error> {
        (names::valid_name(&stream) && !stream.starts_with('_'))
            .then_some(())
            .ok_or(Error::BadName)?;
        self.call(|reply| Command::DeleteStream { stream, reply })
            .await
    }

    pub async fn damage(&self) -> Result<(Vec<Damage>, Vec<Warning>), Error> {
        self.call(Command::Damage).await
    }

    pub async fn dirty(&self) -> Result<BTreeSet<SegmentId>, Error> {
        self.call(Command::Dirty).await
    }

    pub async fn dropped(&self) -> Result<Vec<DeadCopy>, Error> {
        self.call(Command::Dropped).await
    }

    pub async fn holding(&self) -> Result<Holding, Error> {
        self.call(Command::Holding).await
    }

    pub async fn status(&self) -> Result<Status, Error> {
        self.call(Command::Status).await
    }

    pub async fn group_stats(&self, group: String) -> Result<Option<GroupStats>, Error> {
        group_name(&group)?;
        self.call(|reply| Command::Stats { group, reply }).await
    }

    pub async fn all_group_stats(&self) -> Result<Vec<(String, GroupStats)>, Error> {
        self.call(Command::AllStats).await
    }

    pub async fn compact(&self) -> Result<(), Error> {
        self.call(Command::Compact).await
    }

    pub async fn scan(
        &self,
        stream: String,
        from: Bound<MessageId>,
        limit: usize,
    ) -> Result<Vec<Delivery>, Error> {
        names::valid_name(&stream)
            .then_some(())
            .ok_or(Error::BadName)?;
        self.call(|reply| Command::Scan {
            stream,
            from,
            limit,
            reply,
        })
        .await
    }

    pub async fn issued(&self) -> Result<MessageId, Error> {
        self.call(Command::Issued).await
    }

    pub async fn candidates(
        &self,
        streams: Vec<String>,
        since_ms: u64,
        until_ms: u64,
        filter: Option<Filter>,
        cursor: Option<WalkCursor>,
        batch: usize,
    ) -> Result<Candidates, Error> {
        self.call(|reply| Command::Candidates {
            streams,
            since_ms,
            until_ms,
            filter,
            cursor,
            batch,
            reply,
        })
        .await
    }

    pub fn applied(&self) -> watch::Receiver<(u64, Vec<String>)> {
        self.applied.clone()
    }

    pub async fn close(&self) -> Result<(), Error> {
        self.tx
            .send(Command::Close)
            .await
            .map_err(|_| Error::Stopped)
    }

    pub async fn read(&self, deliveries: &[Delivery]) -> Result<Vec<Option<Message>>, Error> {
        let mut run: Option<(Address, Vec<Message>)> = None;
        let mut out = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            let Some(location) = &delivery.location else {
                out.push(None);
                continue;
            };
            if run
                .as_ref()
                .is_none_or(|(start, _)| *start != location.start)
            {
                run.take();
                let owned = location.clone();
                let read = tokio::task::spawn_blocking(move || index::read(&owned))
                    .await
                    .map_err(|e| Error::Unreadable(e.to_string()))?;
                let messages = match read {
                    Ok(messages) => messages,
                    Err(ReadError::Damaged) => {
                        self.tx
                            .send(Command::Damaged(location.start, location.run.offset))
                            .await
                            .map_err(|_| Error::Stopped)?;
                        Vec::new()
                    }
                    Err(ReadError::Io(e)) => return Err(Error::Unreadable(e.to_string())),
                };
                run = Some((location.start, messages));
            }
            let position = delivery.handed.address.position;
            let offset = (position - location.start.position) as usize;
            out.push(
                run.as_ref()
                    .and_then(|(_, messages)| messages.get(offset))
                    .filter(|m| m.position == position)
                    .cloned(),
            );
        }
        Ok(out)
    }
}

fn group_name(group: &str) -> Result<(), Error> {
    names::valid_group(group)
        .then_some(())
        .ok_or(Error::BadName)
}

fn current(stamp: Option<&str>, current: Option<MessageId>) -> bool {
    let Some(current) = current else {
        return true;
    };
    stamp
        .and_then(|text| text.parse::<MessageId>().ok())
        .is_some_and(|stamp| stamp >= current)
}

struct Kept {
    first: MessageId,
    count: u32,
    at: u64,
}

struct Cursor {
    end: u64,
    next_position: u32,
}

type WalkPoint = (usize, Address, MessageId);

struct Walk {
    at: Instant,
    streams: Vec<Vec<WalkEntry>>,
    tombstones: BTreeMap<String, MessageId>,
}

struct WalkEntry {
    first_id: MessageId,
    start: Address,
    located: Option<Location>,
}

impl Walk {
    fn entries(&self) -> usize {
        self.streams.iter().map(Vec::len).sum()
    }
}

fn slice(
    walk: &Walk,
    resume: Option<WalkPoint>,
    batch: usize,
) -> (Vec<Location>, BTreeSet<SegmentId>, Option<WalkPoint>) {
    let mut runs = Vec::new();
    let mut uncovered = BTreeSet::new();
    let mut last = None;
    let mut stop = None;
    'outer: for (slot, entries) in walk.streams.iter().enumerate() {
        if resume.is_some_and(|(done, _, _)| done > slot) {
            continue;
        }
        let from_id = resume
            .filter(|(done, _, _)| *done == slot)
            .map(|(_, _, id)| id);
        for entry in entries {
            if from_id.is_some_and(|id| entry.first_id <= id) {
                continue;
            }
            match &entry.located {
                Some(location) => {
                    if batch > 0 && runs.len() == batch {
                        stop = last;
                        break 'outer;
                    }
                    runs.push(location.clone());
                    last = Some((slot, entry.start, entry.first_id));
                }
                None => {
                    uncovered.insert(entry.start.segment);
                    last = Some((slot, entry.start, entry.first_id));
                }
            }
        }
    }
    (runs, uncovered, stop)
}

struct Pending {
    messages: Vec<(String, Message)>,
    controls: Vec<Control>,
    tickets: Vec<u64>,
    bytes: usize,
    local: bool,
}

impl Pending {
    fn new() -> Self {
        Self {
            messages: Vec::new(),
            controls: Vec::new(),
            tickets: Vec::new(),
            bytes: EMPTY_BODY,
            local: false,
        }
    }
}

struct Landing {
    rx: oneshot::Receiver<Result<Written, log::Error>>,
    runs: Vec<(String, Vec<Message>)>,
    entries: Vec<RunEntry>,
    controls: Vec<Control>,
    tickets: Vec<u64>,
    end: u32,
    total: u64,
    commit_ms: u64,
    local: bool,
}

enum Flight {
    Block(Box<Landing>),
    Seal(oneshot::Receiver<Result<(), log::Error>>),
}

struct Ticket {
    remaining: usize,
    error: Option<Error>,
    copies: u32,
    done: Done,
}

// allow: the parquet mapping is written in S6a and read from S6b
#[allow(dead_code)]
pub(crate) struct ParquetFile {
    pub(crate) path: PathBuf,
    pub(crate) epoch: u64,
    pub(crate) stats: verdandi_query::writer::Stats,
    pub(crate) fields: BTreeMap<String, String>,
    pub(crate) kinds: BTreeMap<String, String>,
    pub(crate) bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParquetInfo {
    pub segment: SegmentId,
    pub path: PathBuf,
    pub epoch: u64,
    pub bytes: u64,
    pub max_id: Option<MessageId>,
    pub fields: BTreeMap<String, String>,
    pub kinds: BTreeMap<String, String>,
}

impl Default for ParquetInfo {
    fn default() -> Self {
        Self {
            segment: SegmentId {
                incarnation: 0,
                seq: 0,
            },
            path: PathBuf::new(),
            epoch: 0,
            bytes: 0,
            max_id: None,
            fields: BTreeMap::new(),
            kinds: BTreeMap::new(),
        }
    }
}

fn parquet_name(name: &str) -> Option<(SegmentId, u64)> {
    let rest = name.strip_prefix("pq-")?.strip_suffix(".parquet")?;
    let (segment, epoch) = rest.rsplit_once('-')?;
    if epoch.len() != 16 {
        return None;
    }
    let epoch = u64::from_str_radix(epoch, 16).ok()?;
    Some((segment.parse::<SegmentId>().ok()?, epoch))
}

fn clear_dir<F: Fs>(fs: &F, path: &Path) {
    let Ok(entries) = fs.list(path) else {
        return;
    };
    for entry in entries {
        let child = path.join(entry);
        if fs.list(&child).is_ok() {
            clear_dir(fs, &child);
        } else {
            fs.remove(&child).ok();
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct SchemaStats {
    pub messages: u64,
    pub as_of: Option<MessageId>,
    pub leaves: BTreeMap<String, SchemaLeaf>,
    pub covered: BTreeSet<SegmentId>,
}

#[derive(Clone, Debug, Default)]
pub struct SchemaLeaf {
    pub present: u64,
    pub nulls: u64,
    pub types: BTreeSet<String>,
}

pub struct Engine<F: Fs> {
    fs: F,
    dir: PathBuf,
    clock: Arc<dyn Clock>,
    random: Box<dyn Random>,
    node: u64,
    incarnation: u64,
    core: Core,
    log: Option<Log>,
    rx: mpsc::Receiver<Command>,
    index: Index,
    fields: Fields,
    last_id: (u64, u16),
    cursor: Option<Cursor>,
    walks: Vec<(u64, Walk)>,
    walk_seq: u64,
    queue: VecDeque<Pending>,
    flight: Option<Flight>,
    tickets: BTreeMap<u64, Ticket>,
    held: bool,
    writes: bool,
    pushing_local: bool,
    unconfirmed: BTreeMap<(SegmentId, u64), Vec<u64>>,
    early: BTreeMap<(SegmentId, u64), (u32, u64)>,
    lead_until: Option<u64>,
    open_foreign: BTreeSet<SegmentId>,
    stored: Option<BTreeSet<SegmentId>>,
    next_ticket: u64,
    leased: BTreeMap<Receipt, (u64, Leased)>,
    led: BTreeSet<SegmentId>,
    led_seen: bool,
    awaits: BTreeMap<(String, Address), Vec<u64>>,
    waiters: BTreeMap<WaiterId, (String, oneshot::Sender<()>)>,
    replaying: BTreeMap<String, usize>,
    applied: watch::Sender<(u64, Vec<String>)>,
    keys: BTreeMap<(String, String), Kept>,
    keys_in_flight: BTreeMap<(String, String), Vec<Reply<Published>>>,
    damage: BTreeSet<Damage>,
    unwritten: BTreeSet<Damage>,
    unmapped: Vec<Warning>,
    tail: Option<(Vec<Damage>, Vec<SealPoint>)>,
    full: bool,
    floor: bool,
    enospc: Option<u64>,
    dropped: Vec<DeadCopy>,
    acked: BTreeMap<String, VecDeque<(u64, u64)>>,
    burying: VecDeque<(u64, MessageId, VecDeque<DeadCopy>)>,
    burying_bytes: usize,
    buried: Cached,
    deleting: usize,
    compactor: Option<Compactor>,
    compacting: bool,
    prefetch: Option<Prefetch>,
    take_queue: VecDeque<PendingTake>,
    pass_due: bool,
    changes: u64,
    passed: u64,
    waiting: Vec<Reply<()>>,
    running: Vec<Reply<()>>,
    files: BTreeMap<PathBuf, FileInfo>,
    owner: BTreeMap<SegmentId, PathBuf>,
    parquet: BTreeMap<SegmentId, ParquetFile>,
    parquet_by_stream: BTreeMap<String, BTreeSet<SegmentId>>,
    leases: BTreeMap<SegmentId, Vec<Weak<()>>>,
    pending: BTreeMap<PathBuf, SegmentId>,
    dirty: BTreeSet<SegmentId>,
    last_rescan: u64,
    last_sweep: u64,
    active: Option<SegmentId>,
    replicas: BTreeMap<SegmentId, Replica>,
    replica_queue: VecDeque<(SegmentId, u64, Vec<u8>, Reply<()>)>,
    replica_flight: Option<(Replicating, Reply<()>)>,
    last_write: u64,
    last_tick: Option<u64>,
    last_prune: u64,
    written: u64,
    marks: [(u64, u64); 2],
    stopped: bool,
}

struct Replica {
    file: Arc<dyn FsFile>,
    end: u64,
}

type TakeCache = BTreeMap<(Address, u32), CacheEntry>;

enum Prefetched {
    Matched(bool),
    Failed,
}

#[cfg(test)]
impl Prefetched {
    fn retained_bytes(&self) -> usize {
        match self {
            Prefetched::Matched(_) => 0,
            Prefetched::Failed => 0,
        }
    }
}

struct CacheEntry {
    start: Option<Address>,
    body: Prefetched,
}

struct PendingTake {
    take: Take,
    reply: Reply<Taken>,
    cache: TakeCache,
    filter: Option<Filter>,
}

struct Prefetch {
    pending: PendingTake,
    task: Option<tokio::task::JoinHandle<TakeCache>>,
}

enum PrefetchedTake {
    Missing((Address, u32)),
    Done(Result<Taken, Error>),
}

struct TakeJob {
    at: Address,
    attempt: u32,
    location: Option<Location>,
}

type ReplicaLanded = (std::io::Result<()>, Vec<u8>);

struct Replicating {
    segment: SegmentId,
    offset: u64,
    path: PathBuf,
    file: Arc<dyn FsFile>,
    task: tokio::task::JoinHandle<ReplicaLanded>,
}

#[derive(Default)]
struct Fold {
    runs: Vec<(PathBuf, Address, Run, Record, u64)>,
    first: BTreeMap<PathBuf, (u64, u64)>,
    controls: BTreeSet<PathBuf>,
    max_id: Option<MessageId>,
    keys: BTreeMap<(String, String), Kept>,
    damage: BTreeSet<Damage>,
    malformed: Vec<Warning>,
    blocks: BTreeMap<(PathBuf, u64), SegmentId>,
}

impl Fold {
    fn seen(&mut self, id: MessageId) {
        self.max_id = self.max_id.max(Some(id));
    }

    fn visit(&mut self, core: &mut Core, path: &Path, header: &BlockHeader, body: &[u8]) {
        self.blocks
            .insert((path.to_path_buf(), header.offset), header.segment);
        let (first, bodies) = self
            .first
            .entry(path.to_path_buf())
            .or_insert((header.commit_ms, 0));
        *first = (*first).min(header.commit_ms);
        *bodies += body.len() as u64;
        let malformed = Warning {
            file: path.to_path_buf(),
            range: header.offset..header.offset + (BLOCK_HEADER_LEN + body.len()) as u64,
        };
        let Ok(body) = records::decode(body) else {
            self.malformed.push(malformed);
            return;
        };
        if !body.controls.is_empty() {
            self.controls.insert(path.to_path_buf());
        }
        let mut runs = Vec::with_capacity(body.runs.len());
        for (entry, bytes) in &body.runs {
            let Ok(messages) = records::decode_run(bytes, entry.count) else {
                self.malformed.push(malformed);
                return;
            };
            runs.push((entry, messages));
        }
        for (entry, messages) in runs {
            for m in &messages {
                self.seen(m.id);
                if let Some(origin) = &m.origin {
                    self.seen(origin.id);
                }
            }
            let start = Address {
                segment: header.segment,
                position: messages[0].position,
            };
            let run = run_of(entry, &messages, header.offset);
            let record = messages_record(&entry.stream, start, &messages);
            self.runs
                .push((path.to_path_buf(), start, run, record, header.commit_ms));
        }
        for control in body.controls {
            match control {
                Control::Record(record) => {
                    match &record {
                        Record::Tombstone { up_to, .. } | Record::Redrive { up_to, .. } => {
                            self.seen(*up_to);
                        }
                        Record::Generation {
                            from: Bound::Excluded(up_to),
                            issued,
                            ..
                        } if *issued || up_to.ms() <= header.commit_ms => self.seen(*up_to),
                        _ => {}
                    }
                    core.apply(record, header.commit_ms);
                }
                Control::Key {
                    scope,
                    key,
                    first,
                    count,
                } => {
                    if let Some(last) = nth_id(first, count.saturating_sub(1)) {
                        self.seen(last);
                    }
                    let kept = Kept {
                        first,
                        count,
                        at: header.commit_ms,
                    };
                    match self.keys.get(&(scope.clone(), key.clone())) {
                        Some(old) if old.at >= kept.at => {}
                        _ => {
                            self.keys.insert((scope, key), kept);
                        }
                    }
                }
                Control::Damage(d) => {
                    self.damage.insert(d);
                }
            }
        }
    }
}

fn run_of(entry: &RunEntry, messages: &[Message], block_offset: u64) -> Run {
    Run {
        stream: entry.stream.clone(),
        offset: block_offset + (BLOCK_HEADER_LEN as u64) + u64::from(entry.offset),
        len: entry.len,
        count: entry.count,
        crc: entry.crc,
        first_id: messages[0].id,
        last_id: messages[messages.len() - 1].id,
    }
}

fn messages_record(stream: &str, start: Address, messages: &[Message]) -> Record {
    Record::Messages {
        stream: stream.to_owned(),
        segment: start.segment,
        first_position: start.position,
        first_id: messages[0].id,
        count: messages.len() as u32,
        timing: messages
            .iter()
            .filter(|m| m.timing != Timing::default())
            .map(|m| (m.position, m.timing))
            .collect(),
    }
}

fn segment_of(file: &Path) -> Option<SegmentId> {
    file.file_name()?
        .to_str()?
        .strip_prefix("seg-")?
        .strip_suffix(".vdl")?
        .parse()
        .ok()
}

fn segments_at(
    blocks: &BTreeMap<(PathBuf, u64), SegmentId>,
    warning: &Warning,
) -> BTreeSet<SegmentId> {
    if let Some(segment) = segment_of(&warning.file) {
        return BTreeSet::from([segment]);
    }
    let first = (warning.file.clone(), 0);
    let last = (warning.file.clone(), u64::MAX);
    let at = (warning.file.clone(), warning.range.start);
    let before = blocks.range(first.clone()..at.clone()).next_back();
    match (before, blocks.range(at.clone()..=last.clone()).next()) {
        (_, Some((key, segment))) if *key == at => BTreeSet::from([*segment]),
        (Some((_, a)), Some((_, b))) if a == b => BTreeSet::from([*a]),
        _ => blocks.range(first..=last).map(|(_, s)| *s).collect(),
    }
}

fn random<const N: usize>(source: &mut dyn Random) -> Result<[u8; N], Error> {
    let mut bytes = [0; N];
    source.fill(&mut bytes)?;
    Ok(bytes)
}

fn refused(why: &str) -> Error {
    Error::Unreadable(format!("replica refused: {why}"))
}

fn engine_error(error: &log::Error) -> Error {
    match error {
        log::Error::NoSpace => Error::NoSpace,
        _ => Error::Stopped,
    }
}

async fn replica_landed(
    slot: &mut Option<(Replicating, Reply<()>)>,
) -> (
    Replicating,
    Reply<()>,
    Result<ReplicaLanded, tokio::task::JoinError>,
) {
    let result = match slot {
        Some((flight, _)) => (&mut flight.task).await,
        None => std::future::pending().await,
    };
    match slot.take() {
        Some((flight, reply)) => (flight, reply, result),
        None => std::future::pending().await,
    }
}

async fn reported(compactor: &mut Option<Compactor>) -> Option<Report> {
    match compactor {
        Some(c) => c.reports.recv().await,
        None => std::future::pending().await,
    }
}

async fn land(slot: &mut Option<Flight>) -> (Flight, Result<Option<Written>, log::Error>) {
    let result = match slot {
        Some(Flight::Block(landing)) => (&mut landing.rx).await.map(|r| r.map(Some)),
        Some(Flight::Seal(rx)) => rx.await.map(|r| r.map(|()| None)),
        None => std::future::pending().await,
    };
    match slot.take() {
        Some(flight) => (flight, result.unwrap_or(Err(log::Error::Stopped))),
        None => std::future::pending().await,
    }
}

async fn prefetch_done(
    slot: &mut Option<Prefetch>,
) -> (Prefetch, Result<TakeCache, tokio::task::JoinError>) {
    let result = match slot.as_mut().and_then(|active| active.task.as_mut()) {
        Some(task) => task.await,
        None => std::future::pending().await,
    };
    match slot.take() {
        Some(active) => (active, result),
        None => std::future::pending().await,
    }
}

pub struct JsonDoc(pub serde_json::Value);

impl Document for JsonDoc {
    fn field(&self, path: &[&str]) -> Scalar<'_> {
        let mut current = &self.0;
        for (index, name) in path.iter().enumerate() {
            let Some(object) = current.as_object() else {
                return Scalar::Null;
            };
            let next = if index == 1 && path[0] == "header" {
                header_get(object, name)
            } else {
                object.get(*name)
            };
            let Some(next) = next else {
                return Scalar::Null;
            };
            current = next;
        }
        match current {
            serde_json::Value::Null => Scalar::Null,
            serde_json::Value::Bool(b) => Scalar::Bool(*b),
            serde_json::Value::Number(n) => match n.as_i64() {
                Some(i) => Scalar::Int(i),
                None => Scalar::Float(n.as_f64().unwrap_or_default()),
            },
            serde_json::Value::String(s) => Scalar::Text(s),
            _ => Scalar::Other,
        }
    }
}

fn header_get<'a>(
    object: &'a serde_json::Map<String, serde_json::Value>,
    name: &str,
) -> Option<&'a serde_json::Value> {
    let lower = name.to_lowercase();
    object.get(&lower).or_else(|| {
        object
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    })
}

pub fn message_document(
    id: MessageId,
    stream: &str,
    attempt: u32,
    headers: &[(String, String)],
    body: &[u8],
) -> serde_json::Value {
    let header: serde_json::Map<String, serde_json::Value> = headers
        .iter()
        .map(|(name, value)| (name.to_lowercase(), serde_json::Value::from(value.as_str())))
        .collect();
    let mut doc = serde_json::Map::new();
    doc.insert("id".to_owned(), serde_json::Value::from(id.to_string()));
    doc.insert("stream".to_owned(), serde_json::Value::from(stream));
    doc.insert("attempt".to_owned(), serde_json::Value::from(attempt));
    doc.insert("size".to_owned(), serde_json::Value::from(body.len()));
    doc.insert("header".to_owned(), serde_json::Value::Object(header));
    if let Ok(value) = serde_json::from_slice(body) {
        doc.insert("value".to_owned(), value);
    }
    serde_json::Value::Object(doc)
}

impl<F: Fs + Clone> Engine<F> {
    pub async fn open(
        fs: F,
        dir: &Path,
        clock: Arc<dyn Clock>,
        source: Box<dyn Random>,
    ) -> Result<(Self, Handle), log::Error> {
        Self::open_as(fs, dir, clock, source, 0).await
    }

    pub async fn open_as(
        fs: F,
        dir: &Path,
        clock: Arc<dyn Clock>,
        mut source: Box<dyn Random>,
        node: u64,
    ) -> Result<(Self, Handle), log::Error> {
        let incarnation = u64::from_le_bytes(
            random(source.as_mut()).map_err(|e| log::Error::Io(std::io::Error::other(e)))?,
        );
        let mut core = Core::new(incarnation);
        let mut fold = Fold::default();
        let mut recovered = recover(&fs, dir, |path, header, body| {
            fold.visit(&mut core, path, header, body)
        })?;
        let mut warnings = std::mem::take(&mut recovered.warnings);
        let unsealed = std::mem::take(&mut recovered.unsealed);
        let winners = std::mem::take(&mut recovered.winners);
        fold.malformed
            .retain(|w| winners.values().any(|path| *path == w.file));
        warnings.append(&mut fold.malformed);
        let log = Log::start(fs.clone(), incarnation, recovered);
        let compactor = Compactor::start(fs.clone(), dir.to_path_buf(), log.epochs())?;
        let mut index = Index::default();
        let mut opened: BTreeMap<PathBuf, Arc<dyn FsFile>> = BTreeMap::new();
        let mut run_bytes: BTreeMap<PathBuf, u64> = BTreeMap::new();
        for (path, start, run, record, commit_ms) in fold.runs {
            if winners.get(&start.segment) != Some(&path) {
                continue;
            }
            let file = match opened.get(&path) {
                Some(file) => Arc::clone(file),
                None => {
                    let file: Arc<dyn FsFile> = Arc::new(fs.open(&path)?);
                    opened.insert(path.clone(), Arc::clone(&file));
                    file
                }
            };
            *run_bytes.entry(path).or_default() += u64::from(run.len);
            core.apply(record, commit_ms);
            index.add(start.segment, file);
            index.insert(start, run);
        }
        let mut held: BTreeMap<&Path, BTreeSet<SegmentId>> = BTreeMap::new();
        for ((path, _), segment) in &fold.blocks {
            held.entry(path).or_default().insert(*segment);
        }
        let mut files = BTreeMap::new();
        for path in winners.values() {
            if files.contains_key(path) {
                continue;
            }
            let len = fs.open(path)?.size()?;
            let compacted = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("cmp-"));
            let runs = run_bytes.get(path).copied().unwrap_or(0);
            let (first_ms, bodies) = fold.first.get(path).copied().unwrap_or_default();
            let info = FileInfo {
                len,
                bodies,
                carried: if compacted {
                    bodies.saturating_sub(runs)
                } else {
                    0
                },
                first_ms,
                controls: fold.controls.contains(path),
                sealed: !unsealed.iter().any(|p| p.file == *path),
                segments: held.remove(path.as_path()).unwrap_or_default(),
            };
            files.insert(path.clone(), info);
        }
        let (tx, rx) = mpsc::channel(CHANNEL);
        let (applied, watched) = watch::channel((0, Vec::new()));
        let floor = fold.max_id.map_or((0, u16::MAX), |id| (id.ms(), u16::MAX));
        let mut engine = Self {
            fs: fs.clone(),
            dir: dir.to_path_buf(),
            clock: Arc::clone(&clock),
            random: source,
            node,
            incarnation,
            core,
            log: Some(log),
            rx,
            index,
            fields: Fields::default(),
            last_id: floor,
            cursor: None,
            walks: Vec::new(),
            walk_seq: 0,
            queue: VecDeque::new(),
            flight: None,
            tickets: BTreeMap::new(),
            held: false,
            writes: true,
            pushing_local: false,
            unconfirmed: BTreeMap::new(),
            early: BTreeMap::new(),
            lead_until: None,
            open_foreign: BTreeSet::new(),
            stored: None,
            next_ticket: 0,
            leased: BTreeMap::new(),
            led: BTreeSet::new(),
            led_seen: false,
            awaits: BTreeMap::new(),
            waiters: BTreeMap::new(),
            replaying: BTreeMap::new(),
            applied,
            keys: fold.keys,
            keys_in_flight: BTreeMap::new(),
            damage: fold.damage,
            unwritten: BTreeSet::new(),
            unmapped: Vec::new(),
            tail: None,
            full: false,
            floor: false,
            enospc: None,
            dropped: Vec::new(),
            acked: BTreeMap::new(),
            burying: VecDeque::new(),
            burying_bytes: 0,
            buried: None,
            deleting: 0,
            compactor: Some(compactor),
            compacting: false,
            prefetch: None,
            take_queue: VecDeque::new(),
            pass_due: false,
            changes: 0,
            passed: 0,
            waiting: Vec::new(),
            running: Vec::new(),
            files,
            owner: winners,
            parquet: BTreeMap::new(),
            parquet_by_stream: BTreeMap::new(),
            leases: BTreeMap::new(),
            pending: BTreeMap::new(),
            dirty: BTreeSet::new(),
            last_rescan: clock.now_ms(),
            last_sweep: clock.now_ms(),
            active: None,
            replicas: BTreeMap::new(),
            replica_queue: VecDeque::new(),
            replica_flight: None,
            last_write: 0,
            last_tick: None,
            last_prune: 0,
            written: 0,
            marks: [(clock.now_ms(), 0); 2],
            stopped: false,
        };
        engine.recover_parquet();
        engine.sweep_parquet();
        let fresh = engine.fresh_damage(&warnings, &fold.blocks);
        let mut seal_now = unsealed;
        match engine.record_damage(&fresh).await {
            Ok(()) => {}
            Err(log::Error::NoSpace) => {
                let (later, now): (Vec<SealPoint>, Vec<SealPoint>) = seal_now
                    .into_iter()
                    .partition(|p| warnings.iter().any(|w| w.file == p.file));
                seal_now = now;
                for point in &later {
                    let end = warnings
                        .iter()
                        .filter(|w| w.file == point.file)
                        .fold(point.end, |end, w| end.max(w.range.end));
                    seal_at(
                        &fs,
                        &SealPoint {
                            file: point.file.clone(),
                            end,
                        },
                    )?;
                }
                engine.set_pressure(true);
                engine.unwritten.extend(fresh.iter().copied());
                engine.tail = Some((fresh, later));
            }
            Err(e) => return Err(e),
        }
        for point in &seal_now {
            seal_at(&fs, point)?;
            if let Some(info) = engine.files.get_mut(&point.file) {
                info.len = point.end;
                info.sealed = true;
            }
        }
        let dir = engine.dir.clone();
        Ok((
            engine,
            Handle {
                tx,
                clock,
                applied: watched,
                dir,
            },
        ))
    }

    fn recover_parquet(&mut self) {
        let Ok(names) = self.fs.list(&self.dir) else {
            return;
        };
        for name in names {
            let Some((segment, epoch)) = parquet_name(&name) else {
                continue;
            };
            let Some(owner) = self.owner.get(&segment).cloned() else {
                continue;
            };
            let want = owner
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(cmp_epoch);
            if want != Some(epoch) {
                self.dirty.insert(segment);
                continue;
            }
            if self.damage.iter().any(|damage| damage.segment == segment) {
                self.dirty.insert(segment);
                continue;
            }
            let path = self.dir.join(&name);
            let opened = self
                .fs
                .open(&path)
                .and_then(|file| file.size().map(|len| (file, len)));
            let (file, len) = match opened {
                Ok(pair) => pair,
                Err(_) => {
                    self.dirty.insert(segment);
                    continue;
                }
            };
            let meta = verdandi_query::meta::read(verdandi_query::meta::Source {
                len,
                read: Box::new(move |offset, buf| file.read_at(buf, offset)),
            });
            match meta {
                Ok(meta) => {
                    let stale = meta.stats.streams.iter().any(|(name, stats)| {
                        let up_to = self.core.state().tombstone(name);
                        !current(stats.tombstone.as_deref(), up_to)
                    });
                    if stale {
                        self.dirty.insert(segment);
                        continue;
                    }
                    self.put_parquet(
                        segment,
                        ParquetFile {
                            path,
                            epoch,
                            stats: meta.stats,
                            fields: meta.fields,
                            kinds: meta.kinds,
                            bytes: len,
                        },
                    );
                }
                Err(_) => {
                    self.dirty.insert(segment);
                }
            }
        }
        let missing: Vec<SegmentId> = self
            .owner
            .keys()
            .filter(|segment| !self.parquet.contains_key(segment))
            .copied()
            .collect();
        self.mark_dirty(missing);
    }

    fn sweep_parquet(&mut self) {
        let Ok(names) = self.fs.list(&self.dir) else {
            return;
        };
        for name in names {
            if !name.starts_with("pq-") {
                continue;
            }
            if name.ends_with(".tmp") {
                self.fs.remove(&self.dir.join(name)).ok();
            } else if name.ends_with(".parquet") {
                let keep = self
                    .parquet
                    .values()
                    .any(|file| file.path.file_name().is_some_and(|n| n == name.as_str()));
                if !keep {
                    self.fs.remove(&self.dir.join(name)).ok();
                }
            }
        }
        clear_dir(&self.fs, &self.dir.join(SCRATCH));
    }

    fn fresh_damage(
        &mut self,
        warnings: &[Warning],
        blocks: &BTreeMap<(PathBuf, u64), SegmentId>,
    ) -> Vec<Damage> {
        let mut fresh = BTreeSet::new();
        for warning in warnings {
            let segments = segments_at(blocks, warning);
            if segments.is_empty() {
                self.unmapped.push(warning.clone());
            }
            fresh.extend(segments.into_iter().map(|segment| Damage {
                segment,
                start: warning.range.start,
                end: warning.range.end,
            }));
        }
        fresh.retain(|d| !self.damage.contains(d));
        fresh.into_iter().collect()
    }

    async fn record_damage(&mut self, fresh: &[Damage]) -> Result<(), log::Error> {
        let Some(log) = self.log.as_ref().filter(|_| !fresh.is_empty()) else {
            return Ok(());
        };
        let controls: Vec<Control> = fresh.iter().copied().map(Control::Damage).collect();
        let (body, _) = records::encode(&[], &controls);
        let total = (BLOCK_HEADER_LEN + body.len()) as u64;
        let now = self.clock.now_ms();
        let mut last = None;
        for _ in 0..2 {
            let written = log
                .append(now, body.clone(), SEGMENT_BYTES)
                .await
                .unwrap_or(Err(log::Error::Stopped))?;
            last = Some(written);
        }
        if let Some(written) = last {
            self.written += total;
            self.cursor = Some(Cursor {
                end: written.offset + total,
                next_position: 0,
            });
            self.wrote(
                written.segment,
                written.offset + total,
                body.len() as u64,
                now,
                true,
            );
        }
        self.last_write = now;
        for hit in fresh {
            if self.dirty.insert(hit.segment) {
                self.pass_due = true;
            }
        }
        self.damage.extend(fresh.iter().copied());
        Ok(())
    }

    pub async fn run(mut self) -> Result<(), Error> {
        let mut ticker = tokio::time::interval(TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut open = true;
        while !self.stopped
            && (open
                || self.flight.is_some()
                || self.replica_flight.is_some()
                || !self.replica_queue.is_empty()
                || !self.queue.is_empty()
                || !self.burying.is_empty()
                || self.prefetch.is_some()
                || !self.take_queue.is_empty())
        {
            self.start_replica();
            self.bury();
            self.flush();
            self.pass();
            tokio::select! {
                command = self.rx.recv(), if open && self.queued() < QUEUE_CAP && self.burying_bytes < QUEUE_CAP && self.take_queue.len() < TAKE_QUEUE_CAP => match command {
                    Some(command) => {
                        self.tick();
                        self.command(command);
                    }
                    None => {
                        open = false;
                        self.abandon_burying(Error::Stopped);
                    }
                },
                (flight, result) = land(&mut self.flight) => self.landed(flight, result),
                (active, result) = prefetch_done(&mut self.prefetch) => self.prefetched(active, result),
                (flight, reply, landed) = replica_landed(&mut self.replica_flight) => {
                    let result = self.replicated(flight, landed);
                    reply.send(result).ok();
                }
                report = reported(&mut self.compactor) => self.report(report),
                _ = ticker.tick(), if open => self.tick(),
            }
        }
        if let Some(compactor) = self.compactor.take() {
            compactor.close().await;
        }
        if let Some(log) = self.log.take() {
            log.close().await;
        }
        if self.stopped {
            Err(Error::Stopped)
        } else {
            Ok(())
        }
    }

    fn command(&mut self, command: Command) {
        match command {
            Command::Publish {
                messages,
                key,
                reply,
            } => self.publish(messages, key, reply),
            Command::Writes { open, reply } => {
                self.writes = open;
                reply.send(Ok(())).ok();
            }
            Command::Take { take, reply } => {
                if self.take_filter(&take.group).is_none() {
                    let result = self.take(take);
                    self.reply_take(reply, result);
                } else if self.prefetch.is_none() {
                    self.prefetch = Some(Prefetch {
                        pending: PendingTake {
                            take,
                            reply,
                            cache: BTreeMap::new(),
                            filter: None,
                        },
                        task: None,
                    });
                    self.advance_prefetch();
                } else {
                    self.take_queue.push_back(PendingTake {
                        take,
                        reply,
                        cache: BTreeMap::new(),
                        filter: None,
                    });
                }
            }
            Command::Config {
                group,
                filter,
                push,
                reply,
            } => {
                let too_long = filter.as_ref().is_some_and(|s| s.len() > CONFIG_STRING_MAX)
                    || push.as_ref().is_some_and(|p| {
                        p.url.len() > CONFIG_STRING_MAX
                            || p.token
                                .as_ref()
                                .is_some_and(|t| t.len() > CONFIG_STRING_MAX)
                            || p.secret
                                .as_ref()
                                .is_some_and(|s| s.len() > CONFIG_STRING_MAX)
                    });
                if too_long {
                    reply.send(Err(Error::TooLong)).ok();
                    return;
                }
                let stored = Config {
                    filter: filter.clone(),
                    push: push.clone(),
                };
                match self.core.configure(&group, filter, push) {
                    None => {
                        reply.send(Err(Error::NoGroup)).ok();
                    }
                    Some(record) => {
                        let ticket = self.ticket(Box::new(move |result, _| {
                            reply.send(result.map(|()| stored)).ok();
                        }));
                        self.act(vec![Action::Write(record)], Some(ticket));
                        self.release_ticket(ticket, Ok(()));
                    }
                }
            }
            Command::ConfigOf { group, reply } => {
                reply.send(Ok(self.core.config(&group).cloned())).ok();
            }
            Command::PushTargets { reply } => {
                reply.send(Ok(self.core.push_targets())).ok();
            }
            Command::Settle { receipt, by, reply } => self.settle(receipt, by, reply),
            Command::SettleReply {
                receipt,
                by,
                body,
                reply,
            } => self.settle_reply(receipt, by, body, reply),
            Command::Release {
                receipt,
                ids,
                reply,
            } => {
                let actions = self.core.release(receipt, &ids);
                let mut empty = false;
                if let Some((_, leased)) = self.leased.get_mut(&receipt) {
                    for id in ids {
                        leased.remove(&id);
                    }
                    empty = leased.is_empty();
                }
                if empty {
                    self.leased.remove(&receipt);
                }
                self.act(actions, None);
                reply.send(Ok(())).ok();
            }
            Command::Cancel(waiter) => {
                self.core.cancel(waiter);
                self.waiters.remove(&waiter);
            }
            Command::Replay { group, from, reply } => {
                let issued = from.is_none();
                let from = from.unwrap_or_else(|| {
                    let now = self.clock.now_ms();
                    Bound::Excluded(self.next_id(now))
                });
                let mut record = self.core.replay(&group, from);
                if let Record::Generation { issued: flag, .. } = &mut record {
                    *flag = issued;
                }
                *self.replaying.entry(group).or_default() += 1;
                self.write(vec![record], reply);
            }
            Command::Redrive { group, reply } if self.core.generation(&group).is_none() => {
                reply.send(Err(Error::NoGroup)).ok();
            }
            Command::Redrive { group, reply } if self.replaying.contains_key(&group) => {
                reply.send(Err(Error::Replaying)).ok();
            }
            Command::Redrive { group, reply } => {
                let records = self.core.redrive(&group);
                self.write(records, reply);
            }
            Command::Forget { group, reply } => {
                self.acked.remove(&group);
                match self.core.forget(&group) {
                    Some(record) => self.write(vec![record], reply),
                    None => {
                        reply.send(Err(Error::NoGroup)).ok();
                    }
                }
            }
            Command::DeleteStream { stream, reply } => {
                let now = self.clock.now_ms();
                let up_to = self.next_id(now);
                let ticket = self.ticket(Box::new(move |result, _| {
                    reply.send(result.map(|()| up_to)).ok();
                }));
                let record = Record::Tombstone { stream, up_to };
                self.act(vec![Action::Write(record)], Some(ticket));
                self.release_ticket(ticket, Ok(()));
            }
            Command::Damaged(start, offset) => self.damaged(start, offset),
            Command::Damage(reply) => {
                let damage = self.damage.iter().copied().collect();
                reply.send(Ok((damage, self.unmapped.clone()))).ok();
            }
            Command::Dirty(reply) => {
                reply.send(Ok(self.dirty.clone())).ok();
            }
            Command::Dropped(reply) => {
                reply.send(Ok(self.dropped.clone())).ok();
            }
            Command::Holding(reply) => {
                reply.send(Ok(self.holding())).ok();
            }
            Command::Led(reply) => {
                reply.send(Ok(self.led_seen.then(|| self.led.clone()))).ok();
            }
            Command::Status(reply) => {
                reply.send(Ok(self.status())).ok();
            }
            Command::Stats { group, reply } => {
                reply.send(Ok(self.stats_of(&group))).ok();
            }
            Command::AllStats(reply) => {
                let all = self
                    .core
                    .state()
                    .group_names()
                    .filter_map(|(name, _)| Some((name.to_owned(), self.stats_of(name)?)))
                    .collect();
                reply.send(Ok(all)).ok();
            }
            Command::Compact(reply) => {
                self.pass_due = true;
                self.waiting.push(reply);
            }
            Command::Scan {
                stream,
                from,
                limit,
                reply,
            } => {
                let found = self
                    .core
                    .history(&stream, from, limit)
                    .into_iter()
                    .map(|(id, address)| Delivery {
                        location: self.index.locate(address),
                        handed: Handed {
                            address,
                            id,
                            stream: stream.clone(),
                            attempt: 0,
                        },
                    })
                    .collect();
                reply.send(Ok(found)).ok();
            }
            Command::Issued(reply) => {
                let (ms, counter) = self.last_id;
                let incarnation = if counter == u16::MAX {
                    u64::MAX
                } else {
                    self.incarnation
                };
                let id =
                    MessageId::new(ms, incarnation, counter).expect("the clock is inside 48 bits");
                reply.send(Ok(id)).ok();
            }
            Command::Confirm {
                segment,
                offset,
                copies,
            } => {
                let result = if copies > 0 {
                    Ok(())
                } else {
                    Err(Error::Unconfirmed)
                };
                match self.unconfirmed.remove(&(segment, offset)) {
                    Some(tickets) => {
                        for ticket in tickets {
                            self.count_copies(ticket, copies);
                            self.release_ticket(ticket, result.clone());
                        }
                    }
                    None => {
                        let now = self.clock.now_ms();
                        self.early
                            .retain(|_, (_, at)| now.saturating_sub(*at) < EARLY_MS);
                        if self.early.len() >= EARLY_CAP {
                            self.early.pop_first();
                        }
                        self.early.insert((segment, offset), (copies, now));
                    }
                }
            }
            Command::Subscribe(reply, held) => {
                let (tx, rx) = mpsc::unbounded_channel();
                match &self.log {
                    Some(log) => {
                        self.held = held;
                        log.subscribe(tx);
                        reply.send(Ok(rx)).ok();
                    }
                    None => {
                        reply.send(Err(Error::Stopped)).ok();
                    }
                }
            }
            Command::Replicate {
                segment,
                offset,
                bytes,
                reply,
            } => {
                self.replica_queue
                    .push_back((segment, offset, bytes, reply));
            }
            Command::Controls {
                offset,
                bytes,
                reply,
            } => {
                self.local_controls(offset, &bytes, reply);
            }
            Command::Blocks {
                segment,
                from,
                reply,
            } => {
                reply.send(self.blocks(segment, from)).ok();
            }
            Command::Lead(segments, until_ms) => {
                self.lead_until = Some(until_ms);
                let actions = self.set_led(segments);
                self.act(actions, None);
            }
            Command::Lease {
                segments,
                token,
                reply,
            } => {
                for segment in segments {
                    self.leases
                        .entry(segment)
                        .or_default()
                        .push(Arc::downgrade(&token));
                }
                reply.send(Ok(())).ok();
            }
            Command::Open(segments) => {
                let left: Vec<SegmentId> =
                    self.open_foreign.difference(&segments).copied().collect();
                self.open_foreign = segments;
                for segment in left {
                    self.sealed(segment);
                }
            }
            Command::Stored(segments) => {
                self.stored = Some(segments);
                self.pass_due = true;
            }
            Command::Segments(reply) => {
                reply.send(Ok(self.owner.keys().copied().collect())).ok();
            }
            Command::Streamable(reply) => {
                reply.send(Ok(self.streamable_now())).ok();
            }
            Command::Streams(reply) => {
                let streams = self
                    .core
                    .state()
                    .stream_names()
                    .map(str::to_owned)
                    .collect();
                reply.send(Ok(streams)).ok();
            }
            Command::Schema { stream, reply } => {
                reply.send(Ok(self.schema_stats(&stream))).ok();
            }
            Command::Files { stream, reply } => {
                reply.send(Ok(self.parquet_files(&stream))).ok();
            }
            Command::FilesMany { streams, reply } => {
                let mut exists = BTreeMap::new();
                let files = streams
                    .into_iter()
                    .map(|stream| {
                        let listed = self.parquet_files_inner(&stream, &mut exists);
                        (stream, listed)
                    })
                    .collect();
                reply.send(Ok(files)).ok();
            }
            Command::Candidates {
                streams,
                since_ms,
                until_ms,
                filter,
                cursor,
                batch,
                reply,
            } => {
                let result =
                    self.candidates_now(streams, since_ms, until_ms, filter, cursor, batch);
                reply.send(result).ok();
            }
            Command::Sealed(reply) => {
                let sealed = self
                    .streamable_now()
                    .into_iter()
                    .filter(|id| {
                        let path = self.dir.join(segment_file_name(*id));
                        self.files.get(&path).is_some_and(|info| info.sealed)
                    })
                    .collect();
                reply.send(Ok(sealed)).ok();
            }
            Command::Settling(reply) => {
                reply.send(Ok(self.unconfirmed.len())).ok();
            }
            Command::Snapshot(reply) => {
                let controls: Vec<Control> = self
                    .core
                    .snapshot()
                    .into_iter()
                    .map(Control::Record)
                    .collect();
                let (body, _) = records::encode(&[], &controls);
                let header = BlockHeader {
                    segment: SegmentId {
                        incarnation: self.incarnation,
                        seq: 0,
                    },
                    offset: 0,
                    epoch: 0,
                    compaction_version: 0,
                    commit_ms: self.clock.now_ms(),
                };
                reply.send(Ok(encode_block(&header, &body))).ok();
            }
            Command::Close => self.rx.close(),
        }
    }

    fn streamable_now(&self) -> Vec<SegmentId> {
        self.owner
            .iter()
            .filter(|(id, path)| **path == self.dir.join(segment_file_name(**id)))
            .map(|(id, _)| *id)
            .collect()
    }

    fn blocks(&self, segment: SegmentId, from: u64) -> Result<Vec<(u64, Vec<u8>)>, Error> {
        let path = self.dir.join(segment_file_name(segment));
        if self.owner.get(&segment).is_some_and(|owner| *owner != path) {
            return Err(refused("the segment is compacted here"));
        }
        let file = self
            .fs
            .open(&path)
            .map_err(|e| Error::Unreadable(e.to_string()))?;
        let size = file.size().map_err(|e| Error::Unreadable(e.to_string()))?;
        let mut offset = next_offset(from);
        let mut out = Vec::new();
        let mut total = 0;
        while total < COPY_CHUNK && offset + BLOCK_HEADER_LEN as u64 <= size {
            let mut head = [0u8; BLOCK_HEADER_LEN];
            if file.read_at(&mut head, offset).is_err() {
                break;
            }
            let mut len = [0u8; 4];
            len.copy_from_slice(&head[46..50]);
            let len = BLOCK_HEADER_LEN + u32::from_le_bytes(len) as usize;
            if len > BLOCK_HEADER_LEN + MAX_BLOCK || offset + len as u64 > size {
                break;
            }
            let mut block = vec![0u8; len];
            if file.read_at(&mut block, offset).is_err() || decode_bytes(&block, offset).is_err() {
                break;
            }
            total += len;
            let at = offset;
            offset = align(offset + len as u64);
            out.push((at, block));
        }
        Ok(out)
    }

    fn replicate(
        &mut self,
        segment: SegmentId,
        offset: u64,
        bytes: Vec<u8>,
    ) -> Result<Option<Replicating>, Error> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        let (header, body) =
            decode_bytes(&bytes, offset).map_err(|_| refused("the block is damaged"))?;
        if header.segment != segment || segment.incarnation == self.incarnation {
            return Err(refused("the block is not for a foreign segment"));
        }
        let decoded = records::decode(body).map_err(|_| refused("the body is malformed"))?;
        for (entry, run) in &decoded.runs {
            if entry.count == 0 || records::decode_run(run, entry.count).is_err() {
                return Err(refused("a run is malformed"));
            }
        }
        let path = self.dir.join(segment_file_name(segment));
        if self.owner.get(&segment).is_some_and(|owner| *owner != path) {
            return Err(refused("the segment is compacted here"));
        }
        let total = bytes.len() as u64;
        let Some(stop) = offset.checked_add(total) else {
            return Err(refused("the offset overflows"));
        };
        if !self.replicas.contains_key(&segment) {
            match self.fs.open(&path) {
                Ok(file) => match file.size() {
                    Ok(_) => {
                        let end = self
                            .index
                            .runs(segment)
                            .map(|(_, run)| run.offset + u64::from(run.len))
                            .max()
                            .unwrap_or(PAGE);
                        let file: Arc<dyn FsFile> = Arc::new(file);
                        self.replicas.insert(segment, Replica { file, end });
                    }
                    Err(_) => return Err(self.fail()),
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(self.fail()),
            }
        }
        let end = self
            .replicas
            .get(&segment)
            .map_or(FILE_HEADER_LEN as u64, |r| r.end);
        if let Some(replica) = self.replicas.get(&segment)
            && stop <= end
        {
            let mut stored = vec![0; bytes.len()];
            if replica.file.read_at(&mut stored, offset).is_err() {
                return Err(self.fail());
            }
            return if stored == bytes {
                Ok(None)
            } else {
                Err(refused("a different block is at this offset"))
            };
        }
        if offset != next_offset(end) {
            return Err(refused("the offset is not the end of the replica"));
        }
        let created = !self.replicas.contains_key(&segment);
        if created {
            let header = FileHeader {
                kind: FileKind::Segment,
                epoch: header.epoch,
            };
            let file = match self.fs.create(&path) {
                Ok(file) => file,
                Err(_) => return Err(self.fail()),
            };
            if file.write_at(&header.encode(), 0).is_err() {
                return Err(self.fail());
            }
            self.replicas.insert(
                segment,
                Replica {
                    file: Arc::new(file),
                    end,
                },
            );
        }
        let Some(replica) = self.replicas.get_mut(&segment) else {
            return Err(Error::Stopped);
        };
        let file = Arc::clone(&replica.file);
        replica.end = offset + total;
        let fs = self.fs.clone();
        let dir = created.then(|| self.dir.clone());
        let task = tokio::task::spawn_blocking(move || {
            let landed = file
                .write_at(&bytes, offset)
                .and_then(|()| file.sync_data())
                .and_then(|()| dir.map_or(Ok(()), |dir| fs.sync_dir(&dir)));
            (landed, bytes)
        });
        Ok(Some(Replicating {
            segment,
            offset,
            path,
            file: Arc::clone(&replica.file),
            task,
        }))
    }

    fn start_replica(&mut self) {
        while self.replica_flight.is_none() {
            let Some((segment, offset, bytes, reply)) = self.replica_queue.pop_front() else {
                return;
            };
            match self.replicate(segment, offset, bytes) {
                Ok(Some(flight)) => self.replica_flight = Some((flight, reply)),
                Ok(None) => {
                    reply.send(Ok(())).ok();
                }
                Err(e) => {
                    reply.send(Err(e)).ok();
                }
            }
        }
    }

    fn replicated(
        &mut self,
        flight: Replicating,
        landed: Result<(std::io::Result<()>, Vec<u8>), tokio::task::JoinError>,
    ) -> Result<(), Error> {
        let Ok((Ok(()), bytes)) = landed else {
            return Err(self.fail());
        };
        let Replicating {
            segment,
            offset,
            path,
            file,
            ..
        } = flight;
        let total = bytes.len() as u64;
        let (header, body) =
            decode_bytes(&bytes, offset).map_err(|_| refused("the block is damaged"))?;
        let mut fold = Fold::default();
        fold.visit(&mut self.core, &path, &header, body);
        self.damage.extend(fold.damage);
        if let Some(id) = fold.max_id {
            self.last_id = self.last_id.max((id.ms(), u16::MAX));
        }
        for (key, kept) in fold.keys {
            if self.keys.get(&key).is_none_or(|old| old.at < kept.at) {
                self.keys.insert(key, kept);
            }
        }
        let info = self.files.entry(path).or_insert(FileInfo {
            len: 0,
            bodies: 0,
            carried: 0,
            first_ms: header.commit_ms,
            controls: false,
            sealed: false,
            segments: BTreeSet::from([segment]),
        });
        info.controls |= !fold.controls.is_empty();
        info.len = offset + total;
        info.bodies += body.len() as u64;
        info.sealed = false;
        self.owner
            .entry(segment)
            .or_insert_with(|| self.dir.join(segment_file_name(segment)));
        let mut actions = Vec::new();
        let mut streams = Vec::new();
        for (_, start, run, record, commit_ms) in fold.runs {
            match &record {
                Record::Tombstone { stream, .. } => self.dirty_stream(stream),
                Record::Forget { group, .. } => self.dirty_group(group),
                _ => {}
            }
            self.index.add(segment, Arc::clone(&file));
            streams.push(run.stream.clone());
            self.index.insert(start, run);
            actions.extend(self.core.apply(record, commit_ms));
        }
        self.fields.remove_segment(segment);
        if !streams.is_empty() {
            self.applied.send_modify(|(n, changed)| {
                *n += 1;
                *changed = streams;
            });
        }
        self.act(actions, None);
        Ok(())
    }

    fn local_controls(&mut self, offset: u64, bytes: &[u8], reply: Reply<()>) {
        if self.stopped {
            reply.send(Err(Error::Stopped)).ok();
            return;
        }
        let decoded = decode_bytes(bytes, offset)
            .map_err(|_| refused("the block is damaged"))
            .and_then(|(_, body)| {
                records::decode(body).map_err(|_| refused("the body is malformed"))
            });
        match decoded {
            Err(e) => {
                reply.send(Err(e)).ok();
            }
            Ok(body) => {
                let records: Vec<Record> = body
                    .controls
                    .into_iter()
                    .filter_map(|c| match c {
                        Control::Record(r) => Some(r),
                        _ => None,
                    })
                    .collect();
                if records.is_empty() {
                    reply.send(Ok(())).ok();
                    return;
                }
                self.pushing_local = true;
                self.write(records, reply);
                self.pushing_local = false;
            }
        }
    }

    fn fail(&mut self) -> Error {
        self.stop();
        Error::Stopped
    }

    fn write(&mut self, records: Vec<Record>, reply: Reply<()>) {
        let ticket = self.ticket(Box::new(move |result, _| {
            reply.send(result).ok();
        }));
        self.act(
            records.into_iter().map(Action::Write).collect(),
            Some(ticket),
        );
        self.release_ticket(ticket, Ok(()));
    }

    fn next_id(&mut self, now: u64) -> MessageId {
        let (ms, counter) = self.last_id;
        self.last_id = if now > ms {
            (now, 0)
        } else if counter == u16::MAX {
            (ms + 1, 0)
        } else {
            (ms, counter + 1)
        };
        self.issued()
    }

    fn issued(&self) -> MessageId {
        let (ms, counter) = self.last_id;
        MessageId::new(ms, self.incarnation, counter).expect("the clock is inside 48 bits")
    }

    fn publish(&mut self, messages: Vec<NewMessage>, key: Option<Key>, reply: Reply<Published>) {
        if messages.is_empty() {
            reply.send(Err(Error::Empty)).ok();
            return;
        }
        if messages
            .iter()
            .any(|m| !names::system_publishable(&m.stream))
            || key
                .as_ref()
                .is_some_and(|k| k.scope != BULK && messages.iter().any(|m| m.stream != k.scope))
        {
            reply.send(Err(Error::BadName)).ok();
            return;
        }
        let short = |s: &String| s.len() <= usize::from(u16::MAX);
        if key.as_ref().is_some_and(|k| !short(&k.key))
            || messages.iter().any(|m| {
                m.headers.len() > usize::from(u16::MAX)
                    || m.headers.iter().any(|(k, v)| !short(k) || !short(v))
            })
        {
            reply.send(Err(Error::TooLong)).ok();
            return;
        }
        let now = self.clock.now_ms();
        let key = key.map(|k| (k.scope, k.key));
        if let Some(key) = &key {
            if let Some(kept) = self.keys.get(key).filter(|k| k.at + KEY_MS > now) {
                let published = Published {
                    first: kept.first,
                    count: kept.count,
                    copies: 1,
                    repeat: true,
                };
                reply.send(Ok(published)).ok();
                return;
            }
            if let Some(waiting) = self.keys_in_flight.get_mut(key) {
                waiting.push(reply);
                return;
            }
        }
        if !self.writes {
            reply.send(Err(Error::NotWritable)).ok();
            return;
        }
        if self.floor {
            reply.send(Err(Error::NoSpace)).ok();
            return;
        }
        let count = messages.len() as u32;
        let stored: Vec<(String, Message)> = messages
            .into_iter()
            .map(|m| {
                let message = Message {
                    position: 0,
                    id: self.next_id(now),
                    timing: m.timing,
                    origin: None,
                    headers: m.headers,
                    value: m.value,
                };
                (m.stream, message)
            })
            .collect();
        let first = stored[0].1.id;
        let controls: Vec<Control> = key
            .iter()
            .map(|(scope, key)| Control::Key {
                scope: scope.clone(),
                key: key.clone(),
                first,
                count,
            })
            .collect();
        let longest = "g".repeat(names::MAX_NAME_BYTES);
        if request_len(&stored, &controls) > BLOCK_CAP
            || stored
                .iter()
                .any(|(stream, m)| !dead_copy_fits(stream, m, &longest))
        {
            reply.send(Err(Error::TooLarge)).ok();
            return;
        }
        if let Some(key) = key {
            self.keys_in_flight.insert(key, Vec::new());
        }
        let ticket = self.ticket(Box::new(move |result, copies| {
            let published = Published {
                first,
                count,
                copies,
                repeat: false,
            };
            reply.send(result.map(|()| published)).ok();
        }));
        self.push(stored, controls, Some(ticket));
        self.release_ticket(ticket, Ok(()));
    }

    fn take_filter(&self, group: &str) -> Option<Filter> {
        self.core
            .config(group)
            .and_then(|c| c.filter.as_deref())
            .and_then(|text| Filter::parse(text).ok())
    }

    fn reply_take(&mut self, reply: Reply<Taken>, result: Result<Taken, Error>) {
        if let Err(Ok(Taken::Leased {
            receipt, messages, ..
        })) = reply.send(result)
        {
            let ids: Vec<MessageId> = messages.iter().map(|d| d.handed.id).collect();
            let actions = self.core.release(receipt, &ids);
            self.act(actions, None);
            self.leased.remove(&receipt);
        }
    }

    fn prefetched(
        &mut self,
        mut active: Prefetch,
        result: Result<TakeCache, tokio::task::JoinError>,
    ) {
        match result {
            Ok(entries) => {
                active.task = None;
                active.pending.cache.extend(entries);
                self.prefetch = Some(active);
                self.advance_prefetch();
            }
            Err(_) => {
                if let Some(task) = active.task.take() {
                    task.abort();
                }
                self.reply_take(active.pending.reply, Err(Error::Stopped));
                self.advance_prefetch();
            }
        }
    }

    fn advance_prefetch(&mut self) {
        loop {
            let Some(mut active) = self.prefetch.take() else {
                let Some(pending) = self.take_queue.pop_front() else {
                    return;
                };
                self.prefetch = Some(Prefetch {
                    pending,
                    task: None,
                });
                continue;
            };
            if active.task.is_some() {
                self.prefetch = Some(active);
                return;
            }
            let take = active.pending.take.clone();
            let filter = self.take_filter(&take.group);
            let now = self.clock.now_ms();
            if active.pending.filter != filter {
                active.pending.cache.clear();
                active.pending.filter = filter.clone();
            }
            active.pending.cache.retain(|(at, _), entry| {
                self.index.locate(*at).map(|location| location.start) == entry.start
            });
            let needed = if filter.is_some() {
                self.core
                    .take_reads(&take.group, &take.selector, take.limit, now)
            } else {
                Vec::new()
            };
            let missing: Vec<(Address, u32)> = needed
                .into_iter()
                .filter(|pair| !active.pending.cache.contains_key(pair))
                .collect();
            let missing = if missing.is_empty() {
                match self.take_prefetched(&mut active.pending, filter.clone(), now) {
                    PrefetchedTake::Done(result) => {
                        let PendingTake { reply, .. } = active.pending;
                        self.reply_take(reply, result);
                        continue;
                    }
                    PrefetchedTake::Missing(pair) => vec![pair],
                }
            } else {
                missing
            };
            let jobs: Vec<TakeJob> = missing
                .into_iter()
                .map(|(at, attempt)| TakeJob {
                    at,
                    attempt,
                    location: self.index.locate(at),
                })
                .collect();
            let prefetch_filter = filter.clone();
            active.task = Some(tokio::task::spawn_blocking(move || {
                prefetch_reads(jobs, prefetch_filter)
            }));
            self.prefetch = Some(active);
            return;
        }
    }

    fn take_prefetched(
        &mut self,
        pending: &mut PendingTake,
        filter: Option<Filter>,
        now: u64,
    ) -> PrefetchedTake {
        let receipt = match random(self.random.as_mut()) {
            Ok(bytes) => Receipt::new(self.node, u64::from_le_bytes(bytes)),
            Err(e) => return PrefetchedTake::Done(Err(e)),
        };
        let take = pending.take.clone();
        let request = TakeRequest {
            group: &take.group,
            selector: &take.selector,
            limit: take.limit,
            lease_ms: take.lease_ms,
            receipt,
            wait: take.wait,
        };
        let cache = &pending.cache;
        let mut read = |at: Address, attempt: u32| match cache.get(&(at, attempt)) {
            Some(entry) => match &entry.body {
                Prefetched::Matched(matched) => Body::Matched(*matched),
                Prefetched::Failed => Body::Failed,
            },
            None => Body::Deferred,
        };
        let (outcome, actions) =
            match self
                .core
                .take_filtered_deferred(&request, now, filter.as_ref(), &mut read)
            {
                Ok(done) => done,
                Err(pair) => return PrefetchedTake::Missing(pair),
            };
        self.act(actions, None);
        PrefetchedTake::Done(Ok(match outcome {
            TakeOutcome::Leased { until, messages } => {
                self.leased.insert(
                    receipt,
                    (
                        until,
                        messages
                            .iter()
                            .map(|h| (h.id, (h.address, h.stream.clone())))
                            .collect(),
                    ),
                );
                Taken::Leased {
                    receipt,
                    until,
                    messages: messages
                        .into_iter()
                        .map(|handed| Delivery {
                            location: self.index.locate(handed.address),
                            handed,
                        })
                        .collect(),
                }
            }
            TakeOutcome::NoWork {
                register: Some(waiter),
            } => {
                let (tx, woken) = oneshot::channel();
                self.waiters.insert(waiter, (take.group, tx));
                Taken::Waiting { waiter, woken }
            }
            TakeOutcome::NoWork { register: None } => Taken::Empty,
        }))
    }

    fn take(&mut self, take: Take) -> Result<Taken, Error> {
        let receipt = Receipt::new(self.node, u64::from_le_bytes(random(self.random.as_mut())?));
        let request = TakeRequest {
            group: &take.group,
            selector: &take.selector,
            limit: take.limit,
            lease_ms: take.lease_ms,
            receipt,
            wait: take.wait,
        };
        let now = self.clock.now_ms();
        let filter = self
            .core
            .config(&take.group)
            .and_then(|c| c.filter.as_deref())
            .and_then(|text| Filter::parse(text).ok());
        let index = &self.index;
        let mut read = |at: Address, attempt: u32| read_at(index, at, attempt);
        let (outcome, actions) = self
            .core
            .take_filtered(&request, now, filter.as_ref(), &mut read);
        self.act(actions, None);
        Ok(match outcome {
            TakeOutcome::Leased { until, messages } => {
                self.leased.insert(
                    receipt,
                    (
                        until,
                        messages
                            .iter()
                            .map(|h| (h.id, (h.address, h.stream.clone())))
                            .collect(),
                    ),
                );
                Taken::Leased {
                    receipt,
                    until,
                    messages: messages
                        .into_iter()
                        .map(|handed| Delivery {
                            location: self.index.locate(handed.address),
                            handed,
                        })
                        .collect(),
                }
            }
            TakeOutcome::NoWork {
                register: Some(waiter),
            } => {
                let (tx, woken) = oneshot::channel();
                self.waiters.insert(waiter, (take.group, tx));
                Taken::Waiting { waiter, woken }
            }
            TakeOutcome::NoWork { register: None } => Taken::Empty,
        })
    }

    pub async fn candidates(
        &mut self,
        streams: Vec<String>,
        since_ms: u64,
        until_ms: u64,
        filter: Option<Filter>,
        cursor: Option<WalkCursor>,
        batch: usize,
    ) -> Result<Candidates, Error> {
        self.candidates_now(streams, since_ms, until_ms, filter, cursor, batch)
    }

    fn candidates_now(
        &mut self,
        streams: Vec<String>,
        since_ms: u64,
        until_ms: u64,
        filter: Option<Filter>,
        cursor: Option<WalkCursor>,
        batch: usize,
    ) -> Result<Candidates, Error> {
        for stream in &streams {
            names::valid_name(stream)
                .then_some(())
                .ok_or(Error::BadName)?;
        }
        let now = Instant::now();
        self.walks
            .retain(|(_, walk)| now.duration_since(walk.at) < WALK_TTL);
        let resume = cursor.map(|c| (c.slot, c.at, c.id));
        let live = cursor.is_some_and(|c| c.walk == 0);
        let found = cursor
            .filter(|c| c.walk != 0)
            .and_then(|c| self.walks.iter().position(|(id, _)| *id == c.walk));
        let (walk, id, store) = match found {
            Some(index) => {
                let (id, walk) = self.walks.remove(index);
                (walk, Some(id), true)
            }
            None => {
                let walk = self.build_walk(
                    &streams,
                    since_ms,
                    until_ms,
                    filter.as_ref(),
                    cursor.map(|c| (c.slot, c.id)),
                );
                let store = !live && walk.entries() <= WALK_ENTRIES;
                (walk, None, store)
            }
        };
        let (runs, uncovered, stop) = match id {
            Some(_) => slice(&walk, resume, batch),
            None => slice(&walk, None, batch),
        };
        let tombstones = walk.tombstones.clone();
        let next = match stop {
            Some((slot, at, first_id)) => {
                let id = match (id, store) {
                    (Some(id), _) => Some(id),
                    (None, true) => {
                        self.walk_seq += 1;
                        Some(self.walk_seq)
                    }
                    (None, false) => None,
                };
                self.store_walk(id, walk);
                Some(WalkCursor {
                    walk: id.unwrap_or(0),
                    slot,
                    at,
                    id: first_id,
                })
            }
            None => None,
        };
        Ok(Candidates {
            runs,
            uncovered: uncovered.into_iter().collect(),
            next,
            tombstones,
        })
    }

    fn build_walk(
        &self,
        streams: &[String],
        since_ms: u64,
        until_ms: u64,
        filter: Option<&Filter>,
        resume: Option<(usize, MessageId)>,
    ) -> Walk {
        let state = self.core.state();
        let mut tombstones = BTreeMap::new();
        for stream in streams {
            if let Some(up_to) = state.tombstone(stream) {
                tombstones.insert(stream.clone(), up_to);
            }
        }
        let mut walk = Vec::with_capacity(streams.len());
        for (slot, stream) in streams.iter().enumerate() {
            if resume.is_some_and(|(done, _)| done > slot) {
                walk.push(Vec::new());
                continue;
            }
            let from_id = resume.filter(|(done, _)| *done == slot).map(|(_, id)| id);
            let tombstone = state.tombstone(stream);
            let mut entries = Vec::new();
            if let Some(starts) = state.streams.get(stream) {
                for (first_id, start) in starts {
                    if from_id.is_some_and(|id| *first_id <= id) {
                        continue;
                    }
                    let Some(chunk) = state.chunks.get(start) else {
                        entries.push(WalkEntry {
                            first_id: *first_id,
                            start: *start,
                            located: None,
                        });
                        continue;
                    };
                    let Some(last_id) = chunk
                        .count
                        .checked_sub(1)
                        .and_then(|n| nth_id(chunk.first_id, n))
                    else {
                        entries.push(WalkEntry {
                            first_id: *first_id,
                            start: *start,
                            located: None,
                        });
                        continue;
                    };
                    if last_id.ms() < since_ms || first_id.ms() > until_ms {
                        continue;
                    }
                    if tombstone.is_some_and(|up_to| last_id <= up_to) {
                        continue;
                    }
                    if let Some(filter) = filter
                        && let Some(entry) = self.fields.get(start.segment, stream)
                        && start.position <= entry.covered_to
                        && filter.definitely_false(entry)
                    {
                        continue;
                    }
                    entries.push(WalkEntry {
                        first_id: *first_id,
                        start: *start,
                        located: self.index.locate(*start),
                    });
                }
            }
            walk.push(entries);
        }
        Walk {
            at: Instant::now(),
            streams: walk,
            tombstones,
        }
    }

    fn store_walk(&mut self, id: Option<u64>, walk: Walk) {
        let Some(id) = id else {
            return;
        };
        if self.walks.len() >= WALKS
            && let Some(oldest) = (0..self.walks.len()).min_by_key(|i| self.walks[*i].1.at)
        {
            self.walks.remove(oldest);
        }
        self.walks.push((id, walk));
    }

    fn settle(&mut self, receipt: Receipt, by: SettleBy, reply: Reply<()>) {
        let now = self.clock.now_ms();
        let settled = match &by {
            SettleBy::Ids(settle) => self.core.settle(receipt, settle, now),
            SettleBy::All => self.core.ack_all(receipt, now),
        };
        match settled {
            Err(refused) => {
                reply.send(Err(Error::Refused(refused))).ok();
            }
            Ok(actions) => {
                if let SettleBy::Ids(settle) = &by
                    && let Some(extend) = settle.extend_ms
                    && let Some((until, _)) = self.leased.get_mut(&receipt)
                {
                    *until = now + extend;
                }
                let ticket = self.ticket(Box::new(move |result, _| {
                    reply.send(result).ok();
                }));
                self.act(actions, Some(ticket));
                self.release_ticket(ticket, Ok(()));
            }
        }
    }

    fn settle_reply(
        &mut self,
        receipt: Receipt,
        by: SettleBy,
        body: Vec<u8>,
        reply: Reply<Option<String>>,
    ) {
        let now = self.clock.now_ms();
        let (id, at, stream) = {
            let Some((_, leased)) = self.leased.get(&receipt) else {
                reply
                    .send(Err(Error::Refused(SettleError::UnknownReceipt)))
                    .ok();
                return;
            };
            match &by {
                SettleBy::Ids(settle) => {
                    if settle.ack.len() != 1 || !settle.nack.is_empty() || !settle.dead.is_empty() {
                        reply.send(Err(Error::ReplyAmbiguous)).ok();
                        return;
                    }
                    match leased.get(&settle.ack[0]) {
                        Some((at, stream)) => (settle.ack[0], *at, stream.clone()),
                        None => {
                            reply
                                .send(Err(Error::Refused(SettleError::UnknownId(settle.ack[0]))))
                                .ok();
                            return;
                        }
                    }
                }
                SettleBy::All => {
                    if leased.len() != 1 {
                        reply.send(Err(Error::ReplyAmbiguous)).ok();
                        return;
                    }
                    let (id, (at, stream)) = leased.iter().next().expect("one id");
                    (*id, *at, stream.clone())
                }
            }
        };
        let original = match self.index.locate(at) {
            Some(location) => {
                let read = match index::read(&location) {
                    Ok(messages) => Ok(messages),
                    Err(ReadError::Damaged) => {
                        self.damaged(location.start, location.run.offset);
                        Ok(Vec::new())
                    }
                    Err(ReadError::Io(e)) => Err(Error::Unreadable(e.to_string())),
                };
                let offset = (at.position - location.start.position) as usize;
                match read {
                    Ok(messages) => messages
                        .get(offset)
                        .filter(|m| m.position == at.position)
                        .cloned(),
                    Err(error) => {
                        reply.send(Err(error)).ok();
                        return;
                    }
                }
            }
            None => None,
        };
        let Some(original) = original else {
            reply
                .send(Err(Error::Unreadable(format!(
                    "the awaited message {id} is unreadable"
                ))))
                .ok();
            return;
        };
        let Some((_, prefix)) = original.headers.iter().find(|(name, _)| name == "vd-await") else {
            reply.send(Err(Error::ReplyWithoutAwait)).ok();
            return;
        };
        let prefix = prefix.clone();
        let notify = original
            .headers
            .iter()
            .find(|(name, _)| name == "vd-notify")
            .map(|(_, value)| value.clone());
        let message = Message {
            position: 0,
            id: self.next_id(now),
            timing: Timing::default(),
            origin: None,
            headers: vec![("vd-reply-to".to_owned(), format!("{prefix}{}", id))],
            value: body,
        };
        let pair = (stream.clone(), message);
        let longest = "g".repeat(names::MAX_NAME_BYTES);
        if !names::system_publishable(&stream) {
            reply.send(Err(Error::BadName)).ok();
            return;
        }
        if self.floor {
            reply.send(Err(Error::NoSpace)).ok();
            return;
        }
        if request_len(std::slice::from_ref(&pair), &[]) > BLOCK_CAP
            || !dead_copy_fits(&stream, &pair.1, &longest)
        {
            reply.send(Err(Error::TooLarge)).ok();
            return;
        }
        let settled = match &by {
            SettleBy::Ids(settle) => self.core.settle(receipt, settle, now),
            SettleBy::All => self.core.ack_all(receipt, now),
        };
        let actions = match settled {
            Ok(actions) => actions,
            Err(refused) => {
                reply.send(Err(Error::Refused(refused))).ok();
                return;
            }
        };
        if let SettleBy::Ids(settle) = &by
            && let Some(extend) = settle.extend_ms
            && let Some((until, _)) = self.leased.get_mut(&receipt)
        {
            *until = now + extend;
        }
        let ticket = self.ticket(Box::new(move |result, _| {
            reply.send(result.map(|()| notify)).ok();
        }));
        self.push(vec![pair], Vec::new(), Some(ticket));
        self.act(actions, Some(ticket));
        self.release_ticket(ticket, Ok(()));
    }

    fn act(&mut self, actions: Vec<Action>, ticket: Option<u64>) {
        let mut budget = if self.queued() < QUEUE_CAP {
            DEAD_PER_PASS
        } else {
            0
        };
        let mut dead = Vec::new();
        for action in actions {
            match action {
                Action::Write(record) => {
                    self.push(Vec::new(), vec![Control::Record(record)], ticket)
                }
                Action::Dead(copy) => dead.push(copy),
                Action::Wake(waiter, stream) => self.wake(waiter, stream),
                Action::Await { group, address } => {
                    if let Some(ticket) = ticket {
                        self.hold_ticket(ticket);
                        self.awaits
                            .entry((group, address))
                            .or_default()
                            .push(ticket);
                    }
                }
            }
        }
        dead.sort_by_key(|d| d.address);
        if let Some(ticket) = ticket {
            if !dead.is_empty() {
                self.hold_ticket(ticket);
                self.burying_bytes += dead.iter().map(waiting_len).sum::<usize>();
                self.burying.push_back((ticket, self.issued(), dead.into()));
            }
            return;
        }
        let mut run = None;
        for copy in dead {
            if budget == 0 || self.deleting > 0 {
                self.core.defer_dead(&copy.group, copy.address);
            } else {
                budget -= 1;
                self.dead_copy(copy, None, &mut run);
            }
        }
    }

    fn bury(&mut self) {
        let refill =
            !self.burying.is_empty() && self.deleting == 0 && self.queued() < QUEUE_CAP / 2;
        let low = refill
            && self.fs.statfs(&self.dir).is_ok_and(|stat| {
                retention::pressure(stat.free.saturating_sub(self.queued() as u64), stat.total)
            });
        if self.full || low {
            self.abandon_burying(Error::Refused(SettleError::Pressure));
        }
        while self.deleting == 0
            && self.queued() < QUEUE_CAP / 2
            && let Some((ticket, since, copies)) = self.burying.front_mut()
            && let Some(copy) = copies.pop_front()
        {
            let (ticket, since) = (*ticket, *since);
            self.burying_bytes -= waiting_len(&copy);
            if self.core.dead_due(&copy, since) {
                let mut run = self.buried.take();
                self.dead_copy(copy, Some(ticket), &mut run);
                self.buried = run;
            } else {
                self.abandon_dead(&copy.group, copy.generation, copy.address, None, None);
            }
            let next = self
                .burying
                .front()
                .and_then(|(_, _, copies)| copies.front())
                .map(|copy| self.index.locate(copy.address).map(|l| l.start));
            let same_run = next.flatten().is_some_and(|start| {
                self.buried
                    .as_ref()
                    .is_some_and(|(cached, _)| *cached == start)
            });
            if next.is_none() {
                self.burying.pop_front();
                self.release_ticket(ticket, Ok(()));
            } else if !same_run {
                self.burying.rotate_left(1);
            }
            if !same_run {
                self.buried = None;
            }
        }
        self.buried = self.buried.take().filter(|(_, read)| read.is_ok());
    }

    fn abandon_burying(&mut self, error: Error) {
        for (ticket, _, copies) in std::mem::take(&mut self.burying) {
            for copy in copies {
                let failed = Some(error.clone());
                self.abandon_dead(
                    &copy.group,
                    copy.generation,
                    copy.address,
                    Some(ticket),
                    failed,
                );
            }
            self.release_ticket(ticket, Ok(()));
        }
        self.burying_bytes = 0;
        self.buried = None;
    }

    fn dead_copy(&mut self, mut dead: DeadCopy, ticket: Option<u64>, run: &mut Cached) {
        let original = match self.index.locate(dead.address) {
            Some(location) => {
                if run
                    .as_ref()
                    .is_none_or(|(start, _)| *start != location.start)
                {
                    *run = None;
                    let read = match index::read(&location) {
                        Ok(messages) => Ok(messages),
                        Err(ReadError::Damaged) => {
                            self.damaged(location.start, location.run.offset);
                            Ok(Vec::new())
                        }
                        Err(ReadError::Io(_)) if ticket.is_none() => return self.stop(),
                        Err(ReadError::Io(e)) => Err(e.to_string()),
                    };
                    *run = Some((location.start, read));
                }
                let offset = (dead.address.position - location.start.position) as usize;
                match run.as_ref().map(|(_, read)| read) {
                    Some(Ok(messages)) => Ok(messages
                        .get(offset)
                        .filter(|m| m.position == dead.address.position)
                        .cloned()),
                    Some(Err(e)) => Err(Error::Unreadable(e.clone())),
                    None => Ok(None),
                }
            }
            None => Ok(None),
        };
        let original = match original {
            Ok(Some(original)) => original,
            refused => {
                let (group, generation, address) = (dead.group, dead.generation, dead.address);
                return self.abandon_dead(&group, generation, address, ticket, refused.err());
            }
        };
        let (id, stream) = match original.origin {
            Some(first) => (first.id, first.stream),
            None => (dead.id, dead.stream.clone()),
        };
        let mut copy = Message {
            position: 0,
            id: self.next_id(self.clock.now_ms()),
            timing: Timing::default(),
            origin: Some(Origin {
                id,
                stream,
                reason: dead.reason,
                error: dead.error.take(),
            }),
            headers: original.headers,
            value: original.value,
        };
        let ack = Control::Record(Record::Ack {
            group: dead.group.clone(),
            generation: dead.generation,
            address: dead.address,
            stream: dead.stream.clone(),
        });
        let over = dead_len(&dead.dead_stream, &copy, &ack).saturating_sub(BLOCK_CAP);
        if over > 0
            && let Some(origin) = copy.origin.as_mut()
        {
            origin.error = origin
                .error
                .take()
                .filter(|e| e.len() >= over)
                .map(|mut e| {
                    e.truncate(e.floor_char_boundary(e.len() - over));
                    e
                });
        }
        if ticket.is_none() && dead_len(&dead.dead_stream, &copy, &ack) > BLOCK_CAP {
            self.push(Vec::new(), vec![ack], None);
            self.dropped.push(dead);
            return;
        }
        self.push(vec![(dead.dead_stream, copy)], vec![ack], ticket);
    }

    fn abandon_dead(
        &mut self,
        group: &str,
        generation: Generation,
        address: Address,
        ticket: Option<u64>,
        error: Option<Error>,
    ) {
        let actions = self.core.abandon(group, generation, &[address], false);
        self.act(actions, None);
        let result = error.map_or(Ok(()), Err);
        self.resolve_await((group.to_owned(), address), &result);
        if let (Some(ticket), Err(error)) = (ticket, result) {
            self.hold_ticket(ticket);
            self.release_ticket(ticket, Err(error));
        }
    }

    fn wake(&mut self, waiter: WaiterId, stream: Option<String>) {
        let Some((group, tx)) = self.waiters.remove(&waiter) else {
            return;
        };
        if tx.send(()).is_ok() {
            return;
        }
        if let Some(next) = stream.and_then(|s| self.core.wake_for(&group, &s)) {
            self.act(vec![next], None);
        }
    }

    fn damaged(&mut self, start: Address, offset: u64) {
        if self
            .index
            .locate(start)
            .is_none_or(|location| location.run.offset != offset)
        {
            return;
        }
        let Some(run) = self.index.remove(start) else {
            return;
        };
        let dropped = start..Address {
            position: start.position + run.count,
            ..start
        };
        self.core.drop_run(start);
        self.drop_leased(|at| dropped.contains(&at));
        let damage = Damage {
            segment: start.segment,
            start: run.offset,
            end: run.offset + u64::from(run.len),
        };
        self.push_damage(vec![damage], None);
    }

    fn push_damage(&mut self, damage: Vec<Damage>, ticket: Option<u64>) {
        for hit in &damage {
            if self.dirty.insert(hit.segment) {
                self.pass_due = true;
            }
        }
        for _ in 0..2 {
            self.queue.push_back(Pending::new());
            self.push(
                Vec::new(),
                damage.iter().copied().map(Control::Damage).collect(),
                ticket,
            );
        }
    }

    fn push(
        &mut self,
        messages: Vec<(String, Message)>,
        controls: Vec<Control>,
        ticket: Option<u64>,
    ) {
        self.deleting += controls.iter().filter(|c| deletes(c)).count();
        if request_len(&messages, &controls) > BLOCK_CAP {
            if let Some(ticket) = ticket {
                self.hold_ticket(ticket);
            }
            return self.unwritten_block(&controls, ticket.into_iter().collect(), &Error::TooLarge);
        }
        let bytes = body_len(&messages, &controls);
        if !self
            .queue
            .back()
            .is_some_and(|b| b.local == self.pushing_local && b.bytes + bytes <= BLOCK_CAP)
        {
            let mut block = Pending::new();
            block.local = self.pushing_local;
            self.queue.push_back(block);
        }
        let Some(block) = self.queue.back_mut() else {
            return;
        };
        block.messages.extend(messages);
        block.controls.extend(controls);
        block.bytes += bytes;
        let fresh = ticket.filter(|t| block.tickets.last() != Some(t));
        if let Some(ticket) = fresh {
            block.tickets.push(ticket);
            self.hold_ticket(ticket);
        }
    }

    fn ticket(&mut self, done: Done) -> u64 {
        self.next_ticket += 1;
        self.tickets.insert(
            self.next_ticket,
            Ticket {
                remaining: 1,
                error: None,
                copies: 0,
                done,
            },
        );
        self.next_ticket
    }

    fn count_copies(&mut self, ticket: u64, copies: u32) {
        if let Some(t) = self.tickets.get_mut(&ticket) {
            t.copies = if t.copies == 0 {
                copies
            } else {
                t.copies.min(copies)
            };
        }
    }

    fn hold_ticket(&mut self, ticket: u64) {
        if let Some(t) = self.tickets.get_mut(&ticket) {
            t.remaining += 1;
        }
    }

    fn release_ticket(&mut self, ticket: u64, result: Result<(), Error>) {
        let Some(t) = self.tickets.get_mut(&ticket) else {
            return;
        };
        t.remaining -= 1;
        if let Err(e) = result {
            t.error.get_or_insert(e);
        }
        if t.remaining > 0 {
            return;
        }
        if let Some(t) = self.tickets.remove(&ticket) {
            (t.done)(t.error.map_or(Ok(()), Err), t.copies.max(1));
        }
    }

    fn resolve_await(&mut self, key: (String, Address), result: &Result<(), Error>) {
        for ticket in self.awaits.remove(&key).unwrap_or_default() {
            self.release_ticket(ticket, result.clone());
        }
    }

    fn flush(&mut self) {
        if self.flight.is_some() || self.stopped {
            return;
        }
        let Some(log) = &self.log else {
            return;
        };
        let Some(block) = self.queue.pop_front() else {
            return;
        };
        let mut runs: Vec<(String, Vec<Message>)> = Vec::new();
        for (stream, message) in block.messages {
            match runs.last_mut() {
                Some((s, run))
                    if *s == stream
                        && run.last().and_then(|m| nth_id(m.id, 1)) == Some(message.id) =>
                {
                    run.push(message)
                }
                _ => runs.push((stream, vec![message])),
            }
        }
        let count: u32 = runs.iter().map(|(_, r)| r.len() as u32).sum();
        let mut base = self.cursor.as_ref().map_or(0, |c| c.next_position);
        let mut encoded = encode_at(&mut runs, base, &block.controls);
        let total = (BLOCK_HEADER_LEN + encoded.0.len()) as u64;
        if base != 0 && self.cursor.as_ref().is_some_and(|c| !fits(c.end, total)) {
            base = 0;
            encoded = encode_at(&mut runs, base, &block.controls);
        }
        let (body, entries) = encoded;
        let commit_ms = self.clock.now_ms();
        let preallocate = if self.full { 0 } else { SEGMENT_BYTES };
        let rx = log.append_as(commit_ms, body, preallocate, !block.local);
        self.flight = Some(Flight::Block(Box::new(Landing {
            rx,
            runs,
            entries,
            controls: block.controls,
            tickets: block.tickets,
            end: base + count,
            total,
            commit_ms,
            local: block.local,
        })));
    }

    fn landed(&mut self, flight: Flight, result: Result<Option<Written>, log::Error>) {
        match (flight, result) {
            (Flight::Block(landing), Ok(Some(written))) => self.apply(*landing, written),
            (Flight::Block(landing), Err(error)) => self.abandon(*landing, &error),
            (Flight::Seal(_), Err(_)) => self.stop(),
            (Flight::Seal(_), Ok(_)) => {
                if let Some(segment) = self.active.take() {
                    self.sealed(segment);
                }
            }
            _ => {}
        }
    }

    fn apply(&mut self, landing: Landing, written: Written) {
        self.cursor = Some(Cursor {
            end: written.offset + landing.total,
            next_position: landing.end,
        });
        self.last_write = landing.commit_ms;
        self.changes += 1;
        self.wrote(
            written.segment,
            written.offset + landing.total,
            landing.total - BLOCK_HEADER_LEN as u64,
            landing.commit_ms,
            !landing.controls.is_empty(),
        );
        if !landing.runs.is_empty() && !self.index.has(written.segment) {
            match self
                .fs
                .open(&self.dir.join(segment_file_name(written.segment)))
            {
                Ok(file) => self.index.add(written.segment, Arc::new(file)),
                Err(_) => return self.stop(),
            }
        }
        let mut actions = Vec::new();
        for ((stream, messages), entry) in landing.runs.iter().zip(&landing.entries) {
            let start = Address {
                segment: written.segment,
                position: messages[0].position,
            };
            self.index
                .insert(start, run_of(entry, messages, written.offset));
            actions.extend(
                self.core
                    .apply(messages_record(stream, start, messages), landing.commit_ms),
            );
        }
        if !landing.runs.is_empty() {
            self.applied.send_modify(|(n, streams)| {
                *n += 1;
                streams.clear();
                streams.extend(landing.runs.iter().map(|(stream, _)| stream.clone()));
            });
        }
        for control in landing.controls {
            if deletes(&control) {
                self.deleting -= 1;
            }
            match control {
                Control::Record(record) => {
                    let settled = settled_key(&record);
                    if let Record::Ack { group, .. } = &record {
                        self.count_ack(group);
                    }
                    if let Record::Generation { group, .. } = &record {
                        self.replayed(group);
                    }
                    match &record {
                        Record::Tombstone { stream, .. } => self.dirty_stream(stream),
                        Record::Forget { group, .. } => self.dirty_group(group),
                        _ => {}
                    }
                    actions.extend(self.core.apply(record, landing.commit_ms));
                    if let Some(key) = settled {
                        self.resolve_await(key, &Ok(()));
                    }
                }
                Control::Key {
                    scope,
                    key,
                    first,
                    count,
                } => {
                    let id = (scope, key);
                    for waiting in self.keys_in_flight.remove(&id).unwrap_or_default() {
                        let published = Published {
                            first,
                            count,
                            copies: 1,
                            repeat: true,
                        };
                        waiting.send(Ok(published)).ok();
                    }
                    let kept = Kept {
                        first,
                        count,
                        at: landing.commit_ms,
                    };
                    self.keys.insert(id, kept);
                }
                Control::Damage(damage) => {
                    self.damage.insert(damage);
                    self.mark_dirty(vec![damage.segment]);
                }
            }
        }
        let sealable = self
            .tail
            .as_ref()
            .is_some_and(|(ranges, _)| ranges.iter().all(|d| self.damage.contains(d)));
        if sealable && let Some((_, points)) = self.tail.take() {
            if points.iter().any(|p| seal_at(&self.fs, p).is_err()) {
                return self.stop();
            }
            for point in points {
                if let Some(info) = self.files.get_mut(&point.file) {
                    info.sealed = true;
                    self.pass_due = true;
                }
            }
        }
        let key = (written.segment, written.offset);
        if self.held && !landing.local {
            match self.early.remove(&key) {
                Some((copies, _)) => {
                    let result = if copies > 0 {
                        Ok(())
                    } else {
                        Err(Error::Unconfirmed)
                    };
                    for ticket in landing.tickets {
                        self.count_copies(ticket, copies);
                        self.release_ticket(ticket, result.clone());
                    }
                }
                None => {
                    self.unconfirmed.insert(key, landing.tickets);
                }
            }
        } else {
            for ticket in landing.tickets {
                self.release_ticket(ticket, Ok(()));
            }
        }
        self.act(actions, None);
    }

    fn abandon(&mut self, landing: Landing, error: &log::Error) {
        self.cursor = None;
        self.unwritten_block(&landing.controls, landing.tickets, &engine_error(error));
        if matches!(error, log::Error::NoSpace) {
            if let Some(segment) = self.active {
                self.sealed(segment);
            }
            self.set_pressure(true);
        } else {
            self.stop();
        }
    }

    fn replayed(&mut self, group: &str) {
        if let Some(count) = self.replaying.get_mut(group) {
            *count -= 1;
            if *count == 0 {
                self.replaying.remove(group);
            }
        }
    }

    fn unwritten_block(&mut self, controls: &[Control], tickets: Vec<u64>, error: &Error) {
        let failed = Err(error.clone());
        let mut actions = Vec::new();
        for control in controls {
            if deletes(control) {
                self.deleting -= 1;
            }
            match control {
                Control::Record(
                    Record::Ack {
                        group,
                        generation,
                        address,
                        ..
                    }
                    | Record::Failure {
                        group,
                        generation,
                        address,
                        ..
                    },
                ) => {
                    actions.extend(self.core.abandon(group, *generation, &[*address], false));
                    self.resolve_await((group.clone(), *address), &failed);
                }
                Control::Record(Record::Forget {
                    group,
                    generation,
                    provisional: true,
                }) => actions.extend(self.core.abandon(group, *generation, &[], true)),
                Control::Record(Record::ReadSet {
                    group, generation, ..
                }) => actions.extend(self.core.abandon(group, *generation, &[], false)),
                Control::Record(Record::Generation { group, .. }) => self.replayed(group),
                Control::Key { scope, key, .. } => {
                    let id = (scope.clone(), key.clone());
                    for waiting in self.keys_in_flight.remove(&id).unwrap_or_default() {
                        waiting.send(Err(error.clone())).ok();
                    }
                }
                Control::Damage(damage) => {
                    self.unwritten.insert(*damage);
                }
                _ => {}
            }
        }
        for ticket in tickets {
            self.release_ticket(ticket, failed.clone());
        }
        self.act(actions, None);
    }

    fn leased(&self, segment: SegmentId) -> bool {
        self.leases
            .get(&segment)
            .is_some_and(|weak| weak.iter().any(|weak| weak.strong_count() > 0))
    }

    fn retire(&mut self, segment: SegmentId, path: PathBuf) {
        if self.leased(segment) {
            self.pending.insert(path, segment);
        } else {
            self.fs.remove(&path).ok();
        }
    }

    fn retry_pending(&mut self) {
        self.leases.retain(|_, weak| {
            weak.retain(|weak| weak.strong_count() > 0);
            !weak.is_empty()
        });
        let done: Vec<PathBuf> = self
            .pending
            .iter()
            .filter(|(_, segment)| !self.leased(**segment))
            .map(|(path, _)| path.clone())
            .collect();
        for path in done {
            self.fs.remove(&path).ok();
            self.pending.remove(&path);
        }
    }

    fn set_led(&mut self, segments: BTreeSet<SegmentId>) -> Vec<Action> {
        let changed = !self.led_seen || self.led != segments;
        self.led_seen = true;
        if changed {
            self.pass_due = true;
        }
        let lost: Vec<SegmentId> = self.led.difference(&segments).copied().collect();
        self.led = segments.clone();
        for segment in lost {
            if let Some(file) = self.take_parquet(&segment) {
                self.retire(segment, file.path);
            }
        }
        self.core.set_led(segments)
    }

    fn set_pressure(&mut self, pressure: bool) {
        if pressure {
            self.enospc = Some(self.clock.now_ms());
        }
        self.full = pressure;
        self.core.set_pressure(pressure);
    }

    fn queued(&self) -> usize {
        self.queue.iter().map(|b| b.bytes).sum()
    }

    fn stop(&mut self) {
        self.stopped = true;
        self.queue.clear();
        self.burying.clear();
        self.burying_bytes = 0;
        self.buried = None;
        self.awaits.clear();
        self.waiters.clear();
        for (.., reply) in std::mem::take(&mut self.replica_queue) {
            reply.send(Err(Error::Stopped)).ok();
        }
        for (_, waiting) in std::mem::take(&mut self.keys_in_flight) {
            for reply in waiting {
                reply.send(Err(Error::Stopped)).ok();
            }
        }
        for (_, ticket) in std::mem::take(&mut self.tickets) {
            (ticket.done)(Err(Error::Stopped), 0);
        }
        if let Some(mut active) = self.prefetch.take() {
            if let Some(task) = active.task.take() {
                task.abort();
            }
            active.pending.reply.send(Err(Error::Stopped)).ok();
        }
        for pending in std::mem::take(&mut self.take_queue) {
            pending.reply.send(Err(Error::Stopped)).ok();
        }
    }

    fn wrote(&mut self, segment: SegmentId, end: u64, body: u64, commit_ms: u64, controls: bool) {
        if let Some(old) = self.active.filter(|a| *a != segment) {
            self.sealed(old);
        }
        self.active = Some(segment);
        let path = self.dir.join(segment_file_name(segment));
        self.owner.entry(segment).or_insert_with(|| path.clone());
        if !self.files.contains_key(&path) {
            self.written += FILE_HEADER_LEN as u64;
        }
        let info = self.files.entry(path).or_insert(FileInfo {
            len: 0,
            bodies: 0,
            carried: 0,
            first_ms: commit_ms,
            controls: false,
            sealed: false,
            segments: BTreeSet::from([segment]),
        });
        info.controls |= controls;
        info.len = end;
        info.bodies += body;
        self.written += BLOCK_HEADER_LEN as u64 + body;
    }

    fn sealed(&mut self, segment: SegmentId) {
        if let Some(info) = self
            .owner
            .get(&segment)
            .and_then(|path| self.files.get_mut(path))
        {
            info.sealed = true;
        }
        self.pass_due = true;
    }

    fn kept(&self, segment: SegmentId, now: u64) -> u64 {
        let held = self.core.holders(segment, now, self.full).runs;
        self.index
            .runs(segment)
            .filter(|(start, _)| held.contains(start))
            .map(|(_, run)| u64::from(run.len))
            .sum()
    }

    fn run_bytes(&self, segment: SegmentId) -> u64 {
        self.index
            .runs(segment)
            .map(|(_, r)| u64::from(r.len))
            .sum()
    }

    fn active_removable(&self) -> bool {
        let now = self.clock.now_ms();
        self.active
            .and_then(|segment| {
                let info = self.files.get(self.owner.get(&segment)?)?;
                let removable = self
                    .run_bytes(segment)
                    .saturating_sub(self.kept(segment, now));
                Some(removable > 0 && removable * 2 >= info.bodies)
            })
            .unwrap_or(false)
    }

    fn pass(&mut self) {
        self.retry_pending();
        if !self.pass_due
            || self.compacting
            || self.stopped
            || matches!(self.flight, Some(Flight::Seal(_)))
        {
            return;
        }
        self.pass_due = false;
        self.passed = self.changes;
        let waiting = std::mem::take(&mut self.waiting);
        let now = self.clock.now_ms();
        let rescan = now >= self.last_rescan + RESCAN_MS;
        if rescan {
            self.last_rescan = now;
        }
        let sweep = now >= self.last_sweep + SWEEP_MS;
        if sweep {
            self.last_sweep = now;
        }
        let aged = sweep.then(|| now.saturating_sub(SWEEP_MS));
        let build: BTreeSet<SegmentId> = if self.led_seen {
            self.owner
                .keys()
                .filter(|segment| self.led.contains(segment))
                .copied()
                .collect()
        } else {
            self.owner.keys().copied().collect()
        };
        let mut inputs = select(
            &self.files,
            &self.owner,
            self.full,
            rescan,
            aged,
            |segment| (self.run_bytes(segment), self.kept(segment, now)),
        );
        inputs.retain(|i| i.segments.is_disjoint(&self.open_foreign));
        if let Some(stored) = &self.stored {
            inputs.retain(|i| i.segments.is_subset(stored));
        }
        let mut copies: BTreeMap<SegmentId, usize> = BTreeMap::new();
        for info in self.files.values() {
            for segment in &info.segments {
                *copies.entry(*segment).or_default() += 1;
            }
        }
        let mut seen: BTreeSet<PathBuf> = inputs.iter().map(|input| input.path.clone()).collect();
        let mut forced = Vec::new();
        for segment in self.dirty.clone() {
            if !build.contains(&segment) {
                continue;
            }
            let Some(path) = self.owner.get(&segment).cloned() else {
                self.dirty.remove(&segment);
                continue;
            };
            if !seen.insert(path.clone()) {
                continue;
            }
            let Some(info) = self.files.get(&path) else {
                continue;
            };
            if !info.sealed {
                continue;
            }
            let segments: BTreeSet<SegmentId> = self
                .owner
                .iter()
                .filter(|(_, owner)| **owner == path)
                .map(|(segment, _)| *segment)
                .collect();
            let pinned = segments
                .iter()
                .filter(|segment| copies.get(segment).is_some_and(|n| *n > 1))
                .copied()
                .collect();
            forced.push(Input {
                path,
                segments,
                pinned,
                recheck: false,
                force: true,
            });
        }
        if self.led_seen {
            for segment in &build {
                if self.parquet.contains_key(segment) || self.dirty.contains(segment) {
                    continue;
                }
                let Some(path) = self.owner.get(segment).cloned() else {
                    continue;
                };
                if seen.contains(&path) {
                    continue;
                }
                let Some(info) = self.files.get(&path) else {
                    continue;
                };
                if !info.sealed || self.run_bytes(*segment) == 0 {
                    continue;
                }
                seen.insert(path.clone());
                let segments: BTreeSet<SegmentId> = self
                    .owner
                    .iter()
                    .filter(|(_, owner)| **owner == path)
                    .map(|(segment, _)| *segment)
                    .collect();
                if let Some(stored) = &self.stored
                    && !segments.is_subset(stored)
                {
                    continue;
                }
                let pinned = segments
                    .iter()
                    .filter(|segment| copies.get(segment).is_some_and(|n| *n > 1))
                    .copied()
                    .collect();
                forced.push(Input {
                    path,
                    segments,
                    pinned,
                    recheck: false,
                    force: true,
                });
            }
        }
        inputs.extend(forced);
        let result = if inputs.is_empty() {
            Ok(())
        } else if self
            .compactor
            .as_ref()
            .is_some_and(|c| c.send(Job { inputs, build }))
        {
            self.compacting = true;
            self.running = waiting;
            return;
        } else {
            self.stop();
            Err(Error::Stopped)
        };
        for reply in waiting {
            reply.send(result.clone()).ok();
        }
    }

    fn report(&mut self, report: Option<Report>) {
        match report {
            Some(Report::Ask(scanned, reply)) => {
                reply.send(self.keep(scanned)).ok();
            }
            Some(Report::Damaged(ranges, reply)) => self.compaction_damage(ranges, reply),
            Some(Report::Output(output)) => self.installed(output),
            Some(Report::Deleted(path, lost)) => self.deleted(&path, &lost),
            Some(Report::Failed) => self.stop(),
            Some(Report::Done) => self.passed_all(),
            None => {
                self.compactor = None;
                self.stop();
            }
        }
    }

    fn passed_all(&mut self) {
        self.compacting = false;
        for reply in std::mem::take(&mut self.running) {
            reply.send(Ok(())).ok();
        }
    }

    fn keep(&self, scanned: Vec<Scanned>) -> Vec<Keep> {
        let now = self.clock.now_ms();
        let mut held: BTreeMap<SegmentId, BTreeSet<u32>> = BTreeMap::new();
        let mut gone: BTreeMap<Address, u32> = BTreeMap::new();
        let runs: Vec<Vec<bool>> = scanned
            .iter()
            .map(|block| {
                let segment = block.segment;
                let held = held
                    .entry(segment)
                    .or_insert_with(|| self.core.holders(segment, now, self.full).runs);
                block
                    .runs
                    .iter()
                    .map(|position| {
                        let keep = held.contains(position);
                        let start = Address {
                            segment,
                            position: *position,
                        };
                        if let Some(location) = self.index.locate(start).filter(|_| !keep) {
                            gone.insert(location.start, location.run.count);
                        }
                        keep
                    })
                    .collect()
            })
            .collect();
        let is_gone = |at: Address| {
            gone.range(..=at)
                .next_back()
                .is_some_and(|(s, n)| s.segment == at.segment && at.position - s.position < *n)
        };
        scanned
            .into_iter()
            .zip(runs)
            .map(|(block, runs)| Keep {
                runs,
                controls: block
                    .controls
                    .into_iter()
                    .filter(|c| carries(&self.core, c, block.commit_ms, now, &is_gone))
                    .collect(),
                tombstones: block
                    .streams
                    .iter()
                    .filter_map(|stream| {
                        self.core
                            .state()
                            .tombstone(stream)
                            .map(|id| (stream.clone(), id))
                    })
                    .collect(),
            })
            .collect()
    }

    fn dirty_stream(&mut self, stream: &str) {
        let origin = names::origin(stream);
        let hot: Vec<SegmentId> = self
            .parquet
            .iter()
            .filter(|(_, file)| {
                file.stats.streams.contains_key(stream) || file.stats.streams.contains_key(origin)
            })
            .map(|(segment, _)| *segment)
            .collect();
        self.mark_dirty(hot);
    }

    fn dirty_group(&mut self, group: &str) {
        let hot: Vec<SegmentId> = self
            .parquet
            .iter()
            .filter(|(_, file)| {
                file.stats
                    .streams
                    .keys()
                    .any(|stream| names::dead_stream(names::origin(stream), group) == *stream)
            })
            .map(|(segment, _)| *segment)
            .collect();
        self.mark_dirty(hot);
    }

    fn mark_dirty(&mut self, hot: Vec<SegmentId>) {
        if hot.is_empty() {
            return;
        }
        self.dirty.extend(hot);
        self.pass_due = true;
    }

    fn installed(&mut self, output: Output) {
        let held = output.segments.iter().copied().collect();
        let mut offsets: BTreeMap<SegmentId, BTreeMap<u32, u64>> = BTreeMap::new();
        for (start, offset) in output.runs {
            offsets
                .entry(start.segment)
                .or_default()
                .insert(start.position, offset);
        }
        for segment in output.segments {
            let moved = offsets.remove(&segment).unwrap_or_default();
            let old: Vec<(u32, Run)> = self
                .index
                .runs(segment)
                .map(|(start, run)| (start, run.clone()))
                .collect();
            let mut runs = BTreeMap::new();
            for (start, run) in old {
                match moved.get(&start) {
                    Some(offset) => {
                        runs.insert(
                            start,
                            Run {
                                offset: *offset,
                                ..run
                            },
                        );
                    }
                    None => {
                        let first = Address {
                            segment,
                            position: start,
                        };
                        let dropped = first..Address {
                            position: start + run.count,
                            ..first
                        };
                        self.core.drop_run(first);
                        self.drop_leased(|at| dropped.contains(&at));
                    }
                }
            }
            if runs.is_empty() {
                self.drop_segment(segment);
            }
            self.index.replace(segment, Arc::clone(&output.file), runs);
            self.owner.insert(segment, output.path.clone());
        }
        let parquet = output.parquet;
        let new_paths: BTreeMap<SegmentId, &Path> = parquet
            .iter()
            .map(|(segment, path, _, _)| (*segment, path.as_path()))
            .collect();
        for segment in &held {
            let Some(old) = self.take_parquet(segment) else {
                continue;
            };
            if new_paths.get(segment).copied() != Some(old.path.as_path()) {
                self.retire(*segment, old.path);
            }
        }
        let info = FileInfo {
            len: output.len,
            bodies: output.bodies,
            carried: output.carried,
            first_ms: output.first_ms,
            controls: false,
            sealed: true,
            segments: held,
        };
        self.files.insert(output.path, info);
        for ((segment, stream), entry) in output.fields {
            self.fields.insert(segment, stream, entry);
        }
        for (segment, path, epoch, written) in parquet {
            let bytes = self
                .fs
                .open(&path)
                .and_then(|file| file.size())
                .unwrap_or(0);
            self.put_parquet(
                segment,
                ParquetFile {
                    path,
                    epoch,
                    stats: written.stats,
                    fields: written.fields,
                    kinds: written.kinds,
                    bytes,
                },
            );
            self.dirty.remove(&segment);
        }
        self.evict_fields(FIELD_BYTES as usize);
        self.written += output.written;
        self.changes += 1;
    }

    fn evict_fields(&mut self, limit: usize) {
        let owner = &self.owner;
        let files = &self.files;
        self.fields.evict_to(limit, |segment| {
            owner
                .get(&segment)
                .and_then(|path| files.get(path))
                .map_or(0, |info| info.first_ms)
        });
    }

    fn deleted(&mut self, path: &Path, lost: &[SegmentId]) {
        self.files.remove(path);
        for segment in lost {
            if let Some(file) = self.take_parquet(segment) {
                self.retire(*segment, file.path);
            }
            self.dirty.remove(segment);
            if self.owner.get(segment).is_some_and(|p| p == path) {
                self.owner.remove(segment);
                self.index.drop_segment(*segment);
                self.drop_segment(*segment);
            }
        }
        self.owner.retain(|_, p| p != path);
        self.changes += 1;
    }

    fn drop_segment(&mut self, segment: SegmentId) {
        self.core.drop_segment(segment);
        self.drop_leased(|at| at.segment == segment);
        self.damage.retain(|d| d.segment != segment);
        self.fields.remove_segment(segment);
    }

    fn drop_leased(&mut self, gone: impl Fn(Address) -> bool) {
        self.leased.retain(|_, (_, ids)| {
            ids.retain(|_, (at, _)| !gone(*at));
            !ids.is_empty()
        });
    }

    fn compaction_damage(
        &mut self,
        ranges: Vec<(Vec<SegmentId>, std::ops::Range<u64>)>,
        reply: oneshot::Sender<bool>,
    ) {
        let ticket = self.ticket(Box::new(move |result, _| {
            reply.send(result.is_ok()).ok();
        }));
        for (segments, range) in ranges {
            let hits: Vec<(Address, u32)> = segments
                .iter()
                .flat_map(|segment| {
                    self.index
                        .runs(*segment)
                        .filter(|(_, run)| range.contains(&run.offset))
                        .map(|(position, run)| {
                            (
                                Address {
                                    segment: *segment,
                                    position,
                                },
                                run.count,
                            )
                        })
                })
                .collect();
            for (start, count) in hits {
                self.index.remove(start);
                let dropped = start..Address {
                    position: start.position + count,
                    ..start
                };
                self.core.drop_run(start);
                self.drop_leased(|at| dropped.contains(&at));
            }
            for segment in segments {
                let damage = Damage {
                    segment,
                    start: range.start,
                    end: range.end,
                };
                if self.dirty.insert(segment) {
                    self.pass_due = true;
                }
                if !self.damage.contains(&damage) {
                    self.push_damage(vec![damage], Some(ticket));
                }
            }
        }
        self.release_ticket(ticket, Ok(()));
    }

    fn stats_of(&self, group: &str) -> Option<GroupStats> {
        let mut stats = self.core.group_stats(group, self.clock.now_ms())?;
        stats.settled_60s = self.acks_in_window(group);
        Some(stats)
    }

    fn schema_stats(&self, stream: &str) -> SchemaStats {
        let up_to = self.core.state().tombstone(stream);
        let mut stats = SchemaStats::default();
        for (segment, file) in &self.parquet {
            if self.dirty.contains(segment) {
                continue;
            }
            let Some(stream_stats) = file.stats.streams.get(stream) else {
                stats.covered.insert(*segment);
                continue;
            };
            if !current(stream_stats.tombstone.as_deref(), up_to) {
                continue;
            }
            stats.covered.insert(*segment);
            stats.messages += stream_stats.messages;
            let max = stream_stats
                .max_id
                .as_deref()
                .and_then(|text| text.parse::<MessageId>().ok());
            stats.as_of = stats.as_of.max(max);
            for (path, leaf) in &stream_stats.leaves {
                let merged = stats.leaves.entry(path.clone()).or_default();
                merged.present += leaf.present;
                merged.nulls += leaf.nulls;
                merged
                    .types
                    .extend(leaf.types.iter().map(|name| (*name).to_owned()));
            }
        }
        stats
    }

    fn put_parquet(&mut self, segment: SegmentId, file: ParquetFile) {
        self.take_parquet(&segment);
        for stream in file.stats.streams.keys() {
            self.parquet_by_stream
                .entry(stream.clone())
                .or_default()
                .insert(segment);
        }
        self.parquet.insert(segment, file);
    }

    fn take_parquet(&mut self, segment: &SegmentId) -> Option<ParquetFile> {
        let file = self.parquet.remove(segment)?;
        for stream in file.stats.streams.keys() {
            if let Some(segments) = self.parquet_by_stream.get_mut(stream) {
                segments.remove(segment);
                if segments.is_empty() {
                    self.parquet_by_stream.remove(stream);
                }
            }
        }
        Some(file)
    }

    #[cfg(test)]
    fn check_index(&self) {
        for (stream, segments) in &self.parquet_by_stream {
            assert!(
                !segments.is_empty(),
                "the stream index left an empty set for {stream}"
            );
            for segment in segments {
                let file = self
                    .parquet
                    .get(segment)
                    .expect("an indexed segment is not mapped");
                assert!(
                    file.stats.streams.contains_key(stream),
                    "an indexed stream is missing from the file"
                );
            }
        }
        for (segment, file) in &self.parquet {
            for stream in file.stats.streams.keys() {
                let indexed = self
                    .parquet_by_stream
                    .get(stream)
                    .is_some_and(|segments| segments.contains(segment));
                assert!(indexed, "a file stream is not indexed");
            }
        }
    }

    fn parquet_files(&self, stream: &str) -> Vec<ParquetInfo> {
        self.parquet_files_inner(stream, &mut BTreeMap::new())
    }

    fn parquet_files_inner(
        &self,
        stream: &str,
        exists: &mut BTreeMap<PathBuf, bool>,
    ) -> Vec<ParquetInfo> {
        let up_to = self.core.state().tombstone(stream);
        let mut files = Vec::new();
        let Some(segments) = self.parquet_by_stream.get(stream) else {
            return files;
        };
        for segment in segments {
            if self.dirty.contains(segment) {
                continue;
            }
            let Some(file) = self.parquet.get(segment) else {
                continue;
            };
            let Some(stream_stats) = file.stats.streams.get(stream) else {
                continue;
            };
            if !current(stream_stats.tombstone.as_deref(), up_to) {
                continue;
            }
            let max_id = stream_stats
                .max_id
                .as_deref()
                .and_then(|text| text.parse::<MessageId>().ok());
            let present = *exists
                .entry(file.path.clone())
                .or_insert_with(|| self.fs.exists(&file.path));
            if !present {
                continue;
            }
            files.push(ParquetInfo {
                segment: *segment,
                path: file.path.clone(),
                epoch: file.epoch,
                bytes: file.bytes,
                max_id,
                fields: file.fields.clone(),
                kinds: file.kinds.clone(),
            });
        }
        files
    }

    fn status(&self) -> Status {
        let state = self.core.state();
        let (since, base) = self.marks[0];
        let now = self.clock.now_ms();
        Status {
            disk: self.fs.statfs(&self.dir).ok(),
            write_bytes_per_s: if now < since {
                0
            } else {
                (self.written - base) * 1000 / (now - since).max(RATE_MS)
            },
            streams: state.stream_names().map(str::to_owned).collect(),
            groups: state
                .group_names()
                .map(|(name, provisional)| (name.to_owned(), provisional))
                .collect(),
            damage: self.damage.iter().copied().collect(),
            damaged: self
                .damage
                .iter()
                .map(|d| {
                    let streams = state.streams_in(d.segment);
                    (d.segment, streams.into_iter().map(str::to_owned).collect())
                })
                .collect(),
            unmapped: self.unmapped.clone(),
            dropped: self.dropped.clone(),
        }
    }

    fn count_ack(&mut self, group: &str) {
        let sec = self.clock.now_ms() / 1000;
        let buckets = self.acked.entry(group.to_owned()).or_default();
        match buckets.back_mut() {
            Some((at, n)) if *at == sec => *n += 1,
            _ => buckets.push_back((sec, 1)),
        }
        while buckets.front().is_some_and(|(at, _)| at + DRAIN_S <= sec) {
            buckets.pop_front();
        }
    }

    fn acks_in_window(&self, group: &str) -> u64 {
        let sec = self.clock.now_ms() / 1000;
        self.acked.get(group).map_or(0, |buckets| {
            buckets
                .iter()
                .filter(|(at, _)| at + DRAIN_S > sec)
                .map(|(_, n)| n)
                .sum()
        })
    }

    fn holding(&self) -> Holding {
        let now = self.clock.now_ms();
        let mut order: Vec<(u64, SegmentId)> = self
            .owner
            .iter()
            .map(|(segment, path)| {
                (
                    self.files.get(path).map_or(u64::MAX, |f| f.first_ms),
                    *segment,
                )
            })
            .collect();
        order.sort();
        for (_, segment) in order {
            let held = self.core.holders(segment, now, true);
            if !held.groups.is_empty() || !held.streams.is_empty() {
                return Holding {
                    groups: held.groups.into_iter().collect(),
                    streams: held.streams.into_iter().collect(),
                };
            }
        }
        Holding::default()
    }

    fn tick(&mut self) {
        self.retry_pending();
        let now = self.clock.now_ms();
        if self.last_tick != Some(now) {
            self.last_tick = Some(now);
            let gone: Vec<WaiterId> = self
                .waiters
                .iter()
                .filter(|(_, (_, tx))| tx.is_closed())
                .map(|(waiter, _)| *waiter)
                .collect();
            for waiter in gone {
                self.core.cancel(waiter);
                self.waiters.remove(&waiter);
            }
            let held = self.enospc.is_some_and(|at| now < at + PRESSURE_HOLD_MS);
            if let Ok(stat) = self.fs.statfs(&self.dir) {
                self.floor = retention::pressure(stat.free, stat.total);
                let full = held || self.floor;
                if full != self.full {
                    self.full = full;
                    self.core.set_pressure(full);
                }
            }
            if self.lead_until.is_some_and(|until| now >= until) {
                self.lead_until = None;
                let actions = self.set_led(BTreeSet::new());
                self.act(actions, None);
            }
            let actions = self.core.tick(now);
            self.act(actions, None);
            self.leased.retain(|_, (until, _)| *until > now);
            if now < self.marks[1].0 {
                self.marks = [(now, self.written); 2];
            } else if now >= self.marks[1].0 + RATE_MS {
                self.marks = [self.marks[1], (now, self.written)];
            }
            if now >= self.last_prune + PRUNE_MS {
                self.keys.retain(|_, k| k.at + KEY_MS > now);
                self.last_prune = now;
            }
        }
        let mut damage = std::mem::take(&mut self.unwritten);
        damage.retain(|d| !self.damage.contains(d));
        if !damage.is_empty() {
            self.push_damage(damage.into_iter().collect(), None);
        }
        let changed = self.full && self.changes != self.passed;
        if changed || now >= self.last_rescan + RESCAN_MS || now >= self.last_sweep + SWEEP_MS {
            self.pass_due = true;
        }
        if self.flight.is_none()
            && self.queue.is_empty()
            && self.cursor.is_some()
            && (now >= self.last_write + IDLE_SEAL_MS || (changed && self.active_removable()))
            && let Some(log) = &self.log
        {
            self.flight = Some(Flight::Seal(log.seal()));
            self.cursor = None;
        }
    }
}

fn prefetch_reads(jobs: Vec<TakeJob>, filter: Option<Filter>) -> TakeCache {
    let mut cache = TakeCache::new();
    let mut runs: BTreeMap<Address, (Location, Vec<(Address, u32)>)> = BTreeMap::new();
    for job in jobs {
        match job.location {
            Some(location) => {
                let start = location.start;
                runs.entry(start)
                    .or_insert_with(|| (location, Vec::new()))
                    .1
                    .push((job.at, job.attempt));
            }
            None => {
                cache.insert(
                    (job.at, job.attempt),
                    CacheEntry {
                        start: None,
                        body: Prefetched::Failed,
                    },
                );
            }
        }
    }
    for (start, (location, pairs)) in runs {
        match index::read(&location) {
            Ok(messages) => {
                for (at, attempt) in pairs {
                    let offset = (at.position - location.start.position) as usize;
                    let entry = match messages.get(offset).filter(|m| m.position == at.position) {
                        Some(message) => {
                            let matched = match &filter {
                                Some(f) => {
                                    let doc = message_document(
                                        message.id,
                                        &location.run.stream,
                                        attempt,
                                        &message.headers,
                                        &message.value,
                                    );
                                    f.matches(&JsonDoc(doc))
                                }
                                None => true,
                            };
                            CacheEntry {
                                start: Some(start),
                                body: Prefetched::Matched(matched),
                            }
                        }
                        None => CacheEntry {
                            start: Some(start),
                            body: Prefetched::Failed,
                        },
                    };
                    cache.insert((at, attempt), entry);
                }
            }
            Err(_) => {
                for (at, attempt) in pairs {
                    cache.insert(
                        (at, attempt),
                        CacheEntry {
                            start: Some(start),
                            body: Prefetched::Failed,
                        },
                    );
                }
            }
        }
    }
    cache
}

fn read_at(index: &Index, at: Address, attempt: u32) -> Body<'static> {
    let Some(location) = index.locate(at) else {
        return Body::Failed;
    };
    match index::read(&location) {
        Ok(messages) => {
            let offset = (at.position - location.start.position) as usize;
            match messages.get(offset).filter(|m| m.position == at.position) {
                Some(message) => {
                    let value = message_document(
                        message.id,
                        &location.run.stream,
                        attempt,
                        &message.headers,
                        &message.value,
                    );
                    Body::Read(Box::new(JsonDoc(value)))
                }
                None => Body::Failed,
            }
        }
        Err(_) => Body::Failed,
    }
}

fn settled_key(record: &Record) -> Option<(String, Address)> {
    match record {
        Record::Ack { group, address, .. } | Record::Failure { group, address, .. } => {
            Some((group.clone(), *address))
        }
        _ => None,
    }
}

fn deletes(control: &Control) -> bool {
    matches!(
        control,
        Control::Record(Record::Tombstone { .. } | Record::Forget { .. })
    )
}

fn waiting_len(copy: &DeadCopy) -> usize {
    size_of::<DeadCopy>()
        + copy.group.len()
        + copy.stream.len()
        + copy.dead_stream.len()
        + copy.error.as_ref().map_or(0, String::len)
}

fn dead_len(dead_stream: &str, copy: &Message, ack: &Control) -> usize {
    EMPTY_BODY + records::message_len(dead_stream, copy) + records::control_len(ack)
}

fn dead_copy_fits(stream: &str, message: &Message, group: &str) -> bool {
    let copy = Message {
        position: 0,
        id: message.id,
        timing: Timing::default(),
        origin: Some(Origin {
            id: message.id,
            stream: stream.to_owned(),
            reason: Reason::Expired,
            error: None,
        }),
        headers: message.headers.clone(),
        value: Vec::new(),
    };
    let dead_stream = names::dead_stream(stream, group);
    let ack = Control::Record(Record::Ack {
        group: group.to_owned(),
        generation: Generation {
            counter: 0,
            incarnation: 0,
        },
        address: Address {
            segment: SegmentId {
                incarnation: 0,
                seq: 0,
            },
            position: 0,
        },
        stream: dead_stream.clone(),
    });
    dead_len(&dead_stream, &copy, &ack) + message.value.len() <= BLOCK_CAP
}

fn body_len(messages: &[(String, Message)], controls: &[Control]) -> usize {
    messages
        .iter()
        .map(|(s, m)| records::message_len(s, m))
        .sum::<usize>()
        + controls.iter().map(records::control_len).sum::<usize>()
}

fn request_len(messages: &[(String, Message)], controls: &[Control]) -> usize {
    let shared: usize = messages
        .windows(2)
        .filter(|pair| pair[0].0 == pair[1].0)
        .map(|pair| records::run_entry_len(&pair[1].0))
        .sum();
    EMPTY_BODY + body_len(messages, controls) - shared
}

fn decodes(body: &[u8]) -> bool {
    records::decode(body).is_ok_and(|b| {
        b.runs
            .iter()
            .all(|(entry, run)| records::decode_run(run, entry.count).is_ok())
    })
}

fn encode_at(
    runs: &mut [(String, Vec<Message>)],
    base: u32,
    controls: &[Control],
) -> (Vec<u8>, Vec<RunEntry>) {
    let mut position = base;
    for (_, run) in runs.iter_mut() {
        for message in run {
            message.position = position;
            position += 1;
        }
    }
    let refs: Vec<(&str, &[Message])> = runs.iter().map(|(s, r)| (s.as_str(), &r[..])).collect();
    let encoded = records::encode(&refs, controls);
    debug_assert!(decodes(&encoded.0), "an encoded block does not decode");
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{RealFile, RealFs};
    use std::sync::atomic::AtomicBool;
    use std::sync::{Condvar, Mutex};
    use verdandi_core::bounds::Kind;
    use verdandi_query::writer::{LeafStats, Row, Stats, StreamStats, Written, write};

    #[test]
    fn a_missing_local_entry_reads_as_failed() {
        let at = Address {
            segment: SegmentId {
                incarnation: 7,
                seq: 3,
            },
            position: 11,
        };
        assert!(matches!(read_at(&Index::default(), at, 1), Body::Failed));
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let file = RealFs.create(&tmp.path().join("run")).expect("run file");
        let id = MessageId::new(1_000, 7, 1).expect("id");
        let mut index = Index::default();
        index.add(at.segment, Arc::new(file));
        index.insert(
            Address {
                segment: at.segment,
                position: 10,
            },
            Run {
                stream: "s".to_owned(),
                offset: 0,
                len: 0,
                count: 1,
                crc: 0,
                first_id: id,
                last_id: id,
            },
        );
        assert!(matches!(read_at(&index, at, 1), Body::Failed));
    }

    #[test]
    fn a_waiter_whose_request_has_gone_is_removed_at_the_next_tick() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let clock = TestClock::new(1_000);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let (mut engine, _handle) = runtime
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(clock.clone()),
                Box::new(OsRandom),
            ))
            .expect("open");
        let wait = Take {
            group: "g".to_owned(),
            selector: "s".to_owned(),
            limit: 1,
            lease_ms: 30_000,
            wait: true,
        };
        let Ok(Taken::Waiting { woken, .. }) = engine.take(wait) else {
            panic!("expected a waiter");
        };
        drop(woken);
        clock.advance(1);
        engine.tick();
        assert!(engine.waiters.is_empty(), "a gone waiter is still held");
    }

    #[test]
    fn a_compact_whose_job_cannot_reach_the_compaction_thread_gets_stopped() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let (mut engine, _handle) = runtime
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        engine.compactor = None;
        let info = FileInfo {
            len: 0,
            bodies: 0,
            carried: 0,
            first_ms: 0,
            controls: false,
            sealed: true,
            segments: BTreeSet::new(),
        };
        engine.files.insert(tmp.path().join("seg-x.vdl"), info);
        let (reply, mut answer) = oneshot::channel();
        engine.command(Command::Compact(reply));
        engine.pass();
        assert_eq!(answer.try_recv(), Ok(Err(Error::Stopped)));
        assert!(engine.stopped);
    }

    #[test]
    fn forgetting_a_group_frees_its_ack_buckets() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let (mut engine, _handle) = runtime
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        engine.count_ack("g");
        let (reply, _answer) = oneshot::channel();
        engine.command(Command::Forget {
            group: "g".to_owned(),
            reply,
        });
        assert!(engine.acked.is_empty(), "the ack buckets stay");
    }

    #[test]
    fn an_internal_publish_writes_the_audit_stream_and_other_underscore_names_stay_refused() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (engine, handle) = runtime
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        runtime.spawn(engine.run());
        runtime.block_on(async move {
            let audit = NewMessage {
                stream: names::AUDIT.to_owned(),
                headers: Vec::new(),
                value: b"line".to_vec(),
                timing: Timing::default(),
            };
            handle
                .publish(vec![audit], None)
                .await
                .expect("the internal publish");
            let found = handle
                .scan(names::AUDIT.to_owned(), Bound::Unbounded, 10)
                .await
                .expect("the scan");
            assert_eq!(found.len(), 1, "{}", found.len());
            let read = handle.read(&found).await.expect("the read");
            let message = read[0].as_ref().expect("the message");
            assert_eq!(message.value, b"line");
            let other = NewMessage {
                stream: "_other".to_owned(),
                headers: Vec::new(),
                value: b"x".to_vec(),
                timing: Timing::default(),
            };
            assert_eq!(handle.publish(vec![other], None).await, Err(Error::BadName));
        });
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    fn boot(
        rt: &tokio::runtime::Runtime,
        dir: &Path,
        clock: &TestClock,
    ) -> (Handle, tokio::task::JoinHandle<Result<(), Error>>) {
        boot_with(rt, RealFs, dir, clock)
    }

    fn boot_with<F: Fs + Clone>(
        rt: &tokio::runtime::Runtime,
        fs: F,
        dir: &Path,
        clock: &TestClock,
    ) -> (Handle, tokio::task::JoinHandle<Result<(), Error>>) {
        boot_with_random(rt, fs, dir, clock, Box::new(OsRandom))
    }

    fn boot_with_random<F: Fs + Clone>(
        rt: &tokio::runtime::Runtime,
        fs: F,
        dir: &Path,
        clock: &TestClock,
        random: Box<dyn Random>,
    ) -> (Handle, tokio::task::JoinHandle<Result<(), Error>>) {
        let (engine, handle) = rt
            .block_on(Engine::open(fs, dir, Arc::new(clock.clone()), random))
            .expect("open");
        let task = rt.spawn(engine.run());
        (handle, task)
    }

    struct AdvanceOnFill {
        clock: TestClock,
        armed: Arc<AtomicBool>,
    }

    impl AdvanceOnFill {
        fn new(clock: TestClock) -> (AdvanceOnFill, Arc<AtomicBool>) {
            let armed = Arc::new(AtomicBool::new(false));
            (
                AdvanceOnFill {
                    clock,
                    armed: Arc::clone(&armed),
                },
                armed,
            )
        }
    }

    impl Random for AdvanceOnFill {
        fn fill(&mut self, bytes: &mut [u8]) -> Result<(), Error> {
            OsRandom.fill(bytes)?;
            if self.armed.swap(false, Ordering::SeqCst) {
                self.clock.advance(1);
            }
            Ok(())
        }
    }

    fn threaded() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime")
    }

    fn stop(
        rt: &tokio::runtime::Runtime,
        handle: Handle,
        task: tokio::task::JoinHandle<Result<(), Error>>,
    ) -> Result<(), Error> {
        drop(handle);
        rt.block_on(task).expect("engine task")
    }

    #[test]
    fn a_fresh_engine_has_not_been_told_what_it_leads() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        let led = rt.block_on(handle.led()).expect("led");
        assert!(
            led.is_none(),
            "a fresh engine was already told what it leads"
        );
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_lead_exposes_the_led_set() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        let segment = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        let set = BTreeSet::from([segment]);
        rt.block_on(handle.lead(set.clone(), u64::MAX))
            .expect("lead");
        let led = rt.block_on(handle.led()).expect("led");
        assert_eq!(led, Some(set), "the led set does not match the Lead");
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn an_empty_lead_means_lead_nothing() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(handle.lead(BTreeSet::new(), u64::MAX))
            .expect("lead");
        let led = rt.block_on(handle.led()).expect("led");
        assert_eq!(led, Some(BTreeSet::new()), "an empty Lead still leads all");
        stop(&rt, handle, task).expect("clean stop");
    }

    fn take(group: &str, selector: &str, limit: usize) -> Take {
        Take {
            group: group.to_owned(),
            selector: selector.to_owned(),
            limit,
            lease_ms: 30_000,
            wait: false,
        }
    }

    fn leased(taken: Result<Taken, Error>) -> (Receipt, Vec<Delivery>) {
        match taken {
            Ok(Taken::Leased {
                receipt, messages, ..
            }) => (receipt, messages),
            Ok(Taken::Empty) => (Receipt(0), Vec::new()),
            Ok(Taken::Waiting { .. }) => panic!("a take with no wait registered a waiter"),
            Err(e) => panic!("take failed: {e}"),
        }
    }

    fn ids(deliveries: &[Delivery]) -> Vec<MessageId> {
        deliveries.iter().map(|d| d.handed.id).collect()
    }

    async fn publish(handle: &Handle, value: &[u8]) -> MessageId {
        let message = NewMessage {
            stream: "s".to_owned(),
            headers: Vec::new(),
            value: value.to_vec(),
            timing: Timing::default(),
        };
        let published = handle.publish(vec![message], None).await.expect("publish");
        nth_id(published.first, 0).expect("id")
    }

    async fn values(handle: &Handle, handed: &[Delivery]) -> Vec<Vec<u8>> {
        let served = handle.read(handed).await.expect("read");
        served
            .iter()
            .flatten()
            .map(|m| m.value.clone())
            .collect::<Vec<_>>()
    }

    #[test]
    fn a_settle_with_a_reply_publishes_the_answer_and_acks_the_awaited_message() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let prefix = verdandi_core::answers::prefix("s");
            let awaited = NewMessage {
                stream: "s".to_owned(),
                headers: vec![
                    ("vd-await".to_owned(), prefix),
                    ("vd-notify".to_owned(), "http://127.0.0.1:9/hook".to_owned()),
                ],
                value: b"question".to_vec(),
                timing: Timing::default(),
            };
            let published = handle.publish(vec![awaited], None).await.expect("publish");
            let id = nth_id(published.first, 0).expect("id");
            let (receipt, handed) = leased(handle.take(take("g", "s", 1)).await);
            assert_eq!(ids(&handed), [id]);
            let notify = handle
                .settle_reply(
                    receipt,
                    SettleBy::Ids(Settle {
                        ack: vec![id],
                        ..Settle::default()
                    }),
                    b"answer".to_vec(),
                )
                .await
                .expect("settle reply");
            assert_eq!(notify.as_deref(), Some("http://127.0.0.1:9/hook"));
            let found = handle
                .scan("s".to_owned(), Bound::Unbounded, 10)
                .await
                .expect("scan");
            assert_eq!(found.len(), 2, "the answer is on the stream");
            let read = handle.read(&found).await.expect("read");
            let answer = read[1].as_ref().expect("the answer");
            assert_eq!(
                answer.headers,
                [(
                    "vd-reply-to".to_owned(),
                    verdandi_core::answers::encode("s", id)
                )]
            );
            assert_eq!(answer.value, b"answer");
            let stats = handle
                .group_stats("g".to_owned())
                .await
                .expect("stats")
                .expect("the group");
            assert_eq!(
                (stats.pending, stats.in_flight),
                (1, 0),
                "the answer is pending and the awaited message is acked"
            );
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_reply_to_a_message_without_vd_await_is_refused_and_settles_nothing() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let id = publish(&handle, b"plain").await;
            let (receipt, handed) = leased(handle.take(take("g", "s", 1)).await);
            assert_eq!(ids(&handed), [id]);
            let refused = handle
                .settle_reply(
                    receipt,
                    SettleBy::Ids(Settle {
                        ack: vec![id],
                        ..Settle::default()
                    }),
                    b"answer".to_vec(),
                )
                .await;
            assert_eq!(refused, Err(Error::ReplyWithoutAwait));
            let found = handle
                .scan("s".to_owned(), Bound::Unbounded, 10)
                .await
                .expect("scan");
            assert_eq!(found.len(), 1, "no answer was published");
            handle
                .settle(receipt, SettleBy::All)
                .await
                .expect("the plain settle still works");
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_reply_that_names_two_ids_is_refused_and_publishes_nothing() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let prefix = verdandi_core::answers::prefix("s");
            let messages = [b"1", b"2"]
                .map(|value| NewMessage {
                    stream: "s".to_owned(),
                    headers: vec![("vd-await".to_owned(), prefix.clone())],
                    value: value.to_vec(),
                    timing: Timing::default(),
                })
                .to_vec();
            let published = handle.publish(messages, None).await.expect("publish");
            let first = nth_id(published.first, 0).expect("first");
            let second = nth_id(published.first, 1).expect("second");
            let (receipt, handed) = leased(handle.take(take("g", "s", 2)).await);
            assert_eq!(ids(&handed), [first, second]);
            let refused = handle
                .settle_reply(
                    receipt,
                    SettleBy::Ids(Settle {
                        ack: vec![first, second],
                        ..Settle::default()
                    }),
                    b"answer".to_vec(),
                )
                .await;
            assert_eq!(refused, Err(Error::ReplyAmbiguous));
            let found = handle
                .scan("s".to_owned(), Bound::Unbounded, 10)
                .await
                .expect("scan");
            assert_eq!(found.len(), 2, "no answer was published");
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_stored_filter_hands_only_the_matching_messages_and_acks_the_rest() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let one = publish(&handle, br#"{"n":1}"#).await;
            let two = publish(&handle, br#"{"n":2}"#).await;
            let three = publish(&handle, br#"{"n":3}"#).await;
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(ids(&handed), [one, two, three], "the take makes the group");
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            let stored = handle
                .configure("g".to_owned(), Some("value.n > 1".to_owned()), None)
                .await
                .expect("configure");
            assert_eq!(
                stored.filter,
                Some("value.n > 1".to_owned()),
                "the reply echoes the filter"
            );
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(handed.len(), 2, "only the two matching are handed");
            assert_eq!(
                values(&handle, &handed).await,
                [br#"{"n":2}"#.to_vec(), br#"{"n":3}"#.to_vec()]
            );
            handle.settle(receipt, SettleBy::All).await.expect("settle");
            let (_, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert!(handed.is_empty(), "the non-matching message was acked");
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_config_for_a_missing_group_is_refused_and_creates_nothing() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let refused = handle
                .configure("g".to_owned(), Some("value.n > 1".to_owned()), None)
                .await;
            assert_eq!(refused, Err(Error::NoGroup));
            assert_eq!(handle.group_stats("g".to_owned()).await, Ok(None));
            assert_eq!(handle.config("g".to_owned()).await, Ok(None));
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_config_over_the_record_limit_is_refused_and_writes_nothing() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            publish(&handle, b"x").await;
            let (receipt, handed) = leased(handle.take(take("g", "s", 1)).await);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            let long = "a".repeat(CONFIG_STRING_MAX + 1);
            let refused_token = handle
                .configure(
                    "g".to_owned(),
                    None,
                    Some(Push {
                        url: "https://hooks.example/x".to_owned(),
                        token: Some(long.clone()),
                        secret: None,
                    }),
                )
                .await;
            assert_eq!(refused_token, Err(Error::TooLong));
            assert_eq!(handle.config("g".to_owned()).await, Ok(None));
            let refused_url = handle
                .configure(
                    "g".to_owned(),
                    None,
                    Some(Push {
                        url: long.clone(),
                        token: None,
                        secret: None,
                    }),
                )
                .await;
            assert_eq!(refused_url, Err(Error::TooLong));
            assert_eq!(handle.config("g".to_owned()).await, Ok(None));
            let refused_filter = handle
                .configure("g".to_owned(), Some(long.clone()), None)
                .await;
            assert_eq!(refused_filter, Err(Error::TooLong));
            assert_eq!(handle.config("g".to_owned()).await, Ok(None));
            let refused_secret = handle
                .configure(
                    "g".to_owned(),
                    None,
                    Some(Push {
                        url: "https://hooks.example/x".to_owned(),
                        token: None,
                        secret: Some(long),
                    }),
                )
                .await;
            assert_eq!(refused_secret, Err(Error::TooLong));
            assert_eq!(handle.config("g".to_owned()).await, Ok(None));
            assert!(
                handle
                    .group_stats("g".to_owned())
                    .await
                    .expect("stats")
                    .is_some()
            );
            let boundary = "b".repeat(CONFIG_STRING_MAX);
            let stored = handle
                .configure(
                    "g".to_owned(),
                    None,
                    Some(Push {
                        url: "https://hooks.example/x".to_owned(),
                        token: None,
                        secret: Some(boundary.clone()),
                    }),
                )
                .await
                .expect("configure boundary");
            assert_eq!(
                stored.push.as_ref().and_then(|p| p.secret.as_ref()),
                Some(&boundary)
            );
            let read = handle
                .config("g".to_owned())
                .await
                .expect("config")
                .expect("stored config");
            assert_eq!(
                read.push.and_then(|p| p.secret),
                Some(boundary),
                "the boundary secret is readable back"
            );
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn config_reads_back_what_was_stored() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            publish(&handle, b"x").await;
            let (receipt, handed) = leased(handle.take(take("g", "s", 1)).await);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            assert_eq!(handle.config("g".to_owned()).await, Ok(None));
            let stored = handle
                .configure(
                    "g".to_owned(),
                    Some("stream = 's'".to_owned()),
                    Some(Push {
                        url: "https://hooks.example/x".to_owned(),
                        token: Some("t".to_owned()),
                        secret: None,
                    }),
                )
                .await
                .expect("configure");
            assert_eq!(handle.config("g".to_owned()).await, Ok(Some(stored)));
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_stored_config_survives_a_close_and_reopen() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let clock = TestClock::new(1_000);
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &clock);
        rt.block_on(async {
            publish(&handle, br#"{"n":1}"#).await;
            publish(&handle, br#"{"n":2}"#).await;
            publish(&handle, br#"{"n":3}"#).await;
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            handle
                .configure("g".to_owned(), Some("value.n > 1".to_owned()), None)
                .await
                .expect("configure");
        });
        stop(&rt, handle, task).expect("clean stop");
        let (handle, task) = boot(&rt, tmp.path(), &clock);
        rt.block_on(async {
            let stored = handle.config("g".to_owned()).await.expect("config");
            assert_eq!(
                stored.and_then(|c| c.filter),
                Some("value.n > 1".to_owned()),
                "the config survives"
            );
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(handed.len(), 2, "the stored filter still applies");
            assert_eq!(
                values(&handle, &handed).await,
                [br#"{"n":2}"#.to_vec(), br#"{"n":3}"#.to_vec()]
            );
            handle.settle(receipt, SettleBy::All).await.expect("settle");
            let (_, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert!(handed.is_empty(), "the non-matching message was acked");
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_filtered_take_scans_at_the_same_clock_as_its_read_plan() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let clock = TestClock::new(1_000);
        let (random, arm) = AdvanceOnFill::new(clock.clone());
        let (handle, task) = boot_with_random(&rt, RealFs, tmp.path(), &clock, Box::new(random));
        rt.block_on(async {
            let delayed = NewMessage {
                stream: "s".to_owned(),
                headers: Vec::new(),
                value: br#"{"n":1}"#.to_vec(),
                timing: Timing {
                    delay_until: Some(1_001),
                    expire_at: None,
                },
            };
            handle.publish(vec![delayed], None).await.expect("publish");
            let _ = leased(handle.take(take("g", "s", 1)).await);
            handle
                .configure("g".to_owned(), Some("value.n = 2".to_owned()), None)
                .await
                .expect("configure");
            arm.store(true, Ordering::SeqCst);
            match handle.take(take("g", "s", 1)).await {
                Ok(Taken::Empty) => {}
                Ok(Taken::Leased { messages, .. }) => {
                    panic!(
                        "a delayed non-matching message was leased: {}",
                        messages.len()
                    )
                }
                Ok(Taken::Waiting { .. }) => panic!("a take with wait=false registered a waiter"),
                Err(e) => panic!("take failed: {e}"),
            }
            let stats = handle
                .group_stats("g".to_owned())
                .await
                .expect("stats")
                .expect("group");
            assert_eq!((stats.pending, stats.in_flight), (1, 0));
            let (_, due) = leased(handle.take(take("g", "s", 1)).await);
            assert!(due.is_empty(), "a non-matching message was leased");
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn stopping_the_engine_while_a_prefetch_is_blocked_replies_stopped() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = threaded();
        let (fs, gate) = GatedFs::new();
        let (handle, task) = boot_with(&rt, fs.clone(), tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let one = publish(&handle, br#"{"n":1}"#).await;
            let two = publish(&handle, br#"{"n":2}"#).await;
            let three = publish(&handle, br#"{"n":3}"#).await;
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(ids(&handed), [one, two, three]);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            handle
                .configure("g".to_owned(), Some("value.n > 1".to_owned()), None)
                .await
                .expect("configure");
            gate.arm();
            let taker = handle.clone();
            let pending = tokio::spawn(async move { taker.take(take("g", "s", 3)).await });
            gate.wait_entered(Duration::from_secs(5));
            fs.fail_writes();
            let publisher = handle.clone();
            let _writer = tokio::spawn(async move {
                let _ = publisher
                    .publish(
                        vec![NewMessage {
                            stream: "s".to_owned(),
                            headers: Vec::new(),
                            value: b"stop".to_vec(),
                            timing: Timing::default(),
                        }],
                        None,
                    )
                    .await;
            });
            let result = tokio::time::timeout(Duration::from_secs(5), pending)
                .await
                .expect("the pending take did not stop")
                .expect("take task");
            assert!(
                matches!(result, Err(Error::Stopped)),
                "the pending take did not get Error::Stopped"
            );
            gate.release();
        });
        let outcome = rt.block_on(task).expect("engine task");
        assert_eq!(outcome, Err(Error::Stopped));
    }

    #[test]
    fn an_unexpected_cache_miss_does_not_commit_or_lease_before_the_retry() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (mut engine, _handle) = rt
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        let segment = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        let first = MessageId::new(1_000, 1, 0).expect("id");
        let at = Address {
            segment,
            position: 0,
        };
        engine.core.apply(
            Record::Messages {
                stream: "s".to_owned(),
                segment,
                first_position: 0,
                first_id: first,
                count: 1,
                timing: Vec::new(),
            },
            1_000,
        );
        engine.core.apply(
            Record::Generation {
                group: "g".to_owned(),
                generation: Generation {
                    counter: 1,
                    incarnation: engine.incarnation,
                },
                from: Bound::Unbounded,
                issued: false,
            },
            1_000,
        );
        engine.core.apply(
            Record::Config {
                group: "g".to_owned(),
                counter: 1,
                incarnation: engine.incarnation,
                filter: Some("value.n = 2".to_owned()),
                push: None,
            },
            1_000,
        );
        let (reply, _answer) = oneshot::channel();
        let mut pending = PendingTake {
            take: take("g", "s", 1),
            reply,
            cache: BTreeMap::new(),
            filter: None,
        };
        let filter = engine.take_filter("g").expect("filter");
        let step = engine.take_prefetched(&mut pending, Some(filter), 1_000);
        assert!(
            matches!(step, PrefetchedTake::Missing(pair) if pair == (at, 1)),
            "an empty cache did not report the missing pair"
        );
        assert!(engine.leased.is_empty(), "a cache miss inserted a lease");
        assert!(engine.queue.is_empty(), "a cache miss queued an action");
        let reads = engine.core.take_reads("g", "s", 1, 1_000);
        assert_eq!(reads, [(at, 1)]);
        pending.cache.insert(
            (at, 1),
            CacheEntry {
                start: Some(at),
                body: Prefetched::Matched(false),
            },
        );
        let filter = engine.take_filter("g").expect("filter");
        let step = engine.take_prefetched(&mut pending, Some(filter), 1_000);
        let PrefetchedTake::Done(result) = step else {
            panic!("the cached body was still missing");
        };
        assert!(
            matches!(result, Ok(Taken::Empty)),
            "a non-matching cached body was leased"
        );
        assert!(engine.leased.is_empty(), "a non-matching body was leased");
    }

    #[test]
    fn a_prefetch_cache_does_not_retain_message_documents() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let segment = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        let id = MessageId::new(1_000, 1, 0).expect("id");
        let value = serde_json::to_vec(&serde_json::json!({
            "n": 2,
            "pad": "x".repeat(2048),
        }))
        .expect("value");
        let message = Message {
            position: 0,
            id,
            timing: Timing::default(),
            origin: None,
            headers: Vec::new(),
            value,
        };
        let (body, entries) = records::encode(&[("s", &[message][..])], &[]);
        let header = BlockHeader {
            segment,
            offset: 0,
            epoch: 0,
            compaction_version: 0,
            commit_ms: 1_000,
        };
        let bytes = encode_block(&header, &body);
        let path = tmp.path().join(segment_file_name(segment));
        let file = RealFs.create(&path).expect("create");
        file.write_at(&bytes, 0).expect("write");
        let file: Arc<dyn FsFile> = Arc::new(file);
        let entry = &entries[0];
        let mut index = Index::default();
        index.add(segment, Arc::clone(&file));
        index.insert(
            Address {
                segment,
                position: 0,
            },
            Run {
                stream: "s".to_owned(),
                offset: BLOCK_HEADER_LEN as u64 + u64::from(entry.offset),
                len: entry.len,
                count: entry.count,
                crc: entry.crc,
                first_id: id,
                last_id: id,
            },
        );
        let at = Address {
            segment,
            position: 0,
        };
        let location = index.locate(at).expect("location");
        let jobs = vec![TakeJob {
            at,
            attempt: 1,
            location: Some(location),
        }];
        let cache = prefetch_reads(jobs, Some(Filter::parse("value.n = 2").expect("filter")));
        let retained: usize = cache
            .values()
            .map(|entry| entry.body.retained_bytes())
            .sum();
        assert_eq!(
            retained, 0,
            "the prefetch cache retained {retained} document bytes"
        );
    }

    #[test]
    fn a_filtered_take_does_not_block_the_engine_actor_while_it_reads() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = threaded();
        let (fs, gate) = GatedFs::new();
        let (handle, task) = boot_with(&rt, fs, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let one = publish(&handle, br#"{"n":1}"#).await;
            let two = publish(&handle, br#"{"n":2}"#).await;
            let three = publish(&handle, br#"{"n":3}"#).await;
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(ids(&handed), [one, two, three]);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            handle
                .configure("g".to_owned(), Some("value.n > 1".to_owned()), None)
                .await
                .expect("configure");
            gate.arm();
            let taker = handle.clone();
            let pending = tokio::spawn(async move { taker.take(take("g", "s", 3)).await });
            gate.wait_entered(Duration::from_secs(5));
            let status = tokio::time::timeout(Duration::from_secs(2), handle.status()).await;
            gate.release();
            let taken = pending.await.expect("take task").expect("take");
            assert!(
                status.is_ok(),
                "the status command waited for the prefetch read"
            );
            status.expect("status timeout").expect("status");
            let (_receipt, handed) = leased(Ok(taken));
            assert_eq!(
                values(&handle, &handed).await,
                [br#"{"n":2}"#.to_vec(), br#"{"n":3}"#.to_vec()]
            );
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_filtered_take_reads_one_run_once() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let fs = ReadCounterFs::new();
        let (handle, task) = boot_with(&rt, fs.clone(), tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let body = |n: i32| NewMessage {
                stream: "s".to_owned(),
                headers: Vec::new(),
                value: serde_json::to_vec(&serde_json::json!({"n": n})).expect("value"),
                timing: Timing::default(),
            };
            let published = handle
                .publish(vec![body(1), body(2), body(3)], None)
                .await
                .expect("publish");
            let first = nth_id(published.first, 0).expect("first");
            let second = nth_id(published.first, 1).expect("second");
            let third = nth_id(published.first, 2).expect("third");
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(ids(&handed), [first, second, third]);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            handle
                .configure("g".to_owned(), Some("value.n = 3".to_owned()), None)
                .await
                .expect("configure");
            fs.enable();
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(ids(&handed), [third], "only the last message matches");
            assert_eq!(fs.reads(), 1, "the data run is read once");
            assert_eq!(values(&handle, &handed).await, [br#"{"n":3}"#.to_vec()]);
            handle.settle(receipt, SettleBy::All).await.expect("settle");
            let (_, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert!(handed.is_empty(), "the non-matching messages were acked");
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_filtered_take_rescans_after_another_command_moves_the_candidates() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = threaded();
        let (fs, gate) = GatedFs::new();
        let (handle, task) = boot_with(&rt, fs, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let body = |n: i32| NewMessage {
                stream: "s".to_owned(),
                headers: Vec::new(),
                value: serde_json::to_vec(&serde_json::json!({"n": n})).expect("value"),
                timing: Timing::default(),
            };
            let published = handle
                .publish(vec![body(1), body(2), body(3)], None)
                .await
                .expect("publish");
            let first = nth_id(published.first, 0).expect("first");
            let second = nth_id(published.first, 1).expect("second");
            let third = nth_id(published.first, 2).expect("third");
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(ids(&handed), [first, second, third]);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            handle
                .configure("g".to_owned(), Some("value.n = 2".to_owned()), None)
                .await
                .expect("configure");
            gate.arm();
            let taker = handle.clone();
            let pending = tokio::spawn(async move { taker.take(take("g", "s", 3)).await });
            gate.wait_entered(Duration::from_secs(5));
            let moved = tokio::time::timeout(Duration::from_secs(2), async {
                handle
                    .configure("g".to_owned(), None, None)
                    .await
                    .expect("clear filter");
                let (receipt, handed) = leased(handle.take(take("g", "s", 1)).await);
                handle
                    .configure("g".to_owned(), Some("value.n = 2".to_owned()), None)
                    .await
                    .expect("restore filter");
                (receipt, handed)
            })
            .await;
            gate.release();
            let taken = pending.await.expect("take task").expect("take");
            let (first_receipt, first_handed) = moved.expect("the actor did not serve the take");
            assert_eq!(ids(&first_handed), [first]);
            let (receipt, handed) = leased(Ok(taken));
            assert_eq!(ids(&handed), [second]);
            assert_eq!(values(&handle, &handed).await, [br#"{"n":2}"#.to_vec()]);
            handle
                .settle(first_receipt, SettleBy::All)
                .await
                .expect("settle first");
            handle
                .settle(receipt, SettleBy::All)
                .await
                .expect("settle second");
            let stats = handle
                .group_stats("g".to_owned())
                .await
                .expect("stats")
                .expect("group");
            assert_eq!((stats.pending, stats.in_flight, stats.dead), (0, 0, 0));
            let (_, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert!(handed.is_empty());
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_filter_changed_during_a_prefetch_discards_the_cached_matches() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = threaded();
        let (fs, gate) = GatedFs::new();
        let (handle, task) = boot_with(&rt, fs, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            let body = |n: i32| NewMessage {
                stream: "s".to_owned(),
                headers: Vec::new(),
                value: serde_json::to_vec(&serde_json::json!({"n": n})).expect("value"),
                timing: Timing::default(),
            };
            let published = handle
                .publish(vec![body(1), body(2), body(3)], None)
                .await
                .expect("publish");
            let first = nth_id(published.first, 0).expect("first");
            let second = nth_id(published.first, 1).expect("second");
            let third = nth_id(published.first, 2).expect("third");
            let (receipt, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert_eq!(ids(&handed), [first, second, third]);
            handle
                .release(receipt, ids(&handed))
                .await
                .expect("release");
            handle
                .configure("g".to_owned(), Some("value.n = 2".to_owned()), None)
                .await
                .expect("configure");
            gate.arm();
            let taker = handle.clone();
            let pending = tokio::spawn(async move { taker.take(take("g", "s", 3)).await });
            gate.wait_entered(Duration::from_secs(5));
            handle
                .configure("g".to_owned(), Some("value.n = 3".to_owned()), None)
                .await
                .expect("reconfigure");
            gate.release();
            let taken = pending.await.expect("take task").expect("take");
            let (receipt, handed) = leased(Ok(taken));
            assert_eq!(ids(&handed), [third], "only the n = 3 message matches");
            assert_eq!(values(&handle, &handed).await, [br#"{"n":3}"#.to_vec()]);
            handle.settle(receipt, SettleBy::All).await.expect("settle");
            let (_, handed) = leased(handle.take(take("g", "s", 3)).await);
            assert!(handed.is_empty(), "the non-matching messages were acked");
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn push_targets_lists_a_group_with_a_target_and_omits_one_without() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (handle, task) = boot(&rt, tmp.path(), &TestClock::new(1_000));
        rt.block_on(async {
            publish(&handle, b"x").await;
            for group in ["g", "h", "i"] {
                let (receipt, handed) = leased(handle.take(take(group, "s", 1)).await);
                handle
                    .release(receipt, ids(&handed))
                    .await
                    .expect("release");
            }
            assert_eq!(handle.push_targets().await, Ok(Vec::new()));
            handle
                .configure("h".to_owned(), Some("stream = 's'".to_owned()), None)
                .await
                .expect("configure h");
            handle
                .configure(
                    "g".to_owned(),
                    Some("stream = 's'".to_owned()),
                    Some(Push {
                        url: "https://hooks.example/x".to_owned(),
                        token: Some("t".to_owned()),
                        secret: None,
                    }),
                )
                .await
                .expect("configure g");
            assert_eq!(
                handle.push_targets().await,
                Ok(vec![(
                    "g".to_owned(),
                    Push {
                        url: "https://hooks.example/x".to_owned(),
                        token: Some("t".to_owned()),
                        secret: None,
                    }
                )])
            );
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_header_field_lookup_matches_the_stored_name_case_insensitively() {
        let doc = JsonDoc(serde_json::json!({
            "header": {"content-type": "application/json"}
        }));
        assert_eq!(
            doc.field(&["header", "content-type"]),
            Scalar::Text("application/json")
        );
        assert_eq!(
            doc.field(&["header", "Content-Type"]),
            doc.field(&["header", "content-type"]),
            "the read-case path reads the stored header"
        );
        assert_eq!(
            doc.field(&["header", "CONTENT-TYPE"]),
            Scalar::Text("application/json")
        );
        assert_eq!(doc.field(&["header", "X-Missing"]), Scalar::Null);
    }

    fn numbered(position: u32, n: i64) -> Message {
        Message {
            position,
            id: MessageId::new(1_000, 9, position as u16).expect("id"),
            timing: Timing::default(),
            origin: None,
            headers: Vec::new(),
            value: serde_json::to_vec(&serde_json::json!({ "n": n })).expect("value"),
        }
    }

    fn opened(dir: &Path) -> (tokio::runtime::Runtime, Engine<RealFs>) {
        let rt = runtime();
        let (engine, _handle) = rt
            .block_on(Engine::open(
                RealFs,
                dir,
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        (rt, engine)
    }

    #[test]
    fn an_installed_output_adds_the_entry_to_the_field_index() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let stream = "s".to_owned();
        let messages = [numbered(0, 5), numbered(1, 9)];
        let entry = Fields::build(segment, &stream, &messages, 1);
        let path = tmp.path().join("cmp-7.vdl");
        let file: Arc<dyn FsFile> = Arc::new(RealFs.create(&path).expect("create"));
        let run = Run {
            stream: stream.clone(),
            offset: PAGE,
            len: 10,
            count: 2,
            crc: 0,
            first_id: messages[0].id,
            last_id: messages[1].id,
        };
        engine.index.add(segment, Arc::clone(&file));
        engine.index.insert(
            Address {
                segment,
                position: 0,
            },
            run,
        );
        let output = Output {
            path: path.clone(),
            file,
            len: 100,
            bodies: 20,
            carried: 10,
            written: 100,
            first_ms: 900,
            segments: vec![segment],
            runs: vec![(
                Address {
                    segment,
                    position: 0,
                },
                PAGE,
            )],
            fields: BTreeMap::from([((segment, stream), entry)]),
            parquet: vec![(
                segment,
                tmp.path().join("pq-1-7.parquet"),
                7,
                written(Stats::default()),
            )],
        };
        engine.installed(output);
        let parquet = engine.parquet.get(&segment).expect("parquet");
        assert_eq!(parquet.path, tmp.path().join("pq-1-7.parquet"));
        assert_eq!(parquet.epoch, 7);
        let fields = engine.fields.get(segment, "s").expect("entry");
        assert_eq!(fields.covered_to, 1);
        assert_eq!(
            fields.bound(&["value", "n"]),
            verdandi_core::bounds::Bound::Scalar {
                kind: Kind::Int,
                min: Scalar::Int(5),
                max: Scalar::Int(9)
            }
        );
        engine.check_index();
    }

    #[test]
    fn a_rewrite_without_a_parquet_file_drops_the_old_mapping() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let old_path = tmp.path().join("pq-1-7-0000000000000001.parquet");
        std::fs::write(&old_path, b"old").expect("write old parquet");
        engine.put_parquet(
            segment,
            ParquetFile {
                path: old_path.clone(),
                epoch: 1,
                stats: Stats::default(),
                fields: BTreeMap::new(),
                kinds: BTreeMap::new(),
                bytes: 0,
            },
        );
        let path = tmp.path().join("cmp-0000000000000002.vdl");
        let file: Arc<dyn FsFile> = Arc::new(RealFs.create(&path).expect("create"));
        engine.installed(Output {
            path,
            file,
            len: 0,
            bodies: 0,
            carried: 0,
            written: 0,
            first_ms: 0,
            segments: vec![segment],
            runs: Vec::new(),
            fields: BTreeMap::new(),
            parquet: Vec::new(),
        });
        assert!(!engine.parquet.contains_key(&segment));
        assert!(!old_path.exists());
        engine.check_index();
    }

    #[test]
    fn a_rewrite_with_a_new_parquet_file_replaces_the_mapping() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let old_path = tmp.path().join("pq-1-7-0000000000000001.parquet");
        let new_path = tmp.path().join("pq-1-7-0000000000000002.parquet");
        std::fs::write(&old_path, b"old").expect("write old parquet");
        std::fs::write(&new_path, b"new").expect("write new parquet");
        engine.put_parquet(
            segment,
            ParquetFile {
                path: old_path.clone(),
                epoch: 1,
                stats: Stats::default(),
                fields: BTreeMap::new(),
                kinds: BTreeMap::new(),
                bytes: 0,
            },
        );
        let path = tmp.path().join("cmp-0000000000000002.vdl");
        let file: Arc<dyn FsFile> = Arc::new(RealFs.create(&path).expect("create"));
        engine.installed(Output {
            path,
            file,
            len: 0,
            bodies: 0,
            carried: 0,
            written: 0,
            first_ms: 0,
            segments: vec![segment],
            runs: Vec::new(),
            fields: BTreeMap::new(),
            parquet: vec![(segment, new_path.clone(), 2, written(Stats::default()))],
        });
        let held = engine.parquet.get(&segment).expect("parquet");
        assert_eq!(held.path, new_path);
        assert_eq!(held.epoch, 2);
        assert!(!old_path.exists());
        assert!(new_path.exists());
        engine.check_index();
    }

    fn stats_for(
        stream: &str,
        messages: u64,
        max_id: Option<MessageId>,
        tombstone: Option<MessageId>,
    ) -> Stats {
        Stats {
            streams: BTreeMap::from([(
                stream.to_owned(),
                StreamStats {
                    messages,
                    leaves: BTreeMap::from([(
                        "value.n".to_owned(),
                        LeafStats {
                            present: messages,
                            nulls: 0,
                            types: vec!["number".to_owned()],
                        },
                    )]),
                    max_id: max_id.map(|id| id.to_string()),
                    tombstone: tombstone.map(|id| id.to_string()),
                },
            )]),
        }
    }

    fn written(stats: Stats) -> Written {
        Written {
            stats,
            fields: BTreeMap::new(),
            kinds: BTreeMap::new(),
        }
    }

    fn install_written<F: Fs + Clone>(
        engine: &mut Engine<F>,
        dir: &Path,
        segment: SegmentId,
        written: Written,
    ) -> PathBuf {
        let path = dir.join(format!("pq-listing-{segment}.parquet"));
        std::fs::write(&path, b"abcde").expect("write parquet");
        let file: Arc<dyn FsFile> = Arc::new(RealFs.open(&path).expect("open"));
        engine.installed(Output {
            path: dir.join("cmp-listing.vdl"),
            file,
            len: 0,
            bodies: 0,
            carried: 0,
            written: 0,
            first_ms: 0,
            segments: Vec::new(),
            runs: Vec::new(),
            fields: BTreeMap::new(),
            parquet: vec![(segment, path.clone(), 7, written)],
        });
        path
    }

    fn install_stats(engine: &mut Engine<RealFs>, dir: &Path, segment: SegmentId, stats: Stats) {
        let path = dir.join("cmp-stats.vdl");
        let file: Arc<dyn FsFile> = Arc::new(RealFs.create(&path).expect("create"));
        engine.installed(Output {
            path,
            file,
            len: 0,
            bodies: 0,
            carried: 0,
            written: 0,
            first_ms: 0,
            segments: Vec::new(),
            runs: Vec::new(),
            fields: BTreeMap::new(),
            parquet: vec![(segment, dir.join("pq-stats.parquet"), 1, written(stats))],
        });
    }

    fn parquet_peer(dir: &Path, segment: SegmentId, epoch: u64) -> PathBuf {
        let text = segment.to_string();
        let rows = [Row {
            id: "000000001000-0000000000000009-0000",
            segment: &text,
            stream: "s",
            at_ms: 1_000,
            headers: &[],
            value: b"{\"n\":5}",
        }];
        let mut bytes = Vec::new();
        write(&mut bytes, &rows, epoch, &BTreeMap::new()).expect("write parquet");
        let path = dir.join(format!("pq-{segment}-{epoch:016x}.parquet"));
        let file = RealFs.create(&path).expect("create parquet");
        file.write_at(&bytes, 0).expect("write parquet");
        file.sync_data().expect("sync parquet");
        path
    }

    fn own_segment(
        engine: &mut Engine<RealFs>,
        dir: &Path,
        segment: SegmentId,
        epoch: u64,
    ) -> PathBuf {
        let path = dir.join(format!("cmp-{epoch:016x}.vdl"));
        RealFs.create(&path).expect("create cmp");
        engine.owner.insert(segment, path.clone());
        engine.files.insert(
            path.clone(),
            FileInfo {
                len: 64,
                bodies: 0,
                carried: 0,
                first_ms: 0,
                controls: false,
                sealed: true,
                segments: BTreeSet::from([segment]),
            },
        );
        path
    }

    #[test]
    fn recover_reads_a_real_parquet_file() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let epoch = 8;
        own_segment(&mut engine, tmp.path(), segment, epoch);
        let path = parquet_peer(tmp.path(), segment, epoch);
        engine.recover_parquet();
        let held = engine.parquet.get(&segment).expect("parquet");
        assert_eq!(held.path, path);
        assert_eq!(held.epoch, epoch);
        assert_eq!(
            held.stats.streams.get("s").map(|stream| stream.messages),
            Some(1)
        );
        assert!(engine.dirty.is_empty());
        engine.check_index();
    }

    #[test]
    fn a_recovered_damage_is_dirty_and_not_mapped() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let epoch = 8;
        own_segment(&mut engine, tmp.path(), segment, epoch);
        parquet_peer(tmp.path(), segment, epoch);
        engine.damage.insert(Damage {
            segment,
            start: 0,
            end: 64,
        });
        engine.recover_parquet();
        assert!(!engine.parquet.contains_key(&segment));
        assert!(engine.dirty.contains(&segment));
        engine.check_index();
    }

    #[test]
    fn a_parquet_file_with_a_stale_epoch_is_dirty_and_not_mapped() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        own_segment(&mut engine, tmp.path(), segment, 5);
        parquet_peer(tmp.path(), segment, 9);
        engine.recover_parquet();
        assert!(!engine.parquet.contains_key(&segment));
        assert!(engine.dirty.contains(&segment));
        engine.check_index();
    }

    #[test]
    fn a_missing_parquet_file_makes_the_segment_dirty() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        own_segment(&mut engine, tmp.path(), segment, 5);
        engine.recover_parquet();
        assert!(!engine.parquet.contains_key(&segment));
        assert!(engine.dirty.contains(&segment));
        engine.check_index();
    }

    #[test]
    fn a_stale_parquet_file_is_removed_at_open() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let epoch = 8;
        own_segment(&mut engine, tmp.path(), segment, epoch);
        let valid = parquet_peer(tmp.path(), segment, epoch);
        let stale = parquet_peer(tmp.path(), segment, epoch + 1);
        let temp = tmp.path().join(format!("pq-{segment}-{epoch:016x}.tmp"));
        RealFs.create(&temp).expect("create tmp");
        engine.recover_parquet();
        engine.sweep_parquet();
        assert!(valid.exists(), "the valid parquet file is gone");
        assert!(!stale.exists(), "the stale parquet file stays");
        assert!(!temp.exists(), "the temp file stays");
        engine.check_index();
    }

    #[test]
    fn a_parquet_file_for_a_segment_the_node_does_not_own_is_removed() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 9,
        };
        let path = parquet_peer(tmp.path(), segment, 3);
        engine.recover_parquet();
        engine.sweep_parquet();
        assert!(!path.exists(), "the orphan parquet file stays");
        engine.check_index();
    }

    #[test]
    fn the_duckdb_scratch_is_cleared_at_open() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let root = tmp.path().join("duckdb-scratch");
        std::fs::create_dir_all(root.join("sub")).expect("scratch dirs");
        std::fs::write(root.join("a.tmp"), b"a").expect("a");
        std::fs::write(root.join("sub").join("b.tmp"), b"b").expect("b");
        engine.sweep_parquet();
        assert!(!root.join("a.tmp").exists(), "the scratch file stays");
        assert!(
            !root.join("sub").join("b.tmp").exists(),
            "the nested scratch file stays"
        );
    }

    #[test]
    fn a_tombstone_marks_the_stream_segments_dirty() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        engine.put_parquet(
            segment,
            ParquetFile {
                path: tmp.path().join("pq-1-7.parquet"),
                epoch: 1,
                stats: stats_for("s", 2, None, None),
                fields: BTreeMap::new(),
                kinds: BTreeMap::new(),
                bytes: 0,
            },
        );
        engine.pass_due = false;
        engine.dirty_stream("s");
        assert!(engine.dirty.contains(&segment));
        assert!(engine.pass_due);
        assert!(engine.schema_stats("s").covered.is_empty());
        engine.check_index();
    }

    #[test]
    fn a_deleted_input_drops_the_parquet_mapping() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let path = tmp.path().join("cmp-0000000000000001.vdl");
        engine.put_parquet(
            segment,
            ParquetFile {
                path: tmp.path().join("pq-1-7.parquet"),
                epoch: 1,
                stats: stats_for("s", 2, None, None),
                fields: BTreeMap::new(),
                kinds: BTreeMap::new(),
                bytes: 0,
            },
        );
        engine.dirty.insert(segment);
        engine.deleted(&path, &[segment]);
        assert!(!engine.parquet.contains_key(&segment));
        assert!(!engine.dirty.contains(&segment));
        engine.check_index();
    }

    #[test]
    fn a_leased_segment_is_unlinked_on_release() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let epoch = 8;
        let path = parquet_peer(tmp.path(), segment, epoch);
        let cmp = own_segment(&mut engine, tmp.path(), segment, epoch);
        engine.put_parquet(
            segment,
            ParquetFile {
                path: path.clone(),
                epoch,
                stats: Stats::default(),
                fields: BTreeMap::new(),
                kinds: BTreeMap::new(),
                bytes: 0,
            },
        );
        let token = Arc::new(());
        engine
            .leases
            .entry(segment)
            .or_default()
            .push(Arc::downgrade(&token));
        engine.deleted(&cmp, &[segment]);
        assert!(path.exists(), "the leased parquet file is gone");
        assert!(
            engine.pending.contains_key(&path),
            "the path is not pending"
        );
        drop(token);
        engine.retry_pending();
        assert!(!path.exists(), "the released parquet file stays");
        assert!(engine.pending.is_empty(), "the pending path stays");
        engine.check_index();
    }

    #[test]
    fn two_leases_keep_the_file_until_both_drop() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 7,
        };
        let epoch = 8;
        let path = parquet_peer(tmp.path(), segment, epoch);
        let cmp = own_segment(&mut engine, tmp.path(), segment, epoch);
        engine.put_parquet(
            segment,
            ParquetFile {
                path: path.clone(),
                epoch,
                stats: Stats::default(),
                fields: BTreeMap::new(),
                kinds: BTreeMap::new(),
                bytes: 0,
            },
        );
        let first = Arc::new(());
        let second = Arc::new(());
        engine
            .leases
            .entry(segment)
            .or_default()
            .extend([Arc::downgrade(&first), Arc::downgrade(&second)]);
        engine.deleted(&cmp, &[segment]);
        assert!(path.exists(), "the leased parquet file is gone");
        drop(first);
        engine.retry_pending();
        assert!(path.exists(), "one lease still holds the file");
        drop(second);
        engine.retry_pending();
        assert!(!path.exists(), "the released parquet file stays");
        assert!(engine.pending.is_empty(), "the pending path stays");
        engine.check_index();
    }

    #[test]
    fn schema_stats_sum_the_current_files() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 2,
            seq: 1,
        };
        let newer = MessageId::new(2_000, 1, 2).expect("id");
        install_stats(
            &mut engine,
            tmp.path(),
            segment,
            stats_for("s", 2, Some(newer), None),
        );
        let stats = engine.schema_stats("s");
        assert_eq!(stats.messages, 2);
        assert_eq!(stats.as_of, Some(newer));
        assert!(stats.covered.contains(&segment));
        let leaf = stats.leaves.get("value.n").expect("leaf");
        assert_eq!(leaf.present, 2);
        assert_eq!(leaf.nulls, 0);
        assert_eq!(leaf.types, BTreeSet::from(["number".to_owned()]));
        engine.check_index();
    }

    #[test]
    fn a_segment_without_a_file_is_not_covered() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, engine) = opened(tmp.path());
        assert!(engine.schema_stats("s").covered.is_empty());
    }

    #[test]
    fn a_stale_tombstone_is_not_covered() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 2,
            seq: 2,
        };
        let older = MessageId::new(2_000, 1, 1).expect("id");
        let newer = MessageId::new(2_000, 1, 2).expect("id");
        engine.core.apply(
            Record::Tombstone {
                stream: "s".to_owned(),
                up_to: newer,
            },
            1_000,
        );
        install_stats(
            &mut engine,
            tmp.path(),
            segment,
            stats_for("s", 2, Some(newer), Some(older)),
        );
        let stats = engine.schema_stats("s");
        assert!(stats.covered.is_empty());
        assert_eq!(stats.messages, 0);
        assert_eq!(stats.as_of, None);
        engine.check_index();
    }

    #[test]
    fn a_parquet_listing_has_the_field_map_and_size() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 2,
            seq: 4,
        };
        let max = MessageId::new(2_000, 1, 2).expect("id");
        let path = install_written(
            &mut engine,
            tmp.path(),
            segment,
            Written {
                stats: stats_for("s", 2, Some(max), None),
                fields: BTreeMap::from([("v_0".to_owned(), "value.n".to_owned())]),
                kinds: BTreeMap::from([("v_0".to_owned(), "int64".to_owned())]),
            },
        );
        let files = engine.parquet_files("s");
        assert_eq!(files.len(), 1);
        let info = &files[0];
        assert_eq!(info.segment, segment);
        assert_eq!(info.path, path);
        assert_eq!(info.epoch, 7);
        assert_eq!(info.bytes, 5);
        assert_eq!(info.max_id, Some(max));
        assert_eq!(
            info.fields,
            BTreeMap::from([("v_0".to_owned(), "value.n".to_owned())])
        );
        assert_eq!(
            info.kinds,
            BTreeMap::from([("v_0".to_owned(), "int64".to_owned())])
        );
        engine.check_index();
    }

    #[test]
    fn a_dirty_file_is_not_listed() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 2,
            seq: 5,
        };
        let max = MessageId::new(2_000, 1, 2).expect("id");
        install_written(
            &mut engine,
            tmp.path(),
            segment,
            Written {
                stats: stats_for("s", 2, Some(max), None),
                fields: BTreeMap::from([("v_0".to_owned(), "value.n".to_owned())]),
                kinds: BTreeMap::from([("v_0".to_owned(), "int64".to_owned())]),
            },
        );
        engine.dirty.insert(segment);
        assert!(engine.parquet_files("s").is_empty());
        engine.check_index();
    }

    #[test]
    fn a_stale_stamp_is_not_listed() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 2,
            seq: 6,
        };
        let older = MessageId::new(2_000, 1, 1).expect("id");
        let newer = MessageId::new(2_000, 1, 2).expect("id");
        engine.core.apply(
            Record::Tombstone {
                stream: "s".to_owned(),
                up_to: newer,
            },
            1_000,
        );
        install_written(
            &mut engine,
            tmp.path(),
            segment,
            Written {
                stats: stats_for("s", 2, Some(newer), Some(older)),
                fields: BTreeMap::from([("v_0".to_owned(), "value.n".to_owned())]),
                kinds: BTreeMap::from([("v_0".to_owned(), "int64".to_owned())]),
            },
        );
        assert!(engine.parquet_files("s").is_empty());
        engine.check_index();
    }

    #[test]
    fn the_stream_index_maps_each_stream_to_its_segments() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let a1 = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        let a2 = SegmentId {
            incarnation: 1,
            seq: 2,
        };
        let b1 = SegmentId {
            incarnation: 1,
            seq: 3,
        };
        let b2 = SegmentId {
            incarnation: 1,
            seq: 4,
        };
        for segment in [a1, a2] {
            install_written(
                &mut engine,
                tmp.path(),
                segment,
                written(stats_for("a", 2, None, None)),
            );
        }
        for segment in [b1, b2] {
            install_written(
                &mut engine,
                tmp.path(),
                segment,
                written(stats_for("b", 2, None, None)),
            );
        }
        let listed = |engine: &Engine<RealFs>, stream: &str| -> Vec<SegmentId> {
            engine
                .parquet_files(stream)
                .into_iter()
                .map(|info| info.segment)
                .collect()
        };
        assert_eq!(listed(&engine, "a"), vec![a1, a2]);
        assert_eq!(listed(&engine, "b"), vec![b1, b2]);
        assert_eq!(
            engine.parquet_by_stream.get("a").cloned(),
            Some(BTreeSet::from([a1, a2]))
        );
        engine.take_parquet(&a1);
        assert_eq!(listed(&engine, "a"), vec![a2]);
        assert_eq!(listed(&engine, "b"), vec![b1, b2]);
        assert_eq!(
            engine.parquet_by_stream.get("b").cloned(),
            Some(BTreeSet::from([b1, b2]))
        );
        engine.check_index();
    }

    #[test]
    fn parquet_files_reads_the_stream_index_only() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let indexed = SegmentId {
            incarnation: 2,
            seq: 1,
        };
        let unindexed = SegmentId {
            incarnation: 2,
            seq: 2,
        };
        install_written(
            &mut engine,
            tmp.path(),
            indexed,
            written(stats_for("a", 2, None, None)),
        );
        let path = tmp.path().join("pq-unindexed.parquet");
        std::fs::write(&path, b"abc").expect("write parquet");
        engine.parquet.insert(
            unindexed,
            ParquetFile {
                path,
                epoch: 1,
                stats: stats_for("a", 2, None, None),
                fields: BTreeMap::new(),
                kinds: BTreeMap::new(),
                bytes: 3,
            },
        );
        let listed: Vec<SegmentId> = engine
            .parquet_files("a")
            .into_iter()
            .map(|info| info.segment)
            .collect();
        assert_eq!(listed, vec![indexed]);
        engine.parquet.remove(&unindexed);
        engine.check_index();
    }

    #[derive(Clone)]
    struct CountingFs {
        inner: RealFs,
        counts: Arc<Mutex<BTreeMap<PathBuf, u64>>>,
    }

    impl CountingFs {
        fn new() -> CountingFs {
            CountingFs {
                inner: RealFs,
                counts: Arc::new(Mutex::new(BTreeMap::new())),
            }
        }

        fn count(&self, path: &Path) -> u64 {
            self.counts
                .lock()
                .expect("the exists counter")
                .get(path)
                .copied()
                .unwrap_or(0)
        }
    }

    impl Fs for CountingFs {
        type File = RealFile;

        fn create(&self, path: &Path) -> std::io::Result<RealFile> {
            self.inner.create(path)
        }

        fn open(&self, path: &Path) -> std::io::Result<RealFile> {
            self.inner.open(path)
        }

        fn exists(&self, path: &Path) -> bool {
            *self
                .counts
                .lock()
                .expect("the exists counter")
                .entry(path.to_path_buf())
                .or_default() += 1;
            self.inner.exists(path)
        }

        fn sync_dir(&self, dir: &Path) -> std::io::Result<()> {
            self.inner.sync_dir(dir)
        }

        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.inner.rename(from, to)
        }

        fn remove(&self, path: &Path) -> std::io::Result<()> {
            self.inner.remove(path)
        }

        fn list(&self, dir: &Path) -> std::io::Result<Vec<String>> {
            self.inner.list(dir)
        }

        fn statfs(&self, path: &Path) -> std::io::Result<FsStat> {
            self.inner.statfs(path)
        }
    }

    #[derive(Default)]
    struct GateState {
        armed: bool,
        entered: usize,
    }

    struct ReadGate {
        state: Mutex<GateState>,
        cv: Condvar,
    }

    impl ReadGate {
        fn new() -> Arc<ReadGate> {
            Arc::new(ReadGate {
                state: Mutex::new(GateState::default()),
                cv: Condvar::new(),
            })
        }

        fn arm(&self) {
            let mut state = self.state.lock().expect("the gate lock");
            state.armed = true;
            state.entered = 0;
        }

        fn wait_entered(&self, timeout: Duration) {
            let deadline = Instant::now() + timeout;
            let mut state = self.state.lock().expect("the gate lock");
            while state.entered == 0 {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "the read did not enter the gate");
                state = self.cv.wait_timeout(state, left).expect("the gate wait").0;
            }
        }

        fn release(&self) {
            let mut state = self.state.lock().expect("the gate lock");
            state.armed = false;
            self.cv.notify_all();
        }

        fn enter(&self) {
            let mut state = self.state.lock().expect("the gate lock");
            if state.armed {
                state.entered += 1;
                self.cv.notify_all();
                while state.armed {
                    state = self.cv.wait(state).expect("the gate wait");
                }
            }
        }
    }

    #[derive(Clone)]
    struct GatedFs {
        inner: RealFs,
        gate: Arc<ReadGate>,
        fail_write: Arc<AtomicBool>,
    }

    impl GatedFs {
        fn new() -> (GatedFs, Arc<ReadGate>) {
            let gate = ReadGate::new();
            (
                GatedFs {
                    inner: RealFs,
                    gate: Arc::clone(&gate),
                    fail_write: Arc::new(AtomicBool::new(false)),
                },
                gate,
            )
        }

        fn fail_writes(&self) {
            self.fail_write.store(true, Ordering::SeqCst);
        }
    }

    struct GatedFile {
        inner: RealFile,
        gate: Arc<ReadGate>,
        fail_write: Arc<AtomicBool>,
    }

    impl FsFile for GatedFile {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
            self.gate.enter();
            self.inner.read_at(buf, offset)
        }

        fn write_at(&self, buf: &[u8], offset: u64) -> std::io::Result<()> {
            if self.fail_write.load(Ordering::SeqCst) {
                return Err(std::io::Error::other("injected write failure"));
            }
            self.inner.write_at(buf, offset)
        }

        fn allocate(&self, len: u64) -> std::io::Result<()> {
            self.inner.allocate(len)
        }

        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.inner.set_len(len)
        }

        fn sync_data(&self) -> std::io::Result<()> {
            self.inner.sync_data()
        }

        fn size(&self) -> std::io::Result<u64> {
            self.inner.size()
        }
    }

    impl Fs for GatedFs {
        type File = GatedFile;

        fn create(&self, path: &Path) -> std::io::Result<GatedFile> {
            self.inner.create(path).map(|inner| GatedFile {
                inner,
                gate: Arc::clone(&self.gate),
                fail_write: Arc::clone(&self.fail_write),
            })
        }

        fn open(&self, path: &Path) -> std::io::Result<GatedFile> {
            self.inner.open(path).map(|inner| GatedFile {
                inner,
                gate: Arc::clone(&self.gate),
                fail_write: Arc::clone(&self.fail_write),
            })
        }

        fn exists(&self, path: &Path) -> bool {
            self.inner.exists(path)
        }

        fn sync_dir(&self, dir: &Path) -> std::io::Result<()> {
            self.inner.sync_dir(dir)
        }

        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.inner.rename(from, to)
        }

        fn remove(&self, path: &Path) -> std::io::Result<()> {
            self.inner.remove(path)
        }

        fn list(&self, dir: &Path) -> std::io::Result<Vec<String>> {
            self.inner.list(dir)
        }

        fn statfs(&self, path: &Path) -> std::io::Result<FsStat> {
            self.inner.statfs(path)
        }
    }

    #[derive(Clone)]
    struct ReadCounterFs {
        inner: RealFs,
        enabled: Arc<AtomicBool>,
        reads: Arc<AtomicU64>,
    }

    impl ReadCounterFs {
        fn new() -> ReadCounterFs {
            ReadCounterFs {
                inner: RealFs,
                enabled: Arc::new(AtomicBool::new(false)),
                reads: Arc::new(AtomicU64::new(0)),
            }
        }

        fn enable(&self) {
            self.enabled.store(true, Ordering::SeqCst);
        }

        fn reads(&self) -> u64 {
            self.reads.load(Ordering::SeqCst)
        }
    }

    struct CountedFile {
        inner: RealFile,
        enabled: Arc<AtomicBool>,
        reads: Arc<AtomicU64>,
    }

    impl FsFile for CountedFile {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
            if self.enabled.load(Ordering::SeqCst) {
                self.reads.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.read_at(buf, offset)
        }

        fn write_at(&self, buf: &[u8], offset: u64) -> std::io::Result<()> {
            self.inner.write_at(buf, offset)
        }

        fn allocate(&self, len: u64) -> std::io::Result<()> {
            self.inner.allocate(len)
        }

        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.inner.set_len(len)
        }

        fn sync_data(&self) -> std::io::Result<()> {
            self.inner.sync_data()
        }

        fn size(&self) -> std::io::Result<u64> {
            self.inner.size()
        }
    }

    impl Fs for ReadCounterFs {
        type File = CountedFile;

        fn create(&self, path: &Path) -> std::io::Result<CountedFile> {
            self.inner.create(path).map(|inner| CountedFile {
                inner,
                enabled: Arc::clone(&self.enabled),
                reads: Arc::clone(&self.reads),
            })
        }

        fn open(&self, path: &Path) -> std::io::Result<CountedFile> {
            self.inner.open(path).map(|inner| CountedFile {
                inner,
                enabled: Arc::clone(&self.enabled),
                reads: Arc::clone(&self.reads),
            })
        }

        fn exists(&self, path: &Path) -> bool {
            self.inner.exists(path)
        }

        fn sync_dir(&self, dir: &Path) -> std::io::Result<()> {
            self.inner.sync_dir(dir)
        }

        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.inner.rename(from, to)
        }

        fn remove(&self, path: &Path) -> std::io::Result<()> {
            self.inner.remove(path)
        }

        fn list(&self, dir: &Path) -> std::io::Result<Vec<String>> {
            self.inner.list(dir)
        }

        fn statfs(&self, path: &Path) -> std::io::Result<FsStat> {
            self.inner.statfs(path)
        }
    }

    #[test]
    fn parquet_files_many_stats_each_path_once() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let fs = CountingFs::new();
        let (mut engine, handle) = rt
            .block_on(Engine::open(
                fs.clone(),
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        let mapped = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        let mut stats = stats_for("a", 2, None, None);
        stats.streams.insert(
            "b".to_owned(),
            StreamStats {
                messages: 3,
                leaves: BTreeMap::from([(
                    "value.n".to_owned(),
                    LeafStats {
                        present: 3,
                        nulls: 0,
                        types: vec!["number".to_owned()],
                    },
                )]),
                max_id: None,
                tombstone: None,
            },
        );
        let path = install_written(&mut engine, tmp.path(), mapped, written(stats));
        let task = rt.spawn(engine.run());
        rt.block_on(async {
            let many = handle
                .parquet_files_many(vec!["a".to_owned(), "b".to_owned()])
                .await
                .expect("many");
            assert_eq!(many.get("a").map(Vec::len), Some(1));
            assert_eq!(many.get("b").map(Vec::len), Some(1));
        });
        assert_eq!(fs.count(&path), 1);
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn parquet_files_many_matches_the_single_calls() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (mut engine, handle) = rt
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        let mapped = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        install_written(
            &mut engine,
            tmp.path(),
            mapped,
            written(stats_for("a", 2, None, None)),
        );
        let task = rt.spawn(engine.run());
        rt.block_on(async {
            let many = handle
                .parquet_files_many(vec!["a".to_owned(), "b".to_owned(), "a".to_owned()])
                .await
                .expect("many");
            let mut single = BTreeMap::new();
            for stream in ["a", "b"] {
                single.insert(
                    stream.to_owned(),
                    handle.parquet_files(stream).await.expect("single"),
                );
            }
            assert_eq!(many, single);
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn a_repair_into_a_segment_drops_its_field_entry() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 2,
            seq: 3,
        };
        let stream = "s".to_owned();
        engine.fields.insert(
            segment,
            stream.clone(),
            Fields::build(segment, &stream, &[numbered(0, 1)], 0),
        );
        assert!(engine.fields.get(segment, "s").is_some());
        let messages = [numbered(0, 1), numbered(1, 2)];
        let (body, _) = records::encode(&[("s", &messages[..])], &[]);
        let offset = PAGE;
        let header = BlockHeader {
            segment,
            offset,
            epoch: 0,
            compaction_version: 0,
            commit_ms: 1_000,
        };
        let bytes = encode_block(&header, &body);
        let path = tmp.path().join(segment_file_name(segment));
        let file: Arc<dyn FsFile> = Arc::new(RealFs.create(&path).expect("create"));
        let (landed, task) = rt.block_on(async {
            let first = bytes.clone();
            let landed = tokio::task::spawn_blocking(move || -> (std::io::Result<()>, Vec<u8>) {
                (Ok(()), first)
            });
            let task = tokio::task::spawn_blocking(move || -> (std::io::Result<()>, Vec<u8>) {
                (Ok(()), bytes)
            });
            (landed.await, task)
        });
        let flight = Replicating {
            segment,
            offset,
            path: path.clone(),
            file,
            task,
        };
        engine.replicated(flight, landed).expect("replicated");
        assert!(
            engine
                .index
                .locate(Address {
                    segment,
                    position: 0
                })
                .is_some()
        );
        assert!(engine.fields.get(segment, "s").is_none());
    }

    #[test]
    fn deleting_a_segment_drops_its_field_entry() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let segment = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        engine.fields.insert(
            segment,
            "s".to_owned(),
            Fields::build(segment, "s", &[numbered(0, 1)], 0),
        );
        assert!(engine.fields.get(segment, "s").is_some());
        engine.drop_segment(segment);
        assert!(engine.fields.get(segment, "s").is_none());
    }

    #[test]
    fn an_eviction_with_a_tiny_limit_drops_the_oldest_segment_by_owner_first_ms() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (_rt, mut engine) = opened(tmp.path());
        let old = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        let new = SegmentId {
            incarnation: 1,
            seq: 2,
        };
        for (segment, ms) in [(old, 100u64), (new, 200)] {
            let path = tmp.path().join(format!("cmp-{ms:016x}.vdl"));
            engine.files.insert(
                path.clone(),
                FileInfo {
                    len: 0,
                    bodies: 0,
                    carried: 0,
                    first_ms: ms,
                    controls: false,
                    sealed: true,
                    segments: BTreeSet::new(),
                },
            );
            engine.owner.insert(segment, path);
        }
        engine.fields.insert(
            old,
            "s".to_owned(),
            Fields::build(old, "s", &[numbered(0, 1)], 0),
        );
        let limit = engine.fields.len_bytes();
        engine.fields.insert(
            new,
            "s".to_owned(),
            Fields::build(new, "s", &[numbered(0, 1)], 0),
        );
        engine.evict_fields(limit);
        assert!(engine.fields.get(old, "s").is_none());
        assert!(engine.fields.get(new, "s").is_some());
    }

    fn install(
        engine: &mut Engine<RealFs>,
        dir: &Path,
        stream: &str,
        segment: SegmentId,
        first_id: MessageId,
        count: u32,
        position: u32,
    ) -> Address {
        let start = Address { segment, position };
        let file: Arc<dyn FsFile> = Arc::new(
            RealFs
                .create(&dir.join(segment_file_name(segment)))
                .expect("create"),
        );
        engine.index.add(segment, Arc::clone(&file));
        engine.index.insert(
            start,
            Run {
                stream: stream.to_owned(),
                offset: PAGE,
                len: 16,
                count,
                crc: 0,
                first_id,
                last_id: nth_id(first_id, count - 1).expect("id"),
            },
        );
        engine.core.apply(
            Record::Messages {
                stream: stream.to_owned(),
                segment,
                first_position: position,
                first_id,
                count,
                timing: Vec::new(),
            },
            first_id.ms(),
        );
        start
    }

    fn cover(engine: &mut Engine<RealFs>, segment: SegmentId, stream: &str, n: i64, to: u32) {
        let messages = [numbered(0, n), numbered(1, n)];
        engine.fields.insert(
            segment,
            stream.to_owned(),
            Fields::build(segment, stream, &messages, to),
        );
    }

    async fn all(engine: &mut Engine<RealFs>, batch: usize) -> Candidates {
        engine
            .candidates(vec!["s".to_owned()], 0, u64::MAX, None, None, batch)
            .await
            .expect("candidates")
    }

    #[test]
    fn a_tombstoned_stream_returns_nothing_and_a_partial_tombstone_keeps_its_run() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let head = MessageId::new(1_000, 1, 0).expect("id");
        install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            head,
            2,
            0,
        );
        let partial = install(
            &mut engine,
            tmp.path(),
            "t",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            head,
            2,
            0,
        );
        engine.core.apply(
            Record::Tombstone {
                stream: "s".to_owned(),
                up_to: nth_id(head, 1).expect("id"),
            },
            1_000,
        );
        engine.core.apply(
            Record::Tombstone {
                stream: "t".to_owned(),
                up_to: head,
            },
            1_000,
        );
        let found = rt
            .block_on(engine.candidates(
                vec!["s".to_owned(), "t".to_owned()],
                0,
                u64::MAX,
                None,
                None,
                10,
            ))
            .expect("candidates");
        assert_eq!(found.runs.len(), 1, "the whole tombstone holds nothing");
        assert_eq!(found.runs[0].start, partial);
        assert!(found.uncovered.is_empty());
        assert_eq!(found.next, None);
    }

    #[test]
    fn two_incarnations_with_equal_ms_and_counter_are_both_candidates() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let old = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        let new = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 2,
                seq: 1,
            },
            MessageId::new(1_000, 2, 0).expect("id"),
            1,
            0,
        );
        let found = rt.block_on(all(&mut engine, 10));
        let segments: Vec<SegmentId> = found.runs.iter().map(|l| l.start.segment).collect();
        assert_eq!(segments, [old.segment, new.segment]);
    }

    #[test]
    fn a_run_above_covered_to_is_a_candidate_when_stale_bounds_would_prune_it() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let start = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            2,
            5,
        );
        cover(&mut engine, start.segment, "s", 5, 0);
        let filter = Some(Filter::parse("value.n = 9").expect("filter"));
        let found = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, filter, None, 10))
            .expect("candidates");
        assert_eq!(found.runs.len(), 1);
        assert_eq!(found.runs[0].start, start);
    }

    #[test]
    fn a_run_with_definitely_false_bounds_is_skipped() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let start = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            2,
            0,
        );
        cover(&mut engine, start.segment, "s", 5, 1);
        let stale = Some(Filter::parse("value.n = 9").expect("filter"));
        let found = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, stale, None, 10))
            .expect("candidates");
        assert!(found.runs.is_empty());
        let fresh = Some(Filter::parse("value.n = 5").expect("filter"));
        let found = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, fresh, None, 10))
            .expect("candidates");
        assert_eq!(found.runs.len(), 1);
        assert_eq!(found.runs[0].start, start);
    }

    #[test]
    fn a_run_dropped_between_calls_is_uncovered_and_never_read() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let first = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        let second = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        let one = rt.block_on(all(&mut engine, 1));
        assert_eq!(one.runs.len(), 1);
        assert_eq!(one.runs[0].start, first);
        assert_eq!(one.next.map(|c| (c.slot, c.at)), Some((0, first)));
        engine.index.remove(second);
        let cursor = one.next.map(|c| WalkCursor { walk: 0, ..c });
        let two = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, cursor, 10))
            .expect("candidates");
        assert!(two.runs.is_empty(), "the dropped run is not read");
        assert_eq!(two.uncovered, vec![second.segment]);
        assert_eq!(two.next, None);
    }

    #[test]
    fn the_batch_cap_holds_and_the_next_cursor_continues_where_it_stopped() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let first = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        let second = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        let third = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 3,
            },
            MessageId::new(3_000, 1, 0).expect("id"),
            1,
            0,
        );
        let one = rt.block_on(all(&mut engine, 2));
        let starts: Vec<Address> = one.runs.iter().map(|l| l.start).collect();
        assert_eq!(starts, [first, second]);
        assert_eq!(one.next.map(|c| (c.slot, c.at)), Some((0, second)));
        let two = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, one.next, 2))
            .expect("candidates");
        let starts: Vec<Address> = two.runs.iter().map(|l| l.start).collect();
        assert_eq!(starts, [third]);
        assert_eq!(two.next, None);
    }

    #[test]
    fn a_tombstone_between_batches_does_not_remove_the_walks_remaining_runs() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let first = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        let second = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        let one = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, None, 1))
            .expect("candidates");
        assert_eq!(one.runs.len(), 1);
        assert_eq!(one.runs[0].start, first);
        engine.core.apply(
            Record::Tombstone {
                stream: "s".to_owned(),
                up_to: MessageId::new(2_000, 1, 0).expect("id"),
            },
            2_000,
        );
        let two = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, one.next, 1))
            .expect("candidates");
        assert_eq!(two.runs.len(), 1, "the walk keeps its own snapshot");
        assert_eq!(two.runs[0].start, second);
        assert_eq!(two.next, None);
    }

    #[test]
    fn a_fresh_walk_after_a_tombstone_returns_no_runs() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        engine.core.apply(
            Record::Tombstone {
                stream: "s".to_owned(),
                up_to: MessageId::new(2_000, 1, 0).expect("id"),
            },
            2_000,
        );
        let found = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, None, 1))
            .expect("candidates");
        assert!(found.runs.is_empty());
        assert!(found.uncovered.is_empty());
        assert_eq!(found.next, None);
    }

    #[test]
    fn an_unknown_walk_id_resumes_and_answers() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let first = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        let second = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        let third = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 3,
            },
            MessageId::new(3_000, 1, 0).expect("id"),
            1,
            0,
        );
        let one = rt.block_on(all(&mut engine, 1));
        assert_eq!(one.runs[0].start, first);
        let next = one.next.expect("a cursor");
        let found = rt
            .block_on(engine.candidates(
                vec!["s".to_owned()],
                0,
                u64::MAX,
                None,
                Some(WalkCursor { walk: 9999, ..next }),
                1,
            ))
            .expect("candidates");
        assert_eq!(found.runs.len(), 1);
        assert_eq!(found.runs[0].start, second);
        let next = found.next.expect("a fresh walk");
        assert_ne!(next.walk, 0);
        let last = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, Some(next), 1))
            .expect("candidates");
        assert_eq!(last.runs.len(), 1);
        assert_eq!(last.runs[0].start, third);
        assert_eq!(last.next, None);
    }

    #[test]
    fn a_rebuilt_walk_skips_the_slots_the_cursor_passed() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let first = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        let second = install(
            &mut engine,
            tmp.path(),
            "t",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        let third = install(
            &mut engine,
            tmp.path(),
            "u",
            SegmentId {
                incarnation: 1,
                seq: 3,
            },
            MessageId::new(3_000, 1, 0).expect("id"),
            1,
            0,
        );
        let streams = vec!["s".to_owned(), "t".to_owned(), "u".to_owned()];
        let one = rt
            .block_on(engine.candidates(streams.clone(), 0, u64::MAX, None, None, 2))
            .expect("candidates");
        let starts: Vec<Address> = one.runs.iter().map(|l| l.start).collect();
        assert_eq!(starts, [first, second]);
        let next = one.next.expect("a cursor");
        assert_eq!(next.slot, 1);
        let found = rt
            .block_on(engine.candidates(
                streams,
                0,
                u64::MAX,
                None,
                Some(WalkCursor { walk: 9999, ..next }),
                2,
            ))
            .expect("candidates");
        let starts: Vec<Address> = found.runs.iter().map(|l| l.start).collect();
        assert_eq!(starts, [third]);
        assert_eq!(found.next, None);
    }

    #[test]
    fn a_rebuilt_walk_resumes_by_message_id_when_its_run_was_dropped() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let first_id = MessageId::new(1_000, 1, 0).expect("id");
        let second_id = MessageId::new(2_000, 1, 0).expect("id");
        let first = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 10,
            },
            first_id,
            1,
            0,
        );
        let second = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            second_id,
            1,
            0,
        );
        let one = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, None, 1))
            .expect("candidates");
        assert_eq!(one.runs.len(), 1);
        assert_eq!(one.runs[0].start, first);
        let next = one.next.expect("a cursor");
        assert_eq!(next.id, first_id);
        engine.core.drop_run(first);
        engine.index.remove(first);
        let two = rt
            .block_on(engine.candidates(
                vec!["s".to_owned()],
                0,
                u64::MAX,
                None,
                Some(WalkCursor { walk: 9999, ..next }),
                1,
            ))
            .expect("candidates");
        assert_eq!(two.runs.len(), 1);
        assert_eq!(two.runs[0].start, second);
        assert_eq!(two.next, None);
    }

    #[test]
    fn an_uncovered_run_is_not_reported_again_on_the_next_batch() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let first = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        let second = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        let third = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 3,
            },
            MessageId::new(3_000, 1, 0).expect("id"),
            1,
            0,
        );
        engine.index.remove(second);
        let one = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, None, 1))
            .expect("candidates");
        assert_eq!(one.runs.len(), 1);
        assert_eq!(one.runs[0].start, first);
        assert_eq!(one.uncovered, vec![second.segment]);
        assert!(one.next.is_some());
        let two = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, one.next, 1))
            .expect("candidates");
        assert_eq!(two.runs.len(), 1);
        assert_eq!(two.runs[0].start, third);
        assert!(
            two.uncovered.is_empty(),
            "the second segment was already reported: {:?}",
            two.uncovered
        );
        assert!(two.next.is_none());
    }

    #[test]
    fn a_millisecond_range_includes_a_run_that_starts_before_since_and_ends_after_it() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let start = install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(999, 1, u16::MAX - 5).expect("id"),
            200_000,
            0,
        );
        let straddle = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 1_000, 2_000, None, None, 10))
            .expect("candidates");
        assert_eq!(straddle.runs.len(), 1);
        assert_eq!(straddle.runs[0].start, start);
        let after = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 2_000, 2_999, None, None, 10))
            .expect("candidates");
        assert!(after.runs.is_empty());
        let before = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 100, 500, None, None, 10))
            .expect("candidates");
        assert!(before.runs.is_empty());
    }

    #[test]
    fn an_invalid_stream_name_is_refused() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let (rt, mut engine) = opened(tmp.path());
        let refused = rt.block_on(engine.candidates(
            vec!["bad name".to_owned()],
            0,
            u64::MAX,
            None,
            None,
            10,
        ));
        assert!(matches!(refused, Err(Error::BadName)));
    }

    #[test]
    fn the_candidates_command_returns_the_same_runs_as_the_direct_call() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (mut engine, handle) = rt
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            MessageId::new(1_000, 1, 0).expect("id"),
            1,
            0,
        );
        install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            MessageId::new(2_000, 1, 0).expect("id"),
            1,
            0,
        );
        let direct = rt
            .block_on(engine.candidates(vec!["s".to_owned()], 0, u64::MAX, None, None, 1))
            .expect("candidates");
        let task = rt.spawn(engine.run());
        let via_handle = rt
            .block_on(handle.candidates(vec!["s".to_owned()], 0, u64::MAX, None, None, 1))
            .expect("candidates");
        let starts =
            |found: &Candidates| -> Vec<Address> { found.runs.iter().map(|l| l.start).collect() };
        assert_eq!(starts(&direct), starts(&via_handle));
        assert_eq!(
            direct.next.map(|c| (c.slot, c.at)),
            via_handle.next.map(|c| (c.slot, c.at))
        );
        assert_eq!(direct.uncovered, via_handle.uncovered);
        assert_eq!(direct.tombstones, via_handle.tombstones);
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn the_candidates_command_reports_the_tombstones_of_its_streams() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (mut engine, handle) = rt
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        let head = MessageId::new(1_000, 1, 0).expect("id");
        install(
            &mut engine,
            tmp.path(),
            "s",
            SegmentId {
                incarnation: 1,
                seq: 1,
            },
            head,
            2,
            0,
        );
        install(
            &mut engine,
            tmp.path(),
            "t",
            SegmentId {
                incarnation: 1,
                seq: 2,
            },
            head,
            2,
            0,
        );
        engine.core.apply(
            Record::Tombstone {
                stream: "s".to_owned(),
                up_to: head,
            },
            1_000,
        );
        let task = rt.spawn(engine.run());
        let both = rt
            .block_on(handle.candidates(
                vec!["s".to_owned(), "t".to_owned()],
                0,
                u64::MAX,
                None,
                None,
                10,
            ))
            .expect("candidates");
        assert_eq!(both.runs.len(), 2, "a partial tombstone keeps its run");
        assert_eq!(both.tombstones, BTreeMap::from([("s".to_owned(), head)]));
        let none = rt
            .block_on(handle.candidates(vec!["t".to_owned()], 0, u64::MAX, None, None, 10))
            .expect("candidates");
        assert_eq!(none.runs.len(), 1);
        assert!(none.tombstones.is_empty());
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn the_streams_command_lists_a_published_stream() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (engine, handle) = rt
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        let task = rt.spawn(engine.run());
        rt.block_on(async {
            let message = NewMessage {
                stream: "s".to_owned(),
                headers: Vec::new(),
                value: b"line".to_vec(),
                timing: Timing::default(),
            };
            handle.publish(vec![message], None).await.expect("publish");
            let streams = handle.streams().await.expect("streams");
            assert_eq!(streams, vec!["s".to_owned()]);
        });
        stop(&rt, handle, task).expect("clean stop");
    }

    #[test]
    fn settling_counts_a_held_write_and_returns_to_zero() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = runtime();
        let (mut engine, handle) = rt
            .block_on(Engine::open(
                RealFs,
                tmp.path(),
                Arc::new(TestClock::new(1_000)),
                Box::new(OsRandom),
            ))
            .expect("open");
        let segment = SegmentId {
            incarnation: 1,
            seq: 1,
        };
        engine.unconfirmed.insert((segment, 0), Vec::new());
        let task = rt.spawn(engine.run());
        rt.block_on(async {
            assert_eq!(handle.settling().await, Ok(1), "a write is held");
            handle.confirm(segment, 0, 1).await.expect("confirm");
            assert_eq!(handle.settling().await, Ok(0), "the write is confirmed");
        });
        stop(&rt, handle, task).expect("clean stop");
    }
}
