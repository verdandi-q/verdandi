use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};

use tokio::sync::{mpsc as channel, oneshot};
use verdandi_core::ids::{Address, MessageId, SegmentId};
use verdandi_query::writer::{self, Row, Written};

use crate::block::{
    BLOCK_HEADER_LEN, BlockHeader, FILE_HEADER_LEN, FileHeader, FileKind, encode_block,
};
use crate::fields::{Fields, StreamFields};
use crate::fs::{Fs, FsFile};
use crate::log::{fits, next_offset};
use crate::records::{self, Control, Message, RunEntry};
use crate::recovery::{Expect, expect_for, temp_name, walk};

pub const COMPACT_FREE: u64 = 192 << 20;
const NICE: i32 = 10;

pub(crate) struct Input {
    pub(crate) path: PathBuf,
    pub(crate) segments: BTreeSet<SegmentId>,
    pub(crate) pinned: BTreeSet<SegmentId>,
    pub(crate) recheck: bool,
    pub(crate) force: bool,
}

pub(crate) struct Job {
    pub(crate) inputs: Vec<Input>,
    pub(crate) build: BTreeSet<SegmentId>,
}

pub(crate) struct Scanned {
    pub(crate) segment: SegmentId,
    pub(crate) commit_ms: u64,
    pub(crate) runs: Vec<u32>,
    pub(crate) controls: Vec<Control>,
    pub(crate) streams: BTreeSet<String>,
}

pub(crate) struct Keep {
    pub(crate) runs: Vec<bool>,
    pub(crate) controls: Vec<Control>,
    pub(crate) tombstones: BTreeMap<String, MessageId>,
}

pub(crate) struct Output {
    pub(crate) path: PathBuf,
    pub(crate) file: Arc<dyn FsFile>,
    pub(crate) len: u64,
    pub(crate) bodies: u64,
    pub(crate) carried: u64,
    pub(crate) written: u64,
    pub(crate) first_ms: u64,
    pub(crate) segments: Vec<SegmentId>,
    pub(crate) runs: Vec<(Address, u64)>,
    pub(crate) fields: BTreeMap<(SegmentId, String), StreamFields>,
    pub(crate) parquet: Vec<(SegmentId, PathBuf, u64, Written)>,
}

pub(crate) enum Report {
    Ask(Vec<Scanned>, oneshot::Sender<Vec<Keep>>),
    Damaged(Vec<(Vec<SegmentId>, Range<u64>)>, oneshot::Sender<bool>),
    Output(Output),
    Deleted(PathBuf, Vec<SegmentId>),
    Failed,
    Done,
}

pub(crate) struct Compactor {
    jobs: Option<mpsc::Sender<Job>>,
    pub(crate) reports: channel::UnboundedReceiver<Report>,
    thread: Option<JoinHandle<()>>,
}

impl Compactor {
    pub(crate) fn start<F: Fs>(fs: F, dir: PathBuf, epochs: Arc<AtomicU64>) -> io::Result<Self> {
        let (jobs, rx) = mpsc::channel::<Job>();
        let (tx, reports) = channel::unbounded_channel();
        let (niced_tx, niced) = mpsc::channel();
        let thread = thread::spawn(move || {
            let result = rustix::process::setpriority_process(Some(rustix::thread::gettid()), NICE);
            let ok = result.is_ok();
            niced_tx.send(result).ok();
            if !ok {
                return;
            }
            let pass = Pass {
                fs,
                dir,
                epochs,
                tx,
            };
            for job in rx {
                pass.run(&job);
            }
        });
        niced
            .recv()
            .map_err(|_| io::Error::other("the compaction thread stopped at start"))??;
        Ok(Self {
            jobs: Some(jobs),
            reports,
            thread: Some(thread),
        })
    }

    pub(crate) fn send(&self, job: Job) -> bool {
        self.jobs.as_ref().is_some_and(|j| j.send(job).is_ok())
    }

    pub(crate) async fn close(mut self) {
        self.jobs = None;
        while self.reports.recv().await.is_some() {}
        if let Some(thread) = self.thread.take()
            && let Err(panic) = thread.join()
        {
            std::panic::resume_unwind(panic);
        }
    }
}

type Moves = Vec<(Address, u64)>;
type Copies = Vec<(SegmentId, Vec<Moved>)>;
type Groups = BTreeMap<(SegmentId, String), Option<(Vec<Message>, u32)>>;

struct Moved {
    header: BlockHeader,
    body: Vec<u8>,
    entries: Vec<RunEntry>,
    positions: Vec<u32>,
    tombstones: BTreeMap<String, MessageId>,
}

enum Stop {
    Skip,
    Failed,
    Gone,
}

#[derive(Default)]
struct Out {
    end: u64,
    segments: Copies,
}

fn end_after(mut end: u64, segments: &[(SegmentId, Vec<Moved>)]) -> Option<u64> {
    for copy in segments.iter().flat_map(|(_, copies)| copies) {
        let total = (BLOCK_HEADER_LEN + copy.body.len()) as u64;
        if !fits(end, total) {
            return None;
        }
        end = next_offset(end) + total;
    }
    Some(end)
}

fn full(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}

struct Sink<'a, F> {
    file: &'a F,
    offset: u64,
}

impl<F: FsFile> Write for Sink<'_, F> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file.write_at(buf, self.offset)?;
        self.offset += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn fields_of(segments: &[(SegmentId, Vec<Moved>)]) -> BTreeMap<(SegmentId, String), StreamFields> {
    let mut groups: Groups = BTreeMap::new();
    for (segment, copies) in segments {
        for copy in copies {
            let Ok(body) = records::decode(&copy.body) else {
                for entry in &copy.entries {
                    groups.insert((*segment, entry.stream.clone()), None);
                }
                continue;
            };
            for ((entry, bytes), position) in body.runs.iter().zip(&copy.positions) {
                let key = (*segment, entry.stream.clone());
                let Ok(messages) = records::decode_run(bytes, entry.count) else {
                    groups.insert(key, None);
                    continue;
                };
                match groups.get_mut(&key) {
                    Some(Some(group)) => {
                        group.0.extend(messages);
                        group.1 = group.1.max(*position);
                    }
                    Some(None) => {}
                    None => {
                        groups.insert(key, Some((messages, *position)));
                    }
                }
            }
        }
    }
    groups
        .into_iter()
        .filter_map(|((segment, stream), group)| {
            let (messages, covered_to) = group?;
            Some((
                (segment, stream.clone()),
                Fields::build(segment, &stream, &messages, covered_to),
            ))
        })
        .collect()
}

struct Pass<F: Fs> {
    fs: F,
    dir: PathBuf,
    epochs: Arc<AtomicU64>,
    tx: channel::UnboundedSender<Report>,
}

impl<F: Fs> Pass<F> {
    fn report(&self, report: Report) -> Result<(), Stop> {
        self.tx.send(report).map_err(|_| Stop::Gone)
    }

    fn run(&self, job: &Job) {
        let report = match self.compact(job) {
            Ok(()) | Err(Stop::Skip) => Report::Done,
            Err(Stop::Failed) => Report::Failed,
            Err(Stop::Gone) => return,
        };
        self.tx.send(report).ok();
    }

    fn compact(&self, job: &Job) -> Result<(), Stop> {
        let mut out = Out {
            end: FILE_HEADER_LEN as u64,
            segments: Vec::new(),
        };
        let mut waiting: Vec<(&Input, Vec<SegmentId>)> = Vec::new();
        let mut done: Vec<(&Input, Vec<SegmentId>)> = Vec::new();
        let mut plain: Vec<(&Input, Vec<SegmentId>)> = Vec::new();
        let mut room = true;
        for input in &job.inputs {
            let scanned = match self.scan(input) {
                Ok(Some(scanned)) => scanned,
                Ok(None) | Err(Stop::Skip) => continue,
                Err(stop) => return Err(stop),
            };
            let (empty, copies): (Copies, Copies) =
                scanned.into_iter().partition(|(_, c)| c.is_empty());
            let gone: Vec<SegmentId> = empty.into_iter().map(|(s, _)| s).collect();
            if gone.iter().any(|s| input.pinned.contains(s)) {
                continue;
            }
            if copies.is_empty() {
                plain.push((input, gone));
                continue;
            }
            if !room {
                continue;
            }
            if end_after(out.end, &copies).is_none() {
                self.delete(std::mem::take(&mut plain))?;
                if self.flush(&mut out, &job.build)? {
                    done.append(&mut waiting);
                } else {
                    waiting.clear();
                    room = false;
                    continue;
                }
            }
            if let Some(end) = end_after(out.end, &copies) {
                out.end = end;
                out.segments.extend(copies);
                waiting.push((input, gone));
            }
        }
        self.delete(plain)?;
        if room && self.flush(&mut out, &job.build)? {
            done.append(&mut waiting);
        }
        self.delete(done)
    }

    fn delete(&self, inputs: Vec<(&Input, Vec<SegmentId>)>) -> Result<(), Stop> {
        for (input, _) in &inputs {
            self.fs.remove(&input.path).map_err(|_| Stop::Failed)?;
        }
        if !inputs.is_empty() {
            self.fs.sync_dir(&self.dir).map_err(|_| Stop::Failed)?;
        }
        for (input, lost) in inputs {
            self.report(Report::Deleted(input.path.clone(), lost))?;
        }
        Ok(())
    }

    fn scan(&self, input: &Input) -> Result<Option<Copies>, Stop> {
        let expect = input
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(expect_for)
            .ok_or(Stop::Failed)?;
        let file = self.fs.open(&input.path).map_err(|_| Stop::Skip)?;
        let len = file.size().map_err(|_| Stop::Skip)?;
        let mut data = vec![0; len as usize];
        file.read_at(&mut data, 0).map_err(|_| Stop::Skip)?;
        let walked = walk(&data, &expect).map_err(|_| Stop::Failed)?;
        let mut damaged: Vec<(Vec<SegmentId>, Range<u64>)> = walked
            .damaged
            .iter()
            .map(|range| {
                let named: Vec<SegmentId> = match &expect {
                    Expect::Segment(segment) => vec![*segment],
                    Expect::Any => input.segments.iter().copied().collect(),
                };
                (
                    named
                        .into_iter()
                        .filter(|s| input.segments.contains(s))
                        .collect(),
                    range.clone(),
                )
            })
            .collect();
        let mut blocks = Vec::new();
        for (header, body) in &walked.blocks {
            if !input.segments.contains(&header.segment) {
                continue;
            }
            let decoded = records::decode(body).and_then(|b| {
                let positions = b
                    .runs
                    .iter()
                    .map(|(_, run)| records::first_position(run))
                    .collect::<Result<Vec<u32>, _>>()?;
                Ok((b, positions))
            });
            match decoded {
                Ok((body, positions)) => blocks.push((*header, body, positions)),
                Err(_) => damaged.push((
                    vec![header.segment],
                    header.offset..header.offset + (BLOCK_HEADER_LEN + body.len()) as u64,
                )),
            }
        }
        let same = input.recheck && damaged.is_empty() && blocks.len() == walked.blocks.len();
        if !damaged.is_empty() {
            let (reply, recorded) = oneshot::channel();
            self.report(Report::Damaged(damaged, reply))?;
            if !recorded.blocking_recv().map_err(|_| Stop::Gone)? {
                return Err(Stop::Skip);
            }
        }
        let asked = blocks
            .iter()
            .map(|(header, body, positions)| Scanned {
                segment: header.segment,
                commit_ms: header.commit_ms,
                runs: positions.clone(),
                controls: body.controls.clone(),
                streams: body.runs.iter().map(|(e, _)| e.stream.clone()).collect(),
            })
            .collect();
        let (reply, answer) = oneshot::channel();
        self.report(Report::Ask(asked, reply))?;
        let keeps = answer.blocking_recv().map_err(|_| Stop::Gone)?;
        if !input.force
            && same
            && blocks.iter().zip(&keeps).all(|((_, body, _), keep)| {
                keep.runs.iter().all(|k| *k) && keep.controls.len() == body.controls.len()
            })
        {
            return Ok(None);
        }
        let mut out: BTreeMap<SegmentId, Vec<Moved>> =
            input.segments.iter().map(|s| (*s, Vec::new())).collect();
        for ((header, body, positions), keep) in blocks.into_iter().zip(keeps) {
            let mut runs = Vec::new();
            let mut kept = Vec::new();
            for (((entry, bytes), position), keep) in body.runs.iter().zip(positions).zip(keep.runs)
            {
                if keep {
                    runs.push((entry.stream.as_str(), entry.count, *bytes));
                    kept.push(position);
                }
            }
            if runs.is_empty() && keep.controls.is_empty() {
                continue;
            }
            let (body, entries) = records::assemble(&runs, &keep.controls);
            out.entry(header.segment).or_default().push(Moved {
                header,
                body,
                entries,
                positions: kept,
                tombstones: keep.tombstones,
            });
        }
        Ok(Some(out.into_iter().collect()))
    }

    fn flush(&self, out: &mut Out, build: &BTreeSet<SegmentId>) -> Result<bool, Stop> {
        let segments = std::mem::take(&mut out.segments);
        let planned = std::mem::replace(&mut out.end, FILE_HEADER_LEN as u64);
        if segments.is_empty() {
            return Ok(true);
        }
        let free = self.fs.statfs(&self.dir).map_or(0, |s| s.free);
        if free < COMPACT_FREE + planned {
            return Ok(false);
        }
        let epoch = self.epochs.fetch_add(1, Ordering::SeqCst);
        let temp = self.dir.join(temp_name(epoch));
        let path = self.dir.join(format!("cmp-{epoch:016x}.vdl"));
        let written = match self.write(&temp, epoch, &segments) {
            Ok(written) => written,
            Err(e) => {
                if let Err(gone) = self.fs.remove(&temp)
                    && gone.kind() != io::ErrorKind::NotFound
                {
                    return Err(Stop::Failed);
                }
                return if full(&e) {
                    Ok(false)
                } else {
                    Err(Stop::Failed)
                };
            }
        };
        self.fs.rename(&temp, &path).map_err(|_| Stop::Failed)?;
        self.fs.sync_dir(&self.dir).map_err(|_| Stop::Failed)?;
        let mut parquet = Vec::new();
        for (segment, copies) in &segments {
            if !build.contains(segment) {
                continue;
            }
            if let Some((parquet_path, written)) = self.parquet(*segment, copies, epoch) {
                parquet.push((*segment, parquet_path, epoch, written));
            }
        }
        let (file, len, runs) = written;
        let fields = fields_of(&segments);
        let copies = segments.iter().flat_map(|(_, copies)| copies);
        let bodies: u64 = copies.clone().map(|c| c.body.len() as u64).sum();
        let blocks = copies.clone().count() as u64;
        let run_bytes: u64 = copies
            .flat_map(|c| &c.entries)
            .map(|e| u64::from(e.len))
            .sum();
        let ids: Vec<SegmentId> = segments.iter().map(|(s, _)| *s).collect();
        self.report(Report::Output(Output {
            path,
            file: Arc::new(file),
            len,
            bodies,
            carried: bodies - run_bytes,
            written: FILE_HEADER_LEN as u64 + blocks * BLOCK_HEADER_LEN as u64 + bodies,
            first_ms: segments
                .iter()
                .flat_map(|(_, copies)| copies.iter().map(|c| c.header.commit_ms))
                .min()
                .unwrap_or(0),
            segments: ids,
            runs,
            fields,
            parquet,
        }))?;
        Ok(true)
    }

    fn parquet(
        &self,
        segment: SegmentId,
        copies: &[Moved],
        epoch: u64,
    ) -> Option<(PathBuf, Written)> {
        let mut tombstones: BTreeMap<String, MessageId> = BTreeMap::new();
        for copy in copies {
            for (stream, id) in &copy.tombstones {
                let slot = tombstones.entry(stream.clone()).or_insert(*id);
                *slot = (*slot).max(*id);
            }
        }
        let mut kept: Vec<(Message, String)> = Vec::new();
        for copy in copies {
            let body = records::decode(&copy.body).ok()?;
            for (entry, bytes) in &body.runs {
                let messages = records::decode_run(bytes, entry.count).ok()?;
                for message in messages {
                    if tombstones
                        .get(&entry.stream)
                        .is_some_and(|up_to| message.id <= *up_to)
                    {
                        continue;
                    }
                    kept.push((message, entry.stream.clone()));
                }
            }
        }
        if kept.is_empty() {
            return None;
        }
        let ids: Vec<String> = kept
            .iter()
            .map(|(message, _)| message.id.to_string())
            .collect();
        let text = segment.to_string();
        let rows: Vec<Row<'_>> = kept
            .iter()
            .zip(&ids)
            .map(|((message, stream), id)| Row {
                id,
                segment: &text,
                stream: stream.as_str(),
                at_ms: message.id.ms(),
                headers: &message.headers,
                value: &message.value,
            })
            .collect();
        let stamps: BTreeMap<String, String> = tombstones
            .iter()
            .map(|(stream, id)| (stream.clone(), id.to_string()))
            .collect();
        let name = format!("pq-{segment}-{epoch:016x}");
        let temp = self.dir.join(format!("{name}.tmp"));
        let final_path = self.dir.join(format!("{name}.parquet"));
        let result = (|| -> io::Result<Written> {
            let file = self.fs.create(&temp)?;
            let written = writer::write(
                Sink {
                    file: &file,
                    offset: 0,
                },
                &rows,
                epoch,
                &stamps,
            )
            .map_err(io::Error::other)?;
            file.sync_data()?;
            self.fs.rename(&temp, &final_path)?;
            self.fs.sync_dir(&self.dir)?;
            Ok(written)
        })();
        match result {
            Ok(written) => Some((final_path, written)),
            Err(_) => {
                self.fs.remove(&temp).ok();
                None
            }
        }
    }

    fn write(
        &self,
        temp: &Path,
        epoch: u64,
        segments: &[(SegmentId, Vec<Moved>)],
    ) -> io::Result<(F::File, u64, Moves)> {
        let file = self.fs.create(temp)?;
        let header = FileHeader {
            kind: FileKind::Compacted,
            epoch,
        };
        file.write_at(&header.encode(), 0)?;
        let mut end = FILE_HEADER_LEN as u64;
        let mut runs = Vec::new();
        for (segment, copies) in segments {
            for copy in copies {
                let offset = next_offset(end);
                let bytes = encode_block(
                    &BlockHeader {
                        segment: *segment,
                        offset,
                        epoch,
                        compaction_version: copy.header.compaction_version + 1,
                        commit_ms: copy.header.commit_ms,
                    },
                    &copy.body,
                );
                file.write_at(&bytes, offset)?;
                for (position, entry) in copy.positions.iter().zip(&copy.entries) {
                    let start = Address {
                        segment: *segment,
                        position: *position,
                    };
                    runs.push((
                        start,
                        offset + BLOCK_HEADER_LEN as u64 + u64::from(entry.offset),
                    ));
                }
                end = offset + bytes.len() as u64;
            }
        }
        file.sync_data()?;
        Ok((file, end, runs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{FsStat, RealFile, RealFs};
    use crate::log::Log;
    use crate::records::Message;
    use crate::recovery::recover;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use verdandi_core::Timing;
    use verdandi_core::bounds::{Bound, Kind};
    use verdandi_core::filter::Scalar;
    use verdandi_core::ids::MessageId;

    fn fixture() -> (tokio::runtime::Runtime, tempfile::TempDir) {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        (rt, tmp)
    }

    fn numbered(position: u32, n: i64) -> Message {
        Message {
            position,
            id: MessageId::new(1_000, 1, position as u16).expect("id"),
            timing: Timing::default(),
            origin: None,
            headers: Vec::new(),
            value: serde_json::to_vec(&serde_json::json!({ "n": n })).expect("value"),
        }
    }

    type Block<'a> = (Vec<(&'a str, Vec<Message>)>, Vec<bool>);

    fn run_pass(
        rt: &tokio::runtime::Runtime,
        dir: &Path,
        blocks: &[Block<'_>],
    ) -> (Output, SegmentId) {
        run_pass_with(rt, dir, blocks, RealFs, BTreeMap::new(), true)
    }

    fn run_pass_with<G: Fs>(
        rt: &tokio::runtime::Runtime,
        dir: &Path,
        blocks: &[Block<'_>],
        fs: G,
        tombstones: BTreeMap<String, MessageId>,
        build_all: bool,
    ) -> (Output, SegmentId) {
        let log = Log::start(
            RealFs,
            1,
            recover(&RealFs, dir, |_, _, _| {}).expect("recover"),
        );
        for (runs, _) in blocks {
            let refs: Vec<(&str, &[Message])> = runs.iter().map(|(s, m)| (*s, &m[..])).collect();
            let (body, _) = records::encode(&refs, &[]);
            rt.block_on(log.append(1_000, body, 0))
                .expect("reply")
                .expect("append");
        }
        rt.block_on(log.close());
        let mut segments = BTreeSet::new();
        let mut segment = None;
        recover(&RealFs, dir, |_, header, _| {
            segment = Some(header.segment);
            segments.insert(header.segment);
        })
        .expect("recover");
        let files: Vec<String> = std::fs::read_dir(dir)
            .expect("list")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        let [name] = files.as_slice() else {
            panic!("one segment file: {files:?}");
        };
        let mut compactor =
            Compactor::start(fs, dir.to_path_buf(), Arc::default()).expect("compactor");
        assert!(compactor.send(Job {
            build: if build_all {
                segments.clone()
            } else {
                BTreeSet::new()
            },
            inputs: vec![Input {
                path: dir.join(name),
                segments,
                pinned: BTreeSet::new(),
                recheck: false,
                force: false,
            }],
        }));
        let mut written = None;
        loop {
            match rt.block_on(compactor.reports.recv()) {
                Some(Report::Ask(scanned, reply)) => {
                    let keeps = scanned
                        .into_iter()
                        .zip(blocks)
                        .map(|(s, (_, mask))| Keep {
                            runs: mask.clone(),
                            controls: s.controls,
                            tombstones: tombstones.clone(),
                        })
                        .collect();
                    reply.send(keeps).ok();
                }
                Some(Report::Output(output)) => written = Some(output),
                Some(Report::Deleted(..)) => {}
                Some(Report::Done) => break,
                _ => panic!("an unexpected report"),
            }
        }
        rt.block_on(compactor.close());
        (written.expect("output"), segment.expect("segment"))
    }

    #[test]
    fn a_recheck_input_whose_runs_are_all_kept_at_ask_time_writes_no_file() {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        let tmp = tempfile::TempDir::new_in(&scratch).expect("temp dir");
        let dir = tmp.path();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let message = Message {
            position: 0,
            id: MessageId::new(1_000, 1, 0).expect("id"),
            timing: Timing::default(),
            origin: None,
            headers: Vec::new(),
            value: b"acked".to_vec(),
        };
        let (body, _) = records::encode(&[("s", std::slice::from_ref(&message))], &[]);
        let log = Log::start(
            RealFs,
            1,
            recover(&RealFs, dir, |_, _, _| {}).expect("recover"),
        );
        rt.block_on(log.append(1_000, body, 0))
            .expect("reply")
            .expect("append");
        rt.block_on(log.close());
        let mut segments = BTreeSet::new();
        recover(&RealFs, dir, |_, header, _| {
            segments.insert(header.segment);
        })
        .expect("recover");
        let files = || {
            let mut names: Vec<String> = std::fs::read_dir(dir)
                .expect("list")
                .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        };
        let before = files();
        let [name] = before.as_slice() else {
            panic!("one segment file: {before:?}");
        };
        let mut compactor =
            Compactor::start(RealFs, dir.to_path_buf(), Arc::default()).expect("compactor");
        assert!(compactor.send(Job {
            build: segments.clone(),
            inputs: vec![Input {
                path: dir.join(name),
                segments,
                pinned: BTreeSet::new(),
                recheck: true,
                force: false,
            }],
        }));
        loop {
            match rt.block_on(compactor.reports.recv()) {
                Some(Report::Ask(scanned, reply)) => {
                    let keeps = scanned
                        .into_iter()
                        .map(|s| Keep {
                            runs: vec![true; s.runs.len()],
                            controls: s.controls,
                            tombstones: BTreeMap::new(),
                        })
                        .collect();
                    reply.send(keeps).ok();
                }
                Some(Report::Done) => break,
                Some(Report::Output(output)) => panic!("wrote {}", output.path.display()),
                _ => panic!("an unexpected report"),
            }
        }
        rt.block_on(compactor.close());
        assert_eq!(files(), before);
    }

    #[test]
    fn a_forced_input_rewrites_even_when_nothing_is_removable() {
        let (rt, tmp) = fixture();
        let dir = tmp.path();
        let runs = vec![("s", vec![numbered(0, 5), numbered(1, 9)])];
        let (first, segment) = run_pass(&rt, dir, &[(runs, vec![true])]);
        let segments = BTreeSet::from([segment]);
        let kept = pass_on(
            &rt,
            dir,
            first.path.clone(),
            segments.clone(),
            vec![true],
            true,
            false,
        );
        assert!(kept.is_none(), "an unforced recheck must not rewrite");
        let forced = pass_on(&rt, dir, first.path, segments, vec![true], true, true)
            .expect("a forced input always writes");
        assert_eq!(forced.parquet.len(), 1);
        assert!(forced.parquet[0].1.exists());
    }

    #[test]
    fn a_non_leader_rewrites_the_cmp_but_writes_no_parquet() {
        let (rt, tmp) = fixture();
        let runs = vec![("s", vec![numbered(0, 5), numbered(1, 9)])];
        let (local, _) = run_pass_with(
            &rt,
            tmp.path(),
            &[(runs, vec![true])],
            RealFs,
            BTreeMap::new(),
            false,
        );
        assert!(local.parquet.is_empty(), "a non-leader wrote parquet");
        let name = local
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("name");
        assert!(name.starts_with("cmp-"), "{name}");
        assert!(local.path.exists());

        let (rt, tmp) = fixture();
        let runs = vec![("s", vec![numbered(0, 5), numbered(1, 9)])];
        let (led, _) = run_pass_with(
            &rt,
            tmp.path(),
            &[(runs, vec![true])],
            RealFs,
            BTreeMap::new(),
            true,
        );
        assert_eq!(led.parquet.len(), 1);
    }

    fn pass_on(
        rt: &tokio::runtime::Runtime,
        dir: &Path,
        path: PathBuf,
        segments: BTreeSet<SegmentId>,
        mask: Vec<bool>,
        recheck: bool,
        force: bool,
    ) -> Option<Output> {
        let build = segments.clone();
        let mut compactor =
            Compactor::start(RealFs, dir.to_path_buf(), Arc::default()).expect("compactor");
        assert!(compactor.send(Job {
            inputs: vec![Input {
                path,
                segments,
                pinned: BTreeSet::new(),
                recheck,
                force,
            }],
            build,
        }));
        let mut written = None;
        loop {
            match rt.block_on(compactor.reports.recv()) {
                Some(Report::Ask(scanned, reply)) => {
                    let keeps = scanned
                        .into_iter()
                        .map(|s| Keep {
                            runs: mask.clone(),
                            controls: s.controls,
                            tombstones: BTreeMap::new(),
                        })
                        .collect();
                    reply.send(keeps).ok();
                }
                Some(Report::Output(output)) => written = Some(output),
                Some(Report::Deleted(..)) => {}
                Some(Report::Done) => break,
                _ => panic!("an unexpected report"),
            }
        }
        rt.block_on(compactor.close());
        written
    }

    #[test]
    fn a_pass_builds_an_entry_whose_bounds_match_the_kept_messages_and_the_highest_kept_run_start()
    {
        let (rt, tmp) = fixture();
        let runs = vec![
            ("s", vec![numbered(0, 5), numbered(1, 9)]),
            ("s", vec![numbered(10, 5), numbered(11, 15)]),
        ];
        let (output, segment) = run_pass(&rt, tmp.path(), &[(runs, vec![true, true])]);
        assert_eq!(output.fields.len(), 1);
        let entry = output
            .fields
            .get(&(segment, "s".to_owned()))
            .expect("entry");
        assert_eq!(entry.covered_to, 10);
        assert_eq!(
            entry.bound(&["value", "n"]),
            Bound::Scalar {
                kind: Kind::Int,
                min: Scalar::Int(5),
                max: Scalar::Int(15)
            }
        );
    }

    #[test]
    fn a_stream_kept_across_two_blocks_of_one_segment_yields_one_merged_entry() {
        let (rt, tmp) = fixture();
        let first = vec![("s", vec![numbered(0, 5), numbered(1, 9)])];
        let second = vec![("s", vec![numbered(2, 7), numbered(3, 15)])];
        let (output, segment) = run_pass(
            &rt,
            tmp.path(),
            &[(first, vec![true]), (second, vec![true])],
        );
        assert_eq!(output.fields.len(), 1);
        let entry = output
            .fields
            .get(&(segment, "s".to_owned()))
            .expect("entry");
        assert_eq!(entry.covered_to, 2);
        assert_eq!(
            entry.bound(&["value", "n"]),
            Bound::Scalar {
                kind: Kind::Int,
                min: Scalar::Int(5),
                max: Scalar::Int(15)
            }
        );
    }

    #[test]
    fn a_pass_that_keeps_no_runs_for_a_stream_leaves_no_entry_for_it() {
        let (rt, tmp) = fixture();
        let runs = vec![("s", vec![numbered(0, 1)]), ("t", vec![numbered(2, 3)])];
        let (output, segment) = run_pass(&rt, tmp.path(), &[(runs, vec![false, true])]);
        assert_eq!(output.fields.len(), 1);
        assert!(!output.fields.contains_key(&(segment, "s".to_owned())));
        let entry = output
            .fields
            .get(&(segment, "t".to_owned()))
            .expect("entry");
        assert_eq!(entry.covered_to, 2);
        assert_eq!(
            entry.bound(&["value", "n"]),
            Bound::Scalar {
                kind: Kind::Int,
                min: Scalar::Int(3),
                max: Scalar::Int(3)
            }
        );
    }

    fn parquet_ids(path: &Path) -> Vec<String> {
        let file = std::fs::File::open(path).expect("open parquet");
        let reader = SerializedFileReader::new(file).expect("reader");
        reader
            .get_row_iter(None)
            .expect("rows")
            .map(
                |row| match row.expect("row").get_column_iter().next().expect("id").1 {
                    parquet::record::Field::Str(id) => id.clone(),
                    other => panic!("the id is not a string: {other:?}"),
                },
            )
            .collect()
    }

    #[test]
    fn a_pass_writes_one_parquet_file_per_segment() {
        let (rt, tmp) = fixture();
        let runs = vec![("s", vec![numbered(0, 5), numbered(1, 9)])];
        let (output, segment) = run_pass(&rt, tmp.path(), &[(runs, vec![true])]);
        assert_eq!(output.parquet.len(), 1);
        let (held, path, epoch, written) = &output.parquet[0];
        assert_eq!(*held, segment);
        let stream = written.stats.streams.get("s").expect("stream stats");
        assert_eq!(stream.messages, 2);
        assert_eq!(
            stream.leaves.get("value.n").map(|leaf| leaf.present),
            Some(2)
        );
        assert!(path.exists());
        let name = path.file_name().and_then(|n| n.to_str()).expect("name");
        assert!(name.starts_with("pq-"));
        let cmp = output
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("cmp");
        assert!(cmp.ends_with(&format!("-{epoch:016x}.vdl")));
        let file = std::fs::File::open(path).expect("open parquet");
        let batches: Vec<_> = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("builder")
            .build()
            .expect("reader")
            .map(|batch| batch.expect("batch"))
            .collect();
        let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, 2);
        assert_eq!(
            parquet_ids(path),
            vec![numbered(0, 5).id.to_string(), numbered(1, 9).id.to_string()]
        );
    }

    #[test]
    fn a_tombstone_is_not_written_to_the_parquet_file() {
        let (rt, tmp) = fixture();
        let runs = vec![("s", vec![numbered(0, 5), numbered(1, 9)])];
        let (output, _) = run_pass_with(
            &rt,
            tmp.path(),
            &[(runs, vec![true])],
            RealFs,
            BTreeMap::from([("s".to_owned(), numbered(0, 5).id)]),
            true,
        );
        assert_eq!(output.parquet.len(), 1);
        assert_eq!(
            parquet_ids(&output.parquet[0].1),
            vec![numbered(1, 9).id.to_string()]
        );
    }

    struct Failing(RealFs);

    impl Fs for Failing {
        type File = RealFile;

        fn create(&self, path: &Path) -> io::Result<RealFile> {
            if path.to_string_lossy().contains("pq-") {
                return Err(io::Error::other("injected"));
            }
            self.0.create(path)
        }

        fn open(&self, path: &Path) -> io::Result<RealFile> {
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
            self.0.statfs(path)
        }
    }

    #[test]
    fn a_parquet_write_failure_still_installs_the_cmp_file() {
        let (rt, tmp) = fixture();
        let runs = vec![("s", vec![numbered(0, 5), numbered(1, 9)])];
        let (output, _) = run_pass_with(
            &rt,
            tmp.path(),
            &[(runs, vec![true])],
            Failing(RealFs),
            BTreeMap::new(),
            true,
        );
        assert!(output.path.exists());
        assert!(output.parquet.is_empty());
    }
}
