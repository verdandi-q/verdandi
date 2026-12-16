use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, RangeBounds};

use crate::filter::{Document, Filter};
use crate::ids::{Address, MessageId, SegmentId};
use crate::lease::{Lease, Receipt};
use crate::{
    Action, Core, DeadCopy, Generation, MAX_FAILURES, PROVISIONAL_MS, Reason, Record, WaiterId,
    names, nth_id,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Bitmap(Vec<u64>);

impl Bitmap {
    fn set(&mut self, position: u32) {
        let word = position as usize / 64;
        if self.0.len() <= word {
            self.0.resize(word + 1, 0);
        }
        self.0[word] |= 1 << (position % 64);
    }

    fn get(&self, position: u32) -> bool {
        self.0
            .get(position as usize / 64)
            .is_some_and(|w| (w >> (position % 64)) & 1 == 1)
    }

    fn covers(&self, start: u32, count: u32) -> bool {
        if count == 0 {
            return true;
        }
        let Some(end) = start.checked_add(count) else {
            return false;
        };
        let first = start as usize / 64;
        let last = (end - 1) as usize / 64;
        if self.0.len() <= last {
            return false;
        }
        for word in first..=last {
            let lo = if word == first { start % 64 } else { 0 };
            let hi = if word == last { (end - 1) % 64 + 1 } else { 64 };
            let mask = if hi == 64 {
                !0u64 << lo
            } else {
                ((1u64 << hi) - 1) & (!0u64 << lo)
            };
            if self.0[word] & mask != mask {
                return false;
            }
        }
        true
    }

    fn positions(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.0.len() as u32 * 64).filter(|p| self.get(*p))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Failure {
    pub(crate) count: u32,
    pub(crate) not_before: u64,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Push {
    pub url: String,
    pub token: Option<String>,
    pub secret: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    pub filter: Option<String>,
    pub push: Option<Push>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct GroupState {
    pub(crate) generation: Option<Generation>,
    pub(crate) forgotten: Option<Generation>,
    pub(crate) from: Option<Bound<MessageId>>,
    pub(crate) since_ms: u64,
    pub(crate) acked_gen: Option<Generation>,
    pub(crate) acked_ms: Option<u64>,
    pub(crate) acked: BTreeMap<SegmentId, Bitmap>,
    pub(crate) last_ack_ms: BTreeMap<SegmentId, u64>,
    pub(crate) failures: BTreeMap<Address, Failure>,
    pub(crate) redrive: BTreeMap<String, MessageId>,
    pub(crate) read_set: BTreeMap<String, Generation>,
    pub(crate) config: Option<Config>,
    pub(crate) config_counter: u32,
    pub(crate) config_incarnation: u64,
}

impl GroupState {
    fn read(&mut self, selector: String, generation: Generation) {
        if self.forgotten.is_some_and(|f| generation <= f) {
            return;
        }
        let kept = self.read_set.entry(selector).or_insert(generation);
        *kept = (*kept).max(generation);
    }

    pub(crate) fn before_from(&self, id: MessageId) -> bool {
        self.from
            .is_some_and(|f| !(f, Bound::Unbounded).contains(&id))
    }

    pub(crate) fn is_acked(&self, at: Address) -> bool {
        self.acked
            .get(&at.segment)
            .is_some_and(|b| b.get(at.position))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hold {
    Leased(Receipt),
    AckPending(Receipt),
    FailurePending(Option<Receipt>),
    DeadPending(Option<Receipt>),
    DeadDue,
}

#[derive(Debug, Default)]
pub(crate) struct Delivery {
    pub(crate) count: u32,
    pub(crate) free_expiry_used: bool,
}

#[derive(Debug, Default)]
pub(crate) struct GroupMem {
    pub(crate) holds: BTreeMap<Address, Hold>,
    pub(crate) delivered: BTreeMap<Address, Delivery>,
    pub(crate) due: BTreeSet<(u64, Address)>,
    pub(crate) reserved: u64,
    pub(crate) forgetting: bool,
    pub(crate) cursor: String,
    pub(crate) reading: BTreeSet<String>,
}

impl GroupMem {
    fn reset(&mut self) {
        *self = GroupMem {
            reserved: self.reserved,
            ..GroupMem::default()
        };
    }
}

pub struct TakeRequest<'a> {
    pub group: &'a str,
    pub selector: &'a str,
    pub limit: usize,
    pub lease_ms: u64,
    pub receipt: Receipt,
    pub wait: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handed {
    pub address: Address,
    pub id: MessageId,
    pub stream: String,
    pub attempt: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TakeOutcome {
    Leased { until: u64, messages: Vec<Handed> },
    NoWork { register: Option<WaiterId> },
}

enum Found {
    Free,
    Wait(u64),
    Dead(Reason),
    Skip,
}

type Candidate = (Address, MessageId, String, Found);

enum Eligibility {
    Hidden,
    Wait(u64),
    Dead(Reason),
    Ready(u32),
}

enum Flow {
    Continue,
    StopStream,
    StopAll,
}

struct GroupView<'a> {
    g: &'a GroupState,
    mem: Option<&'a GroupMem>,
}

struct ScanCtx<'a> {
    g: &'a GroupState,
    selector: &'a str,
    now: u64,
    filter: Option<&'a Filter>,
    mem: Option<&'a GroupMem>,
    holds: Option<&'a BTreeMap<Address, Hold>>,
    limit: usize,
    cap: usize,
    led: Option<&'a BTreeSet<SegmentId>>,
    cursor: &'a str,
    fast: bool,
}

#[derive(Default)]
struct ScanOut {
    free: usize,
    skips: usize,
    found: Vec<Candidate>,
    left: Vec<String>,
    deferred: Option<(Address, u32)>,
}

pub enum Body<'a> {
    Read(Box<dyn Document + 'a>),
    Matched(bool),
    Gone,
    Failed,
    Deferred,
}
pub type ReadBody<'a> = &'a mut dyn FnMut(Address, u32) -> Body<'a>;

const FIRST_ADDRESS: Address = Address {
    segment: SegmentId {
        incarnation: 0,
        seq: 0,
    },
    position: 0,
};

impl Core {
    pub fn take(&mut self, req: &TakeRequest<'_>, now: u64) -> (TakeOutcome, Vec<Action>) {
        self.take_filtered(req, now, None, &mut |_, _| Body::Gone)
    }

    pub fn take_filtered(
        &mut self,
        req: &TakeRequest<'_>,
        now: u64,
        filter: Option<&Filter>,
        read: ReadBody<'_>,
    ) -> (TakeOutcome, Vec<Action>) {
        self.take_filtered_deferred(req, now, filter, read)
            .unwrap_or_else(|_| panic!("take_filtered cannot defer a body"))
    }

    pub fn take_filtered_deferred(
        &mut self,
        req: &TakeRequest<'_>,
        now: u64,
        filter: Option<&Filter>,
        mut read: ReadBody<'_>,
    ) -> Result<(TakeOutcome, Vec<Action>), (Address, u32)> {
        let out = {
            let limit = req.limit.max(1);
            let fresh = (self.generation(req.group).is_none())
                .then(|| (GroupState::default(), GroupMem::default()));
            let (g, mem) = match &fresh {
                Some((g, mem)) => (g, Some(mem)),
                None => (
                    self.state
                        .groups
                        .get(req.group)
                        .expect("a generation has a group"),
                    self.mem.get(req.group),
                ),
            };
            match self.prepare_scan_view(
                GroupView { g, mem },
                req.selector,
                now,
                filter,
                limit,
                4 * limit,
            ) {
                Some(ctx) => self.scan_with(&ctx, &mut read),
                None => ScanOut::default(),
            }
        };
        if let Some(pair) = out.deferred {
            return Err(pair);
        }
        let generation = self.ensure_group(req.group, now);
        let found = out.found;
        let left = out.left;
        let pressure = self.pressure;
        let mem = self.mem.entry(req.group.to_owned()).or_default();
        let group = self.state.groups.get(req.group);
        let failures = group.map(|g| &g.failures);
        let mut actions = Vec::new();
        if !group
            .and_then(|g| g.read_set.get(req.selector))
            .is_some_and(|r| *r >= generation)
            && mem.reading.insert(req.selector.to_owned())
        {
            actions.push(Action::Write(Record::ReadSet {
                group: req.group.to_owned(),
                generation,
                selector: req.selector.to_owned(),
            }));
        }
        let mut messages = Vec::new();
        for (at, id, stream, found) in found {
            match found {
                Found::Free => {
                    mem.holds.insert(at, Hold::Leased(req.receipt));
                    let failed = failures.and_then(|f| f.get(&at)).map_or(0, |f| f.count);
                    let d = mem.delivered.entry(at).or_default();
                    d.count = d.count.max(failed) + 1;
                    messages.push(Handed {
                        address: at,
                        id,
                        stream,
                        attempt: d.count,
                    });
                }
                Found::Skip => {
                    actions.push(Action::Write(Record::Ack {
                        group: req.group.to_owned(),
                        generation,
                        address: at,
                        stream,
                    }));
                }
                Found::Wait(due) => {
                    mem.due.insert((due, at));
                }
                Found::Dead(_) if pressure => {
                    mem.holds.insert(at, Hold::DeadDue);
                }
                Found::Dead(reason) => {
                    mem.holds.insert(at, Hold::DeadPending(None));
                    actions.push(Action::Dead(DeadCopy {
                        group: req.group.to_owned(),
                        generation,
                        address: at,
                        id,
                        dead_stream: names::dead_stream(&stream, req.group),
                        stream,
                        reason,
                        error: failures
                            .and_then(|f| f.get(&at))
                            .and_then(|f| f.error.clone()),
                    }));
                }
            }
        }
        if let Some(last) = messages.last() {
            mem.cursor.clone_from(&last.stream);
        }
        for stream in left {
            actions.extend(self.wake_for(req.group, &stream));
        }
        if messages.is_empty() {
            let register = req.wait.then(|| self.register(req.group, req.selector));
            return Ok((TakeOutcome::NoWork { register }, actions));
        }
        let until = now + req.lease_ms;
        let replaced = self.leases.insert(
            req.receipt,
            Lease {
                group: req.group.to_owned(),
                generation,
                until,
                ids: messages
                    .iter()
                    .map(|m| (m.id, (m.address, m.stream.clone())))
                    .collect(),
            },
        );
        assert!(replaced.is_none(), "receipt {} already in use", req.receipt);
        Ok((TakeOutcome::Leased { until, messages }, actions))
    }

    pub fn take_reads(
        &self,
        group: &str,
        selector: &str,
        limit: usize,
        now: u64,
    ) -> Vec<(Address, u32)> {
        let limit = limit.max(1);
        let cap = 5 * limit + 1;
        let Some(ctx) = self.prepare_scan(group, selector, now, None, limit, cap) else {
            return Vec::new();
        };
        let mut reads = Vec::new();
        let mut visit = |stream: &str, starts: &mut dyn Iterator<Item = Address>| -> bool {
            self.walk_stream(&ctx, stream, starts, |at, _, eligible| {
                if let Eligibility::Ready(attempt) = eligible {
                    reads.push((at, attempt));
                    if reads.len() == ctx.cap {
                        return Flow::StopAll;
                    }
                }
                Flow::Continue
            })
        };
        self.walk_streams(&ctx, &mut visit);
        reads
    }

    fn prepare_scan<'a>(
        &'a self,
        group: &str,
        selector: &'a str,
        now: u64,
        filter: Option<&'a Filter>,
        limit: usize,
        cap: usize,
    ) -> Option<ScanCtx<'a>> {
        let g = self.state.groups.get(group)?;
        let view = GroupView {
            g,
            mem: self.mem.get(group),
        };
        self.prepare_scan_view(view, selector, now, filter, limit, cap)
    }

    fn prepare_scan_view<'a>(
        &'a self,
        view: GroupView<'a>,
        selector: &'a str,
        now: u64,
        filter: Option<&'a Filter>,
        limit: usize,
        cap: usize,
    ) -> Option<ScanCtx<'a>> {
        let GroupView { g, mem } = view;
        if mem.is_some_and(|m| m.forgetting) {
            return None;
        }
        let holds = mem.map(|m| &m.holds);
        let cursor = mem.map_or("", |m| m.cursor.as_str());
        let led = self.led.as_ref();
        let all_led = led.is_none_or(|led| self.state.segments.is_subset(led));
        let partial_led = if all_led {
            None
        } else {
            let led = led.expect("checked above");
            let led_segments = self.state.segments.intersection(led).count();
            (led_segments * 2 >= self.state.segments.len()).then_some(led)
        };
        Some(ScanCtx {
            g,
            selector,
            now,
            filter,
            mem,
            holds,
            limit,
            cap,
            led: partial_led,
            cursor,
            fast: all_led || partial_led.is_some(),
        })
    }

    fn walk_streams(
        &self,
        ctx: &ScanCtx<'_>,
        visit: &mut dyn FnMut(&str, &mut dyn Iterator<Item = Address>) -> bool,
    ) {
        if ctx.fast {
            let streams = self
                .state
                .streams
                .range::<str, _>((Bound::Excluded(ctx.cursor), Bound::Unbounded))
                .chain(
                    self.state
                        .streams
                        .range::<str, _>((Bound::Unbounded, Bound::Included(ctx.cursor))),
                );
            for (stream, starts) in streams {
                let mut iter = starts.values().copied();
                if !visit(stream, &mut iter) {
                    break;
                }
            }
        } else {
            let led = self.led.as_ref().expect("checked above");
            let mut by_stream: BTreeMap<&str, Vec<(MessageId, Address)>> = BTreeMap::new();
            for segment in led {
                let first = Address {
                    segment: *segment,
                    position: 0,
                };
                let last = Address {
                    segment: *segment,
                    position: u32::MAX,
                };
                for (start, chunk) in self.state.chunks.range(first..=last) {
                    if self
                        .state
                        .streams
                        .get(chunk.stream.as_str())
                        .and_then(|starts| starts.get(&chunk.first_id))
                        != Some(start)
                    {
                        continue;
                    }
                    by_stream
                        .entry(chunk.stream.as_str())
                        .or_default()
                        .push((chunk.first_id, *start));
                }
            }
            for starts in by_stream.values_mut() {
                starts.sort_by_key(|(first_id, _)| *first_id);
            }
            let streams = by_stream
                .range::<str, _>((Bound::Excluded(ctx.cursor), Bound::Unbounded))
                .chain(by_stream.range::<str, _>((Bound::Unbounded, Bound::Included(ctx.cursor))));
            for (stream, starts) in streams {
                let mut iter = starts.iter().map(|(_, start)| *start);
                if !visit(stream, &mut iter) {
                    break;
                }
            }
        }
    }

    fn scan_with<'a>(&self, ctx: &ScanCtx<'_>, read: &mut ReadBody<'a>) -> ScanOut {
        let mut out = ScanOut::default();
        let mut visit = |stream: &str, starts: &mut dyn Iterator<Item = Address>| -> bool {
            self.scan_stream(ctx, stream, starts, read, &mut out)
        };
        self.walk_streams(ctx, &mut visit);
        out
    }

    fn scan_stream<'a>(
        &self,
        ctx: &ScanCtx<'_>,
        stream: &str,
        starts: &mut dyn Iterator<Item = Address>,
        read: &mut ReadBody<'a>,
        out: &mut ScanOut,
    ) -> bool {
        self.walk_stream(ctx, stream, starts, |at, id, eligible| match eligible {
            Eligibility::Hidden => Flow::Continue,
            Eligibility::Dead(reason) => {
                out.found
                    .push((at, id, stream.to_owned(), Found::Dead(reason)));
                Flow::Continue
            }
            Eligibility::Wait(due) => {
                out.found
                    .push((at, id, stream.to_owned(), Found::Wait(due)));
                Flow::Continue
            }
            Eligibility::Ready(attempt) => {
                let matched = match ctx.filter {
                    Some(f) => match (*read)(at, attempt) {
                        Body::Deferred => {
                            out.deferred = Some((at, attempt));
                            return Flow::StopAll;
                        }
                        Body::Failed => true,
                        Body::Read(document) => f.matches(document.as_ref()),
                        Body::Matched(matched) => matched,
                        Body::Gone => false,
                    },
                    None => true,
                };
                if !matched {
                    out.skips += 1;
                    out.found.push((at, id, stream.to_owned(), Found::Skip));
                    if out.skips == ctx.cap {
                        out.left.push(stream.to_owned());
                        return Flow::StopAll;
                    }
                    return Flow::Continue;
                }
                if out.free == ctx.limit {
                    out.left.push(stream.to_owned());
                    return Flow::StopStream;
                }
                out.free += 1;
                out.found.push((at, id, stream.to_owned(), Found::Free));
                Flow::Continue
            }
        })
    }

    fn walk_stream(
        &self,
        ctx: &ScanCtx<'_>,
        stream: &str,
        starts: &mut dyn Iterator<Item = Address>,
        mut on_message: impl FnMut(Address, MessageId, Eligibility) -> Flow,
    ) -> bool {
        let mark = if names::matches(ctx.selector, stream) {
            None
        } else if names::matches(ctx.selector, names::origin(stream)) {
            match ctx.g.redrive.get(stream) {
                Some(mark) => Some(*mark),
                None => return true,
            }
        } else {
            return true;
        };
        let tombstone = self.state.tombstone(stream);
        for start in starts {
            #[cfg(test)]
            meter::chunk();
            if ctx.led.is_some_and(|led| !led.contains(&start.segment)) {
                continue;
            }
            let Some(chunk) = self.state.chunks.get(&start) else {
                continue;
            };
            if ctx
                .g
                .acked
                .get(&start.segment)
                .is_some_and(|b| b.covers(start.position, chunk.count))
            {
                continue;
            }
            for n in 0..chunk.count {
                #[cfg(test)]
                meter::message();
                let Some(id) = nth_id(chunk.first_id, n) else {
                    break;
                };
                let at = Address {
                    segment: start.segment,
                    position: start.position + n,
                };
                let eligible = self.eligibility(ctx, id, at, tombstone, mark);
                match on_message(at, id, eligible) {
                    Flow::Continue => {}
                    Flow::StopStream => return true,
                    Flow::StopAll => return false,
                }
            }
        }
        true
    }

    fn eligibility(
        &self,
        ctx: &ScanCtx<'_>,
        id: MessageId,
        at: Address,
        tombstone: Option<MessageId>,
        mark: Option<MessageId>,
    ) -> Eligibility {
        if tombstone.is_some_and(|t| id <= t)
            || (mark.is_none() && ctx.g.before_from(id))
            || mark.is_some_and(|m| id > m)
            || ctx.g.is_acked(at)
            || ctx.holds.is_some_and(|h| h.contains_key(&at))
        {
            return Eligibility::Hidden;
        }
        let failure = ctx.g.failures.get(&at);
        let timing = self.state.timing.get(&at).copied().unwrap_or_default();
        let due = failure
            .map_or(0, |f| f.not_before)
            .max(timing.delay_until.unwrap_or(0));
        if failure.is_some_and(|f| f.count >= MAX_FAILURES) {
            Eligibility::Dead(Reason::Attempts)
        } else if timing.expire_at.is_some_and(|e| e <= ctx.now) {
            Eligibility::Dead(Reason::Expired)
        } else if due > ctx.now {
            Eligibility::Wait(due)
        } else {
            let attempt = ctx
                .mem
                .and_then(|m| m.delivered.get(&at))
                .map_or(0, |d| d.count)
                .max(failure.map_or(0, |f| f.count))
                + 1;
            Eligibility::Ready(attempt)
        }
    }

    fn ensure_group(&mut self, group: &str, now: u64) -> Generation {
        if let Some(generation) = self.generation(group) {
            return generation;
        }
        let used = self.used_counter(group);
        let mem = self.mem.entry(group.to_owned()).or_default();
        mem.reserved = mem.reserved.max(used + 1);
        let generation = Generation {
            counter: mem.reserved,
            incarnation: 0,
        };
        self.adopt(group, generation, now);
        generation
    }

    fn used_counter(&self, group: &str) -> u64 {
        self.state
            .groups
            .get(group)
            .and_then(|g| g.generation.max(g.forgotten))
            .map_or(0, |generation| generation.counter)
    }

    fn next_generation(&mut self, group: &str) -> Generation {
        let used = self.used_counter(group);
        let mem = self.mem.entry(group.to_owned()).or_default();
        mem.reserved = mem.reserved.max(used) + 1;
        Generation {
            counter: mem.reserved,
            incarnation: self.incarnation,
        }
    }

    pub fn configure(
        &mut self,
        group: &str,
        filter: Option<String>,
        push: Option<Push>,
    ) -> Option<Record> {
        let g = self.state.groups.get(group)?;
        g.generation?;
        let counter = g.config_counter.saturating_add(1);
        Some(Record::Config {
            group: group.to_owned(),
            counter,
            incarnation: self.incarnation,
            filter,
            push,
        })
    }

    pub fn config(&self, group: &str) -> Option<&Config> {
        self.state.groups.get(group)?.config.as_ref()
    }

    pub fn push_targets(&self) -> Vec<(String, Push)> {
        self.state
            .groups
            .iter()
            .filter_map(|(name, g)| {
                let push = g.config.as_ref()?.push.clone()?;
                Some((name.clone(), push))
            })
            .collect()
    }

    pub(crate) fn apply_config(
        &mut self,
        group: &str,
        counter: u32,
        incarnation: u64,
        filter: Option<String>,
        push: Option<Push>,
    ) {
        let g = self.state.groups.entry(group.to_owned()).or_default();
        if (counter, incarnation) <= (g.config_counter, g.config_incarnation) {
            return;
        }
        g.config = Some(Config { filter, push });
        g.config_counter = counter;
        g.config_incarnation = incarnation;
    }

    fn adopt(&mut self, group: &str, generation: Generation, at: u64) -> bool {
        let g = self.state.groups.entry(group.to_owned()).or_default();
        if g.forgotten.is_some_and(|f| generation <= f) {
            return false;
        }
        match g.generation {
            Some(current) if generation < current => false,
            Some(current) if generation == current => {
                g.since_ms = g.since_ms.min(at);
                true
            }
            _ => {
                *g = GroupState {
                    generation: Some(generation),
                    forgotten: g.forgotten,
                    since_ms: at,
                    acked_gen: g.acked_gen,
                    acked_ms: g.acked_ms,
                    last_ack_ms: std::mem::take(&mut g.last_ack_ms),
                    read_set: std::mem::take(&mut g.read_set),
                    config: g.config.clone(),
                    config_counter: g.config_counter,
                    config_incarnation: g.config_incarnation,
                    ..GroupState::default()
                };
                self.mem.entry(group.to_owned()).or_default().reset();
                true
            }
        }
    }

    pub(crate) fn apply_ack(
        &mut self,
        group: &str,
        generation: Generation,
        at: Address,
        stream: String,
        ms: u64,
    ) {
        let g = self.state.groups.entry(group.to_owned()).or_default();
        let last = g.last_ack_ms.entry(at.segment).or_insert(ms);
        *last = (*last).max(ms);
        if g.forgotten.is_some_and(|f| generation <= f) {
            return;
        }
        if Some(generation) > g.acked_gen {
            g.acked_gen = Some(generation);
            g.acked_ms = Some(ms);
        } else if Some(generation) == g.acked_gen {
            g.acked_ms = g.acked_ms.max(Some(ms));
        }
        if !names::is_dead(&stream) {
            g.read(stream, generation);
        }
        if !self.adopt(group, generation, ms) {
            return;
        }
        let Some(g) = self.state.groups.get_mut(group) else {
            return;
        };
        g.acked.entry(at.segment).or_default().set(at.position);
        g.failures.remove(&at);
        if let Some(mem) = self.mem.get_mut(group) {
            mem.holds.remove(&at);
            mem.delivered.remove(&at);
        }
    }

    pub(crate) fn apply_failure(
        &mut self,
        group: &str,
        generation: Generation,
        at: Address,
        stream: String,
        failure: Failure,
        ms: u64,
    ) -> Option<Action> {
        let g = self.state.groups.entry(group.to_owned()).or_default();
        if !names::is_dead(&stream) {
            g.read(stream.clone(), generation);
        }
        if !self.adopt(group, generation, ms) {
            return None;
        }
        let g = self.state.groups.get_mut(group)?;
        if g.is_acked(at) {
            return None;
        }
        let kept = g.failures.entry(at).or_insert_with(|| failure.clone());
        if failure > *kept {
            *kept = failure;
        }
        let mem = self.mem.entry(group.to_owned()).or_default();
        if matches!(mem.holds.get(&at), Some(Hold::FailurePending(_))) {
            mem.holds.remove(&at);
        }
        if kept.count >= MAX_FAILURES {
            mem.holds.entry(at).or_insert(Hold::DeadDue);
            return None;
        }
        if kept.not_before > ms {
            mem.due.insert((kept.not_before, at));
            return None;
        }
        self.wake_for(group, &stream)
    }

    pub(crate) fn apply_generation(
        &mut self,
        group: &str,
        generation: Generation,
        from: Bound<MessageId>,
        ms: u64,
    ) -> Vec<Action> {
        if !self.adopt(group, generation, ms) {
            return Vec::new();
        }
        if let Some(g) = self.state.groups.get_mut(group) {
            g.from = Some(from);
        }
        self.wake_all(group)
    }

    pub(crate) fn apply_forget(
        &mut self,
        group: &str,
        generation: Generation,
        provisional: bool,
    ) -> Vec<Action> {
        if let Some(mem) = self.mem.get_mut(group) {
            mem.forgetting = false;
        }
        let g = self.state.groups.entry(group.to_owned()).or_default();
        if provisional && g.acked_gen == Some(generation) {
            return self.wake_all(group);
        }
        g.forgotten = g.forgotten.max(Some(generation));
        if g.acked_gen <= g.forgotten {
            g.acked_gen = None;
            g.acked_ms = None;
        }
        let forgotten = g.forgotten;
        g.read_set.retain(|_, r| Some(*r) > forgotten);
        if g.generation > g.forgotten {
            return self.wake_all(group);
        }
        *g = GroupState {
            forgotten: g.forgotten,
            last_ack_ms: std::mem::take(&mut g.last_ack_ms),
            read_set: std::mem::take(&mut g.read_set),
            config: g.config.clone(),
            config_counter: g.config_counter,
            config_incarnation: g.config_incarnation,
            ..GroupState::default()
        };
        if let Some(mem) = self.mem.get_mut(group) {
            mem.reset();
        }
        self.wake_all(group)
    }

    pub(crate) fn apply_redrive(
        &mut self,
        group: &str,
        generation: Generation,
        stream: String,
        up_to: MessageId,
        ms: u64,
    ) -> Vec<Action> {
        if !self.adopt(group, generation, ms) {
            return Vec::new();
        }
        if let Some(g) = self.state.groups.get_mut(group) {
            let mark = g.redrive.entry(stream).or_insert(up_to);
            *mark = (*mark).max(up_to);
        }
        self.wake_all(group)
    }

    pub(crate) fn apply_read_set(&mut self, group: &str, generation: Generation, selector: String) {
        if let Some(mem) = self.mem.get_mut(group) {
            mem.reading.remove(&selector);
        }
        self.state
            .groups
            .entry(group.to_owned())
            .or_default()
            .read(selector, generation);
    }

    pub fn replay(&mut self, group: &str, from: Bound<MessageId>) -> Record {
        Record::Generation {
            group: group.to_owned(),
            generation: self.next_generation(group),
            from,
            issued: false,
        }
    }

    pub fn redrive(&self, group: &str) -> Vec<Record> {
        let Some(generation) = self.generation(group) else {
            return Vec::new();
        };
        self.state
            .streams
            .iter()
            .filter(|(stream, _)| {
                names::is_dead(stream) && names::dead_stream(stream, group) == **stream
            })
            .filter_map(|(stream, starts)| {
                let chunk = self.state.chunks.get(starts.values().next_back()?)?;
                Some(Record::Redrive {
                    group: group.to_owned(),
                    generation,
                    stream: stream.clone(),
                    up_to: nth_id(chunk.first_id, chunk.count - 1)?,
                })
            })
            .collect()
    }

    pub fn snapshot(&self) -> Vec<Record> {
        let mut out = Vec::new();
        for (name, g) in &self.state.groups {
            let group = || name.clone();
            if let Some(generation) = g.forgotten {
                out.push(Record::Forget {
                    group: group(),
                    generation,
                    provisional: false,
                });
            }
            if let Some(config) = &g.config {
                out.push(Record::Config {
                    group: group(),
                    counter: g.config_counter,
                    incarnation: g.config_incarnation,
                    filter: config.filter.clone(),
                    push: config.push.clone(),
                });
            }
            let Some(generation) = g.generation else {
                continue;
            };
            out.push(Record::Generation {
                group: group(),
                generation,
                from: g.from.unwrap_or(Bound::Unbounded),
                issued: false,
            });
            for (stream, up_to) in &g.redrive {
                out.push(Record::Redrive {
                    group: group(),
                    generation,
                    stream: stream.clone(),
                    up_to: *up_to,
                });
            }
            for (selector, generation) in &g.read_set {
                out.push(Record::ReadSet {
                    group: group(),
                    generation: *generation,
                    selector: selector.clone(),
                });
            }
            for (segment, bits) in &g.acked {
                for position in bits.positions() {
                    let address = Address {
                        segment: *segment,
                        position,
                    };
                    if let Some((_, stream)) = self.state.message_at(address) {
                        out.push(Record::Ack {
                            group: group(),
                            generation,
                            address,
                            stream: stream.to_owned(),
                        });
                    }
                }
            }
        }
        for (stream, up_to) in &self.state.tombstones {
            out.push(Record::Tombstone {
                stream: stream.clone(),
                up_to: *up_to,
            });
        }
        out
    }

    pub fn forget(&self, group: &str) -> Option<Record> {
        Some(Record::Forget {
            group: group.to_owned(),
            generation: self.generation(group)?,
            provisional: false,
        })
    }

    pub(crate) fn reads(&self, group: &str, selector: &str, stream: &str) -> bool {
        names::matches(selector, stream)
            || (self
                .state
                .groups
                .get(group)
                .is_some_and(|g| g.redrive.contains_key(stream))
                && names::matches(selector, names::origin(stream)))
    }

    fn register(&mut self, group: &str, selector: &str) -> WaiterId {
        self.next_waiter += 1;
        let id = WaiterId(self.next_waiter);
        self.waiters
            .entry(group.to_owned())
            .or_default()
            .push_back((id, selector.to_owned()));
        id
    }

    pub fn cancel(&mut self, waiter: WaiterId) {
        for queue in self.waiters.values_mut() {
            queue.retain(|(id, _)| *id != waiter);
        }
    }

    pub fn wake_for(&mut self, group: &str, stream: &str) -> Option<Action> {
        let index = self
            .waiters
            .get(group)?
            .iter()
            .position(|(_, selector)| self.reads(group, selector, stream))?;
        let (id, _) = self.waiters.get_mut(group)?.remove(index)?;
        Some(Action::Wake(id, Some(stream.to_owned())))
    }

    pub(crate) fn wake_all(&mut self, group: &str) -> Vec<Action> {
        self.waiters
            .remove(group)
            .unwrap_or_default()
            .into_iter()
            .map(|(id, _)| Action::Wake(id, None))
            .collect()
    }

    pub(crate) fn wake_due(&mut self, now: u64) -> Vec<Action> {
        let mut ready = Vec::new();
        for (group, mem) in &mut self.mem {
            let later = mem.due.split_off(&(now + 1, FIRST_ADDRESS));
            for (_, at) in std::mem::replace(&mut mem.due, later) {
                ready.push((group.clone(), at));
            }
        }
        ready
            .into_iter()
            .filter_map(|(group, at)| {
                let stream = self.state.message_at(at)?.1.to_owned();
                self.wake_for(&group, &stream)
            })
            .collect()
    }

    pub(crate) fn release_dead_due(&mut self) -> Vec<Action> {
        let mut actions = Vec::new();
        for (group, mem) in &mut self.mem {
            let Some(g) = self.state.groups.get(group) else {
                continue;
            };
            let Some(generation) = g.generation else {
                continue;
            };
            if mem.forgetting {
                continue;
            }
            mem.holds
                .retain(|at, hold| *hold != Hold::DeadDue || self.state.live_at(*at).is_some());
            for (at, hold) in &mut mem.holds {
                if !self
                    .led
                    .as_ref()
                    .is_none_or(|set| set.contains(&at.segment))
                {
                    continue;
                }
                if *hold != Hold::DeadDue {
                    continue;
                }
                let Some((id, stream)) = self.state.live_at(*at) else {
                    continue;
                };
                let failure = g.failures.get(at);
                let reason = if failure.is_some_and(|f| f.count >= MAX_FAILURES) {
                    Reason::Attempts
                } else {
                    Reason::Expired
                };
                *hold = Hold::DeadPending(None);
                actions.push(Action::Dead(DeadCopy {
                    group: group.clone(),
                    generation,
                    address: *at,
                    id,
                    stream: stream.to_owned(),
                    dead_stream: names::dead_stream(stream, group),
                    reason,
                    error: failure.and_then(|f| f.error.clone()),
                }));
            }
        }
        actions
    }

    pub(crate) fn forget_provisional(&mut self, now: u64) -> Vec<Action> {
        let mut actions = Vec::new();
        for (group, g) in &self.state.groups {
            let Some(generation) = g.generation else {
                continue;
            };
            let mem = self.mem.entry(group.clone()).or_default();
            let acking = mem.holds.values().any(|h| {
                matches!(
                    h,
                    Hold::AckPending(_) | Hold::FailurePending(_) | Hold::DeadPending(_)
                )
            });
            if g.acked_gen.is_none()
                && !mem.forgetting
                && !acking
                && now >= g.since_ms + PROVISIONAL_MS
            {
                mem.forgetting = true;
                actions.push(Action::Write(Record::Forget {
                    group: group.clone(),
                    generation,
                    provisional: true,
                }));
            }
        }
        actions
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupStats {
    pub pending: u64,
    pub in_flight: u64,
    pub dead: u64,
    pub oldest_ms: Option<u64>,
    pub oldest_pending_ms: Option<u64>,
    pub provisional: bool,
    pub settled_60s: u64,
}

impl Core {
    pub fn group_stats(&self, group: &str, now: u64) -> Option<GroupStats> {
        let g = self.state.groups.get(group)?;
        g.generation?;
        let mem = self.mem.get(group);
        let selectors: Vec<&str> = g
            .read_set
            .keys()
            .chain(mem.iter().flat_map(|m| m.reading.iter()))
            .map(String::as_str)
            .collect();
        let mut stats = GroupStats {
            pending: 0,
            in_flight: 0,
            dead: 0,
            oldest_ms: None,
            oldest_pending_ms: None,
            provisional: g.acked_gen.is_none(),
            settled_60s: 0,
        };
        for (stream, starts) in &self.state.streams {
            let reads = selectors.iter().any(|s| names::matches(s, stream));
            let redriven = g.redrive.get(stream).filter(|_| {
                selectors
                    .iter()
                    .any(|s| names::matches(s, names::origin(stream)))
            });
            let own_dead = names::is_dead(stream) && names::dead_stream(stream, group) == *stream;
            if !(reads || redriven.is_some() || own_dead) {
                continue;
            }
            let tombstone = self.state.tombstone(stream);
            for start in starts.values() {
                let Some(chunk) = self.state.chunks.get(start) else {
                    continue;
                };
                for n in 0..chunk.count {
                    let Some(id) = nth_id(chunk.first_id, n) else {
                        break;
                    };
                    let at = Address {
                        segment: start.segment,
                        position: start.position + n,
                    };
                    if tombstone.is_some_and(|t| id <= t) || g.is_acked(at) {
                        continue;
                    }
                    let deliverable =
                        (reads && !g.before_from(id)) || redriven.is_some_and(|m| id <= *m);
                    if !deliverable {
                        stats.dead += u64::from(own_dead);
                        continue;
                    }
                    let hold = mem.and_then(|m| m.holds.get(&at));
                    let expired = self.state.timing.get(&at).and_then(|t| t.expire_at);
                    let leased = matches!(hold, Some(Hold::Leased(_) | Hold::AckPending(_)));
                    if matches!(hold, Some(Hold::DeadDue | Hold::DeadPending(_)))
                        || g.failures.get(&at).is_some_and(|f| f.count >= MAX_FAILURES)
                        || (!leased && expired.is_some_and(|e| e <= now))
                    {
                        stats.dead += 1;
                        continue;
                    }
                    stats.oldest_ms = Some(stats.oldest_ms.map_or(id.ms(), |o| o.min(id.ms())));
                    if leased {
                        stats.in_flight += 1;
                    } else {
                        stats.pending += 1;
                        stats.oldest_pending_ms =
                            Some(stats.oldest_pending_ms.map_or(id.ms(), |o| o.min(id.ms())));
                    }
                }
            }
        }
        Some(stats)
    }
}

#[cfg(test)]
mod meter {
    use std::cell::Cell;

    thread_local! {
        static CHUNKS: Cell<u64> = const { Cell::new(0) };
        static MESSAGES: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn reset() {
        CHUNKS.with(|c| c.set(0));
        MESSAGES.with(|c| c.set(0));
    }

    pub(super) fn counts() -> (u64, u64) {
        (CHUNKS.with(Cell::get), MESSAGES.with(Cell::get))
    }

    pub(super) fn chunk() {
        CHUNKS.with(|c| c.set(c.get() + 1));
    }

    pub(super) fn message() {
        MESSAGES.with(|c| c.set(c.get() + 1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::{Bury, Nack, Settle};
    use crate::testkit::*;
    use crate::{PROVISIONAL_MS, SECOND_MS, Timing};

    fn bury(core: &mut Core, receipt: u128, ids: &[MessageId], now: u64) {
        let settle = Settle {
            dead: ids.iter().map(|&id| Bury { id, error: None }).collect(),
            ..Settle::default()
        };
        let actions = core.settle(Receipt(receipt), &settle, now).unwrap();
        sync(core, actions, now);
    }

    fn ack_all(core: &mut Core, receipt: u128, now: u64) {
        let actions = core.ack_all(Receipt(receipt), now).unwrap();
        sync(core, actions, now);
    }

    fn take_filtered(
        core: &mut Core,
        req: &TakeRequest<'_>,
        now: u64,
        filter: &Filter,
        store: &BTreeMap<Address, Doc>,
    ) -> (TakeOutcome, Vec<Action>) {
        let mut read = |at: Address, _: u32| match store.get(&at) {
            Some(doc) => Body::Read(Box::new(doc.clone())),
            None => Body::Gone,
        };
        core.take_filtered(req, now, Some(filter), &mut read)
    }

    fn config_record(counter: u32, incarnation: u64, filter: &str, url: Option<&str>) -> Record {
        Record::Config {
            group: "g".to_owned(),
            counter,
            incarnation,
            filter: Some(filter.to_owned()),
            push: url.map(|url| Push {
                url: url.to_owned(),
                token: None,
                secret: None,
            }),
        }
    }

    fn acks_of(actions: &[Action]) -> Vec<Address> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Write(Record::Ack { address, .. }) => Some(*address),
                _ => None,
            })
            .collect()
    }

    fn fail_to(core: &mut Core, failures: u32, mut now: u64) -> u64 {
        for _ in 0..failures {
            let receipt = 100 + u128::from(now);
            let handed = take(core, "g", "s", 1, receipt, now);
            let settle = Settle {
                nack: vec![Nack {
                    id: handed[0].id,
                    delay_ms: Some(0),
                    error: None,
                }],
                ..Settle::default()
            };
            let actions = core.settle(Receipt(receipt), &settle, now).unwrap();
            sync(core, actions, now);
            now += 1;
        }
        now
    }

    #[test]
    fn group_stats_counts_a_message_that_goes_dead_as_dead_not_pending() {
        let expired = Timing {
            delay_until: None,
            expire_at: Some(10),
        };
        for pressure in [true, false] {
            let mut core = Core::new(INC);
            publish_timed(&mut core, "s", addr(1, 0), 1, 1, expired);
            core.set_pressure(pressure);
            assert!(take(&mut core, "g", "s", 10, 1, 20).is_empty());
            let stats = core.group_stats("g", 20).unwrap();
            assert_eq!((stats.pending, stats.dead), (0, 1), "pressure {pressure}");
        }
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 10, 1, 2);
        let failure = Record::Failure {
            group: "g".to_owned(),
            generation: core.generation("g").unwrap(),
            address: addr(1, 0),
            stream: "s".to_owned(),
            count: MAX_FAILURES,
            not_before: 0,
            error: None,
        };
        core.apply(failure, 3);
        core.mem.get_mut("g").unwrap().holds.clear();
        let stats = core.group_stats("g", 3).unwrap();
        assert_eq!((stats.pending, stats.dead), (0, 1), "a fifth failure");
    }

    #[test]
    fn group_stats_counts_a_message_past_its_ttl_as_dead_and_not_in_the_age() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        let expiring = Timing {
            delay_until: None,
            expire_at: Some(10),
        };
        publish_timed(&mut core, "s", addr(1, 1), 2, 1, expiring);
        take(&mut core, "g", "s", 1, 1, 3);
        ack_all(&mut core, 1, 3);
        let stats = core.group_stats("g", 20).unwrap();
        assert_eq!((stats.pending, stats.dead, stats.oldest_ms), (0, 1, None));
    }

    #[test]
    fn group_stats_counts_a_leased_or_ack_pending_message_past_its_ttl_as_in_flight() {
        let mut core = Core::new(INC);
        let expiring = Timing {
            delay_until: None,
            expire_at: Some(10),
        };
        publish_timed(&mut core, "s", addr(1, 0), 1, 1, expiring);
        take(&mut core, "g", "s", 1, 1, 3);
        let stats = core.group_stats("g", 20).unwrap();
        assert_eq!((stats.in_flight, stats.dead), (1, 0), "leased");
        let actions = core.ack_all(Receipt(1), 20).unwrap();
        let stats = core.group_stats("g", 20).unwrap();
        assert_eq!((stats.in_flight, stats.dead), (1, 0), "ack pending");
        sync(&mut core, actions, 20);
        let stats = core.group_stats("g", 20).unwrap();
        assert_eq!((stats.in_flight, stats.dead), (0, 0), "acked");
    }

    #[test]
    fn a_new_group_starts_at_the_oldest_held_message() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        publish(&mut core, "s", addr(1, 2), 2, 1);
        take(&mut core, "a", "s", 10, 1, 3);
        ack_all(&mut core, 1, 3);
        assert_eq!(
            ids(&take(&mut core, "b", "s", 10, 2, 4)),
            [id(1, 0), id(1, 1), id(2, 0)]
        );
        assert_eq!(core.generation("b").map(|g| g.incarnation), Some(0));
    }

    #[test]
    fn two_nodes_that_create_a_group_at_once_keep_every_ack() {
        let mut a = Core::new(INC);
        let mut b = Core::new(INC + 1);
        for core in [&mut a, &mut b] {
            publish(core, "s", addr(1, 0), 1, 2);
        }
        take(&mut a, "g", "s", 2, 1, 2);
        take(&mut b, "g", "s", 1, 2, 2);
        let mut records = Vec::new();
        for (core, receipt) in [(&mut a, 1), (&mut b, 2)] {
            for action in core.ack_all(Receipt(receipt), 3).unwrap() {
                let Action::Write(record) = action else {
                    continue;
                };
                records.push(record);
            }
        }
        for core in [&mut a, &mut b] {
            for record in &records {
                core.apply(record.clone(), 4);
            }
            assert!(take(core, "g", "s", 10, 9, 5).is_empty());
        }
    }

    #[test]
    fn a_take_registers_a_waiter_only_when_asked_to_wait() {
        let mut core = Core::new(INC);
        let (outcome, _) = core.take(&request("g", "s", 1, 1), 0);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        let waiter = wait(&mut core, "g", "s", 0);
        let woken = publish(&mut core, "s", addr(1, 0), 1, 1);
        assert_eq!(woken, [Action::Wake(waiter, Some("s".to_owned()))]);
    }

    #[test]
    fn a_publish_wakes_one_waiter_and_a_take_that_leaves_work_wakes_the_next() {
        let mut core = Core::new(INC);
        let first = wait(&mut core, "g", "s", 0);
        let second = wait(&mut core, "g", "s", 0);
        let other = wait(&mut core, "g", "t", 0);
        assert_eq!(
            publish(&mut core, "s", addr(1, 0), 1, 3),
            [Action::Wake(first, Some("s".to_owned()))]
        );
        let (_, actions) = core.take(&request("g", "s", 2, 1), 1);
        assert_eq!(
            without_reads(actions),
            [Action::Wake(second, Some("s".to_owned()))]
        );
        let (_, actions) = core.take(&request("g", "s", 1, 2), 1);
        assert_eq!(without_reads(actions), []);
        core.cancel(other);
        assert_eq!(publish(&mut core, "t", addr(1, 3), 2, 1), []);
    }

    #[test]
    fn a_pattern_take_reads_every_matching_stream_but_no_dead_stream() {
        let mut core = Core::new(INC);
        publish(&mut core, "orders.eu", addr(1, 0), 1, 1);
        publish(&mut core, "orders.us", addr(1, 1), 2, 1);
        publish(&mut core, "orders.dead.g", addr(1, 2), 3, 1);
        publish(&mut core, "payments", addr(1, 3), 4, 1);
        assert_eq!(
            ids(&take(&mut core, "g", "orders.*", 10, 1, 5)),
            [id(1, 0), id(2, 0)]
        );
        assert_eq!(
            ids(&take(&mut core, "g", "orders.dead.g", 10, 2, 5)),
            [id(3, 0)]
        );
    }

    #[test]
    fn a_delayed_message_waits_in_the_heap_and_its_time_wakes_a_waiter() {
        let mut core = Core::new(INC);
        let timing = Timing {
            delay_until: Some(5_000),
            expire_at: None,
        };
        publish_timed(&mut core, "s", addr(1, 0), 1, 1, timing);
        let waiter = wait(&mut core, "g", "s", 10);
        assert_eq!(core.tick(4_999), []);
        assert_eq!(
            core.tick(5_000),
            [Action::Wake(waiter, Some("s".to_owned()))]
        );
        assert_eq!(take(&mut core, "g", "s", 1, 1, 5_000).len(), 1);
    }

    #[test]
    fn an_expired_message_goes_dead_once_with_reason_expired() {
        let mut core = Core::new(INC);
        let timing = Timing {
            delay_until: None,
            expire_at: Some(100),
        };
        publish_timed(&mut core, "s", addr(1, 0), 1, 1, timing);
        let (outcome, actions) = core.take(&request("g", "s", 1, 1), 100);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        let actions = without_reads(actions);
        let [Action::Dead(dead)] = actions.as_slice() else {
            panic!("expected one dead copy, got {actions:?}");
        };
        assert_eq!(
            (dead.reason.as_str(), dead.dead_stream.as_str()),
            ("expired", "s.dead.g")
        );
        let (_, again) = core.take(&request("g", "s", 1, 2), 101);
        assert_eq!(without_reads(again), []);
        sync(&mut core, actions, 102);
        assert_eq!(
            without_reads(core.take(&request("g", "s", 1, 3), 103).1),
            []
        );
        assert_eq!(take(&mut core, "x", "s.dead.g", 10, 4, 103).len(), 1);
    }

    #[test]
    fn under_pressure_a_dead_copy_waits_until_the_pressure_ends() {
        let mut core = Core::new(INC);
        let timing = Timing {
            delay_until: None,
            expire_at: Some(100),
        };
        publish_timed(&mut core, "s", addr(1, 0), 1, 1, timing);
        core.set_pressure(true);
        let (outcome, actions) = core.take(&request("g", "s", 1, 1), 200);
        assert_eq!(
            (outcome, without_reads(actions)),
            (TakeOutcome::NoWork { register: None }, Vec::new())
        );
        assert_eq!(core.tick(300), []);
        core.set_pressure(false);
        let actions = core.tick(400);
        assert!(matches!(actions.as_slice(), [Action::Dead(d)] if d.reason == Reason::Expired));
        assert_eq!(core.tick(500), []);
    }

    #[test]
    fn a_dead_copy_waiting_on_pressure_is_dropped_when_its_stream_is_deleted() {
        let mut core = Core::new(INC);
        let timing = Timing {
            delay_until: None,
            expire_at: Some(5),
        };
        publish_timed(&mut core, "s", addr(1, 0), 1, 1, timing);
        core.set_pressure(true);
        assert!(take(&mut core, "g", "s", 1, 1, 10).is_empty());
        let delete = Record::Tombstone {
            stream: "s".into(),
            up_to: id(20, 0),
        };
        core.apply(delete, 20);
        core.set_pressure(false);
        assert_eq!(core.tick(30), []);
    }

    #[test]
    fn a_dead_copy_of_a_dead_copy_goes_to_the_first_dead_stream() {
        let mut core = Core::new(INC);
        publish(&mut core, "orders", addr(1, 0), 1, 1);
        let handed = take(&mut core, "g", "orders", 1, 1, 2);
        bury(&mut core, 1, &ids(&handed), 3);
        for record in core.redrive("g") {
            sync(&mut core, vec![Action::Write(record)], 4);
        }
        let again = take(&mut core, "g", "orders", 1, 2, 5);
        assert_eq!(again[0].stream, "orders.dead.g");
        let settle = Settle {
            dead: vec![Bury {
                id: again[0].id,
                error: None,
            }],
            ..Settle::default()
        };
        let actions = core.settle(Receipt(2), &settle, 6).unwrap();
        let [Action::Dead(dead)] = actions.as_slice() else {
            panic!("expected one dead copy, got {actions:?}");
        };
        assert_eq!(
            (dead.stream.as_str(), dead.dead_stream.as_str()),
            ("orders.dead.g", "orders.dead.g")
        );
    }

    #[test]
    fn redrive_delivers_the_dead_copies_up_to_the_mark_once() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 3);
        let handed = take(&mut core, "g", "s", 2, 1, 2);
        bury(&mut core, 1, &ids(&handed), 3);
        let marks = core.redrive("g");
        assert_eq!(marks.len(), 1);
        let late = take(&mut core, "g", "s", 1, 2, 4);
        bury(&mut core, 2, &ids(&late), 5);
        for record in marks {
            sync(&mut core, vec![Action::Write(record)], 6);
        }
        let redriven = take(&mut core, "g", "s", 10, 3, 7);
        assert_eq!(redriven.len(), 2);
        assert!(redriven.iter().all(|h| h.stream == "s.dead.g"));
        ack_all(&mut core, 3, 8);
        assert!(take(&mut core, "g", "s", 10, 4, 9).is_empty());
        assert!(take(&mut core, "h", "s.*", 10, 5, 9).is_empty());
    }

    #[test]
    fn an_ack_counts_only_in_the_current_generation_and_an_old_settle_is_refused() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 2);
        let old = core.generation("g");
        let old_ack = core.ack_all(Receipt(1), 3).unwrap();
        let replay = core.replay("g", Bound::Included(id(0, 0)));
        sync(&mut core, vec![Action::Write(replay)], 4);
        assert_ne!(core.generation("g"), old);
        sync(&mut core, old_ack, 5);
        assert_eq!(
            core.ack_all(Receipt(1), 6),
            Err(crate::lease::SettleError::OldGeneration)
        );
        assert_eq!(take(&mut core, "g", "s", 1, 2, 7).len(), 1);
    }

    #[test]
    fn a_replay_delivers_again_from_its_time() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1_000, 1);
        publish(&mut core, "s", addr(1, 1), 5_000, 2);
        take(&mut core, "g", "s", 10, 1, 6_000);
        ack_all(&mut core, 1, 6_000);
        let from = MessageId::new(3_000, 0, 0).unwrap();
        let replay = core.replay("g", Bound::Included(from));
        sync(&mut core, vec![Action::Write(replay)], 7_000);
        assert_eq!(
            ids(&take(&mut core, "g", "s", 10, 2, 8_000)),
            [id(5_000, 0), id(5_000, 1)]
        );
    }

    #[test]
    fn two_replays_at_once_settle_on_one_winner_in_any_order() {
        let mut core = Core::new(INC);
        take(&mut core, "g", "s", 1, 1, 0);
        let first = core.replay("g", Bound::Included(id(10, 0)));
        let second = core.replay("g", Bound::Included(id(20, 0)));
        let mut other = Core::new(INC);
        for (core, order) in [
            (&mut core, [&first, &second]),
            (&mut other, [&second, &first]),
        ] {
            for record in order {
                core.apply(record.clone(), 1);
            }
        }
        let Record::Generation { generation, .. } = second else {
            panic!("replay gives a generation record");
        };
        assert_eq!(core.generation("g"), Some(generation));
        assert_eq!(other.generation("g"), Some(generation));
        assert_eq!(
            core.state.groups["g"].from,
            Some(Bound::Included(id(20, 0)))
        );
        assert_eq!(
            other.state.groups["g"].from,
            Some(Bound::Included(id(20, 0)))
        );
    }

    #[test]
    fn a_provisional_group_is_forgotten_after_a_day_with_no_ack() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 10);
        let old = core.generation("g").unwrap();
        assert_eq!(core.tick(10 + PROVISIONAL_MS - 1), []);
        let forget = core.tick(10 + PROVISIONAL_MS);
        assert_eq!(
            forget,
            [Action::Write(Record::Forget {
                group: "g".to_owned(),
                generation: old,
                provisional: true,
            })]
        );
        assert_eq!(core.tick(11 + PROVISIONAL_MS), []);
        sync(&mut core, forget, 11 + PROVISIONAL_MS);
        assert_eq!(core.generation("g"), None);
        assert_eq!(
            take(&mut core, "g", "s", 1, 2, 12 + PROVISIONAL_MS).len(),
            1
        );
        assert!(core.generation("g").unwrap() > old);
    }

    #[test]
    fn a_group_with_an_ack_is_not_provisional_and_is_not_forgotten() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 10);
        ack_all(&mut core, 1, 11);
        assert_eq!(core.tick(10 * PROVISIONAL_MS), []);
    }

    #[test]
    fn no_provisional_forget_while_an_ack_waits_for_its_block() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        take(&mut core, "g", "s", 1, 1, 10);
        take(&mut core, "g", "s", 1, 2, 8 + PROVISIONAL_MS);
        let pending = core.ack_all(Receipt(2), 9 + PROVISIONAL_MS).unwrap();
        assert_eq!(core.tick(10 + PROVISIONAL_MS), []);
        sync(&mut core, pending, 10 + PROVISIONAL_MS);
        assert_eq!(core.tick(11 + PROVISIONAL_MS), []);
        assert_eq!(
            ids(&take(&mut core, "g", "s", 10, 3, 12 + PROVISIONAL_MS)),
            [id(1, 0)]
        );
    }

    #[test]
    fn a_provisional_forget_after_an_ack_of_its_generation_is_refused() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 10);
        let generation = core.generation("g").unwrap();
        ack_all(&mut core, 1, 11);
        let forget = Record::Forget {
            group: "g".to_owned(),
            generation,
            provisional: true,
        };
        sync(&mut core, vec![Action::Write(forget)], 12);
        assert_eq!(core.generation("g"), Some(generation));
        assert!(take(&mut core, "g", "s", 1, 2, 13).is_empty());
    }

    #[test]
    fn while_a_provisional_forget_waits_a_settle_is_refused_and_a_take_gets_no_work() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        take(&mut core, "g", "s", 1, 1, 10);
        take(&mut core, "g", "s", 1, 2, PROVISIONAL_MS);
        let forgets = core
            .tick(10 + PROVISIONAL_MS)
            .into_iter()
            .filter(|a| matches!(a, Action::Write(Record::Forget { .. })))
            .count();
        assert_eq!(forgets, 1);
        assert_eq!(
            core.ack_all(Receipt(2), 10 + PROVISIONAL_MS),
            Err(crate::lease::SettleError::OldGeneration)
        );
        assert!(take(&mut core, "g", "s", 1, 3, 11 + PROVISIONAL_MS).is_empty());
    }

    #[test]
    fn a_pattern_take_starts_after_the_stream_it_served_last() {
        let mut core = Core::new(INC);
        publish(&mut core, "a", addr(1, 0), 1, 5);
        publish(&mut core, "b", addr(1, 5), 2, 1);
        assert_eq!(
            ids(&take(&mut core, "g", "*", 2, 1, 3)),
            [id(1, 0), id(1, 1)]
        );
        assert_eq!(
            ids(&take(&mut core, "g", "*", 2, 2, 3)),
            [id(2, 0), id(1, 2)]
        );
        assert_eq!(
            ids(&take(&mut core, "g", "*", 2, 3, 3)),
            [id(1, 3), id(1, 4)]
        );
    }

    #[test]
    fn a_take_with_limit_zero_hands_out_one_message() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        let req = TakeRequest {
            wait: true,
            ..request("g", "s", 0, 1)
        };
        let (outcome, _) = core.take(&req, 2);
        let TakeOutcome::Leased { messages, .. } = outcome else {
            panic!("expected one message, got {outcome:?}");
        };
        assert_eq!(ids(&messages), [id(1, 0)]);
    }

    #[test]
    fn an_ack_keeps_every_timing_entry_until_its_segment_goes() {
        let mut core = Core::new(INC);
        let delayed = Timing {
            delay_until: Some(5),
            expire_at: None,
        };
        let ttl = Timing {
            delay_until: None,
            expire_at: Some(100),
        };
        publish_timed(&mut core, "s", addr(1, 0), 1, 1, delayed);
        publish_timed(&mut core, "s", addr(1, 1), 2, 1, ttl);
        take(&mut core, "g", "s", 10, 1, 5);
        ack_all(&mut core, 1, 6);
        assert_eq!(
            core.state.timing.keys().copied().collect::<Vec<_>>(),
            [addr(1, 0), addr(1, 1)]
        );
        let (_, actions) = core.take(&request("h", "s", 10, 2), 100);
        assert!(matches!(
            without_reads(actions).as_slice(),
            [Action::Dead(d)] if d.reason == Reason::Expired
        ));
    }

    #[test]
    fn a_replay_record_after_a_take_on_a_group_with_no_generation_still_applies() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1_000, 1);
        publish(&mut core, "s", addr(1, 1), 5_000, 1);
        let replay = core.replay("g", Bound::Included(id(3_000, 0)));
        assert_eq!(ids(&take(&mut core, "g", "s", 1, 1, 6_000)), [id(1_000, 0)]);
        sync(&mut core, vec![Action::Write(replay)], 7_000);
        assert_eq!(
            core.state.groups["g"].from,
            Some(Bound::Included(id(3_000, 0)))
        );
        assert_eq!(
            ids(&take(&mut core, "g", "s", 10, 2, 8_000)),
            [id(5_000, 0)]
        );
    }

    #[test]
    fn a_forget_ends_the_generation_and_a_later_take_starts_a_new_one_at_the_oldest() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 2);
        ack_all(&mut core, 1, 3);
        let forget = core.forget("g").unwrap();
        sync(&mut core, vec![Action::Write(forget)], 4);
        assert_eq!(core.forget("g"), None);
        assert_eq!(take(&mut core, "g", "s", 1, 2, 5).len(), 1);
    }

    #[test]
    fn a_tombstone_hides_older_messages_and_their_dead_copies() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        let handed = take(&mut core, "g", "s", 1, 1, 2);
        bury(&mut core, 1, &ids(&handed), 3);
        core.apply(
            Record::Tombstone {
                stream: "s".to_owned(),
                up_to: id(10, 0),
            },
            10,
        );
        publish(&mut core, "s", addr(1, 5), 11, 1);
        assert_eq!(ids(&take(&mut core, "h", "s", 10, 2, 12)), [id(11, 0)]);
        assert!(take(&mut core, "h", "s.dead.g", 10, 3, 12).is_empty());
    }

    #[test]
    fn the_merge_of_control_records_does_not_depend_on_their_order() {
        let g1 = Generation {
            counter: 1,
            incarnation: INC,
        };
        let g2 = Generation {
            counter: 2,
            incarnation: 3,
        };
        let records = vec![
            Record::Ack {
                group: "a".into(),
                generation: g1,
                address: addr(1, 0),
                stream: "s".into(),
            },
            Record::Failure {
                group: "a".into(),
                generation: g1,
                address: addr(1, 1),
                stream: "s".into(),
                count: 2,
                not_before: 9,
                error: Some("x".into()),
            },
            Record::Failure {
                group: "a".into(),
                generation: g1,
                address: addr(1, 1),
                stream: "s".into(),
                count: 1,
                not_before: 5,
                error: None,
            },
            Record::Failure {
                group: "a".into(),
                generation: g1,
                address: addr(1, 0),
                stream: "s".into(),
                count: 1,
                not_before: 5,
                error: None,
            },
            Record::Ack {
                group: "b".into(),
                generation: g1,
                address: addr(1, 0),
                stream: "s".into(),
            },
            Record::Forget {
                group: "b".into(),
                generation: g1,
                provisional: false,
            },
            Record::Ack {
                group: "b".into(),
                generation: g2,
                address: addr(1, 1),
                stream: "s".into(),
            },
            Record::Generation {
                group: "c".into(),
                generation: g2,
                from: Bound::Included(id(1, 1)),
                issued: false,
            },
            Record::Ack {
                group: "c".into(),
                generation: g1,
                address: addr(1, 0),
                stream: "s".into(),
            },
            Record::Tombstone {
                stream: "s".into(),
                up_to: id(1, 0),
            },
            Record::Tombstone {
                stream: "s".into(),
                up_to: id(0, 5),
            },
            Record::ReadSet {
                group: "a".into(),
                generation: g1,
                selector: "*".into(),
            },
            Record::ReadSet {
                group: "b".into(),
                generation: g1,
                selector: "t".into(),
            },
        ];
        let fold = |order: &mut dyn Iterator<Item = (usize, &Record)>| {
            let mut core = Core::new(INC);
            publish(&mut core, "s", addr(1, 0), 1, 2);
            for (n, record) in order {
                core.apply(record.clone(), n as u64 + 100);
            }
            core
        };
        let forward = fold(&mut records.iter().enumerate());
        let backward = fold(&mut records.iter().enumerate().rev());
        assert_eq!(forward.state(), backward.state());
        assert_eq!(forward.generation("b"), Some(g2));
        assert!(forward.state.groups["b"].acked_gen == Some(g2));
        assert_eq!(forward.state.groups["a"].failures.len(), 1);
        assert!(forward.state.groups["a"].read_set.contains_key("*"));
        assert!(!forward.state.groups["b"].read_set.contains_key("t"));
    }

    #[test]
    fn a_fifth_failure_that_folds_before_its_message_is_never_handed_out() {
        let mut core = Core::new(INC);
        let generation = Generation {
            counter: 1,
            incarnation: INC,
        };
        let failure = Record::Failure {
            group: "g".to_owned(),
            generation,
            address: addr(1, 0),
            stream: "s".to_owned(),
            count: MAX_FAILURES,
            not_before: 1,
            error: None,
        };
        core.apply(failure, 1);
        assert_eq!(core.tick(2), []);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        let (outcome, actions) = core.take(&request("g", "s", 1, 1), 3);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        assert!(matches!(
            without_reads(actions).as_slice(),
            [Action::Dead(d)] if d.reason == Reason::Attempts
        ));
    }

    #[test]
    fn a_replay_from_a_message_id_starts_after_that_id() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 3);
        take(&mut core, "g", "s", 10, 1, 2);
        ack_all(&mut core, 1, 2);
        let replay = core.replay("g", Bound::Excluded(id(1, 1)));
        sync(&mut core, vec![Action::Write(replay)], 3);
        assert_eq!(ids(&take(&mut core, "g", "s", 10, 2, 4)), [id(1, 2)]);
    }

    #[test]
    fn a_wake_names_its_stream_so_a_lost_wake_goes_to_the_next_waiter() {
        let mut core = Core::new(INC);
        let first = wait(&mut core, "g", "s", 0);
        let second = wait(&mut core, "g", "s", 0);
        let stream = Some("s".to_owned());
        assert_eq!(
            publish(&mut core, "s", addr(1, 0), 1, 1),
            [Action::Wake(first, stream.clone())]
        );
        assert_eq!(core.wake_for("g", "s"), Some(Action::Wake(second, stream)));
    }

    #[test]
    #[should_panic(expected = "already in use")]
    fn a_take_with_a_receipt_already_in_use_is_refused() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        take(&mut core, "g", "s", 1, 1, 2);
        take(&mut core, "g", "s", 1, 1, 3);
    }

    #[test]
    fn a_read_set_record_is_written_once_until_it_applies_or_its_block_is_abandoned() {
        let read_sets = |actions: &[Action]| {
            actions
                .iter()
                .filter(|a| matches!(a, Action::Write(Record::ReadSet { .. })))
                .count()
        };
        let mut core = Core::new(INC);
        let (_, first) = core.take(&request("g", "s", 1, 1), 1);
        let (_, second) = core.take(&request("g", "s", 1, 2), 2);
        assert_eq!((read_sets(&first), read_sets(&second)), (1, 0));
        let generation = core.generation("g").unwrap();
        core.abandon("g", generation, &[], false);
        let (_, third) = core.take(&request("g", "s", 1, 3), 3);
        assert_eq!(read_sets(&third), 1);
        sync(&mut core, third, 4);
        let (_, fourth) = core.take(&request("g", "s", 1, 4), 5);
        assert_eq!(read_sets(&fourth), 0);
    }

    fn is_provisional_forget(actions: &[Action]) -> bool {
        matches!(
            actions,
            [Action::Write(Record::Forget {
                provisional: true,
                ..
            })]
        )
    }

    #[test]
    fn no_provisional_forget_while_a_failure_waits_for_its_block() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        let handed = take(&mut core, "g", "s", 1, 1, 10);
        let nack = Settle {
            nack: vec![crate::lease::Nack {
                id: handed[0].id,
                delay_ms: None,
                error: None,
            }],
            ..Settle::default()
        };
        let pending = core.settle(Receipt(1), &nack, 20).unwrap();
        assert_eq!(core.tick(10 + PROVISIONAL_MS), []);
        sync(&mut core, pending, 10 + PROVISIONAL_MS);
        assert!(is_provisional_forget(&core.tick(11 + PROVISIONAL_MS)));
    }

    #[test]
    fn an_abandoned_failure_does_not_end_a_waiting_provisional_forget() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        take(&mut core, "g", "s", 1, 1, 10);
        assert_eq!(core.tick(10 + LEASE), []);
        let late = 10 + PROVISIONAL_MS - 1_000;
        take(&mut core, "g", "s", 1, 2, late);
        let kept = take(&mut core, "g", "s", 1, 3, late + 500);
        let generation = core.generation("g").unwrap();
        assert!(is_provisional_forget(&core.tick(10 + PROVISIONAL_MS)));
        let failed: Vec<Address> = core
            .tick(late + LEASE)
            .iter()
            .filter_map(|a| match a {
                Action::Write(Record::Failure { address, .. }) => Some(*address),
                _ => None,
            })
            .collect();
        assert_eq!(failed, [addr(1, 0)]);
        core.abandon("g", generation, &failed, false);
        let ack = Settle {
            ack: ids(&kept),
            ..Settle::default()
        };
        assert_eq!(
            core.settle(Receipt(3), &ack, late + LEASE),
            Err(crate::lease::SettleError::OldGeneration)
        );
        assert!(take(&mut core, "g", "s", 2, 4, late + LEASE).is_empty());
    }

    #[test]
    fn an_abandoned_provisional_forget_wakes_the_waiters_of_the_group() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 10);
        let generation = core.generation("g").unwrap();
        assert!(is_provisional_forget(&core.tick(10 + PROVISIONAL_MS)));
        let waiter = wait(&mut core, "g", "s", 10 + PROVISIONAL_MS);
        assert_eq!(
            core.abandon("g", generation, &[], true),
            [Action::Wake(waiter, None)]
        );
        assert_eq!(
            take(&mut core, "g", "s", 1, 2, 11 + PROVISIONAL_MS).len(),
            1
        );
    }

    #[test]
    fn a_refused_provisional_forget_wakes_the_waiters_of_the_group() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        take(&mut core, "g", "s", 1, 1, 10);
        let generation = core.generation("g").unwrap();
        let forget = core.tick(10 + PROVISIONAL_MS);
        let waiter = wait(&mut core, "g", "s", 10 + PROVISIONAL_MS);
        let ack = Record::Ack {
            group: "g".to_owned(),
            generation,
            address: addr(1, 0),
            stream: "s".to_owned(),
        };
        core.apply(ack, 11 + PROVISIONAL_MS);
        assert_eq!(
            sync(&mut core, forget, 12 + PROVISIONAL_MS),
            [Action::Wake(waiter, None)]
        );
        assert_eq!(core.generation("g"), Some(generation));
        assert_eq!(
            ids(&take(&mut core, "g", "s", 2, 2, 13 + PROVISIONAL_MS)),
            [id(1, 1)]
        );
    }

    #[test]
    fn a_provisional_forget_of_an_older_generation_folds_the_same_in_any_order() {
        let g1 = Generation {
            counter: 1,
            incarnation: INC,
        };
        let g2 = Generation {
            counter: 2,
            incarnation: INC,
        };
        let records = [
            Record::ReadSet {
                group: "g".into(),
                generation: g1,
                selector: "t".into(),
            },
            Record::Forget {
                group: "g".into(),
                generation: g1,
                provisional: true,
            },
            Record::Ack {
                group: "g".into(),
                generation: g2,
                address: addr(1, 0),
                stream: "s".into(),
            },
        ];
        let fold = |order: &mut dyn Iterator<Item = &Record>| {
            let mut core = Core::new(INC);
            publish(&mut core, "s", addr(1, 0), 1, 1);
            for record in order {
                core.apply(record.clone(), 5);
            }
            core
        };
        let forward = fold(&mut records.iter());
        let backward = fold(&mut records.iter().rev());
        assert_eq!(forward.state(), backward.state());
        assert!(!forward.state.groups["g"].read_set.contains_key("t"));
    }

    #[test]
    fn two_configs_fold_to_the_greater_pair_in_any_order() {
        let low = config_record(1, INC, "stream = 'a'", Some("https://a"));
        let high = config_record(2, 3, "stream = 'b'", None);
        let fold = |order: &[&Record]| {
            let mut core = Core::new(INC);
            for record in order {
                core.apply((*record).clone(), 1);
            }
            core
        };
        let forward = fold(&[&low, &high]);
        let backward = fold(&[&high, &low]);
        assert_eq!(forward.state(), backward.state());
        assert_eq!(
            forward.state.groups["g"].config,
            Some(Config {
                filter: Some("stream = 'b'".to_owned()),
                push: None,
            })
        );
        assert_eq!(forward.state.groups["g"].config_counter, 2);
        assert_eq!(forward.state.groups["g"].config_incarnation, 3);
    }

    #[test]
    fn a_stale_config_changes_nothing_including_the_counter() {
        let mut core = Core::new(INC);
        core.apply(config_record(2, 5, "stream = 'a'", Some("https://a")), 1);
        let kept = core.state.groups["g"].config.clone();
        core.apply(config_record(1, 9, "stream = 'b'", None), 2);
        core.apply(config_record(2, 4, "stream = 'c'", None), 3);
        core.apply(config_record(2, 5, "stream = 'd'", None), 4);
        assert_eq!(core.state.groups["g"].config, kept);
        assert_eq!(core.state.groups["g"].config_counter, 2);
        assert_eq!(core.state.groups["g"].config_incarnation, 5);
    }

    #[test]
    fn a_config_survives_a_snapshot() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 2);
        let record = core
            .configure(
                "g",
                Some("value.amount = 42".to_owned()),
                Some(Push {
                    url: "https://hooks.example/x".to_owned(),
                    token: Some("t".to_owned()),
                    secret: None,
                }),
            )
            .unwrap();
        core.apply(record, 3);
        let mut restored = Core::new(INC);
        for record in core.snapshot() {
            restored.apply(record, 4);
        }
        assert_eq!(
            restored.state.groups["g"].config,
            core.state.groups["g"].config
        );
        assert_eq!(
            restored.state.groups["g"].config_counter,
            core.state.groups["g"].config_counter
        );
        assert_eq!(
            restored.state.groups["g"].config_incarnation,
            core.state.groups["g"].config_incarnation
        );
    }

    #[test]
    fn configure_reserves_a_rising_counter_and_refuses_a_missing_group() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        assert_eq!(core.configure("g", None, None), None);
        take(&mut core, "g", "s", 1, 1, 2);
        let first = core
            .configure("g", Some("stream = 's'".to_owned()), None)
            .unwrap();
        let Record::Config {
            counter: first_counter,
            incarnation: first_incarnation,
            ..
        } = &first
        else {
            panic!("expected a config record, got {first:?}");
        };
        assert_eq!((*first_counter, *first_incarnation), (1, INC));
        core.apply(first, 3);
        let second = core
            .configure(
                "g",
                None,
                Some(Push {
                    url: "https://x".to_owned(),
                    token: None,
                    secret: None,
                }),
            )
            .unwrap();
        assert!(matches!(second, Record::Config { counter: 2, .. }));
        core.apply(second, 4);
        let config = core.state.groups["g"].config.clone().unwrap();
        assert_eq!(config.filter, None);
        assert_eq!(config.push.map(|p| p.url), Some("https://x".to_owned()));
        assert_eq!(core.state.groups["g"].config_counter, 2);
        assert_eq!(core.configure("missing", None, None), None);
    }

    #[test]
    fn config_reads_back_the_stored_config() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        take(&mut core, "g", "s", 1, 1, 2);
        assert_eq!(core.config("g"), None);
        let record = core
            .configure(
                "g",
                Some("stream = 's'".to_owned()),
                Some(Push {
                    url: "https://x".to_owned(),
                    token: None,
                    secret: None,
                }),
            )
            .unwrap();
        core.apply(record, 3);
        assert_eq!(
            core.config("g"),
            Some(&Config {
                filter: Some("stream = 's'".to_owned()),
                push: Some(Push {
                    url: "https://x".to_owned(),
                    token: None,
                    secret: None,
                }),
            })
        );
        assert_eq!(core.config("missing"), None);
    }

    #[test]
    fn push_targets_lists_only_the_groups_with_a_push_target_sorted_by_name() {
        let mut core = Core::new(INC);
        take(&mut core, "g", "s", 1, 1, 2);
        take(&mut core, "h", "s", 1, 2, 2);
        take(&mut core, "k", "s", 1, 3, 2);
        assert_eq!(core.push_targets(), Vec::new());
        core.apply(
            Record::Config {
                group: "h".to_owned(),
                counter: 1,
                incarnation: INC,
                filter: Some("stream = 's'".to_owned()),
                push: None,
            },
            3,
        );
        core.apply(
            Record::Config {
                group: "k".to_owned(),
                counter: 1,
                incarnation: INC,
                filter: None,
                push: Some(Push {
                    url: "https://k".to_owned(),
                    token: Some("k-t".to_owned()),
                    secret: None,
                }),
            },
            4,
        );
        core.apply(
            Record::Config {
                group: "g".to_owned(),
                counter: 1,
                incarnation: INC,
                filter: Some("stream = 's'".to_owned()),
                push: Some(Push {
                    url: "https://g".to_owned(),
                    token: None,
                    secret: None,
                }),
            },
            5,
        );
        assert_eq!(
            core.push_targets(),
            [
                (
                    "g".to_owned(),
                    Push {
                        url: "https://g".to_owned(),
                        token: None,
                        secret: None,
                    }
                ),
                (
                    "k".to_owned(),
                    Push {
                        url: "https://k".to_owned(),
                        token: Some("k-t".to_owned()),
                        secret: None,
                    }
                ),
            ]
        );
    }

    #[test]
    fn a_filtered_take_acks_a_non_matching_message_and_hands_the_matching_one() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        publish(&mut core, "s", addr(1, 1), 2, 1);
        let mut store = BTreeMap::new();
        store.insert(
            addr(1, 0),
            object(&[("header", object(&[("content-type", text("text/plain"))]))]),
        );
        store.insert(
            addr(1, 1),
            object(&[("value", object(&[("amount", Doc::Int(42))]))]),
        );
        let filter = Filter::parse("value.amount = 42").unwrap();
        let (outcome, actions) =
            take_filtered(&mut core, &request("g", "s", 10, 1), 3, &filter, &store);
        let TakeOutcome::Leased { messages, .. } = outcome else {
            panic!("expected the matching message, got {outcome:?}");
        };
        assert_eq!(ids(&messages), [id(2, 0)]);
        assert_eq!(
            without_reads(actions),
            [Action::Write(Record::Ack {
                group: "g".to_owned(),
                generation: core.generation("g").unwrap(),
                address: addr(1, 0),
                stream: "s".to_owned(),
            })]
        );
        let stats = core.group_stats("g", 3).unwrap();
        assert_eq!(
            (stats.pending, stats.in_flight, stats.dead),
            (1, 1, 0),
            "the skip takes no hold, so the message stays pending"
        );
        core.apply(
            Record::Ack {
                group: "g".to_owned(),
                generation: core.generation("g").unwrap(),
                address: addr(1, 0),
                stream: "s".to_owned(),
            },
            4,
        );
        let stats = core.group_stats("g", 4).unwrap();
        assert_eq!((stats.pending, stats.in_flight), (0, 1));
    }

    #[test]
    fn a_non_json_body_is_skipped_by_a_value_filter_and_matched_by_a_header_filter() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        let mut store = BTreeMap::new();
        store.insert(
            addr(1, 0),
            object(&[("header", object(&[("content-type", text("text/plain"))]))]),
        );
        let value_filter = Filter::parse("value.amount = 42").unwrap();
        let (outcome, actions) = take_filtered(
            &mut core,
            &request("g", "s", 10, 1),
            2,
            &value_filter,
            &store,
        );
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        assert_eq!(
            without_reads(actions),
            [Action::Write(Record::Ack {
                group: "g".to_owned(),
                generation: core.generation("g").unwrap(),
                address: addr(1, 0),
                stream: "s".to_owned(),
            })]
        );
        let header_filter = Filter::parse("header.content-type = 'text/plain'").unwrap();
        let (outcome, _) = take_filtered(
            &mut core,
            &request("g", "s", 10, 2),
            2,
            &header_filter,
            &store,
        );
        let TakeOutcome::Leased { messages, .. } = outcome else {
            panic!("expected the header filter to match a non-JSON body, got {outcome:?}");
        };
        assert_eq!(ids(&messages), [id(1, 0)]);
    }

    #[test]
    fn a_filtered_take_stops_after_four_times_the_limit_skips() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 6);
        let mut store = BTreeMap::new();
        for n in 0..6 {
            store.insert(
                addr(1, n),
                object(&[("value", object(&[("amount", Doc::Int(i64::from(n)))]))]),
            );
        }
        let filter = Filter::parse("value.amount = 99").unwrap();
        let (outcome, actions) =
            take_filtered(&mut core, &request("g", "s", 1, 1), 3, &filter, &store);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        assert_eq!(
            acks_of(&actions),
            [addr(1, 0), addr(1, 1), addr(1, 2), addr(1, 3)]
        );
        sync(&mut core, actions, 4);
        let (outcome, actions) =
            take_filtered(&mut core, &request("g", "s", 1, 2), 5, &filter, &store);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        assert_eq!(acks_of(&actions), [addr(1, 4), addr(1, 5)]);
    }

    #[test]
    fn a_failed_body_hands_the_message_out_and_a_gone_body_still_acks() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        let filter = Filter::parse("value.amount = 42").unwrap();
        let mut failed = |_, _| Body::Failed;
        let (outcome, actions) =
            core.take_filtered(&request("g", "s", 10, 1), 2, Some(&filter), &mut failed);
        let TakeOutcome::Leased { messages, .. } = outcome else {
            panic!("a failed read hands the message out, got {outcome:?}");
        };
        assert_eq!(ids(&messages), [id(1, 0), id(1, 1)]);
        assert_eq!(acks_of(&actions), []);
        let handed = ids(&messages);
        let released = core.release(Receipt(1), &handed);
        sync(&mut core, released, 3);
        let mut gone = |_, _| Body::Gone;
        let (outcome, actions) =
            core.take_filtered(&request("g", "s", 10, 2), 4, Some(&filter), &mut gone);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        assert_eq!(acks_of(&actions), [addr(1, 0), addr(1, 1)]);
    }

    #[test]
    fn a_filtered_take_dead_letters_a_message_at_its_fifth_failure_and_still_skips_a_healthy_one() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 1);
        let mut now = 10;
        for receipt in 1..=5u128 {
            let handed = take(&mut core, "g", "s", 10, receipt, now);
            assert_eq!(handed.len(), 1, "failure {receipt}");
            let nack = Settle {
                nack: vec![Nack {
                    id: handed[0].id,
                    delay_ms: None,
                    error: None,
                }],
                ..Settle::default()
            };
            let pending = core.settle(Receipt(receipt), &nack, now).unwrap();
            sync(&mut core, pending, now);
            now += SECOND_MS << (receipt - 1);
        }
        core.mem.get_mut("g").unwrap().holds.clear();
        publish(&mut core, "s", addr(1, 1), now, 1);
        let filter = Filter::parse("attempt < 3 and value.amount = 99").unwrap();
        let mut read = |_: Address, attempt: u32| {
            Body::Read(Box::new(object(&[(
                "attempt",
                Doc::Int(i64::from(attempt)),
            )])))
        };
        let (outcome, actions) =
            core.take_filtered(&request("g", "s", 10, 9), now, Some(&filter), &mut read);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        assert_eq!(
            without_reads(actions),
            [
                Action::Dead(DeadCopy {
                    group: "g".to_owned(),
                    generation: core.generation("g").unwrap(),
                    address: addr(1, 0),
                    id: id(1, 0),
                    stream: "s".to_owned(),
                    dead_stream: "s.dead.g".to_owned(),
                    reason: Reason::Attempts,
                    error: None,
                }),
                Action::Write(Record::Ack {
                    group: "g".to_owned(),
                    generation: core.generation("g").unwrap(),
                    address: addr(1, 1),
                    stream: "s".to_owned(),
                }),
            ]
        );
    }

    #[test]
    fn only_the_segment_leader_releases_a_dead_due_hold() {
        let at = addr(1, 0);
        let mut leader = Core::new(INC);
        let mut follower = Core::new(INC);
        for core in [&mut leader, &mut follower] {
            publish(core, "s", at, 1, 1);
        }
        let now = fail_to(&mut leader, MAX_FAILURES, 0);
        assert_eq!(fail_to(&mut follower, MAX_FAILURES, 0), now);
        leader.set_led([at.segment].into_iter().collect());
        follower.set_led(BTreeSet::new());
        let follower_actions = follower.tick(now);
        assert!(
            follower_actions
                .iter()
                .all(|a| !matches!(a, Action::Dead(_))),
            "a follower released a dead copy: {follower_actions:?}"
        );
        let leader_actions = leader.tick(now);
        let dead: Vec<&DeadCopy> = leader_actions
            .iter()
            .filter_map(|a| match a {
                Action::Dead(dead) => Some(dead),
                _ => None,
            })
            .collect();
        assert_eq!(dead.len(), 1, "{leader_actions:?}");
        assert_eq!(dead[0].address, at);
    }

    #[test]
    fn a_take_walks_only_chunks_in_led_segments() {
        let mut core = Core::new(INC);
        publish(&mut core, "a", addr(1, 0), 10, 1);
        publish(&mut core, "a", addr(2, 0), 5, 1);
        publish(&mut core, "b", addr(1, 1), 1, 1);
        publish(&mut core, "c", addr(3, 0), 2, 1);
        core.set_led([seg(2)].into_iter().collect());
        meter::reset();
        assert_eq!(ids(&take(&mut core, "g", "*", 10, 1, 20)), [id(5, 0)]);
        let (chunks, messages) = meter::counts();
        assert_eq!(chunks, 1, "chunks");
        assert_eq!(messages, 1, "messages");
    }

    #[test]
    fn a_take_with_a_lead_set_keeps_stream_and_message_order() {
        let mut core = Core::new(INC);
        publish(&mut core, "a", addr(2, 0), 10, 1);
        publish(&mut core, "a", addr(3, 0), 5, 1);
        publish(&mut core, "b", addr(2, 1), 1, 1);
        publish(&mut core, "c", addr(4, 0), 2, 1);
        publish(&mut core, "d", addr(5, 0), 3, 1);
        publish(&mut core, "e", addr(6, 0), 4, 1);
        core.set_led([seg(2), seg(3)].into_iter().collect());
        meter::reset();
        assert_eq!(
            ids(&take(&mut core, "g", "*", 10, 1, 20)),
            [id(5, 0), id(10, 0), id(1, 0)]
        );
        let (chunks, messages) = meter::counts();
        assert_eq!(chunks, 3, "chunks");
        assert_eq!(messages, 3, "messages");
    }

    #[test]
    fn a_take_skips_a_chunk_whose_positions_are_all_acked() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 3);
        assert_eq!(ids(&take(&mut core, "g", "s", 1, 1, 2)), [id(1, 0)]);
        ack_all(&mut core, 1, 2);
        assert_eq!(ids(&take(&mut core, "g", "s", 1, 2, 3)), [id(1, 1)]);
        ack_all(&mut core, 2, 3);
        meter::reset();
        assert_eq!(ids(&take(&mut core, "g", "s", 1, 3, 4)), [id(1, 2)]);
        let (chunks, messages) = meter::counts();
        assert_eq!(chunks, 1, "chunks");
        assert_eq!(messages, 3, "messages");
        ack_all(&mut core, 3, 4);
        meter::reset();
        assert!(take(&mut core, "g", "s", 1, 4, 5).is_empty());
        let (chunks, messages) = meter::counts();
        assert_eq!(chunks, 1, "chunks");
        assert_eq!(messages, 0, "messages");
    }

    #[test]
    fn bitmap_covers_a_range_crossing_a_word_boundary() {
        let mut bits = Bitmap::default();
        for position in 62..70 {
            bits.set(position);
        }
        assert!(bits.covers(62, 8));
        assert!(!bits.covers(61, 8));
        assert!(!bits.covers(62, 9));
        assert!(bits.covers(70, 0));
        assert!(!bits.covers(u32::MAX, 1));
    }

    #[test]
    fn a_take_with_a_duplicate_first_id_uses_the_state_streams_entry() {
        let mut core = Core::new(INC);
        publish(&mut core, "a", addr(1, 0), 5, 1);
        publish(&mut core, "a", addr(2, 0), 5, 1);
        publish(&mut core, "b", addr(3, 0), 1, 1);
        publish(&mut core, "c", addr(4, 0), 2, 1);
        publish(&mut core, "d", addr(5, 0), 3, 1);
        assert_eq!(core.state.segments.len(), 5);
        core.set_led([seg(1), seg(2)].into_iter().collect());
        meter::reset();
        let handed = take(&mut core, "g", "*", 10, 1, 20);
        assert_eq!(ids(&handed), [id(5, 0)]);
        assert_eq!(handed[0].address, addr(2, 0));
    }

    #[test]
    fn a_take_falls_back_to_the_linear_walk_when_most_local_segments_are_led() {
        let mut core = Core::new(INC);
        publish(&mut core, "a", addr(1, 0), 10, 1);
        publish(&mut core, "b", addr(2, 0), 5, 1);
        publish(&mut core, "c", addr(3, 0), 1, 1);
        core.set_led([seg(1), seg(2)].into_iter().collect());
        meter::reset();
        assert_eq!(
            ids(&take(&mut core, "g", "*", 10, 1, 20)),
            [id(10, 0), id(5, 0)]
        );
        let (chunks, messages) = meter::counts();
        assert_eq!(chunks, 3, "chunks");
        assert_eq!(messages, 2, "messages");
    }

    #[test]
    fn a_take_in_the_led_map_rotates_streams_from_the_cursor() {
        let mut core = Core::new(INC);
        publish(&mut core, "a", addr(1, 0), 10, 1);
        publish(&mut core, "b", addr(1, 1), 5, 1);
        publish(&mut core, "c", addr(3, 0), 1, 1);
        publish(&mut core, "d", addr(4, 0), 2, 1);
        publish(&mut core, "e", addr(5, 0), 3, 1);
        core.set_led([seg(1), seg(2)].into_iter().collect());
        let first = take(&mut core, "g", "*", 1, 1, 20);
        assert_eq!(ids(&first), [id(10, 0)]);
        assert_eq!(first[0].stream, "a");
        let released = core.release(Receipt(1), &ids(&first));
        sync(&mut core, released, 21);
        let second = take(&mut core, "g", "*", 1, 2, 22);
        assert_eq!(ids(&second), [id(5, 0)]);
        assert_eq!(second[0].stream, "b");
        assert_eq!(second[0].address, addr(1, 1));
    }

    #[test]
    fn take_reads_skips_acked_held_tombstoned_due_and_dead_entries() {
        let mut core = Core::new(INC);
        assert!(core.take_reads("missing", "*", 10, 1).is_empty());
        let _ = take(&mut core, "g", "none", 1, 99, 1);
        publish(&mut core, "acked", addr(1, 0), 1, 1);
        publish(&mut core, "held", addr(2, 0), 2, 1);
        publish(&mut core, "tomb", addr(3, 0), 3, 1);
        publish_timed(
            &mut core,
            "due",
            addr(4, 0),
            4,
            1,
            Timing {
                delay_until: Some(100),
                expire_at: None,
            },
        );
        publish(&mut core, "dead", addr(5, 0), 5, 1);
        publish(&mut core, "ready", addr(6, 0), 6, 2);
        assert_eq!(ids(&take(&mut core, "g", "acked", 1, 1, 10)), [id(1, 0)]);
        ack_all(&mut core, 1, 11);
        assert_eq!(ids(&take(&mut core, "g", "held", 1, 2, 12)), [id(2, 0)]);
        core.apply(
            Record::Tombstone {
                stream: "tomb".to_owned(),
                up_to: id(3, 0),
            },
            13,
        );
        core.apply(
            Record::Failure {
                group: "g".to_owned(),
                generation: core.generation("g").unwrap(),
                address: addr(5, 0),
                stream: "dead".to_owned(),
                count: MAX_FAILURES,
                not_before: 0,
                error: None,
            },
            14,
        );
        core.mem.get_mut("g").unwrap().holds.remove(&addr(5, 0));
        assert_eq!(
            core.take_reads("g", "*", 10, 50),
            [(addr(6, 0), 1), (addr(6, 1), 1)]
        );
        core.mem.get_mut("g").unwrap().forgetting = true;
        assert!(core.take_reads("g", "*", 10, 50).is_empty());
    }

    #[test]
    fn a_filtered_scan_callback_sees_the_same_pairs_and_attempts_as_take_reads() {
        let mut core = Core::new(INC);
        let _ = take(&mut core, "g", "none", 1, 99, 1);
        publish(&mut core, "a", addr(1, 0), 1, 3);
        publish(&mut core, "b", addr(2, 0), 2, 2);
        for receipt in 1..=2u128 {
            let handed = take(&mut core, "g", "a", 1, receipt, 10);
            assert_eq!(ids(&handed), [id(1, 0)]);
            let nack = Settle {
                nack: vec![Nack {
                    id: handed[0].id,
                    delay_ms: Some(0),
                    error: None,
                }],
                ..Settle::default()
            };
            let actions = core.settle(Receipt(receipt), &nack, 10).unwrap();
            sync(&mut core, actions, 10);
        }
        let now = 50;
        let reads = core.take_reads("g", "*", 10, now);
        assert_eq!(
            reads,
            [
                (addr(2, 0), 1),
                (addr(2, 1), 1),
                (addr(1, 0), 3),
                (addr(1, 1), 1),
                (addr(1, 2), 1),
            ]
        );
        let filter = Filter::parse("value.amount = 99").unwrap();
        let mut calls = Vec::new();
        let mut read = |at: Address, attempt: u32| {
            calls.push((at, attempt));
            let amount = if at == addr(2, 0) { 99 } else { 0 };
            Body::Read(Box::new(object(&[(
                "value",
                object(&[("amount", Doc::Int(amount))]),
            )])))
        };
        let (outcome, _) =
            core.take_filtered(&request("g", "*", 10, 50), now, Some(&filter), &mut read);
        assert!(matches!(outcome, TakeOutcome::Leased { .. }));
        assert_eq!(calls, reads);
    }

    #[test]
    fn take_reads_caps_a_small_limit_with_many_skips_and_covers_every_callback_call() {
        let mut core = Core::new(INC);
        let _ = take(&mut core, "g", "none", 1, 99, 1);
        publish(&mut core, "s", addr(1, 0), 1, 10);
        let reads = core.take_reads("g", "s", 1, 10);
        assert_eq!(reads.len(), 6);
        assert_eq!(
            reads,
            [
                (addr(1, 0), 1),
                (addr(1, 1), 1),
                (addr(1, 2), 1),
                (addr(1, 3), 1),
                (addr(1, 4), 1),
                (addr(1, 5), 1),
            ]
        );
        let filter = Filter::parse("value.amount = 99").unwrap();
        let mut calls = Vec::new();
        let mut read = |at: Address, attempt: u32| {
            calls.push((at, attempt));
            Body::Read(Box::new(object(&[(
                "value",
                object(&[("amount", Doc::Int(0))]),
            )])))
        };
        let (outcome, _) =
            core.take_filtered(&request("g", "s", 1, 50), 10, Some(&filter), &mut read);
        assert_eq!(outcome, TakeOutcome::NoWork { register: None });
        assert_eq!(calls.len(), 4);
        assert_eq!(calls.as_slice(), &reads[..calls.len()]);
        assert!(calls.iter().all(|pair| reads.contains(pair)));
    }

    #[test]
    fn a_deferred_body_returns_the_missing_pair_without_committing_and_a_retry_leases_once() {
        let mut core = Core::new(INC);
        publish(&mut core, "s", addr(1, 0), 1, 2);
        let (_, actions) = core.take(&request("g", "none", 1, 99), 1);
        sync(&mut core, actions, 1);
        let filter = Filter::parse("value.amount = 42").unwrap();
        let req = request("g", "s", 10, 1);
        let mut calls = Vec::new();
        let mut read = |at: Address, attempt: u32| {
            calls.push((at, attempt));
            if at == addr(1, 0) {
                Body::Read(Box::new(object(&[(
                    "value",
                    object(&[("amount", Doc::Int(42))]),
                )])))
            } else {
                Body::Deferred
            }
        };
        let deferred = core.take_filtered_deferred(&req, 2, Some(&filter), &mut read);
        assert_eq!(deferred, Err((addr(1, 1), 1)));
        assert_eq!(calls, [(addr(1, 0), 1), (addr(1, 1), 1)]);
        assert!(core.leases.is_empty(), "a deferred scan inserted a lease");
        assert!(
            core.mem.get("g").unwrap().holds.is_empty(),
            "a deferred scan inserted a hold"
        );
        let mut calls = Vec::new();
        let mut read = |at: Address, attempt: u32| {
            calls.push((at, attempt));
            let amount = if at == addr(1, 0) { 42 } else { 0 };
            Body::Read(Box::new(object(&[(
                "value",
                object(&[("amount", Doc::Int(amount))]),
            )])))
        };
        let (outcome, actions) = core
            .take_filtered_deferred(&req, 2, Some(&filter), &mut read)
            .expect("a retry after the missing body is cached");
        assert_eq!(calls, [(addr(1, 0), 1), (addr(1, 1), 1)]);
        assert_eq!(core.leases.len(), 1);
        let TakeOutcome::Leased { messages, .. } = outcome else {
            panic!("expected one matching message, got {outcome:?}");
        };
        assert_eq!(ids(&messages), [id(1, 0)]);
        assert_eq!(acks_of(&actions), [addr(1, 1)]);
    }
}
