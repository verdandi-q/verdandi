use std::collections::BTreeMap;
use std::collections::BTreeSet;

use raft::eraftpb::{
    ConfChange, ConfChangeType, ConfState, Entry, EntryType, HardState, Message, Snapshot,
};
use raft::util::limit_size;
use raft::{
    Config, GetEntriesContext, ProgressState, RaftState, RawNode, SnapshotStatus, StateRole,
    Storage, StorageError,
};
use serde::{Deserialize, Serialize};

use verdandi_core::auth::{Grant, Role, TokenRecord, User};
use verdandi_core::cluster::controller::{Floor, START};
use verdandi_core::cluster::placement::{Groups, HolderSet};
use verdandi_core::cluster::view::take;

const ELECTION_TICK: usize = 4;
const HEARTBEAT_TICK: usize = 1;
const SNAPSHOT_EVERY: u64 = 1_000;
const MAX_MESSAGE_BYTES: u64 = 1 << 20;
const REACHABLE_LAG: u64 = 64;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthState {
    pub epoch: u64,
    pub users: BTreeMap<String, User>,
    pub roles: BTreeMap<String, Role>,
    pub tokens: BTreeMap<String, TokenRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Groups(Groups),
    Holders(HolderSet),
    Leader {
        segment: u64,
        epoch: u64,
        disk: u64,
    },
    Floor {
        from: Floor,
        to: Floor,
    },
    Isr {
        segment: u64,
        holder_epoch: u64,
        leader_epoch: u64,
        isr: BTreeSet<u64>,
    },
    Auth(AuthState),
    PutUser {
        epoch: u64,
        user: User,
    },
    PutRole {
        epoch: u64,
        role: Role,
    },
    Mint {
        epoch: u64,
        token: TokenRecord,
    },
    Revoke {
        epoch: u64,
        id: String,
    },
    DeleteUser {
        epoch: u64,
        user: String,
    },
    DeleteRole {
        epoch: u64,
        role: String,
    },
}

fn put(out: &mut Vec<u8>, words: impl IntoIterator<Item = u64>) {
    for word in words {
        out.extend_from_slice(&word.to_le_bytes());
    }
}

fn put_list(out: &mut Vec<u8>, words: impl ExactSizeIterator<Item = u64>) {
    out.extend_from_slice(&(words.len() as u32).to_le_bytes());
    put(out, words);
}

fn words<const N: usize>(rest: &mut &[u8]) -> Option<[u64; N]> {
    let mut out = [0; N];
    for word in &mut out {
        *word = u64::from_le_bytes(take(rest)?);
    }
    Some(out)
}

fn list(rest: &mut &[u8]) -> Option<Vec<u64>> {
    let mut out = Vec::new();
    for _ in 0..u32::from_le_bytes(take(rest)?) {
        out.push(u64::from_le_bytes(take(rest)?));
    }
    Some(out)
}

fn payload<T: Serialize>(tag: u8, value: &T) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&postcard::to_allocvec(value).expect("a plain-data payload encodes"));
    out
}

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Command::Groups(g) => {
                out.push(0);
                put(&mut out, [g.epoch]);
                out.push(g.size);
                out.extend_from_slice(&(g.groups.len() as u32).to_le_bytes());
                for group in &g.groups {
                    put_list(&mut out, group.iter().copied());
                }
                out.extend_from_slice(&(g.stand_ins.len() as u32).to_le_bytes());
                for (index, disk) in &g.stand_ins {
                    put(&mut out, [*index as u64, *disk]);
                }
            }
            Command::Holders(h) => {
                out.push(1);
                put(&mut out, [h.segment, h.epoch, h.writer]);
                put_list(&mut out, h.holders.iter().copied());
            }
            Command::Leader {
                segment,
                epoch,
                disk,
            } => {
                out.push(2);
                put(&mut out, [*segment, *epoch, *disk]);
            }
            Command::Floor { from, to } => {
                out.push(3);
                put(&mut out, [from.epoch]);
                out.push(from.value);
                put(&mut out, [to.epoch]);
                out.push(to.value);
            }
            Command::Isr {
                segment,
                holder_epoch,
                leader_epoch,
                isr,
            } => {
                out.push(4);
                put(&mut out, [*segment, *holder_epoch, *leader_epoch]);
                put_list(&mut out, isr.iter().copied());
            }
            Command::Auth(state) => return payload(5, state),
            Command::PutUser { epoch, user } => return payload(6, &(epoch, user)),
            Command::PutRole { epoch, role } => return payload(7, &(epoch, role)),
            Command::Mint { epoch, token } => return payload(8, &(epoch, token)),
            Command::Revoke { epoch, id } => return payload(9, &(epoch, id)),
            Command::DeleteUser { epoch, user } => return payload(10, &(epoch, user)),
            Command::DeleteRole { epoch, role } => return payload(11, &(epoch, role)),
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Command> {
        let mut slice = bytes;
        let rest = &mut slice;
        let command = match take::<1>(rest)?[0] {
            0 => {
                let [epoch] = words(rest)?;
                let size = take::<1>(rest)?[0];
                let mut groups = Vec::new();
                for _ in 0..u32::from_le_bytes(take(rest)?) {
                    groups.push(list(rest)?);
                }
                let mut stand_ins = Vec::new();
                for _ in 0..u32::from_le_bytes(take(rest)?) {
                    let [index, disk] = words(rest)?;
                    stand_ins.push((usize::try_from(index).ok()?, disk));
                }
                Command::Groups(Groups {
                    epoch,
                    size,
                    groups,
                    stand_ins,
                })
            }
            1 => {
                let [segment, epoch, writer] = words(rest)?;
                let holders = list(rest)?;
                if !holders.is_sorted_by(|a, b| a < b) {
                    return None;
                }
                Command::Holders(HolderSet {
                    segment,
                    epoch,
                    writer,
                    holders: holders.into_iter().collect(),
                })
            }
            2 => {
                let [segment, epoch, disk] = words(rest)?;
                Command::Leader {
                    segment,
                    epoch,
                    disk,
                }
            }
            3 => {
                let [from_epoch] = words(rest)?;
                let from_value = take::<1>(rest)?[0];
                let [to_epoch] = words(rest)?;
                Command::Floor {
                    from: Floor {
                        epoch: from_epoch,
                        value: from_value,
                    },
                    to: Floor {
                        epoch: to_epoch,
                        value: take::<1>(rest)?[0],
                    },
                }
            }
            4 => {
                let [segment, holder_epoch, leader_epoch] = words(rest)?;
                let isr = list(rest)?;
                if !isr.is_sorted_by(|a, b| a < b) {
                    return None;
                }
                Command::Isr {
                    segment,
                    holder_epoch,
                    leader_epoch,
                    isr: isr.into_iter().collect(),
                }
            }
            5 => {
                let (state, tail) = postcard::take_from_bytes(rest).ok()?;
                *rest = tail;
                Command::Auth(state)
            }
            6 => {
                let ((epoch, user), tail) = postcard::take_from_bytes(rest).ok()?;
                *rest = tail;
                Command::PutUser { epoch, user }
            }
            7 => {
                let ((epoch, role), tail) = postcard::take_from_bytes(rest).ok()?;
                *rest = tail;
                Command::PutRole { epoch, role }
            }
            8 => {
                let ((epoch, token), tail) = postcard::take_from_bytes(rest).ok()?;
                *rest = tail;
                Command::Mint { epoch, token }
            }
            9 => {
                let ((epoch, id), tail) = postcard::take_from_bytes(rest).ok()?;
                *rest = tail;
                Command::Revoke { epoch, id }
            }
            10 => {
                let ((epoch, user), tail) = postcard::take_from_bytes(rest).ok()?;
                *rest = tail;
                Command::DeleteUser { epoch, user }
            }
            11 => {
                let ((epoch, role), tail) = postcard::take_from_bytes(rest).ok()?;
                *rest = tail;
                Command::DeleteRole { epoch, role }
            }
            _ => return None,
        };
        rest.is_empty().then_some(command)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    pub holders: HolderSet,
    pub leader_epoch: u64,
    pub leader: u64,
    pub isr: BTreeSet<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Meta {
    pub members: BTreeSet<u64>,
    pub groups: Groups,
    pub segments: BTreeMap<u64, Segment>,
    pub floor: Floor,
    pub auth: AuthState,
    pub version: u64,
    pub shape: u64,
}

impl Default for Meta {
    fn default() -> Self {
        Meta {
            members: BTreeSet::new(),
            groups: Groups {
                epoch: 0,
                size: 0,
                groups: Vec::new(),
                stand_ins: Vec::new(),
            },
            segments: BTreeMap::new(),
            floor: START,
            auth: AuthState::default(),
            version: 0,
            shape: 0,
        }
    }
}

impl Meta {
    pub fn apply(&mut self, command: Command) {
        match command {
            Command::Groups(g) if g.epoch == self.groups.epoch + 1 => self.groups = g,
            Command::Floor { from, to }
                if from == self.floor && to > from && to.epoch <= from.epoch + 1 =>
            {
                self.floor = to
            }
            Command::Holders(h) => {
                let current = self.segments.get(&h.segment).map_or(0, |s| s.holders.epoch);
                if h.epoch != current + 1 {
                    return;
                }
                let segment = self.segment(h.segment);
                if current == 0 {
                    segment.isr = h.holders.clone();
                } else {
                    segment.isr.retain(|d| h.holders.contains(d));
                    if segment.isr.is_empty() {
                        segment.isr = h.holders.clone();
                    }
                }
                segment.holders = h;
            }
            Command::Isr {
                segment,
                holder_epoch,
                leader_epoch,
                isr,
            } => {
                let Some(s) = self.segments.get_mut(&segment) else {
                    return;
                };
                if s.holders.epoch != holder_epoch
                    || s.leader_epoch != leader_epoch
                    || !isr.is_subset(&s.holders.holders)
                    || (s.leader_epoch > 0 && !isr.contains(&s.leader))
                    || isr == s.isr
                {
                    return;
                }
                s.isr = isr.clone();
            }
            Command::Leader {
                segment,
                epoch,
                disk,
            } => {
                let current = self.segments.get(&segment).map_or(0, |s| s.leader_epoch);
                if epoch != current + 1
                    || !self
                        .segments
                        .get(&segment)
                        .is_some_and(|s| s.isr.contains(&disk))
                {
                    return;
                }
                let segment = self.segment(segment);
                segment.leader_epoch = epoch;
                segment.leader = disk;
            }
            Command::Auth(state)
                if state.epoch == self.auth.epoch + 1 && !state.tokens.contains_key("admin") =>
            {
                self.auth = state;
            }
            Command::PutUser { epoch, user } if epoch == self.auth.epoch + 1 => {
                self.auth.epoch = epoch;
                self.auth.users.insert(user.name.clone(), user);
            }
            Command::PutRole { epoch, role } if epoch == self.auth.epoch + 1 => {
                self.auth.epoch = epoch;
                self.auth.roles.insert(role.name.clone(), role);
            }
            Command::Mint { epoch, token }
                if epoch == self.auth.epoch + 1 && self.mintable(&token) =>
            {
                self.auth.epoch = epoch;
                self.auth.tokens.insert(token.id.clone(), token);
            }
            Command::Revoke { epoch, id }
                if epoch == self.auth.epoch + 1 && self.auth.tokens.contains_key(&id) =>
            {
                self.auth.epoch = epoch;
                self.auth.tokens.remove(&id);
            }
            Command::DeleteUser { epoch, user }
                if epoch == self.auth.epoch + 1 && self.auth.users.contains_key(&user) =>
            {
                self.auth.epoch = epoch;
                self.auth.users.remove(&user);
                self.auth.tokens.retain(|_, token| token.user != user);
            }
            Command::DeleteRole { epoch, role }
                if epoch == self.auth.epoch + 1 && self.auth.roles.contains_key(&role) =>
            {
                self.auth.epoch = epoch;
                self.auth.roles.remove(&role);
            }
            _ => return,
        }
        self.version += 1;
    }

    fn mintable(&self, token: &TokenRecord) -> bool {
        token.id != "admin"
            && !self.auth.tokens.contains_key(&token.id)
            && self.auth.users.get(&token.user).is_some_and(|user| {
                let union: Vec<Grant> = user
                    .roles
                    .iter()
                    .filter_map(|name| self.auth.roles.get(name))
                    .flat_map(|role| role.grants.iter().cloned())
                    .collect();
                token.grants.iter().all(|grant| union.contains(grant))
            })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put(&mut out, [self.version, self.shape]);
        put_list(&mut out, self.members.iter().copied());
        let mut commands = vec![
            Command::Groups(self.groups.clone()),
            Command::Floor {
                from: self.floor,
                to: self.floor,
            },
            Command::Auth(self.auth.clone()),
        ];
        for segment in self.segments.values() {
            commands.push(Command::Holders(segment.holders.clone()));
            commands.push(Command::Leader {
                segment: segment.holders.segment,
                epoch: segment.leader_epoch,
                disk: segment.leader,
            });
            commands.push(Command::Isr {
                segment: segment.holders.segment,
                holder_epoch: segment.holders.epoch,
                leader_epoch: segment.leader_epoch,
                isr: segment.isr.clone(),
            });
        }
        for command in commands {
            let bytes = command.encode();
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&bytes);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Meta> {
        let mut rest = bytes;
        let [version, shape] = words(&mut rest)?;
        let mut meta = Meta {
            members: list(&mut rest)?.into_iter().collect(),
            version,
            shape,
            ..Meta::default()
        };
        while !rest.is_empty() {
            let len = u32::from_le_bytes(take(&mut rest)?) as usize;
            let (frame, tail) = rest.split_at_checked(len)?;
            rest = tail;
            match Command::decode(frame)? {
                Command::Groups(g) => meta.groups = g,
                Command::Floor { to, .. } => meta.floor = to,
                Command::Auth(a) => meta.auth = a,
                Command::Holders(h) => {
                    let id = h.segment;
                    meta.segment(id).holders = h;
                }
                Command::Leader {
                    segment,
                    epoch,
                    disk,
                } => {
                    let segment = meta.segment(segment);
                    segment.leader_epoch = epoch;
                    segment.leader = disk;
                }
                Command::Isr { segment, isr, .. } => meta.segment(segment).isr = isr,
                _ => {}
            }
        }
        Some(meta)
    }

    fn segment(&mut self, id: u64) -> &mut Segment {
        self.segments.entry(id).or_insert_with(|| Segment {
            holders: HolderSet {
                segment: id,
                epoch: 0,
                writer: 0,
                holders: BTreeSet::new(),
            },
            leader_epoch: 0,
            leader: 0,
            isr: BTreeSet::new(),
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Saved {
    pub hard_state: HardState,
    pub snapshot: Snapshot,
    pub entries: Vec<Entry>,
    pub conf: ConfState,
    pub applied: u64,
    pub meta: Meta,
}

struct Store {
    hard_state: HardState,
    conf: ConfState,
    snapshot: Snapshot,
    fresh: Snapshot,
    entries: Vec<Entry>,
}

impl Store {
    fn snapshot_index(&self) -> u64 {
        self.snapshot.get_metadata().index
    }

    fn last(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot_index(), |e| e.index)
    }

    fn append(&mut self, entries: &[Entry]) -> raft::Result<()> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        let at = first
            .index
            .checked_sub(self.snapshot_index() + 1)
            .filter(|at| *at as usize <= self.entries.len())
            .ok_or(raft::Error::Store(StorageError::Unavailable))?;
        self.entries.truncate(at as usize);
        self.entries.extend_from_slice(entries);
        Ok(())
    }

    fn compact(&mut self, snapshot: Snapshot) {
        let index = snapshot.get_metadata().index;
        self.entries.retain(|e| e.index > index);
        if self.fresh.get_metadata().index <= index {
            self.fresh = Snapshot::default();
        }
        self.snapshot = snapshot;
    }

    fn install(&mut self, snapshot: Snapshot) {
        let meta = snapshot.get_metadata();
        self.hard_state.commit = meta.index;
        self.hard_state.term = self.hard_state.term.max(meta.term);
        self.conf = meta.get_conf_state().clone();
        self.entries.clear();
        self.fresh = Snapshot::default();
        self.snapshot = snapshot;
    }
}

impl Storage for Store {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState::new(self.hard_state.clone(), self.conf.clone()))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let offset = self.snapshot_index() + 1;
        if low < offset {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if high > self.last() + 1 {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        let mut out = self.entries[(low - offset) as usize..(high - offset) as usize].to_vec();
        limit_size(&mut out, max_size.into());
        Ok(out)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        let offset = self.snapshot_index() + 1;
        if idx + 1 == offset {
            return Ok(self.snapshot.get_metadata().term);
        }
        if idx < offset {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        self.entries
            .get((idx - offset) as usize)
            .map(|e| e.term)
            .ok_or(raft::Error::Store(StorageError::Unavailable))
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.snapshot_index() + 1)
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.last())
    }

    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<Snapshot> {
        [&self.fresh, &self.snapshot]
            .into_iter()
            .find(|s| {
                let conf = s.get_metadata().get_conf_state();
                s.get_metadata().index >= request_index
                    && (conf.voters.contains(&to) || conf.learners.contains(&to))
            })
            .cloned()
            .ok_or(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ))
    }
}

pub struct Control {
    node: RawNode<Store>,
    meta: Meta,
    conf: ConfState,
    applied: u64,
}

fn conf_change(kind: ConfChangeType, node: u64) -> (ConfChange, Vec<u8>) {
    let mut change = ConfChange::default();
    change.set_change_type(kind);
    change.node_id = node;
    let mut context = vec![kind as u8];
    put(&mut context, [node]);
    (change, context)
}

fn decode_conf_change(context: &[u8]) -> Option<ConfChange> {
    let mut rest = context;
    let kind = match take::<1>(&mut rest)?[0] {
        0 => ConfChangeType::AddNode,
        1 => ConfChangeType::RemoveNode,
        2 => ConfChangeType::AddLearnerNode,
        _ => return None,
    };
    let [node] = words(&mut rest)?;
    rest.is_empty().then(|| conf_change(kind, node).0)
}

impl Control {
    pub fn found(id: u64) -> raft::Result<Control> {
        let (_, context) = conf_change(ConfChangeType::AddNode, id);
        let mut entry = Entry::default();
        entry.set_entry_type(EntryType::EntryConfChange);
        entry.term = 1;
        entry.index = 1;
        entry.context = context.into();
        let hard_state = HardState {
            term: 1,
            commit: 1,
            ..HardState::default()
        };
        Control::restore(
            id,
            Saved {
                hard_state,
                snapshot: Snapshot::default(),
                entries: vec![entry],
                conf: ConfState::from((vec![id], Vec::new())),
                applied: 1,
                meta: Meta {
                    members: BTreeSet::from([id]),
                    version: 1,
                    shape: 1,
                    ..Meta::default()
                },
            },
        )
    }

    pub fn restore(id: u64, saved: Saved) -> raft::Result<Control> {
        let base = saved.snapshot.get_metadata().index;
        let last = saved.entries.last().map_or(base, |e| e.index);
        let contiguous = saved
            .entries
            .iter()
            .zip(base + 1..)
            .all(|(e, i)| e.index == i);
        if !contiguous
            || saved.hard_state.commit > last
            || saved.applied > saved.hard_state.commit
            || saved.applied < base
        {
            return Err(raft::Error::ConfigInvalid("corrupt saved state".into()));
        }
        let store = Store {
            hard_state: saved.hard_state,
            conf: saved.conf.clone(),
            snapshot: saved.snapshot,
            fresh: Snapshot::default(),
            entries: saved.entries,
        };
        let mut config = Config::new(id);
        config.election_tick = ELECTION_TICK;
        config.heartbeat_tick = HEARTBEAT_TICK;
        config.max_size_per_msg = MAX_MESSAGE_BYTES;
        config.min_election_tick = ELECTION_TICK + ((id as usize % 5) * 3);
        config.max_election_tick = config.min_election_tick + 1;
        config.pre_vote = true;
        config.check_quorum = true;
        config.applied = saved.applied;
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        Ok(Control {
            node: RawNode::new(&config, store, &logger)?,
            meta: saved.meta,
            conf: saved.conf,
            applied: saved.applied,
        })
    }

    pub fn save(&self) -> raft::Result<Saved> {
        let store = self.node.store();
        Ok(Saved {
            hard_state: store.hard_state.clone(),
            snapshot: store.snapshot.clone(),
            entries: store.entries.clone(),
            conf: self.conf.clone(),
            applied: self.applied,
            meta: self.meta.clone(),
        })
    }

    pub fn meta(&self) -> &Meta {
        &self.meta
    }

    pub fn last_index(&self) -> u64 {
        self.node.raft.raft_log.last_index()
    }

    pub fn applied(&self) -> u64 {
        self.applied
    }

    pub fn term(&self) -> u64 {
        self.node.raft.term
    }

    pub fn leader(&self) -> Option<u64> {
        Some(self.node.raft.leader_id).filter(|id| *id != raft::INVALID_ID)
    }

    pub fn is_leader(&self) -> bool {
        self.node.raft.state == StateRole::Leader
    }

    pub fn learners(&self) -> &[u64] {
        &self.conf.learners
    }

    pub fn caught_up(&self, id: u64) -> bool {
        self.is_leader()
            && self
                .node
                .raft
                .prs()
                .get(id)
                .is_some_and(|p| p.matched >= self.node.raft.raft_log.committed)
    }

    pub fn reachable(&self, id: u64) -> bool {
        if !self.is_leader() {
            return false;
        }
        let last = self.node.raft.raft_log.last_index();
        self.node
            .raft
            .prs()
            .get(id)
            .is_some_and(|p| p.matched + REACHABLE_LAG >= last)
    }

    pub fn campaign(&mut self) -> raft::Result<()> {
        self.node.campaign()
    }

    pub fn transfer_leader(&mut self, to: u64) {
        self.node.transfer_leader(to);
    }

    pub fn abort_transfer(&mut self) {
        self.node.raft.abort_leader_transfer();
    }

    pub fn pending_conf(&self) -> bool {
        self.node.raft.has_pending_conf()
    }

    pub fn tick(&mut self) {
        self.node.tick();
        if !self.is_leader() {
            return;
        }
        let last = self.node.raft.raft_log.last_index();
        let stalled: Vec<u64> = self
            .node
            .raft
            .prs()
            .iter()
            .filter(|(_, p)| {
                p.state == ProgressState::Probe && p.paused && p.recent_active && p.matched < last
            })
            .map(|(id, _)| *id)
            .collect();
        for id in stalled {
            if let Some(progress) = self.node.raft.mut_prs().get_mut(id) {
                progress.resume();
            }
            self.node.raft.send_append(id);
        }
    }

    pub fn step(&mut self, message: Message) -> raft::Result<()> {
        self.node.step(message)
    }

    pub fn propose(&mut self, command: &Command) -> raft::Result<()> {
        self.node.propose(Vec::new(), command.encode())
    }

    pub fn propose_conf_change(&mut self, kind: ConfChangeType, node: u64) -> raft::Result<()> {
        if kind != ConfChangeType::AddNode && self.conf.voters == [node] {
            return Err(raft::Error::ConfChangeError("removed all voters".into()));
        }
        let (change, context) = conf_change(kind, node);
        self.node.propose_conf_change(context, change)
    }

    pub fn drain(&mut self) -> raft::Result<Vec<Message>> {
        let mut out = Vec::new();
        while self.node.has_ready() {
            let mut ready = self.node.ready();
            out.extend(ready.take_messages());
            if !ready.snapshot().is_empty() {
                self.install(ready.snapshot().clone())?;
            }
            self.apply(ready.take_committed_entries());
            self.node.mut_store().append(ready.entries())?;
            if let Some(hard_state) = ready.hs() {
                self.node.mut_store().hard_state = hard_state.clone();
            }
            out.extend(ready.take_persisted_messages());
            let mut light = self.node.advance(ready);
            if let Some(commit) = light.commit_index() {
                self.node.mut_store().hard_state.commit = commit;
            }
            out.extend(light.take_messages());
            self.apply(light.take_committed_entries());
            self.node.advance_apply();
            self.compact()?;
        }
        Ok(out)
    }

    pub fn report_snapshot(&mut self, to: u64, delivered: bool) {
        let status = if delivered {
            SnapshotStatus::Finish
        } else {
            SnapshotStatus::Failure
        };
        self.node.report_snapshot(to, status);
    }

    fn install(&mut self, snapshot: Snapshot) -> raft::Result<()> {
        let meta = Meta::decode(&snapshot.data)
            .ok_or_else(|| raft::Error::ConfigInvalid("corrupt snapshot".into()))?;
        self.meta = meta;
        self.conf = snapshot.get_metadata().get_conf_state().clone();
        self.applied = snapshot.get_metadata().index;
        self.node.mut_store().install(snapshot);
        Ok(())
    }

    fn compact(&mut self) -> raft::Result<()> {
        let store = self.node.store();
        if self.applied - store.snapshot_index() >= SNAPSHOT_EVERY {
            let snapshot = self.build()?;
            self.node.mut_store().compact(snapshot);
            return Ok(());
        }
        let known = |s: &Snapshot| s.get_metadata().get_conf_state() == &self.conf;
        if self.applied > store.snapshot_index() && !known(&store.snapshot) && !known(&store.fresh)
        {
            let snapshot = self.build()?;
            self.node.mut_store().fresh = snapshot;
        }
        Ok(())
    }

    fn build(&self) -> raft::Result<Snapshot> {
        let mut snapshot = Snapshot::default();
        let meta = snapshot.mut_metadata();
        meta.index = self.applied;
        meta.term = self.node.store().term(self.applied)?;
        meta.set_conf_state(self.conf.clone());
        snapshot.data = self.meta.encode().into();
        Ok(snapshot)
    }

    fn apply(&mut self, entries: Vec<Entry>) {
        for entry in entries {
            self.applied = entry.index;
            match entry.get_entry_type() {
                EntryType::EntryNormal => {
                    if let Some(command) = Command::decode(&entry.data) {
                        self.meta.apply(command);
                    }
                }
                EntryType::EntryConfChange => {
                    if let Some(change) = decode_conf_change(&entry.context)
                        && let Ok(conf) = self.node.apply_conf_change(&change)
                    {
                        self.conf = conf;
                        let raft = &mut self.node.raft;
                        if raft.state == StateRole::Leader && !self.conf.voters.contains(&raft.id) {
                            raft.become_follower(raft.term, raft::INVALID_ID);
                        }
                        self.meta.members = self.conf.voters.iter().copied().collect();
                        self.meta.version += 1;
                        self.meta.shape += 1;
                    }
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft::eraftpb::MessageType;
    use verdandi_core::auth::{Pattern, Permission};

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    type Log = Vec<(u64, u64, Vec<u8>, Vec<u8>)>;

    struct Slot {
        ctl: Option<Control>,
        saved: Saved,
        seen: u64,
    }

    struct Sim {
        seed: u64,
        rng: Rng,
        nodes: BTreeMap<u64, Slot>,
        flight: Vec<(u64, Message)>,
        now: u64,
        side: BTreeMap<u64, u8>,
        drop_pct: u64,
        delay: u64,
        leaders: BTreeMap<u64, u64>,
        acked: BTreeSet<u64>,
        next: u64,
    }

    fn holders(segment: u64, epoch: u64) -> Command {
        Command::Holders(HolderSet {
            segment,
            epoch,
            writer: 1,
            holders: BTreeSet::from([1, 2]),
        })
    }

    fn applied_log(ctl: &Control) -> Log {
        let saved = ctl.save().unwrap();
        saved
            .entries
            .iter()
            .filter(|e| e.index <= saved.applied)
            .map(|e| (e.index, e.term, e.data.to_vec(), e.context.to_vec()))
            .collect()
    }

    fn replay(saved: &Saved) -> Meta {
        let mut meta = if saved.snapshot.get_metadata().index == 0 {
            Meta::default()
        } else {
            Meta::decode(&saved.snapshot.data).unwrap()
        };
        for entry in saved.entries.iter().filter(|e| e.index <= saved.applied) {
            match entry.get_entry_type() {
                EntryType::EntryNormal => {
                    if let Some(command) = Command::decode(&entry.data) {
                        meta.apply(command);
                    }
                }
                EntryType::EntryConfChange => {
                    if let Some(change) = decode_conf_change(&entry.context) {
                        let node = change.node_id;
                        if change.get_change_type() == ConfChangeType::AddNode {
                            meta.members.insert(node);
                        } else if meta.members == BTreeSet::from([node]) {
                            continue;
                        } else {
                            meta.members.remove(&node);
                        }
                        meta.version += 1;
                        meta.shape += 1;
                    }
                }
                _ => {}
            }
        }
        meta
    }

    impl Sim {
        fn new(seed: u64, ids: &[u64]) -> Sim {
            let nodes = ids
                .iter()
                .map(|id| {
                    let ctl = if *id == 1 {
                        Control::found(*id)
                    } else {
                        Control::restore(*id, Saved::default())
                    }
                    .unwrap();
                    let saved = ctl.save().unwrap();
                    (
                        *id,
                        Slot {
                            ctl: Some(ctl),
                            saved,
                            seen: 0,
                        },
                    )
                })
                .collect();
            Sim {
                seed,
                rng: Rng(seed.wrapping_add(0x9E37_79B9)),
                nodes,
                flight: Vec::new(),
                now: 0,
                side: BTreeMap::new(),
                drop_pct: 0,
                delay: 3,
                leaders: BTreeMap::new(),
                acked: BTreeSet::new(),
                next: 1,
            }
        }

        fn cluster(seed: u64, n: u64) -> Sim {
            let ids: Vec<u64> = (1..=n).collect();
            let mut sim = Sim::new(seed, &ids);
            for id in 2..=n {
                sim.change(ConfChangeType::AddLearnerNode, id);
                sim.change(ConfChangeType::AddNode, id);
            }
            sim
        }

        fn ctl(&mut self, id: u64) -> Option<&mut Control> {
            self.nodes.get_mut(&id).and_then(|s| s.ctl.as_mut())
        }

        fn alive(&self) -> Vec<u64> {
            self.nodes
                .iter()
                .filter(|(_, s)| s.ctl.is_some())
                .map(|(id, _)| *id)
                .collect()
        }

        fn connected(&self, a: u64, b: u64) -> bool {
            self.side.get(&a) == self.side.get(&b)
        }

        fn leader(&self) -> Option<u64> {
            self.nodes
                .iter()
                .filter_map(|(id, s)| s.ctl.as_ref().map(|c| (*id, &c.node.raft)))
                .filter(|(_, raft)| raft.state == StateRole::Leader)
                .max_by_key(|(_, raft)| raft.term)
                .map(|(id, _)| id)
        }

        fn send(&mut self, message: Message) {
            if !self.connected(message.from, message.to) || self.rng.below(100) < self.drop_pct {
                if message.get_msg_type() == MessageType::MsgSnapshot
                    && let Some(ctl) = self.ctl(message.from)
                {
                    ctl.report_snapshot(message.to, false);
                }
                return;
            }
            let at = self.now + 1 + self.rng.below(self.delay);
            self.flight.push((at, message));
        }

        fn flush(&mut self, id: u64) {
            let Some(slot) = self.nodes.get_mut(&id) else {
                return;
            };
            let Some(ctl) = slot.ctl.as_mut() else {
                return;
            };
            let out = ctl.drain().unwrap();
            let raft = &ctl.node.raft;
            if raft.state == StateRole::Leader {
                let holder = *self.leaders.entry(raft.term).or_insert(id);
                assert_eq!(
                    holder, id,
                    "seed {}: two leaders in term {}",
                    self.seed, raft.term
                );
            }
            if ctl.meta.version != slot.seen {
                slot.seen = ctl.meta.version;
                self.acked.extend(ctl.meta.segments.keys().copied());
            }
            for message in out {
                self.send(message);
            }
        }

        fn pump(&mut self) {
            self.now += 1;
            for id in self.alive() {
                if self.rng.below(4) != 0 {
                    self.ctl(id).unwrap().tick();
                    self.flush(id);
                }
            }
            let flight = std::mem::take(&mut self.flight);
            let (due, later): (Vec<_>, Vec<_>) =
                flight.into_iter().partition(|(at, _)| *at <= self.now);
            self.flight = later;
            for (_, message) in due {
                let to = message.to;
                let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
                let from = message.from;
                if !self.connected(from, to) {
                    if snapshot && let Some(ctl) = self.ctl(from) {
                        ctl.report_snapshot(to, false);
                    }
                    continue;
                }
                let seed = self.seed;
                let Some(ctl) = self.ctl(to) else {
                    continue;
                };
                match ctl.step(message) {
                    Ok(()) | Err(raft::Error::StepPeerNotFound | raft::Error::ProposalDropped) => {}
                    Err(e) => panic!("seed {seed}: step failed: {e}"),
                }
                if snapshot && let Some(ctl) = self.ctl(from) {
                    ctl.report_snapshot(to, true);
                }
                self.flush(to);
                self.flush(from);
            }
        }

        fn run(&mut self, steps: u64) {
            for _ in 0..steps {
                self.pump();
            }
        }

        fn until(&mut self, limit: u64, done: impl Fn(&Sim) -> bool) -> bool {
            for _ in 0..limit {
                if done(self) {
                    return true;
                }
                self.pump();
            }
            done(self)
        }

        fn propose(&mut self, id: u64, command: &Command) -> bool {
            let accepted = self.ctl(id).is_some_and(|ctl| ctl.propose(command).is_ok());
            self.flush(id);
            accepted
        }

        fn commit_one(&mut self) -> u64 {
            let segment = self.next;
            self.next += 1;
            let command = holders(segment, 1);
            for _ in 0..500 {
                if let Some(leader) = self.leader()
                    && self.propose(leader, &command)
                {
                    let done = self.until(100, |s| {
                        s.leader()
                            .and_then(|l| s.nodes[&l].ctl.as_ref())
                            .is_some_and(|c| c.meta.segments.contains_key(&segment))
                    });
                    if done {
                        return segment;
                    }
                }
                self.run(5);
            }
            panic!("seed {}: segment {segment} never committed", self.seed);
        }

        fn change(&mut self, kind: ConfChangeType, node: u64) {
            let done = |s: &Sim, kind: ConfChangeType| {
                s.leader()
                    .and_then(|l| s.nodes[&l].ctl.as_ref())
                    .is_some_and(|c| match kind {
                        ConfChangeType::AddLearnerNode => c.conf.learners.contains(&node),
                        _ => c.meta.members.contains(&node),
                    })
            };
            for _ in 0..40 {
                if done(self, kind) {
                    return;
                }
                self.propose_conf_at_leader(kind, node);
                self.until(25, |s| done(s, kind));
            }
            panic!("seed {}: conf change for {node} never applied", self.seed);
        }

        fn propose_conf_at_leader(&mut self, kind: ConfChangeType, node: u64) -> bool {
            let Some(leader) = self.leader() else {
                return false;
            };
            let accepted = self
                .ctl(leader)
                .unwrap()
                .propose_conf_change(kind, node)
                .is_ok();
            self.flush(leader);
            accepted
        }

        fn kill(&mut self, id: u64) {
            let slot = self.nodes.get_mut(&id).unwrap();
            if let Some(ctl) = slot.ctl.take() {
                slot.saved = ctl.save().unwrap();
            }
        }

        fn restart(&mut self, id: u64) {
            let slot = self.nodes.get_mut(&id).unwrap();
            if slot.ctl.is_none() {
                slot.ctl = Some(Control::restore(id, slot.saved.clone()).unwrap());
                slot.seen = 0;
            }
        }

        fn heal(&mut self) {
            self.side.clear();
            self.drop_pct = 0;
            for id in self.nodes.keys().copied().collect::<Vec<_>>() {
                self.restart(id);
            }
        }

        fn metas(&self) -> Vec<&Meta> {
            self.nodes
                .values()
                .filter_map(|s| s.ctl.as_ref().map(Control::meta))
                .collect()
        }

        fn check_prefixes(&self) {
            for ctl in self.nodes.values().filter_map(|s| s.ctl.as_ref()) {
                assert_eq!(
                    replay(&ctl.save().unwrap()),
                    *ctl.meta(),
                    "seed {}: meta differs from a replay of the applied log",
                    self.seed
                );
            }
            let logs: Vec<Log> = self
                .nodes
                .values()
                .filter_map(|s| s.ctl.as_ref().map(applied_log))
                .collect();
            let mut agreed = BTreeMap::new();
            for (index, term, data, context) in logs.into_iter().flatten() {
                assert_eq!(
                    *agreed
                        .entry(index)
                        .or_insert((term, data.clone(), context.clone())),
                    (term, data, context),
                    "seed {}: applied logs diverge",
                    self.seed
                );
            }
        }

        fn check_final(&mut self, quiet: u64) {
            self.heal();
            self.run(quiet);
            assert!(!self.acked.is_empty(), "seed {}: nothing acked", self.seed);
            assert!(
                self.until(100, |s| s.leader().is_some()),
                "seed {}: no leader at the end",
                self.seed
            );
            self.check_prefixes();
            let metas = self.metas();
            for meta in &metas {
                assert_eq!(*meta, metas[0], "seed {}: metas differ", self.seed);
            }
            for segment in &self.acked {
                assert!(
                    metas[0].segments.contains_key(segment),
                    "seed {}: acked segment {segment} lost",
                    self.seed
                );
            }
        }
    }

    #[test]
    fn three_and_five_nodes_elect_and_commit_a_hundred_commands() {
        for n in [3, 5] {
            let mut sim = Sim::cluster(n, n);
            for _ in 0..100 {
                sim.commit_one();
            }
            sim.check_final(100);
            let metas = sim.metas();
            assert_eq!(metas[0].segments.len(), 100);
            assert_eq!(metas[0].members, (1..=n).collect::<BTreeSet<_>>());
        }
    }

    #[test]
    fn a_cut_lets_only_the_majority_side_commit() {
        let mut sim = Sim::cluster(22, 5);
        for _ in 0..10 {
            sim.commit_one();
        }
        let old = sim.leader().unwrap();
        let other = (1..=5).find(|id| *id != old).unwrap();
        for id in 1..=5 {
            sim.side.insert(id, u8::from(id != old && id != other));
        }
        let lost = 1000;
        assert!(sim.propose(old, &holders(lost, 1)));
        sim.run(150);
        let majority: Vec<u64> = (1..=5).filter(|id| *id != old && *id != other).collect();
        let leader = sim.leader().unwrap();
        assert!(majority.contains(&leader));
        let kept = sim.commit_one();
        sim.run(50);
        for id in &majority {
            let meta = &sim.nodes[id].ctl.as_ref().unwrap().meta;
            assert!(meta.segments.contains_key(&kept));
            assert!(!meta.segments.contains_key(&lost));
        }
        for id in [old, other] {
            let meta = &sim.nodes[&id].ctl.as_ref().unwrap().meta;
            assert!(!meta.segments.contains_key(&kept));
            assert!(!meta.segments.contains_key(&lost));
        }
        sim.check_final(300);
        let meta = sim.metas()[0];
        assert!(meta.segments.contains_key(&kept));
        assert!(!meta.segments.contains_key(&lost));
        assert_eq!(meta.segments.len(), 11);
    }

    #[test]
    fn killing_the_leader_during_a_proposal_loses_no_committed_command() {
        let mut sim = Sim::cluster(33, 5);
        for _ in 0..4 {
            let leader = sim.leader().unwrap();
            for _ in 0..3 {
                let segment = sim.next;
                sim.next += 1;
                sim.propose(leader, &holders(segment, 1));
            }
            sim.kill(leader);
            sim.run(80);
            for _ in 0..5 {
                sim.commit_one();
            }
            sim.restart(leader);
        }
        sim.check_final(300);
        assert!(sim.metas()[0].segments.len() >= 20);
    }

    #[test]
    fn a_learner_becomes_a_voter_and_a_removal_needs_a_majority() {
        let mut sim = Sim::cluster(44, 5);
        sim.commit_one();
        sim.nodes.insert(
            6,
            Slot {
                ctl: Some(Control::restore(6, Saved::default()).unwrap()),
                saved: Saved::default(),
                seen: 0,
            },
        );
        sim.change(ConfChangeType::AddLearnerNode, 6);
        let leader = sim.leader().unwrap();
        let ctl = sim.nodes[&leader].ctl.as_ref().unwrap();
        assert_eq!(ctl.conf.learners, vec![6]);
        assert!(!ctl.meta.members.contains(&6));
        sim.change(ConfChangeType::AddNode, 6);
        sim.run(100);
        assert!(sim.metas().iter().all(|m| m.members.len() == 6));

        let leader = sim.leader().unwrap();
        let victims: Vec<u64> = (1..=5).filter(|id| *id != leader).take(3).collect();
        for id in &victims {
            sim.kill(*id);
        }
        let dead = victims[0];
        assert!(sim.propose_conf_at_leader(ConfChangeType::RemoveNode, dead));
        sim.run(300);
        assert!(sim.metas().iter().all(|m| m.members.contains(&dead)));

        sim.restart(victims[1]);
        for _ in 0..40 {
            sim.propose_conf_at_leader(ConfChangeType::RemoveNode, dead);
            sim.run(15);
        }
        sim.run(100);
        assert!(sim.metas().iter().all(|m| !m.members.contains(&dead)));
        assert!(sim.metas().iter().all(|m| m.members.len() == 5));
    }

    #[test]
    fn a_restored_node_has_the_same_meta_and_catches_up() {
        let mut sim = Sim::cluster(55, 3);
        for _ in 0..20 {
            sim.commit_one();
        }
        sim.run(50);
        let before = sim.nodes[&2].ctl.as_ref().unwrap().meta.clone();
        sim.kill(2);
        for _ in 0..10 {
            sim.commit_one();
        }
        sim.restart(2);
        assert_eq!(sim.nodes[&2].ctl.as_ref().unwrap().meta, before);
        sim.check_final(200);
        assert_eq!(sim.metas()[0].segments.len(), 30);
    }

    #[test]
    fn a_follower_cut_during_many_commands_catches_up_from_a_snapshot() {
        let mut sim = Sim::cluster(66, 3);
        let follower = (1..=3).find(|id| Some(*id) != sim.leader()).unwrap();
        sim.side.insert(follower, 1);
        for _ in 0..2500 {
            sim.commit_one();
        }
        let leader = sim.leader().unwrap();
        assert!(
            sim.nodes[&leader]
                .ctl
                .as_ref()
                .unwrap()
                .node
                .store()
                .first_index()
                .unwrap()
                > 1
        );
        sim.heal();
        assert!(sim.until(2000, |s| {
            s.nodes[&follower].ctl.as_ref().unwrap().meta.segments.len() == 2500
        }));
        sim.check_final(100);
        let leader = sim.leader().unwrap();
        let lead = &sim.nodes[&leader].ctl.as_ref().unwrap().meta;
        let caught = &sim.nodes[&follower].ctl.as_ref().unwrap().meta;
        assert_eq!(caught, lead);
        assert!(
            sim.nodes[&follower]
                .ctl
                .as_ref()
                .unwrap()
                .node
                .store()
                .snapshot_index()
                > 0
        );
    }

    #[test]
    fn a_follower_that_lost_an_append_gets_it_again_on_the_next_tick() {
        let mut sim = Sim::cluster(7, 3);
        let leader = sim.leader().unwrap();
        let follower = (1..=3).find(|id| *id != leader).unwrap();
        let ctl = sim.ctl(leader).unwrap();
        let progress = ctl.node.raft.mut_prs().get_mut(follower).unwrap();
        progress.become_probe();
        progress.pause();
        progress.recent_active = true;
        ctl.propose(&holders(500, 1)).unwrap();
        ctl.drain().unwrap();
        ctl.tick();
        let sent = ctl.drain().unwrap();
        assert!(
            sent.iter()
                .any(|m| m.to == follower && m.get_msg_type() == MessageType::MsgAppend)
        );
    }

    #[test]
    fn a_node_saved_and_restored_after_many_commands_has_the_same_meta() {
        let mut ctl = solo();
        for segment in 1..=2500 {
            ctl.propose(&holders(segment, 1)).unwrap();
            ctl.drain().unwrap();
        }
        let saved = ctl.save().unwrap();
        assert!(saved.snapshot.get_metadata().index > 0);
        assert!(saved.entries.len() < 1000);
        let restored = Control::restore(1, saved).unwrap();
        assert_eq!(restored.meta, ctl.meta);
        assert_eq!(restored.meta.segments.len(), 2500);
    }

    #[test]
    fn the_epoch_rule_ignores_any_epoch_but_current_plus_one() {
        let mut meta = Meta::default();
        let leader = |epoch| Command::Leader {
            segment: 9,
            epoch,
            disk: 1,
        };
        let groups = |epoch| {
            Command::Groups(Groups {
                epoch,
                size: 3,
                groups: vec![vec![1, 2, 3]],
                stand_ins: vec![(0, 7)],
            })
        };
        let floor = |epoch| Command::Floor {
            from: START,
            to: Floor { epoch, value: 2 },
        };
        for epoch in [0, 2, 5] {
            for command in [
                holders(9, epoch),
                leader(epoch),
                groups(epoch),
                floor(epoch),
            ] {
                let before = meta.clone();
                meta.apply(command);
                assert_eq!(meta, before, "epoch {epoch} must be a no-op");
            }
        }
        for command in [holders(9, 1), leader(1), groups(1), floor(1)] {
            let before = meta.clone();
            meta.apply(command.clone());
            assert_ne!(meta, before);
            let applied = meta.clone();
            meta.apply(command);
            assert_eq!(meta, applied);
        }
        meta.apply(holders(9, 3));
        meta.apply(leader(3));
        assert_eq!(meta.segments[&9].holders.epoch, 1);
        assert_eq!(meta.segments[&9].leader_epoch, 1);
        meta.apply(holders(9, 2));
        meta.apply(leader(2));
        assert_eq!(meta.segments[&9].holders.epoch, 2);
        assert_eq!(meta.segments[&9].leader_epoch, 2);
    }

    #[test]
    fn a_fall_proposed_before_a_same_epoch_rise_does_not_apply_after_it() {
        let mut meta = Meta::default();
        let rise = Floor { epoch: 0, value: 5 };
        let fall = Floor { epoch: 1, value: 3 };
        meta.apply(Command::Floor {
            from: START,
            to: rise,
        });
        meta.apply(Command::Floor {
            from: START,
            to: fall,
        });
        assert_eq!(meta.floor, rise);
    }

    #[test]
    fn a_snapshot_for_a_new_learner_lists_it_in_the_conf() {
        let mut ctl = solo();
        assert!(ctl.node.store().snapshot(1, 2).is_err());
        ctl.propose_conf_change(ConfChangeType::AddLearnerNode, 2)
            .unwrap();
        ctl.drain().unwrap();
        let sent = ctl.node.store().snapshot(1, 2).unwrap();
        assert_eq!(sent.get_metadata().get_conf_state().learners, vec![2]);
        assert_eq!(sent.get_metadata().index, ctl.applied);
    }

    #[test]
    fn a_stale_isr_change_does_not_apply_and_a_shrink_does() {
        let set = |epoch: u64, ids: &[u64]| {
            Command::Holders(HolderSet {
                segment: 4,
                epoch,
                writer: 1,
                holders: ids.iter().copied().collect(),
            })
        };
        let isr = |holder_epoch: u64, ids: &[u64]| Command::Isr {
            segment: 4,
            holder_epoch,
            leader_epoch: 0,
            isr: ids.iter().copied().collect(),
        };
        let mut meta = Meta::default();
        meta.apply(set(1, &[1, 2, 3]));
        assert_eq!(meta.segments[&4].isr, BTreeSet::from([1, 2, 3]));
        meta.apply(isr(1, &[1, 2]));
        assert_eq!(meta.segments[&4].isr, BTreeSet::from([1, 2]));
        assert_eq!(Meta::decode(&meta.encode()), Some(meta.clone()));
        meta.apply(set(2, &[1, 2, 3, 4]));
        meta.apply(isr(1, &[1]));
        assert_eq!(meta.segments[&4].isr, BTreeSet::from([1, 2]));
        meta.apply(isr(2, &[1, 9]));
        assert_eq!(meta.segments[&4].isr, BTreeSet::from([1, 2]));
        meta.apply(Command::Leader {
            segment: 4,
            epoch: 1,
            disk: 1,
        });
        meta.apply(isr(2, &[1]));
        assert_eq!(meta.segments[&4].isr, BTreeSet::from([1, 2]));
        meta.apply(Command::Isr {
            segment: 4,
            holder_epoch: 2,
            leader_epoch: 1,
            isr: BTreeSet::from([1]),
        });
        assert_eq!(meta.segments[&4].isr, BTreeSet::from([1]));
        meta.apply(set(3, &[2, 3]));
        assert_eq!(meta.segments[&4].isr, BTreeSet::from([2, 3]));
    }

    #[test]
    fn commands_survive_encode_and_decode() {
        let commands = [
            Command::Groups(Groups {
                epoch: 4,
                size: 3,
                groups: vec![vec![1, 2, 3], vec![], vec![9]],
                stand_ins: vec![(2, 8), (0, 5)],
            }),
            holders(7, 3),
            Command::Leader {
                segment: 1,
                epoch: 2,
                disk: 3,
            },
            Command::Floor {
                from: Floor { epoch: 5, value: 3 },
                to: Floor { epoch: 6, value: 2 },
            },
            Command::Isr {
                segment: 3,
                holder_epoch: 2,
                leader_epoch: 5,
                isr: BTreeSet::from([1, 4]),
            },
        ];
        for command in commands {
            let bytes = command.encode();
            assert_eq!(Command::decode(&bytes), Some(command));
            assert_eq!(Command::decode(&bytes[..bytes.len() - 1]), None);
            let mut long = bytes;
            long.push(0);
            assert_eq!(Command::decode(&long), None);
        }
        assert_eq!(Command::decode(&[]), None);
        assert_eq!(Command::decode(&[9]), None);
    }

    fn grant(permission: Permission, pattern: Pattern) -> Grant {
        Grant {
            permission,
            pattern,
        }
    }

    fn populated() -> AuthState {
        let mut state = AuthState {
            epoch: 3,
            users: BTreeMap::new(),
            roles: BTreeMap::new(),
            tokens: BTreeMap::new(),
        };
        state.users.insert(
            "ada".into(),
            User {
                name: "ada".into(),
                roles: vec!["ops".into()],
            },
        );
        state.roles.insert(
            "ops".into(),
            Role {
                name: "ops".into(),
                grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
            },
        );
        state.tokens.insert(
            "t1".into(),
            TokenRecord {
                id: "t1".into(),
                secret_hash: [7; 32],
                user: "ada".into(),
                grants: vec![],
            },
        );
        state
    }

    #[test]
    fn the_auth_commands_survive_encode_and_decode() {
        let commands = [
            Command::Auth(populated()),
            Command::PutUser {
                epoch: 1,
                user: User {
                    name: "ada".into(),
                    roles: vec!["ops".into()],
                },
            },
            Command::PutRole {
                epoch: 2,
                role: Role {
                    name: "ops".into(),
                    grants: vec![grant(Permission::Read, Pattern::Exact("s".into()))],
                },
            },
            Command::Mint {
                epoch: 3,
                token: TokenRecord {
                    id: "t1".into(),
                    secret_hash: [255; 32],
                    user: "ada".into(),
                    grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
                },
            },
            Command::Revoke {
                epoch: 4,
                id: "t1".into(),
            },
            Command::DeleteUser {
                epoch: 5,
                user: "ada".into(),
            },
            Command::DeleteRole {
                epoch: 6,
                role: "ops".into(),
            },
        ];
        for command in commands {
            let bytes = command.encode();
            assert_eq!(Command::decode(&bytes), Some(command));
            assert_eq!(Command::decode(&bytes[..bytes.len() - 1]), None);
            let mut long = bytes;
            long.push(0);
            assert_eq!(Command::decode(&long), None);
        }
        assert_eq!(Command::decode(&[5]), None);
        assert_eq!(Command::decode(&[6]), None);
        assert_eq!(Command::decode(&[10]), None);
        assert_eq!(Command::decode(&[11]), None);
    }

    #[test]
    fn the_meta_round_trip_carries_a_populated_auth_state() {
        let mut meta = Meta::default();
        meta.apply(Command::PutUser {
            epoch: 1,
            user: User {
                name: "ada".into(),
                roles: vec!["ops".into()],
            },
        });
        meta.apply(Command::PutRole {
            epoch: 2,
            role: Role {
                name: "ops".into(),
                grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
            },
        });
        meta.apply(Command::Mint {
            epoch: 3,
            token: TokenRecord {
                id: "t1".into(),
                secret_hash: [7; 32],
                user: "ada".into(),
                grants: vec![],
            },
        });
        assert_eq!(meta.auth.epoch, 3);
        assert_eq!(Meta::decode(&meta.encode()), Some(meta));
    }

    #[test]
    fn the_auth_epoch_rule_ignores_any_epoch_but_current_plus_one() {
        let mut meta = Meta::default();
        let user = || User {
            name: "ada".into(),
            roles: vec!["ops".into()],
        };
        let role = || Role {
            name: "ops".into(),
            grants: vec![grant(Permission::Read, Pattern::Exact("s".into()))],
        };
        let token = || TokenRecord {
            id: "t1".into(),
            secret_hash: [1; 32],
            user: "ada".into(),
            grants: vec![grant(Permission::Read, Pattern::Exact("s".into()))],
        };
        let auth = |epoch: u64| {
            Command::Auth(AuthState {
                epoch,
                users: BTreeMap::from([("ada".into(), user())]),
                roles: BTreeMap::from([("ops".into(), role())]),
                tokens: BTreeMap::new(),
            })
        };
        for epoch in [0, 2, 5] {
            for command in [
                auth(epoch),
                Command::PutUser {
                    epoch,
                    user: user(),
                },
                Command::PutRole {
                    epoch,
                    role: role(),
                },
                Command::Mint {
                    epoch,
                    token: token(),
                },
                Command::Revoke {
                    epoch,
                    id: "t1".into(),
                },
            ] {
                let before = meta.clone();
                meta.apply(command);
                assert_eq!(meta, before, "epoch {epoch} must be a no-op");
            }
        }
        meta.apply(Command::PutUser {
            epoch: 1,
            user: user(),
        });
        assert_eq!(meta.auth.epoch, 1);
        assert_eq!(meta.auth.users["ada"], user());
        meta.apply(Command::PutRole {
            epoch: 2,
            role: role(),
        });
        meta.apply(Command::Mint {
            epoch: 3,
            token: token(),
        });
        assert_eq!(meta.auth.epoch, 3);
        assert!(meta.auth.tokens.contains_key("t1"));
        let with_token = meta.clone();
        meta.apply(Command::Revoke {
            epoch: 3,
            id: "t1".into(),
        });
        assert_eq!(meta, with_token);
        meta.apply(Command::Revoke {
            epoch: 4,
            id: "t1".into(),
        });
        assert_eq!(meta.auth.epoch, 4);
        assert!(!meta.auth.tokens.contains_key("t1"));
        meta.apply(auth(5));
        assert_eq!(meta.auth.epoch, 5);
        assert!(meta.auth.users.contains_key("ada"));
        assert!(meta.auth.roles.contains_key("ops"));
        let set = meta.clone();
        meta.apply(Command::PutUser {
            epoch: 7,
            user: user(),
        });
        assert_eq!(meta, set);
    }

    #[test]
    fn a_mint_never_wider_than_the_role_union_is_rejected() {
        let mut meta = Meta::default();
        meta.apply(Command::PutUser {
            epoch: 1,
            user: User {
                name: "ada".into(),
                roles: vec!["ops".into()],
            },
        });
        meta.apply(Command::PutRole {
            epoch: 2,
            role: Role {
                name: "ops".into(),
                grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
            },
        });
        meta.apply(Command::Mint {
            epoch: 3,
            token: TokenRecord {
                id: "t1".into(),
                secret_hash: [2; 32],
                user: "ada".into(),
                grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
            },
        });
        assert!(meta.auth.tokens.contains_key("t1"));
        let before = meta.clone();
        meta.apply(Command::Mint {
            epoch: 4,
            token: TokenRecord {
                id: "t2".into(),
                secret_hash: [3; 32],
                user: "ada".into(),
                grants: vec![grant(Permission::Destroy, Pattern::Exact("s/x".into()))],
            },
        });
        assert_eq!(meta, before);
        meta.apply(Command::Mint {
            epoch: 4,
            token: TokenRecord {
                id: "t2".into(),
                secret_hash: [3; 32],
                user: "ada".into(),
                grants: vec![],
            },
        });
        assert!(meta.auth.tokens.contains_key("t2"));
    }

    #[test]
    fn a_mint_refuses_a_taken_id_an_unknown_user_and_a_missing_role() {
        let mut meta = Meta::default();
        meta.apply(Command::PutUser {
            epoch: 1,
            user: User {
                name: "ada".into(),
                roles: vec!["ops".into()],
            },
        });
        meta.apply(Command::PutRole {
            epoch: 2,
            role: Role {
                name: "ops".into(),
                grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
            },
        });
        meta.apply(Command::Mint {
            epoch: 3,
            token: TokenRecord {
                id: "t1".into(),
                secret_hash: [2; 32],
                user: "ada".into(),
                grants: vec![],
            },
        });
        let before = meta.clone();
        meta.apply(Command::Mint {
            epoch: 4,
            token: TokenRecord {
                id: "t1".into(),
                secret_hash: [9; 32],
                user: "ada".into(),
                grants: vec![],
            },
        });
        assert_eq!(meta, before);
        meta.apply(Command::Mint {
            epoch: 4,
            token: TokenRecord {
                id: "t2".into(),
                secret_hash: [9; 32],
                user: "bob".into(),
                grants: vec![],
            },
        });
        assert_eq!(meta, before);
        meta.apply(Command::PutUser {
            epoch: 4,
            user: User {
                name: "lee".into(),
                roles: vec!["ghost".into()],
            },
        });
        meta.apply(Command::Mint {
            epoch: 5,
            token: TokenRecord {
                id: "t3".into(),
                secret_hash: [9; 32],
                user: "lee".into(),
                grants: vec![grant(Permission::Read, Pattern::Exact("s".into()))],
            },
        });
        meta.apply(Command::Mint {
            epoch: 5,
            token: TokenRecord {
                id: "t3".into(),
                secret_hash: [9; 32],
                user: "lee".into(),
                grants: vec![],
            },
        });
        assert!(meta.auth.tokens.contains_key("t3"));
    }

    #[test]
    fn a_revoke_removes_and_refuses_a_stale_or_unknown_id() {
        let mut meta = Meta::default();
        meta.apply(Command::PutUser {
            epoch: 1,
            user: User {
                name: "ada".into(),
                roles: vec!["ops".into()],
            },
        });
        meta.apply(Command::PutRole {
            epoch: 2,
            role: Role {
                name: "ops".into(),
                grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
            },
        });
        meta.apply(Command::Mint {
            epoch: 3,
            token: TokenRecord {
                id: "t1".into(),
                secret_hash: [2; 32],
                user: "ada".into(),
                grants: vec![],
            },
        });
        let before = meta.clone();
        meta.apply(Command::Revoke {
            epoch: 4,
            id: "zz".into(),
        });
        assert_eq!(meta, before);
        meta.apply(Command::Revoke {
            epoch: 3,
            id: "t1".into(),
        });
        assert_eq!(meta, before);
        meta.apply(Command::Revoke {
            epoch: 4,
            id: "t1".into(),
        });
        assert_eq!(meta.auth.epoch, 4);
        assert!(!meta.auth.tokens.contains_key("t1"));
        meta.apply(Command::Revoke {
            epoch: 5,
            id: "t1".into(),
        });
        assert_eq!(meta.auth.epoch, 4);
    }

    #[test]
    fn a_delete_user_removes_its_tokens_and_a_delete_role_keeps_the_users() {
        let mut meta = Meta::default();
        meta.apply(Command::PutUser {
            epoch: 1,
            user: User {
                name: "ada".into(),
                roles: vec!["ops".into()],
            },
        });
        meta.apply(Command::PutUser {
            epoch: 2,
            user: User {
                name: "lee".into(),
                roles: vec!["ops".into()],
            },
        });
        meta.apply(Command::PutRole {
            epoch: 3,
            role: Role {
                name: "ops".into(),
                grants: vec![grant(Permission::Publish, Pattern::Stem("s/".into()))],
            },
        });
        meta.apply(Command::Mint {
            epoch: 4,
            token: TokenRecord {
                id: "t1".into(),
                secret_hash: [2; 32],
                user: "ada".into(),
                grants: vec![],
            },
        });
        meta.apply(Command::Mint {
            epoch: 5,
            token: TokenRecord {
                id: "t2".into(),
                secret_hash: [3; 32],
                user: "lee".into(),
                grants: vec![],
            },
        });
        let with_both = meta.clone();
        meta.apply(Command::DeleteUser {
            epoch: 5,
            user: "ada".into(),
        });
        assert_eq!(meta, with_both);
        meta.apply(Command::DeleteUser {
            epoch: 7,
            user: "ada".into(),
        });
        assert_eq!(meta, with_both);
        meta.apply(Command::DeleteUser {
            epoch: 6,
            user: "ada".into(),
        });
        assert_eq!(meta.auth.epoch, 6);
        assert!(!meta.auth.users.contains_key("ada"));
        assert!(meta.auth.users.contains_key("lee"));
        assert!(!meta.auth.tokens.contains_key("t1"));
        assert!(meta.auth.tokens.contains_key("t2"));
        let without_ada = meta.clone();
        meta.apply(Command::DeleteRole {
            epoch: 6,
            role: "ops".into(),
        });
        assert_eq!(meta, without_ada);
        meta.apply(Command::DeleteRole {
            epoch: 8,
            role: "ops".into(),
        });
        assert_eq!(meta, without_ada);
        meta.apply(Command::DeleteRole {
            epoch: 7,
            role: "ops".into(),
        });
        assert_eq!(meta.auth.epoch, 7);
        assert!(!meta.auth.roles.contains_key("ops"));
        assert!(meta.auth.users.contains_key("lee"));
        let after_role = meta.clone();
        meta.apply(Command::DeleteUser {
            epoch: 8,
            user: "ada".into(),
        });
        assert_eq!(meta, after_role);
        meta.apply(Command::DeleteRole {
            epoch: 8,
            role: "ghost".into(),
        });
        assert_eq!(meta, after_role);
        meta.apply(Command::Mint {
            epoch: 8,
            token: TokenRecord {
                id: "admin".into(),
                secret_hash: [4; 32],
                user: "lee".into(),
                grants: vec![],
            },
        });
        assert_eq!(meta, after_role);
        meta.apply(Command::Mint {
            epoch: 8,
            token: TokenRecord {
                id: "t3".into(),
                secret_hash: [4; 32],
                user: "lee".into(),
                grants: vec![],
            },
        });
        assert!(meta.auth.tokens.contains_key("t3"));
    }

    #[test]
    fn the_auth_snapshot_is_refused_when_it_carries_the_admin_token() {
        let mut meta = Meta::default();
        let mut base = populated();
        base.epoch = 1;
        meta.apply(Command::Auth(base));
        let before = meta.clone();
        let mut snapshot = populated();
        snapshot.epoch = 2;
        snapshot.tokens.insert(
            "admin".into(),
            TokenRecord {
                id: "admin".into(),
                secret_hash: [9; 32],
                user: "ada".into(),
                grants: vec![],
            },
        );
        meta.apply(Command::Auth(snapshot));
        assert_eq!(meta, before);
        assert_eq!(meta.auth.epoch, 1);
        assert_eq!(meta.version, 1);
        assert_eq!(meta.auth, before.auth);
        assert!(!meta.auth.tokens.contains_key("admin"));
    }

    #[test]
    fn the_model_types_survive_postcard() {
        let state = populated();
        let bytes = postcard::to_allocvec(&state).unwrap();
        assert_eq!(postcard::from_bytes::<AuthState>(&bytes).unwrap(), state);
        for pattern in [
            Pattern::Exact("s".into()),
            Pattern::Stem("s/".into()),
            Pattern::parse("s/*").unwrap(),
        ] {
            let bytes = postcard::to_allocvec(&pattern).unwrap();
            assert_eq!(postcard::from_bytes::<Pattern>(&bytes).unwrap(), pattern);
        }
        assert_eq!(Pattern::parse("*"), None);
        for grants in [
            vec![],
            vec![
                grant(Permission::Publish, Pattern::Exact("s".into())),
                grant(Permission::Consume, Pattern::Stem("q/".into())),
            ],
        ] {
            let grant_bytes = postcard::to_allocvec(&grants).unwrap();
            assert_eq!(
                postcard::from_bytes::<Vec<Grant>>(&grant_bytes).unwrap(),
                grants
            );
        }
        let token = TokenRecord {
            id: "t9".into(),
            secret_hash: core::array::from_fn(|i| i as u8),
            user: "ada".into(),
            grants: vec![grant(Permission::Nodes, Pattern::Stem("n/".into()))],
        };
        let token_bytes = postcard::to_allocvec(&token).unwrap();
        assert_eq!(
            postcard::from_bytes::<TokenRecord>(&token_bytes).unwrap(),
            token
        );
    }

    #[test]
    fn restore_carries_auth_through_saved() {
        let mut ctl = solo();
        ctl.propose(&Command::PutUser {
            epoch: 1,
            user: User {
                name: "ada".into(),
                roles: vec!["ops".into()],
            },
        })
        .unwrap();
        ctl.drain().unwrap();
        let restored = Control::restore(1, ctl.save().unwrap()).unwrap();
        assert_eq!(restored.meta.auth.epoch, 1);
        assert!(restored.meta.auth.users.contains_key("ada"));
        assert_eq!(restored.meta, ctl.meta);
    }

    #[test]
    fn a_leader_that_removes_itself_steps_down_and_the_rest_carry_on() {
        let mut sim = Sim::cluster(7, 3);
        let old = sim.leader().unwrap();
        assert!(sim.propose_conf_at_leader(ConfChangeType::RemoveNode, old));
        assert!(sim.until(300, |s| s.leader().is_some_and(|l| l != old)));
        sim.commit_one();
        sim.run(50);
        for id in (1..=3).filter(|id| *id != old) {
            let meta = &sim.nodes[&id].ctl.as_ref().unwrap().meta;
            assert!(!meta.members.contains(&old));
            assert_eq!(meta.segments.len(), 1);
        }
    }

    fn saved_one() -> Saved {
        Control::found(1).unwrap().save().unwrap()
    }

    #[test]
    fn restore_refuses_applied_above_commit() {
        let mut saved = saved_one();
        saved.hard_state.commit = 0;
        assert!(Control::restore(1, saved).is_err());
    }

    #[test]
    fn restore_refuses_commit_above_the_last_entry() {
        let mut saved = saved_one();
        saved.hard_state.commit = 2;
        assert!(Control::restore(1, saved).is_err());
        let mut empty = Saved::default();
        empty.hard_state.commit = 1;
        assert!(Control::restore(1, empty).is_err());
    }

    #[test]
    fn restore_refuses_entries_that_are_not_contiguous_from_one() {
        let first = saved_one().entries[0].clone();
        let at = |index| Entry {
            index,
            ..first.clone()
        };
        for indexes in [vec![1, 3], vec![2], vec![1, 1]] {
            let mut saved = saved_one();
            saved.entries = indexes.into_iter().map(at).collect();
            assert!(Control::restore(1, saved).is_err());
        }
    }

    #[test]
    fn decode_refuses_a_holder_list_that_does_not_increase() {
        let bytes = holders(7, 3).encode();
        assert!(Command::decode(&bytes).is_some());
        let n = bytes.len();
        for (a, b) in [(1u64, 1u64), (2, 1)] {
            let mut bad = bytes.clone();
            bad[n - 16..n - 8].copy_from_slice(&a.to_le_bytes());
            bad[n - 8..].copy_from_slice(&b.to_le_bytes());
            assert_eq!(Command::decode(&bad), None);
        }
    }

    fn solo() -> Control {
        let mut ctl = Control::found(1).unwrap();
        for _ in 0..30 {
            ctl.tick();
            ctl.drain().unwrap();
        }
        assert_eq!(ctl.node.raft.state, StateRole::Leader);
        ctl
    }

    #[test]
    fn a_node_reports_its_role_term_and_learners() {
        let mut ctl = Control::found(1).unwrap();
        assert!(!ctl.is_leader());
        assert_eq!(ctl.leader(), None);
        let before = ctl.term();
        for _ in 0..30 {
            ctl.tick();
            ctl.drain().unwrap();
        }
        assert!(ctl.is_leader());
        assert_eq!(ctl.leader(), Some(1));
        assert!(ctl.term() > before);
        assert!(ctl.learners().is_empty());
        ctl.propose_conf_change(ConfChangeType::AddLearnerNode, 2)
            .unwrap();
        ctl.drain().unwrap();
        assert_eq!(ctl.learners(), [2]);
    }

    #[test]
    fn a_change_that_leaves_no_voter_is_refused_at_propose() {
        let mut ctl = solo();
        assert!(
            ctl.propose_conf_change(ConfChangeType::RemoveNode, 1)
                .is_err()
        );
        assert!(
            ctl.propose_conf_change(ConfChangeType::AddLearnerNode, 1)
                .is_err()
        );
        ctl.propose(&holders(1, 1)).unwrap();
        ctl.drain().unwrap();
        assert!(ctl.meta.segments.contains_key(&1));
        assert_eq!(ctl.meta.members, BTreeSet::from([1]));
    }

    #[test]
    fn a_rejected_conf_change_entry_does_not_stop_the_commands_after_it() {
        let mut ctl = solo();
        let (change, context) = conf_change(ConfChangeType::RemoveNode, 1);
        ctl.node.propose_conf_change(context, change).unwrap();
        ctl.propose(&holders(1, 1)).unwrap();
        ctl.drain().unwrap();
        assert!(ctl.meta.segments.contains_key(&1));
        assert_eq!(ctl.meta.members, BTreeSet::from([1]));
        assert_eq!(ctl.conf.voters, vec![1]);
        assert_eq!(ctl.meta.version, 2);
        assert_eq!(ctl.applied, ctl.node.store().last_index().unwrap());
    }

    fn schedule(seed: u64) {
        let mut sim = Sim::cluster(seed, 5);
        sim.drop_pct = sim.rng.below(21);
        sim.delay = 1 + sim.rng.below(4);
        for step in 0..300 {
            match sim.rng.below(80) {
                0..=11 => {
                    let ids = sim.alive();
                    let any = ids[sim.rng.below(ids.len() as u64) as usize];
                    let id = sim.leader().unwrap_or(any);
                    let segment = sim.next;
                    sim.next += 1;
                    sim.propose(id, &holders(segment, 1));
                }
                12 => {
                    sim.side.clear();
                    for id in 1..=5 {
                        let side = sim.rng.below(2) as u8;
                        sim.side.insert(id, side);
                    }
                }
                13 => sim.side.clear(),
                14 => {
                    let ids = sim.alive();
                    if ids.len() > 1 {
                        let id = ids[sim.rng.below(ids.len() as u64) as usize];
                        sim.kill(id);
                    }
                }
                15 | 16 => {
                    let id = 1 + sim.rng.below(5);
                    sim.restart(id);
                }
                17..=19 => {
                    let ids = sim.alive();
                    let id = ids[sim.rng.below(ids.len() as u64) as usize];
                    let view = sim.ctl(id).unwrap().meta.clone();
                    let command = match sim.rng.below(3) {
                        0 => {
                            let segment = 1 + sim.rng.below(sim.next);
                            let current = view.segments.get(&segment).map_or(0, |s| s.leader_epoch);
                            Command::Leader {
                                segment,
                                epoch: current + 1,
                                disk: 1 + sim.rng.below(5),
                            }
                        }
                        1 => Command::Groups(Groups {
                            epoch: view.groups.epoch + 1,
                            size: 3,
                            groups: vec![vec![1, 2, 3], vec![3, 4, 5]],
                            stand_ins: vec![(0, 9)],
                        }),
                        _ => Command::Floor {
                            from: view.floor,
                            to: Floor {
                                epoch: view.floor.epoch + 1,
                                value: sim.rng.below(3) as u8,
                            },
                        },
                    };
                    sim.propose(id, &command);
                }
                20..=23 => {
                    let node = 1 + sim.rng.below(5);
                    sim.propose_conf_at_leader(ConfChangeType::AddNode, node);
                }
                24 | 25 => {
                    let node = 1 + sim.rng.below(5);
                    if sim.leader() != Some(node) {
                        sim.propose_conf_at_leader(ConfChangeType::RemoveNode, node);
                    }
                }
                _ => {}
            }
            sim.pump();
            if step % 50 == 49 {
                sim.check_prefixes();
            }
        }
        sim.heal();
        sim.run(300);
        for id in 1..=5 {
            sim.change(ConfChangeType::AddNode, id);
        }
        sim.commit_one();
        sim.check_final(600);
    }

    #[test]
    fn seeded_search_keeps_logs_leaders_and_acked_commands() {
        for seed in 1..=1000 {
            schedule(seed);
        }
        println!("CONTROL SEARCH PASS seeds=1000");
    }
}
