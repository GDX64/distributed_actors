//! One node's copy of a group, without the network, the clock or the disk:
//! it is told what happened and returns what to do. raft-rs keeps the log
//! identical on every copy, and this turns it into the promises of
//! [`Raft`](crate::Raft): each command applied once, and no old reads.

use std::collections::{BTreeMap, BTreeSet};
use std::mem;

use darin::{ActorAddr, Error, NodeId};
use raft::eraftpb::{Entry, Message, Snapshot};
use raft::{Config, RawNode, SnapshotStatus};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::StateMachine;
use crate::log::{Log, decode, encode};
use crate::storage::{Saved, Write};

/// A leader is heard from this often...
const HEARTBEAT_TICKS: usize = 2;
/// ...and replaced after a silence of between one and two times this.
const ELECTION_TICKS: usize = 10;
/// How long to wait for a command to be applied before sending it again.
const COMMAND_RETRY_TICKS: u64 = 20;
/// How long to wait for a query to be confirmed before asking again. Short,
/// because a new leader ignores queries for a moment.
const QUERY_RETRY_TICKS: u64 = 4;
const MAX_MESSAGE_SIZE: u64 = 1024 * 1024;

pub(crate) struct Settings {
    /// How long a request is kept.
    pub(crate) request_ticks: u64,
    /// How many commands to apply before replacing them by the state.
    pub(crate) snapshot_every: u64,
    /// A leader is replaced after a silence in this range. Fixed by tests,
    /// because raft-rs picks from it with its own random numbers.
    pub(crate) election_ticks: (usize, usize),
}

impl Settings {
    pub(crate) fn new(request_ticks: u64) -> Self {
        Self {
            request_ticks,
            snapshot_every: 1000,
            election_ticks: (ELECTION_TICKS, 2 * ELECTION_TICKS),
        }
    }
}

/// What the owner of a [`Replica`] has to do.
pub(crate) struct Effects<M: StateMachine> {
    pub(crate) messages: Vec<Message>,
    /// To save, and then call [`Replica::saved`]. There is at most one
    /// write at a time.
    pub(crate) write: Option<Write>,
    /// The results of commands and queries, by request.
    pub(crate) outputs: Vec<(u64, Result<M::Output, Error>)>,
    pub(crate) answers: Vec<(u64, Result<M::Answer, Error>)>,
}

impl<M: StateMachine> Default for Effects<M> {
    fn default() -> Self {
        Self {
            messages: Vec::new(),
            write: None,
            outputs: Vec::new(),
            answers: Vec::new(),
        }
    }
}

pub(crate) struct Replica<M: StateMachine> {
    /// Differs in each run of the node, so that its requests cannot be taken
    /// for those from before a restart.
    me: ActorAddr,
    settings: Settings,
    raft: RawNode<Log>,
    state: State<M>,
    /// The last log entry applied to `state`.
    applied: u64,
    /// The last leader known, or 0.
    leader: u64,
    /// What to do once the write being saved is safe. Until then nothing
    /// else is taken from `raft`, which can still be given messages.
    saving: Option<AfterSave>,
    ticks: u64,
    last_request: u64,
    last_attempt: u64,
    proposals: BTreeMap<u64, Proposal>,
    queries: BTreeMap<u64, PendingQuery<M>>,
    effects: Effects<M>,
}

/// What a snapshot holds. Everything that decides how an entry is applied
/// must be in here, or a copy made from a snapshot would differ.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct State<M: StateMachine> {
    machine: M,
    /// By each run of a node.
    seen: BTreeMap<ActorAddr, Seen>,
}

/// Which commands of one sender were applied. A command that is sent again
/// can be in the log more than once.
#[derive(Default, Serialize, Deserialize)]
struct Seen {
    /// The sender is done with every request before this one.
    settled: u64,
    /// The requests from `settled` on that were applied.
    applied: BTreeSet<u64>,
}

impl Seen {
    /// Whether to apply a command, which is then taken as applied.
    fn first_time(&mut self, key: &CommandKey) -> bool {
        self.settled = self.settled.max(key.settled);
        self.applied = self.applied.split_off(&self.settled);
        key.request >= self.settled && self.applied.insert(key.request)
    }
}

/// Goes in the log with a command.
#[derive(Serialize, Deserialize)]
struct CommandKey {
    from: ActorAddr,
    request: u64,
    /// The oldest request the sender was still waiting for.
    settled: u64,
}

/// Goes with a query to the leader and back. Each attempt has its own:
/// raft-rs would take a late confirmation of the first attempt for one of
/// the second, and of the queries of others that came in between.
#[derive(Serialize, Deserialize)]
struct QueryKey {
    from: ActorAddr,
    request: u64,
    attempt: u64,
}

struct Proposal {
    command: Vec<u8>,
    retry_at: u64,
    expires: u64,
}

struct PendingQuery<M: StateMachine> {
    query: M::Query,
    /// What must be applied before answering, once the leader has told.
    index: Option<u64>,
    retry_at: u64,
    expires: u64,
}

/// Work that relies on a write having been saved.
struct AfterSave {
    /// How raft-rs calls the write.
    number: u64,
    messages: Vec<Message>,
    /// The state of another node, to continue from.
    snapshot: Option<Snapshot>,
}

impl<M: StateMachine> Replica<M> {
    pub(crate) fn new(
        me: ActorAddr,
        voters: BTreeSet<NodeId>,
        saved: Option<Saved>,
        settings: Settings,
    ) -> Result<Self, Error> {
        let mut log = Log::new(me.node, voters);
        if let Some(saved) = saved {
            log.load(saved)?;
        }
        let applied = log.snapshot_index();
        let state = match applied {
            0 => State {
                machine: M::default(),
                seen: BTreeMap::new(),
            },
            _ => decode(&log.snapshot().data)?,
        };
        let config = Config {
            id: me.node.0,
            election_tick: ELECTION_TICKS,
            min_election_tick: settings.election_ticks.0,
            max_election_tick: settings.election_ticks.1,
            heartbeat_tick: HEARTBEAT_TICKS,
            applied,
            max_size_per_msg: MAX_MESSAGE_SIZE,
            // Together these keep a node that was cut off from unseating a
            // leader that works, and make a leader that is cut off resign.
            check_quorum: true,
            pre_vote: true,
            ..Config::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let raft = RawNode::new(&config, log, &logger).map_err(Error::custom)?;
        Ok(Self {
            me,
            settings,
            raft,
            state,
            applied,
            leader: 0,
            saving: None,
            ticks: 0,
            last_request: 0,
            last_attempt: 0,
            proposals: BTreeMap::new(),
            queries: BTreeMap::new(),
            effects: Effects::default(),
        })
    }

    /// Starts a command, and returns the request its output will have.
    pub(crate) fn propose(&mut self, command: &M::Command) -> Result<u64, Error> {
        let command = checked(command)?;
        let request = self.new_request();
        self.proposals.insert(
            request,
            Proposal {
                command,
                retry_at: 0,
                expires: self.ticks + self.settings.request_ticks,
            },
        );
        self.send_requests()?;
        Ok(request)
    }

    /// Starts a query, and returns the request its answer will have.
    pub(crate) fn query(&mut self, query: M::Query) -> Result<u64, Error> {
        let request = self.new_request();
        self.queries.insert(
            request,
            PendingQuery {
                query,
                index: None,
                retry_at: 0,
                expires: self.ticks + self.settings.request_ticks,
            },
        );
        self.send_requests()?;
        Ok(request)
    }

    /// Takes a message of another copy.
    pub(crate) fn step(&mut self, message: Message) {
        // One that cannot be used is like one that was lost.
        let _ = self.raft.step(message);
    }

    pub(crate) fn tick(&mut self) -> Result<(), Error> {
        self.ticks += 1;
        // Until a snapshot is saved, `applied` is behind the start of the log,
        // and raft-rs panics if it starts an election from there.
        let restoring = self.saving.as_ref().is_some_and(|w| w.snapshot.is_some());
        if !restoring {
            self.raft.tick();
        }

        self.end_needless_snapshots();

        let now = self.ticks;
        for (request, _) in self.proposals.extract_if(.., |_, p| p.expires <= now) {
            self.effects.outputs.push((request, Err(Error::Timeout)));
        }
        for (request, _) in self.queries.extract_if(.., |_, q| q.expires <= now) {
            self.effects.answers.push((request, Err(Error::Timeout)));
        }
        self.send_requests()
    }

    /// The last write returned by [`advance`](Self::advance) is safe.
    pub(crate) fn saved(&mut self) -> Result<(), Error> {
        match self.saving.take() {
            Some(work) => self.after_save(work),
            None => Ok(()),
        }
    }

    pub(crate) fn peer_found(&mut self) {
        // Brings it up to date without waiting for the next heartbeat.
        self.raft.ping();
    }

    /// What was sent to `node` may not have arrived. raft-rs would wait
    /// forever for the outcome of a snapshot.
    pub(crate) fn peer_lost(&mut self, node: NodeId) {
        self.raft.report_unreachable(node.0);
        self.raft.report_snapshot(node.0, SnapshotStatus::Failure);
    }

    /// Goes on until there is nothing to do or a write has to be saved, and
    /// returns what to do for it. Call it after every other method.
    pub(crate) fn advance(&mut self) -> Result<Effects<M>, Error> {
        self.follow_leader()?;
        while self.saving.is_none() && self.raft.has_ready() {
            let mut ready = self.raft.ready();
            self.effects.messages.extend(ready.take_messages());
            let committed = ready.take_committed_entries();
            let reads = ready.take_read_states();
            let entries = ready.take_entries();
            let must_save = ready.must_sync();
            let work = AfterSave {
                number: ready.number(),
                messages: ready.take_persisted_messages(),
                snapshot: Some(ready.snapshot().clone()).filter(|s| !s.is_empty()),
            };

            let log = self.raft.mut_store();
            if let Some(snapshot) = &work.snapshot {
                log.restore(snapshot.clone());
            }
            log.append(&entries);
            if let Some(hard_state) = ready.hs() {
                log.hard_state = hard_state.clone();
            }
            self.raft.advance_append_async(ready);

            if !committed.is_empty() {
                self.apply(committed)?;
            }
            for read in reads {
                let key: QueryKey = decode(&read.request_ctx)?;
                // It can also be for this node before it restarted.
                if key.from == self.me
                    && let Some(query) = self.queries.get_mut(&key.request)
                {
                    query.index.get_or_insert(read.index);
                }
            }
            self.answer_queries();

            let compacted = self.compact()?;
            let log = self.raft.store();
            let write = if compacted {
                Some(log.write(Some(log.snapshot()), log.entries())?)
            } else if must_save {
                Some(log.write(work.snapshot.as_ref(), &entries)?)
            } else {
                // Only the commit index changed, which the leader tells again.
                None
            };
            match write {
                Some(write) => {
                    self.saving = Some(work);
                    self.effects.write = Some(write);
                }
                None => self.after_save(work)?,
            }
        }
        Ok(mem::take(&mut self.effects))
    }

    /// raft-rs 0.7.0 can take a node for one that is behind, because of a late
    /// refusal, and send it a snapshot of what it is known to have. It then
    /// waits for the node to get further, which needs entries that it does not
    /// send while it waits.
    fn end_needless_snapshots(&mut self) {
        let nodes: Vec<u64> = self
            .raft
            .raft
            .prs()
            .iter()
            .filter(|(_, progress)| progress.is_snapshot_caught_up())
            .map(|(node, _)| *node)
            .collect();
        for node in nodes {
            self.raft.report_snapshot(node, SnapshotStatus::Finish);
        }
    }

    fn new_request(&mut self) -> u64 {
        self.last_request += 1;
        self.last_request
    }

    /// Sends every request to a new leader at once: the last one may have
    /// lost them.
    fn follow_leader(&mut self) -> Result<(), Error> {
        let leader = self.raft.raft.leader_id;
        if leader == self.leader {
            return Ok(());
        }
        self.leader = leader;
        for proposal in self.proposals.values_mut() {
            proposal.retry_at = 0;
        }
        for query in self.queries.values_mut() {
            query.retry_at = 0;
        }
        self.send_requests()
    }

    /// Sends the requests that are due to the leader, if there is one.
    fn send_requests(&mut self) -> Result<(), Error> {
        if self.raft.raft.leader_id == 0 {
            return Ok(());
        }
        let settled = match self.proposals.first_key_value() {
            Some((oldest, _)) => *oldest,
            None => self.last_request + 1,
        };
        for (request, proposal) in &mut self.proposals {
            if proposal.retry_at > self.ticks {
                continue;
            }
            let key = encode(&CommandKey {
                from: self.me,
                request: *request,
                settled,
            })?;
            if self.raft.propose(key, proposal.command.clone()).is_ok() {
                proposal.retry_at = self.ticks + COMMAND_RETRY_TICKS;
            }
        }
        for (request, query) in &mut self.queries {
            if query.index.is_some() || query.retry_at > self.ticks {
                continue;
            }
            self.last_attempt += 1;
            self.raft.read_index(encode(&QueryKey {
                from: self.me,
                request: *request,
                attempt: self.last_attempt,
            })?);
            query.retry_at = self.ticks + QUERY_RETRY_TICKS;
        }
        Ok(())
    }

    fn after_save(&mut self, work: AfterSave) -> Result<(), Error> {
        self.raft.on_persist_ready(work.number);
        self.effects.messages.extend(work.messages);
        if let Some(snapshot) = work.snapshot {
            self.state = decode(&snapshot.data)?;
            self.applied = snapshot.get_metadata().index;
            self.raft.advance_apply_to(self.applied);
            self.answer_applied_elsewhere();
            self.answer_queries();
        }
        Ok(())
    }

    fn apply(&mut self, entries: Vec<Entry>) -> Result<(), Error> {
        for entry in entries {
            self.applied = entry.index;
            // A new leader adds an entry with no command.
            if entry.context.is_empty() {
                continue;
            }
            let key: CommandKey = decode(&entry.context)?;
            if !self
                .state
                .seen
                .entry(key.from)
                .or_default()
                .first_time(&key)
            {
                continue;
            }
            let output = self.state.machine.apply(decode(&entry.data)?);
            if key.from == self.me && self.proposals.remove(&key.request).is_some() {
                self.effects.outputs.push((key.request, Ok(output)));
            }
        }
        self.raft.advance_apply_to(self.applied);
        Ok(())
    }

    /// Ends the commands of this node that a snapshot shows were applied.
    /// Only the nodes that applied them know the outputs.
    fn answer_applied_elsewhere(&mut self) {
        let Some(seen) = self.state.seen.get(&self.me) else {
            return;
        };
        let applied = self
            .proposals
            .extract_if(.., |request, _| seen.applied.contains(request));
        for (request, _) in applied {
            let error = Error::custom("the command was applied, but its output was lost");
            self.effects.outputs.push((request, Err(error)));
        }
    }

    /// Answers the queries whose entries have been applied.
    fn answer_queries(&mut self) {
        let applied = self.applied;
        let ready = self
            .queries
            .extract_if(.., |_, query| query.index.is_some_and(|i| i <= applied));
        for (request, pending) in ready {
            let answer = self.state.machine.query(pending.query);
            self.effects.answers.push((request, Ok(answer)));
        }
    }

    /// Replaces the applied entries by the state, if there are many.
    fn compact(&mut self) -> Result<bool, Error> {
        let log = self.raft.mut_store();
        // While a snapshot of another node is saved, `applied` is behind it.
        if self.applied < log.snapshot_index() + self.settings.snapshot_every {
            return Ok(false);
        }
        // The entries are about to be gone, so it must be possible to go back.
        log.compact(self.applied, checked(&self.state)?)?;
        Ok(true)
    }
}

/// Encodes something that every copy must be able to decode later.
fn checked<T: Serialize + DeserializeOwned>(value: &T) -> Result<Vec<u8>, Error> {
    let bytes = encode(value)?;
    decode::<T>(&bytes)?;
    Ok(bytes)
}

#[cfg(test)]
impl<M: StateMachine> Replica<M> {
    pub(crate) fn machine(&self) -> &M {
        &self.state.machine
    }

    pub(crate) fn last_index(&self) -> u64 {
        self.raft.raft.raft_log.last_index()
    }

    /// The term this node leads, if it is a leader.
    pub(crate) fn leads(&self) -> Option<u64> {
        (self.raft.raft.state == raft::StateRole::Leader).then_some(self.raft.raft.term)
    }
}
