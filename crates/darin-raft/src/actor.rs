//! The actor that runs a node's copy of a group. raft-rs decides what to
//! do, and this does it: keeps time, sends messages, saves the log and
//! applies commands.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use darin::prelude::*;
use darin::{ActorAddr, DEFAULT_ASK_TIMEOUT, Error};
use raft::eraftpb::{Entry, Message, MessageType, Snapshot};
use raft::{Config, RawNode, SnapshotStatus};
use serde::{Deserialize, Serialize};

use crate::StateMachine;
use crate::log::{Log, decode, encode, parse, to_bytes};
use crate::storage::{RaftStorage, Write, storage_of};

/// The unit of time of raft-rs.
const TICK: Duration = Duration::from_millis(50);
/// A leader is heard from this often...
const HEARTBEAT_TICKS: usize = 2;
/// ...and replaced after a silence of between one and two times this.
const ELECTION_TICKS: usize = 10;
/// How long a request is kept. By then nobody waits for the answer.
const REQUEST_TICKS: u64 = (DEFAULT_ASK_TIMEOUT.as_millis() / TICK.as_millis()) as u64;
/// How many commands to apply before replacing them by the state.
const SNAPSHOT_EVERY: u64 = 1000;
const MAX_MESSAGE_SIZE: u64 = 1024 * 1024;

/// One node's copy of a replicated state machine. Register it on every voter
/// and use it through [`use_raft`](crate::use_raft).
pub struct RaftActor<M: StateMachine> {
    group: String,
    storage: Arc<dyn RaftStorage>,
    machine: M,
    /// The last log entry applied to `machine`.
    applied: u64,
    raft: RawNode<Log>,
    /// What to do once the write being saved is safe. Until then nothing
    /// else is taken from `raft`, which can still be given messages.
    saving: Option<AfterSave>,
    ticks: u64,
    /// Numbers the requests made to this actor.
    next_request: u64,
    proposals: BTreeMap<u64, Proposal<M>>,
    queries: BTreeMap<u64, PendingQuery<M>>,
}

/// Work that relies on a write having been saved.
struct AfterSave {
    /// How raft-rs calls the write.
    number: u64,
    messages: Vec<Message>,
    /// The state of another node, to continue from.
    snapshot: Option<Snapshot>,
}

struct Proposal<M: StateMachine> {
    /// The encoded command, until there is a leader to give it to. It is
    /// given once, because it would be applied each time.
    unsent: Option<Vec<u8>>,
    /// The leader it was sent to, if on another node.
    sent_to: Option<NodeId>,
    reply: ReplyTo<Result<M::Output, Error>>,
    expires: u64,
}

struct PendingQuery<M: StateMachine> {
    query: M::Query,
    reply: ReplyTo<M::Answer>,
    /// What must be applied before answering, once the leader has told.
    index: Option<u64>,
    expires: u64,
}

/// Identifies a request in the whole group. The address tells this run of
/// the actor from one before a restart.
#[derive(Serialize, Deserialize)]
struct RequestKey {
    from: ActorAddr,
    request: u64,
}

#[derive(Serialize, Deserialize)]
pub struct RaftArgs {
    pub(crate) group: String,
    pub(crate) voters: BTreeSet<NodeId>,
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub enum RaftMessage<M: StateMachine> {
    Propose {
        command: M::Command,
        reply: ReplyTo<Result<M::Output, Error>>,
    },
    Query {
        query: M::Query,
        reply: ReplyTo<M::Answer>,
    },
    /// A message of raft-rs from another copy.
    Step(Vec<u8>),
    Tick,
    /// The write in progress is safe, or failed.
    Saved(Result<(), Error>),
    PeerFound,
    PeerLost(NodeId),
}

impl<M: StateMachine> Actor for RaftActor<M> {
    const NAME: &'static str = M::NAME;

    type Args = RaftArgs;
    type Msg = RaftMessage<M>;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, args: RaftArgs) -> Result<Self, Error> {
        let RaftArgs { group, voters } = args;
        let storage = storage_of(cx)?;
        let saved = {
            let (storage, group) = (storage.clone(), group.clone());
            tokio::task::spawn_blocking(move || storage.load(&group))
                .await
                .map_err(Error::custom)??
        };

        let mut log = Log::new(cx.node_id(), voters);
        if let Some(saved) = saved {
            log.load(saved)?;
        }
        let applied = log.snapshot_index();
        let machine = match applied {
            0 => M::default(),
            _ => decode(&log.snapshot().data)?,
        };
        let config = Config {
            id: cx.node_id().0,
            election_tick: ELECTION_TICKS,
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

        cx.on_discover::<Self>(discovery_key(&group), |change| match change {
            Discovery::Found(_) => RaftMessage::PeerFound,
            Discovery::Lost(peer) => RaftMessage::PeerLost(peer.addr().node),
        });
        cx.spawn_task(tick());
        Ok(RaftActor {
            group,
            storage,
            machine,
            applied,
            raft,
            saving: None,
            ticks: 0,
            next_request: 0,
            proposals: BTreeMap::new(),
            queries: BTreeMap::new(),
        })
    }

    fn handle(&mut self, msg: RaftMessage<M>, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            RaftMessage::Propose { command, reply } => {
                // Every copy must be able to decode it, or none could go on.
                let encoded =
                    encode(&command).and_then(|bytes| decode::<M::Command>(&bytes).map(|_| bytes));
                match encoded {
                    Ok(command) => {
                        let proposal = Proposal {
                            unsent: Some(command),
                            sent_to: None,
                            reply,
                            expires: self.ticks + REQUEST_TICKS,
                        };
                        let request = self.new_request();
                        self.proposals.insert(request, proposal);
                        self.propose(request, ctx)?;
                    }
                    Err(error) => reply.send(Err(error)),
                }
            }
            RaftMessage::Query { query, reply } => {
                let pending = PendingQuery {
                    query,
                    reply,
                    index: None,
                    expires: self.ticks + REQUEST_TICKS,
                };
                let request = self.new_request();
                self.queries.insert(request, pending);
                self.raft.read_index(request_key(request, ctx)?);
            }
            RaftMessage::Step(message) => {
                // One that cannot be used is like one that was lost.
                if let Ok(message) = parse(&message) {
                    let _ = self.raft.step(message);
                }
            }
            RaftMessage::Tick => {
                ctx.spawn_task(tick());
                self.ticks += 1;
                self.raft.tick();
                self.retry_requests(ctx)?;
            }
            RaftMessage::Saved(result) => {
                result?;
                if let Some(work) = self.saving.take() {
                    self.after_save(work, ctx)?;
                }
            }
            // Brings it up to date without waiting for the next heartbeat.
            RaftMessage::PeerFound => self.raft.ping(),
            RaftMessage::PeerLost(node) => {
                self.report_lost(node);
                // Whether it got these commands is not known.
                let lost = self
                    .proposals
                    .extract_if(.., |_, proposal| proposal.sent_to == Some(node));
                for (_, proposal) in lost {
                    proposal.reply.send(Err(Error::NodeLost));
                }
            }
        }
        self.advance(ctx)
    }

    fn discovery_key(&self) -> Option<String> {
        Some(discovery_key(&self.group))
    }
}

async fn tick<M: StateMachine>() -> Option<RaftMessage<M>> {
    tokio::time::sleep(TICK).await;
    Some(RaftMessage::Tick)
}

fn discovery_key(group: &str) -> String {
    format!("raft.{group}")
}

fn request_key<M: StateMachine>(request: u64, ctx: &Ctx<RaftActor<M>>) -> Result<Vec<u8>, Error> {
    let from = ctx.myself().addr();
    encode(&RequestKey { from, request })
}

impl<M: StateMachine> RaftActor<M> {
    fn new_request(&mut self) -> u64 {
        self.next_request += 1;
        self.next_request
    }

    /// Gives a command to the leader, if one is known.
    fn propose(&mut self, request: u64, ctx: &Ctx<Self>) -> Result<(), Error> {
        let Some(proposal) = self.proposals.get_mut(&request) else {
            return Ok(());
        };
        if let Some(command) = &proposal.unsent {
            let key = request_key(request, ctx)?;
            if self.raft.propose(key, command.clone()).is_ok() {
                proposal.unsent = None;
            }
        }
        Ok(())
    }

    fn retry_requests(&mut self, ctx: &Ctx<Self>) -> Result<(), Error> {
        let now = self.ticks;
        self.proposals.retain(|_, proposal| proposal.expires > now);
        self.queries.retain(|_, query| query.expires > now);

        let proposals: Vec<u64> = self.proposals.keys().copied().collect();
        for request in proposals {
            self.propose(request, ctx)?;
        }
        // Unlike a command, a query can be sent again.
        for (request, query) in &self.queries {
            if query.index.is_none() {
                self.raft.read_index(request_key(*request, ctx)?);
            }
        }
        Ok(())
    }

    /// Does what raft-rs has ready, until it has nothing more or a write has
    /// to be saved first.
    fn advance(&mut self, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        while self.saving.is_none() && self.raft.has_ready() {
            let mut ready = self.raft.ready();
            let messages = ready.take_messages();
            let committed = ready.take_committed_entries();
            let reads = ready.take_read_states();
            let entries = ready.take_entries();
            let snapshot = Some(ready.snapshot().clone()).filter(|s| !s.is_empty());
            let must_save = ready.must_sync();
            let work = AfterSave {
                number: ready.number(),
                messages: ready.take_persisted_messages(),
                snapshot,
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

            self.send(messages, ctx)?;
            if !committed.is_empty() {
                self.apply(committed, ctx)?;
            }
            for read in reads {
                let key: RequestKey = decode(&read.request_ctx)?;
                // It can also be for this node before it restarted.
                if key.from == ctx.myself().addr()
                    && let Some(query) = self.queries.get_mut(&key.request)
                {
                    query.index = Some(read.index);
                }
            }
            self.answer_queries();

            let write = if self.compact()? {
                let log = self.raft.store();
                Some(log.write(Some(log.snapshot()), log.entries())?)
            } else if must_save {
                let log = self.raft.store();
                Some(log.write(work.snapshot.as_ref(), &entries)?)
            } else {
                None
            };
            match write {
                Some(write) => {
                    self.saving = Some(work);
                    self.save(write, ctx);
                }
                None => self.after_save(work, ctx)?,
            }
        }
        Ok(())
    }

    fn save(&self, write: Write, ctx: &mut Ctx<Self>) {
        let (storage, group) = (self.storage.clone(), self.group.clone());
        let save = tokio::task::spawn_blocking(move || storage.save(&group, write));
        ctx.spawn_task(async move {
            let result = save.await.map_err(Error::custom).flatten();
            Some(RaftMessage::Saved(result))
        });
    }

    fn after_save(&mut self, work: AfterSave, ctx: &Ctx<Self>) -> Result<(), Error> {
        self.raft.on_persist_ready(work.number);
        if let Some(snapshot) = work.snapshot {
            self.machine = decode(&snapshot.data)?;
            self.applied = snapshot.get_metadata().index;
            self.raft.advance_apply_to(self.applied);
            self.answer_queries();
        }
        self.send(work.messages, ctx)
    }

    fn apply(&mut self, entries: Vec<Entry>, ctx: &Ctx<Self>) -> Result<(), Error> {
        for entry in entries {
            self.applied = entry.index;
            // A new leader adds an entry with no command.
            if entry.data.is_empty() && entry.context.is_empty() {
                continue;
            }
            let output = self.machine.apply(decode(&entry.data)?);
            let key: RequestKey = decode(&entry.context)?;
            if key.from == ctx.myself().addr()
                && let Some(proposal) = self.proposals.remove(&key.request)
            {
                proposal.reply.send(Ok(output));
            }
        }
        self.raft.advance_apply_to(self.applied);
        Ok(())
    }

    /// Answers the queries whose entries have been applied.
    fn answer_queries(&mut self) {
        let applied = self.applied;
        let ready = self
            .queries
            .extract_if(.., |_, query| query.index.is_some_and(|i| i <= applied));
        for (_, pending) in ready {
            pending.reply.send(self.machine.query(pending.query));
        }
    }

    /// Replaces the applied entries by the state, if there are many.
    fn compact(&mut self) -> Result<bool, Error> {
        let log = self.raft.mut_store();
        // While a snapshot of another node is saved, `applied` is behind it.
        if self.applied < log.snapshot_index() + SNAPSHOT_EVERY {
            return Ok(false);
        }
        log.compact(self.applied, encode(&self.machine)?)?;
        Ok(true)
    }

    fn send(&mut self, messages: Vec<Message>, ctx: &Ctx<Self>) -> Result<(), Error> {
        if messages.is_empty() {
            return Ok(());
        }
        let peers = ctx.discover::<Self>(&discovery_key(&self.group));
        for message in messages {
            let to = NodeId(message.to);
            let peer = peers.iter().find(|peer| peer.addr().node == to);
            match message.get_msg_type() {
                MessageType::MsgPropose => self.forwarded(&message, peer.is_some(), ctx)?,
                MessageType::MsgSnapshot if peer.is_none() => self.report_lost(to),
                _ => {}
            }
            if let Some(peer) = peer {
                peer.send(RaftMessage::Step(to_bytes(&message)?));
            }
        }
        Ok(())
    }

    /// Notes where commands were sent, or, if the leader cannot be reached,
    /// keeps them for the next one.
    fn forwarded(&mut self, message: &Message, sent: bool, ctx: &Ctx<Self>) -> Result<(), Error> {
        for entry in message.get_entries() {
            let key: RequestKey = decode(&entry.context)?;
            if key.from == ctx.myself().addr()
                && let Some(proposal) = self.proposals.get_mut(&key.request)
            {
                if sent {
                    proposal.sent_to = Some(NodeId(message.to));
                } else {
                    proposal.unsent = Some(entry.data.to_vec());
                }
            }
        }
        Ok(())
    }

    /// Tells raft-rs that what it sent to `node` may not have arrived. It
    /// would wait forever for the outcome of a snapshot.
    fn report_lost(&mut self, node: NodeId) {
        self.raft.report_unreachable(node.0);
        self.raft.report_snapshot(node.0, SnapshotStatus::Failure);
    }
}
