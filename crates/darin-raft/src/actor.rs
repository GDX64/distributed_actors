//! The actor that runs a node's [`Replica`]: it keeps time, passes messages
//! between the nodes, saves writes and replies to requests.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use darin::prelude::*;
use darin::{ActorAddr, DEFAULT_ASK_TIMEOUT, Error};
use raft::eraftpb::MessageType;
use serde::{Deserialize, Serialize};
use tokio::time::MissedTickBehavior;

use crate::StateMachine;
use crate::log::{parse, to_bytes};
use crate::replica::{Effects, Replica, Settings};
use crate::storage::{RaftStorage, Write, storage_of};

/// The unit of time of raft-rs.
const TICK: Duration = Duration::from_millis(50);
/// How long a request is kept. By then nobody waits for the answer.
const REQUEST_TICKS: u64 = (DEFAULT_ASK_TIMEOUT.as_millis() / TICK.as_millis()) as u64;

/// One node's copy of a replicated state machine. Register it on every voter
/// and use it through [`use_raft`](crate::use_raft).
pub struct RaftActor<M: StateMachine> {
    group: String,
    discovery_key: String,
    storage: Arc<dyn RaftStorage>,
    replica: Replica<M>,
    proposals: BTreeMap<u64, ReplyTo<Result<M::Output, Error>>>,
    queries: BTreeMap<u64, ReplyTo<Result<M::Answer, Error>>>,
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
        reply: ReplyTo<Result<M::Answer, Error>>,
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
        let group = args.group.clone();
        Self::start(cx, args)
            .await
            .inspect_err(|error| report(&group, error))
    }

    fn handle(&mut self, msg: RaftMessage<M>, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        self.on_message(msg, ctx)
            .inspect_err(|error| report(&self.group, error))
    }

    fn discovery_key(&self) -> Option<String> {
        Some(self.discovery_key.clone())
    }
}

/// Nobody is told why an actor of the node stops.
fn report(group: &str, error: &Error) {
    eprintln!("darin-raft: the group `{group}` stops on this node: {error}");
}

impl<M: StateMachine> RaftActor<M> {
    async fn start(cx: &mut Setup<Self>, args: RaftArgs) -> Result<Self, Error> {
        let RaftArgs { group, voters } = args;
        let storage = storage_of(cx)?;
        let me = cx.myself();
        let saved = {
            let (storage, group, owner) = (storage.clone(), group.clone(), me.addr());
            tokio::task::spawn_blocking(move || storage.load(&group, owner))
                .await
                .map_err(Error::custom)??
        };
        // Nodes that disagree on the voters must not count each other's
        // votes, so they do not find each other.
        let ids: Vec<String> = voters.iter().map(|node| node.0.to_string()).collect();
        let discovery_key = format!("raft.{group}.{}", ids.join("."));
        let replica = Replica::new(me.addr(), voters, saved, Settings::new(REQUEST_TICKS))?;

        cx.on_discover::<Self>(&discovery_key, |change| match change {
            Discovery::Found(_) => RaftMessage::PeerFound,
            Discovery::Lost(peer) => RaftMessage::PeerLost(peer.addr().node),
        });
        cx.spawn_task(async move {
            let mut interval = tokio::time::interval(TICK);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                me.send(RaftMessage::Tick);
            }
        });
        Ok(RaftActor {
            group,
            discovery_key,
            storage,
            replica,
            proposals: BTreeMap::new(),
            queries: BTreeMap::new(),
        })
    }

    fn on_message(&mut self, msg: RaftMessage<M>, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            RaftMessage::Propose { command, reply } => match self.replica.propose(&command) {
                Ok(request) => {
                    self.proposals.insert(request, reply);
                }
                Err(error) => reply.send(Err(error)),
            },
            RaftMessage::Query { query, reply } => {
                let request = self.replica.query(query)?;
                self.queries.insert(request, reply);
            }
            RaftMessage::Step(message) => {
                if let Ok(message) = parse(&message) {
                    self.replica.step(message);
                }
            }
            RaftMessage::Tick => self.replica.tick()?,
            RaftMessage::Saved(result) => {
                result?;
                self.replica.saved()?;
            }
            RaftMessage::PeerFound => self.replica.peer_found(),
            RaftMessage::PeerLost(node) => self.replica.peer_lost(node),
        }
        let effects = self.replica.advance()?;
        self.perform(effects, ctx)
    }

    fn perform(&mut self, effects: Effects<M>, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        if let Some(write) = effects.write {
            self.save(write, ctx);
        }
        for (request, output) in effects.outputs {
            if let Some(reply) = self.proposals.remove(&request) {
                reply.send(output);
            }
        }
        for (request, answer) in effects.answers {
            if let Some(reply) = self.queries.remove(&request) {
                reply.send(answer);
            }
        }
        if effects.messages.is_empty() {
            return Ok(());
        }
        let peers = ctx.discover::<Self>(&self.discovery_key);
        for message in effects.messages {
            let to = NodeId(message.to);
            match peers.iter().find(|peer| peer.addr().node == to) {
                Some(peer) => peer.send(RaftMessage::Step(to_bytes(&message)?)),
                None if message.get_msg_type() == MessageType::MsgSnapshot => {
                    self.replica.peer_lost(to);
                }
                None => {}
            }
        }
        Ok(())
    }

    fn save(&self, write: Write, ctx: &mut Ctx<Self>) {
        let (storage, group) = (self.storage.clone(), self.group.clone());
        let me = ctx.myself();
        let owner: ActorAddr = me.addr();
        let save = tokio::task::spawn_blocking(move || storage.save(&group, owner, write));
        ctx.spawn_task(async move {
            let result = save.await.map_err(Error::custom).flatten();
            // Sent, not returned: an actor handles what its tasks return only
            // when it has no messages left, which can be never.
            me.send(RaftMessage::Saved(result));
            None
        });
    }
}
