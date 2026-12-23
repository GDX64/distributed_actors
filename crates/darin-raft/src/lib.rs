//! Raft on darin actors, as a hook: an actor calls [`use_raft`] and gets a
//! state machine that is kept identical on a fixed set of nodes. It is built
//! on [raft-rs](https://github.com/tikv/raft-rs).
//!
//! You write the [`StateMachine`]. Commands given to [`Raft::propose`] on
//! any of the nodes are put in one order, and every copy applies them in
//! that order. A command is applied once most of the nodes have it, so the
//! group works as long as most of its nodes can reach each other.
//!
//! ```ignore
//! App::builder()
//!     .node_id(NodeId(1))
//!     .raft_storage(MemoryStorage::default())
//!     .register::<RaftActor<Accounts>>()
//!
//! // In the `setup` of an actor:
//! let raft = use_raft::<_, Accounts>(cx, "bank", &[NodeId(1), NodeId(2), NodeId(3)])?;
//!
//! // In its `handle`:
//! let result = self.raft.propose(command);
//! ctx.spawn_task(async move {
//!     reply.send(result.await);
//!     None
//! });
//! ```
//!
//! Each node runs one [`RaftActor`] per group, which must be registered, and
//! saves what it has to remember in the node's [`RaftStorage`]. The nodes of
//! a group cannot be changed.

mod actor;
mod log;
mod replica;
#[cfg(test)]
mod simulation;
mod storage;

use std::collections::BTreeSet;
use std::future::Future;

use darin::prelude::*;
use darin::{AppBuilder, Error};
use serde::Serialize;
use serde::de::DeserializeOwned;

pub use actor::RaftActor;
use actor::{RaftArgs, RaftMessage};
use storage::storage_of;
pub use storage::{LogEntry, MemoryStorage, RaftStorage, Saved, Write};

/// The data a Raft group replicates, and the commands that change it.
///
/// `Default` is the state every copy starts from. The whole state is
/// serialized now and then, to replace the commands that led to it.
pub trait StateMachine: Default + Serialize + DeserializeOwned + Send + 'static {
    /// The name its [`RaftActor`] is registered under, so it must differ
    /// from the names of the other actors.
    const NAME: &'static str;

    /// A change to the state. Plain data: it is stored, so it cannot hold an
    /// `ActorRef` or a `ReplyTo`.
    type Command: Serialize + DeserializeOwned + Send + 'static;
    /// What a command returns to whoever proposed it.
    type Output: Serialize + DeserializeOwned + Send + 'static;
    type Query: Serialize + DeserializeOwned + Send + 'static;
    type Answer: Serialize + DeserializeOwned + Send + 'static;

    /// Runs on every node, and again after a restart, so it must depend only
    /// on the state and the command: no clocks, random numbers or I/O. A
    /// command that cannot be carried out is an `Output`, not a panic, which
    /// would stop every copy.
    fn apply(&mut self, command: Self::Command) -> Self::Output;

    /// Reads the state.
    fn query(&self, query: Self::Query) -> Self::Answer;
}

/// An actor's handle to a replicated state machine.
pub struct Raft<M: StateMachine> {
    actor_ref: ActorRef<RaftActor<M>>,
}

/// What actors on one node share to use a group.
struct Group<M: StateMachine> {
    voters: BTreeSet<NodeId>,
    actor_ref: ActorRef<RaftActor<M>>,
}

/// Gives the actor the state machine of the group called `name`, starting
/// this node's copy if this is the first actor to ask.
///
/// `voters` are the nodes that keep a copy. It must be the same on all of
/// them, now and after a restart, and include this one. An error if it does
/// not, or if the node has no [`RaftStorage`].
pub fn use_raft<A: Actor, M: StateMachine>(
    cx: &mut Setup<A>,
    name: &str,
    voters: &[NodeId],
) -> Result<Raft<M>, Error> {
    let voters: BTreeSet<NodeId> = voters.iter().copied().collect();
    if voters.contains(&NodeId(0)) {
        return Err(Error::custom("a raft voter cannot have the node id 0"));
    }
    if !voters.contains(&cx.node_id()) {
        return Err(Error::custom(format!(
            "{:?} is not a voter of the raft group `{name}`",
            cx.node_id()
        )));
    }
    storage_of(cx)?;

    let group = cx.resource_or_insert_with(&format!("raft.{name}"), |node| Group {
        voters: voters.clone(),
        actor_ref: node.spawn::<RaftActor<M>>(RaftArgs {
            group: name.to_owned(),
            voters: voters.clone(),
        }),
    })?;
    if group.voters != voters {
        return Err(Error::custom(format!(
            "the raft group `{name}` is already used on this node with other voters"
        )));
    }
    Ok(Raft {
        actor_ref: group.actor_ref,
    })
}

impl<M: StateMachine> Raft<M> {
    /// Applies `command` once on every copy, and returns its output when it
    /// is applied on this one.
    ///
    /// Waits for a leader if there is none, and sends the command again if
    /// the leader is lost. After an error such as [`Error::Timeout`], it may
    /// or may not have been applied, or may still be. Each call is a new
    /// command, so proposing it again can apply it twice.
    ///
    /// The future borrows nothing, so `handle` can run it with `spawn_task`.
    pub fn propose(
        &self,
        command: M::Command,
    ) -> impl Future<Output = Result<M::Output, Error>> + Send + 'static + use<M> {
        let actor_ref = self.actor_ref.clone();
        async move {
            actor_ref
                .ask(|reply| RaftMessage::Propose { command, reply })
                .await?
        }
    }

    /// Reads the state. The answer includes every command that was applied,
    /// on any node, before the query was made. Like a command, it needs most
    /// of the nodes, and fails without them rather than return old data.
    pub fn query(
        &self,
        query: M::Query,
    ) -> impl Future<Output = Result<M::Answer, Error>> + Send + 'static + use<M> {
        let actor_ref = self.actor_ref.clone();
        async move {
            actor_ref
                .ask(|reply| RaftMessage::Query { query, reply })
                .await?
        }
    }
}

impl<M: StateMachine> Clone for Raft<M> {
    fn clone(&self) -> Self {
        Self {
            actor_ref: self.actor_ref.clone(),
        }
    }
}

impl<M: StateMachine> Clone for Group<M> {
    fn clone(&self) -> Self {
        Self {
            voters: self.voters.clone(),
            actor_ref: self.actor_ref.clone(),
        }
    }
}

pub trait AppBuilderExt {
    /// Where the Raft groups of this node are saved.
    fn raft_storage(self, storage: impl RaftStorage) -> Self;
}

impl AppBuilderExt for AppBuilder {
    fn raft_storage(self, storage: impl RaftStorage) -> Self {
        storage::provide(self, storage)
    }
}
