//! The `Coordinator` actor, which runs the store. It runs one storage actor
//! on each of the first `replicas` storage nodes. Writes go to all of them
//! and succeed once a majority acknowledge; reads ask one at a time.

use std::collections::{BTreeMap, BTreeSet};
use std::future::ready;
use std::time::Duration;

use darin::Error;
use darin::prelude::*;
use futures_util::future::{BoxFuture, FutureExt};
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::storage::{Data, Key, Storage, StorageMsg};

/// How long one replica has to answer. Shorter than the caller's own ask, so
/// a read has time to try another replica.
const REPLICA_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CoordinatorArgs {
    /// The nodes that can hold objects. Only the first `replicas` are used.
    pub storage_nodes: Vec<NodeId>,
    /// How many nodes hold each object.
    pub replicas: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum CoordinatorMsg {
    Put {
        key: Key,
        data: Data,
        reply: ReplyTo<()>,
    },
    Get {
        key: Key,
        reply: ReplyTo<Option<Data>>,
    },
    Delete {
        key: Key,
        reply: ReplyTo<bool>,
    },
    Holders {
        key: Key,
        reply: ReplyTo<Vec<NodeId>>,
    },
    LiveNodes(ReplyTo<Vec<NodeId>>),
    /// The storage actor on this node stopped, or the node was lost.
    ReplicaDown(NodeId),
    /// Every replica answered a request, or gave up on it.
    Settled,
}

type Replicas = BTreeMap<NodeId, ActorRef<Storage>>;

pub struct CoordinatorState {
    /// The storage actors still running, by node.
    live: Replicas,
    /// How many acknowledgements make a write succeed.
    quorum: usize,
    keys: BTreeSet<Key>,
}

pub struct Coordinator;

impl Actor for Coordinator {
    const NAME: &'static str = "darin_s3.coordinator";

    type Args = CoordinatorArgs;
    type Msg = CoordinatorMsg;
    type Event = ();
    type State = CoordinatorState;

    async fn setup(cx: &mut Setup<Self>, args: CoordinatorArgs) -> Result<CoordinatorState, Error> {
        let CoordinatorArgs {
            storage_nodes,
            replicas,
        } = args;
        if replicas == 0 || replicas > storage_nodes.len() {
            return Err(Error::custom(format!(
                "cannot keep {replicas} copies on {} storage nodes",
                storage_nodes.len()
            )));
        }
        let mut live = Replicas::new();
        for &node in &storage_nodes[..replicas] {
            let storage = cx.spawn_child_on::<Storage>(node, ());
            cx.on_exit(&storage, move |_| CoordinatorMsg::ReplicaDown(node));
            live.insert(node, storage);
        }
        Ok(CoordinatorState {
            live,
            quorum: replicas / 2 + 1,
            keys: BTreeSet::new(),
        })
    }

    fn handle(
        state: &mut CoordinatorState,
        msg: CoordinatorMsg,
        ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        match msg {
            CoordinatorMsg::Put { key, data, reply } => {
                state.keys.insert(key.clone());
                let acks = ask_all(&state.live, || {
                    let (key, data) = (key.clone(), data.clone());
                    move |reply| StorageMsg::Put { key, data, reply }
                });
                let quorum = state.quorum;
                ctx.spawn_task(answer_at_quorum(acks, quorum, reply, |_| ()), |()| {
                    CoordinatorMsg::Settled
                });
            }
            CoordinatorMsg::Delete { key, reply } => {
                state.keys.remove(&key);
                let acks = ask_all(&state.live, || {
                    let key = key.clone();
                    move |reply| StorageMsg::Delete { key, reply }
                });
                let quorum = state.quorum;
                let existed = |acks: &[bool]| acks.contains(&true);
                ctx.spawn_task(answer_at_quorum(acks, quorum, reply, existed), |()| {
                    CoordinatorMsg::Settled
                });
            }
            CoordinatorMsg::Get { key, reply } => {
                let replicas: Vec<_> = state.live.values().cloned().collect();
                ctx.spawn_task(read(replicas, key, reply), |()| CoordinatorMsg::Settled);
            }
            CoordinatorMsg::Holders { key, reply } => {
                let holders = match state.keys.contains(&key) {
                    true => state.live.keys().copied().collect(),
                    false => Vec::new(),
                };
                reply.send(holders);
            }
            CoordinatorMsg::LiveNodes(reply) => reply.send(state.live.keys().copied().collect()),
            CoordinatorMsg::ReplicaDown(node) => {
                state.live.remove(&node);
            }
            CoordinatorMsg::Settled => {}
        }
        Ok(())
    }
}

type Answers<R> = FuturesUnordered<BoxFuture<'static, Result<R, Error>>>;

/// Sends a request to every replica and returns their answers as they come.
///
/// Each ask is polled once here, which sends it. Called from `handle`, that
/// gives every replica the writes in the same order.
fn ask_all<R, M>(replicas: &Replicas, message: impl Fn() -> M) -> Answers<R>
where
    R: DeserializeOwned + Send + 'static,
    M: FnOnce(ReplyTo<R>) -> StorageMsg + Send + 'static,
{
    replicas
        .values()
        .map(|storage| {
            let storage = storage.clone();
            let message = message();
            let mut ask =
                async move { storage.ask_with_timeout(message, REPLICA_TIMEOUT).await }.boxed();
            match (&mut ask).now_or_never() {
                Some(answer) => ready(answer).boxed(),
                None => ask,
            }
        })
        .collect()
}

/// Answers the caller as soon as `quorum` replicas have, then waits for the
/// rest. Without a quorum `reply` is dropped, which fails the caller's ask.
async fn answer_at_quorum<R, T>(
    mut answers: Answers<R>,
    quorum: usize,
    reply: ReplyTo<T>,
    combine: impl FnOnce(&[R]) -> T,
) where
    T: Serialize,
{
    let mut acks = Vec::new();
    let mut pending = Some((reply, combine));
    while let Some(answer) = answers.next().await {
        let Ok(ack) = answer else { continue };
        acks.push(ack);
        if acks.len() >= quorum
            && let Some((reply, combine)) = pending.take()
        {
            reply.send(combine(&acks));
        }
    }
}

/// Answers with what the first reachable replica has. If none answers,
/// `reply` is dropped, so the caller gets an error and not a missing key.
async fn read(replicas: Vec<ActorRef<Storage>>, key: Key, reply: ReplyTo<Option<Data>>) {
    for storage in replicas {
        let key = key.clone();
        let answer = storage
            .ask_with_timeout(|reply| StorageMsg::Get { key, reply }, REPLICA_TIMEOUT)
            .await;
        if let Ok(data) = answer {
            reply.send(data);
            return;
        }
    }
}
