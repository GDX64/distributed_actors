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

#[cfg(test)]
mod tests {
    use darin_testkit::{Mailbox, TestCtx, reply_to};

    use super::*;

    /// A coordinator whose replicas are probes, on nodes 2, 3 and 4, so the
    /// test reads what each one is sent and answers for it.
    fn coordinator() -> (
        TestCtx<Coordinator>,
        CoordinatorState,
        [Mailbox<StorageMsg>; 3],
    ) {
        let ctx = TestCtx::<Coordinator>::new();
        let mut live = Replicas::new();
        let sent = [2, 3, 4].map(|id| {
            let (storage, sent) = ctx.probe::<Storage>();
            live.insert(NodeId(id), storage);
            sent
        });
        let state = CoordinatorState {
            live,
            quorum: 2,
            keys: BTreeSet::new(),
        };
        (ctx, state, sent)
    }

    fn put(reply: ReplyTo<()>) -> CoordinatorMsg {
        CoordinatorMsg::Put {
            key: "a".into(),
            data: b"one".to_vec(),
            reply,
        }
    }

    /// The `ReplyTo` of the put a replica was sent, after checking the object.
    async fn expect_put(sent: &mut Mailbox<StorageMsg>) -> ReplyTo<()> {
        match sent.next().await {
            Some(StorageMsg::Put { key, data, reply }) => {
                assert_eq!((key.as_str(), data.as_slice()), ("a", &b"one"[..]));
                reply
            }
            other => panic!("expected a put, got {other:?}"),
        }
    }

    async fn expect_get(sent: &mut Mailbox<StorageMsg>) -> ReplyTo<Option<Data>> {
        match sent.next().await {
            Some(StorageMsg::Get { reply, .. }) => reply,
            other => panic!("expected a get, got {other:?}"),
        }
    }

    async fn live_nodes(
        ctx: &mut TestCtx<Coordinator>,
        state: &mut CoordinatorState,
    ) -> Vec<NodeId> {
        let (reply, nodes) = reply_to();
        ctx.handle(state, CoordinatorMsg::LiveNodes(reply)).unwrap();
        nodes.recv().await.unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn setup_spawns_one_storage_actor_per_copy() {
        let mut ctx = TestCtx::<Coordinator>::new();
        let args = CoordinatorArgs {
            storage_nodes: [2, 3, 4, 5].map(NodeId).to_vec(),
            replicas: 3,
        };
        let state = ctx.setup(args).await.expect("setup failed");

        assert_eq!(ctx.child_count(), 3);
        assert_eq!(
            state.live.keys().copied().collect::<Vec<_>>(),
            [2, 3, 4].map(NodeId)
        );
        assert_eq!(state.quorum, 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn setup_refuses_impossible_replica_counts() {
        for replicas in [0, 3] {
            let mut ctx = TestCtx::<Coordinator>::new();
            let args = CoordinatorArgs {
                storage_nodes: vec![NodeId(2), NodeId(3)],
                replicas,
            };
            assert!(ctx.setup(args).await.is_err(), "replicas = {replicas}");
            assert_eq!(ctx.child_count(), 0);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_put_succeeds_once_two_replicas_acknowledge() {
        let (mut ctx, mut state, mut sent) = coordinator();
        let (reply, stored) = reply_to();
        ctx.handle(&mut state, put(reply)).unwrap();

        let [first, second, third] = &mut sent;
        let first = expect_put(first).await;
        let second = expect_put(second).await;
        let _unanswered = expect_put(third).await;
        first.send(());
        second.send(());

        assert_eq!(stored.recv().await, Ok(()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_put_fails_with_only_one_acknowledgement() {
        let (mut ctx, mut state, mut sent) = coordinator();
        let (reply, stored) = reply_to();
        ctx.handle(&mut state, put(reply)).unwrap();

        let [first, second, third] = &mut sent;
        expect_put(first).await.send(());
        drop(expect_put(second).await);
        drop(expect_put(third).await);

        assert_eq!(stored.recv().await, Err(Error::NoReply));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_reports_an_object_any_replica_had() {
        let (mut ctx, mut state, mut sent) = coordinator();
        let (reply, existed) = reply_to();
        let delete = CoordinatorMsg::Delete {
            key: "a".into(),
            reply,
        };
        ctx.handle(&mut state, delete).unwrap();

        for (sent, had_it) in sent.iter_mut().zip([false, true]) {
            match sent.next().await {
                Some(StorageMsg::Delete { reply, .. }) => reply.send(had_it),
                other => panic!("expected a delete, got {other:?}"),
            }
        }

        assert_eq!(existed.recv().await, Ok(true));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_get_tries_the_next_replica() {
        let (mut ctx, mut state, mut sent) = coordinator();
        let (reply, data) = reply_to();
        let get = CoordinatorMsg::Get {
            key: "a".into(),
            reply,
        };
        ctx.handle(&mut state, get).unwrap();

        let [first, second, third] = &mut sent;
        drop(expect_get(first).await);
        expect_get(second).await.send(Some(b"one".to_vec()));

        assert_eq!(data.recv().await, Ok(Some(b"one".to_vec())));
        assert!(third.drain().await.is_empty(), "one answer is enough");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_get_no_replica_answers_is_an_error() {
        let (mut ctx, mut state, mut sent) = coordinator();
        let (reply, data) = reply_to();
        let get = CoordinatorMsg::Get {
            key: "a".into(),
            reply,
        };
        ctx.handle(&mut state, get).unwrap();

        for sent in &mut sent {
            drop(expect_get(sent).await);
        }

        assert_eq!(data.recv().await, Err(Error::NoReply));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_replica_that_is_down_is_left_out() {
        let (mut ctx, mut state, mut sent) = coordinator();
        ctx.handle(&mut state, CoordinatorMsg::ReplicaDown(NodeId(2)))
            .unwrap();
        assert_eq!(
            live_nodes(&mut ctx, &mut state).await,
            [NodeId(3), NodeId(4)]
        );

        let (reply, stored) = reply_to();
        ctx.handle(&mut state, put(reply)).unwrap();
        let [down, second, third] = &mut sent;
        expect_put(second).await.send(());
        expect_put(third).await.send(());

        assert_eq!(stored.recv().await, Ok(()));
        assert!(down.drain().await.is_empty());
    }
}
