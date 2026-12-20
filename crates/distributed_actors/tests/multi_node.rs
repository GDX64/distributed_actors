//! Two nodes in one process, connected by an in-memory network: a pool on
//! node 1 spawns workers on node 2.
//!
//! Covers:
//! - `spawn_child_on` another node, and `inject` using the host node's
//!   resources
//! - events, exits and asks crossing nodes
//! - an `ActorRef` sent inside a reply and used from the other node
//! - shutdown of a tree spread over two nodes
//! - losing a node: `NodeLost` on both sides, orphaned children stopped,
//!   and a reconnect working as a new session

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use distributed_actors::prelude::*;
use distributed_actors::transport::InMemoryNetwork;
use serde::{Deserialize, Serialize};

const NODE_A: NodeId = NodeId(1);
const NODE_B: NodeId = NodeId(2);

// ---------------------------------------------------------------------------
// Resources. The recorder is shared by both nodes, since they run in the same
// process; each node has its own name.
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<String>>>);

impl Recorder {
    fn log(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    fn position(&self, entry: &str) -> Option<usize> {
        self.0.lock().unwrap().iter().position(|e| e == entry)
    }
}

#[derive(Clone)]
struct NodeName(&'static str);

// ---------------------------------------------------------------------------
// Worker
// ---------------------------------------------------------------------------

struct Worker;

#[derive(Serialize, Deserialize)]
struct WorkerArgs {
    id: u32,
}

#[derive(Serialize, Deserialize)]
enum WorkerMsg {
    Square(u64),
    Computed(u64),
    WhereAmI(ReplyTo<String>),
}

#[derive(Serialize, Deserialize, Clone, Debug)]
enum WorkerEvent {
    Done(u64),
}

struct WorkerState {
    node_name: &'static str,
}

impl Actor for Worker {
    const NAME: &'static str = "worker";
    type Args = WorkerArgs;
    type Msg = WorkerMsg;
    type Event = WorkerEvent;
    type State = WorkerState;

    async fn setup(cx: &mut Setup<Self>, args: WorkerArgs) -> WorkerState {
        let recorder = cx
            .inject::<Recorder>()
            .expect("Recorder should be provided");
        let node_name = cx
            .inject::<NodeName>()
            .expect("NodeName should be provided")
            .0;
        let id = args.id;

        recorder.log(format!("worker {id} started on {node_name}"));
        cx.on_cleanup(move || recorder.log(format!("worker {id} cleanup")));

        WorkerState { node_name }
    }

    fn handle(state: &mut WorkerState, msg: WorkerMsg, ctx: &mut Ctx<Self>) {
        match msg {
            WorkerMsg::Square(n) => ctx.spawn_task(async move { n * n }, WorkerMsg::Computed),
            WorkerMsg::Computed(value) => ctx.emit(WorkerEvent::Done(value)),
            WorkerMsg::WhereAmI(reply) => reply.send(state.node_name.to_owned()),
        }
    }
}

// ---------------------------------------------------------------------------
// Pool: root actor on node A, spawning its workers on another node.
// ---------------------------------------------------------------------------

struct Pool;

#[derive(Serialize, Deserialize)]
struct PoolArgs {
    worker_node: NodeId,
}

#[derive(Serialize, Deserialize)]
enum PoolMsg {
    AddWorker(u32),
    Square { worker: u32, n: u64 },
    FromWorker(u32, WorkerEvent),
    WorkerExited(u32, ExitReason),
    Results(ReplyTo<Vec<u64>>),
    Worker(u32, ReplyTo<Option<ActorRef<Worker>>>),
    Exits(ReplyTo<Vec<(u32, ExitReason)>>),
}

struct PoolState {
    worker_node: NodeId,
    workers: HashMap<u32, ActorRef<Worker>>,
    results: Vec<u64>,
    exits: Vec<(u32, ExitReason)>,
}

impl Actor for Pool {
    const NAME: &'static str = "pool";
    type Args = PoolArgs;
    type Msg = PoolMsg;
    type Event = ();
    type State = PoolState;

    async fn setup(cx: &mut Setup<Self>, args: PoolArgs) -> PoolState {
        let recorder = cx
            .inject::<Recorder>()
            .expect("Recorder should be provided");
        cx.on_cleanup(move || recorder.log("pool cleanup"));

        PoolState {
            worker_node: args.worker_node,
            workers: HashMap::new(),
            results: Vec::new(),
            exits: Vec::new(),
        }
    }

    fn handle(state: &mut PoolState, msg: PoolMsg, ctx: &mut Ctx<Self>) {
        match msg {
            PoolMsg::AddWorker(id) => {
                let worker = ctx.spawn_child_on::<Worker>(state.worker_node, WorkerArgs { id });
                ctx.on_event(&worker, move |e| PoolMsg::FromWorker(id, e));
                ctx.on_exit(&worker, move |reason| PoolMsg::WorkerExited(id, reason));
                state.workers.insert(id, worker);
            }
            PoolMsg::Square { worker, n } => {
                if let Some(worker) = state.workers.get(&worker) {
                    worker.send(WorkerMsg::Square(n));
                }
            }
            PoolMsg::FromWorker(_id, WorkerEvent::Done(value)) => state.results.push(value),
            PoolMsg::WorkerExited(id, reason) => {
                state.workers.remove(&id);
                state.exits.push((id, reason));
            }
            PoolMsg::Results(reply) => reply.send(state.results.clone()),
            PoolMsg::Worker(id, reply) => reply.send(state.workers.get(&id).cloned()),
            PoolMsg::Exits(reply) => reply.send(state.exits.clone()),
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Node B hosts workers; node A runs the pool, which spawns workers on B.
async fn two_nodes(net: &InMemoryNetwork, recorder: &Recorder) -> (AppHandle<Pool>, NodeHandle) {
    let node_b = App::builder()
        .node_id(NODE_B)
        .transport(net.endpoint())
        .register::<Worker>()
        .provide(recorder.clone())
        .provide(NodeName("node-b"))
        .start();

    let node_a = App::builder()
        .node_id(NODE_A)
        .transport(net.endpoint())
        .provide(recorder.clone())
        .provide(NodeName("node-a"))
        .mount::<Pool>(PoolArgs {
            worker_node: NODE_B,
        })
        .await
        .expect("root actor should mount");

    (node_a, node_b)
}

/// Retries `check` until it returns true, failing after two seconds.
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !check().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for: {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn children_on_another_node() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let (app, node_b) = two_nodes(&net, &recorder).await;
    let pool = app.root();

    pool.send(PoolMsg::AddWorker(1));
    pool.send(PoolMsg::AddWorker(2));
    pool.send(PoolMsg::Square { worker: 1, n: 3 });
    pool.send(PoolMsg::Square { worker: 2, n: 4 });

    // Events from node B reach the pool on node A.
    eventually("both results", || async {
        pool.ask(PoolMsg::Results).await.unwrap().len() == 2
    })
    .await;
    let mut results = pool.ask(PoolMsg::Results).await.unwrap();
    results.sort();
    assert_eq!(results, vec![9, 16]);

    // Workers run on node B and inject node B's resources.
    assert!(recorder.position("worker 1 started on node-b").is_some());
    assert!(recorder.position("worker 2 started on node-b").is_some());

    // A ref sent inside a reply works from node A.
    let worker = pool
        .ask(|reply| PoolMsg::Worker(1, reply))
        .await
        .unwrap()
        .expect("worker 1 should exist");
    assert_eq!(worker.addr().node, NODE_B);
    assert_eq!(worker.ask(WorkerMsg::WhereAmI).await.unwrap(), "node-b");

    // Stopping the root on node A stops its children on node B first.
    app.shutdown().await;
    let pool_cleanup = recorder
        .position("pool cleanup")
        .expect("pool should clean up");
    for id in [1, 2] {
        let worker_cleanup = recorder
            .position(&format!("worker {id} cleanup"))
            .expect("workers should clean up");
        assert!(
            worker_cleanup < pool_cleanup,
            "children are cleaned up before their parent"
        );
    }

    node_b.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn losing_a_node() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let (app, node_b) = two_nodes(&net, &recorder).await;
    let pool = app.root();

    pool.send(PoolMsg::AddWorker(1));
    pool.send(PoolMsg::AddWorker(2));
    eventually("both workers started", || async {
        recorder.position("worker 1 started on node-b").is_some()
            && recorder.position("worker 2 started on node-b").is_some()
    })
    .await;
    let worker = pool
        .ask(|reply| PoolMsg::Worker(1, reply))
        .await
        .unwrap()
        .expect("worker 1 should exist");

    net.disconnect(NODE_A, NODE_B);

    // Node A: the pool learns that both workers are lost.
    eventually("both workers reported lost", || async {
        pool.ask(PoolMsg::Exits).await.unwrap().len() == 2
    })
    .await;
    let exits = pool.ask(PoolMsg::Exits).await.unwrap();
    assert!(
        exits
            .iter()
            .all(|(_, reason)| *reason == ExitReason::NodeLost),
        "{exits:?}"
    );

    // Asking an actor on a node that cannot be reached fails right away.
    assert_eq!(
        worker.ask(WorkerMsg::WhereAmI).await,
        Err(AskError::NodeLost)
    );

    // Node B: workers whose parent is unreachable stop and clean up.
    eventually("orphaned workers cleaned up", || async {
        recorder.position("worker 1 cleanup").is_some()
            && recorder.position("worker 2 cleanup").is_some()
    })
    .await;

    // After reconnecting, the nodes work together again in a new session.
    net.reconnect(NODE_A, NODE_B);
    pool.send(PoolMsg::AddWorker(3));
    pool.send(PoolMsg::Square { worker: 3, n: 5 });
    eventually("result from the new worker", || async {
        pool.ask(PoolMsg::Results).await.unwrap().contains(&25)
    })
    .await;

    app.shutdown().await;
    node_b.stop();
}
