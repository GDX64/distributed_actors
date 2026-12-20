//! End-to-end scenario for the local runtime: a root `Pool` actor that spawns
//! `Worker` children on demand and collects their results.
//!
//! Covers:
//! - `App::builder()` with `register`, `provide` and `mount`
//! - `inject` in `setup`, and `on_cleanup`
//! - spawning children from `handle` and keeping their refs in state
//! - child events mapped into the parent's messages (`on_event`)
//! - child exit notifications (`on_exit`)
//! - `spawn_task`, whose result comes back as a message
//! - `ask` with a `ReplyTo`
//! - shutdown: tasks dropped, children cleaned up before their parent

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use distributed_actors::prelude::*;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// A node-local resource, given to actors through provide/inject.
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<String>>>);

impl Recorder {
    fn log(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    fn entries(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    fn position(&self, entry: &str) -> Option<usize> {
        self.entries().iter().position(|e| e == entry)
    }
}

/// Logs a line to the recorder when dropped, to check that tasks are cancelled.
struct DropGuard(Recorder, String);

impl Drop for DropGuard {
    fn drop(&mut self) {
        self.0.log(self.1.clone());
    }
}

// ---------------------------------------------------------------------------
// Worker: squares numbers in a background task and reports with an event.
// ---------------------------------------------------------------------------

struct Worker;

#[derive(Serialize, Deserialize)]
struct WorkerArgs {
    id: u32,
}

#[derive(Serialize, Deserialize)]
enum WorkerMsg {
    Square(u64),
    /// Starts a task that never finishes, so shutdown has to drop it.
    Hang,
    Computed(u64),
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
enum WorkerEvent {
    Done(u64),
}

struct WorkerState {
    id: u32,
    recorder: Recorder,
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
        let id = args.id;

        recorder.log(format!("worker {id} started"));
        let on_stop = recorder.clone();
        cx.on_cleanup(move || on_stop.log(format!("worker {id} cleanup")));

        WorkerState { id, recorder }
    }

    fn handle(state: &mut WorkerState, msg: WorkerMsg, ctx: &mut Ctx<Self>) {
        match msg {
            WorkerMsg::Square(n) => {
                ctx.spawn_task(
                    async move {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        n * n
                    },
                    WorkerMsg::Computed,
                );
            }
            WorkerMsg::Hang => {
                let guard = DropGuard(
                    state.recorder.clone(),
                    format!("worker {} task dropped", state.id),
                );
                ctx.spawn_task(
                    async move {
                        let _guard = guard;
                        std::future::pending::<()>().await;
                    },
                    |()| WorkerMsg::Computed(0),
                );
            }
            WorkerMsg::Computed(value) => ctx.emit(WorkerEvent::Done(value)),
        }
    }
}

// ---------------------------------------------------------------------------
// Pool: the root actor. Spawns workers dynamically and collects results.
// ---------------------------------------------------------------------------

struct Pool;

#[derive(Serialize, Deserialize)]
struct PoolArgs;

#[derive(Serialize, Deserialize)]
enum PoolMsg {
    AddWorker(u32),
    StopWorker(u32),
    Square { worker: u32, n: u64 },
    HangAll,
    FromWorker(u32, WorkerEvent),
    WorkerExited(u32),
    Results(ReplyTo<Vec<u64>>),
    WorkerCount(ReplyTo<usize>),
}

struct PoolState {
    workers: HashMap<u32, ActorRef<Worker>>,
    results: Vec<u64>,
}

impl Actor for Pool {
    const NAME: &'static str = "pool";
    type Args = PoolArgs;
    type Msg = PoolMsg;
    type Event = ();
    type State = PoolState;

    async fn setup(cx: &mut Setup<Self>, _args: PoolArgs) -> PoolState {
        let recorder = cx
            .inject::<Recorder>()
            .expect("Recorder should be provided");
        cx.on_cleanup(move || recorder.log("pool cleanup"));

        PoolState {
            workers: HashMap::new(),
            results: Vec::new(),
        }
    }

    fn handle(state: &mut PoolState, msg: PoolMsg, ctx: &mut Ctx<Self>) {
        match msg {
            PoolMsg::AddWorker(id) => {
                let worker = ctx.spawn_child::<Worker>(WorkerArgs { id });
                ctx.on_event(&worker, move |e| PoolMsg::FromWorker(id, e));
                ctx.on_exit(&worker, move |_reason| PoolMsg::WorkerExited(id));
                state.workers.insert(id, worker);
            }
            PoolMsg::StopWorker(id) => {
                if let Some(worker) = state.workers.get(&id) {
                    worker.stop();
                }
            }
            PoolMsg::Square { worker, n } => {
                if let Some(worker) = state.workers.get(&worker) {
                    worker.send(WorkerMsg::Square(n));
                }
            }
            PoolMsg::HangAll => {
                for worker in state.workers.values() {
                    worker.send(WorkerMsg::Hang);
                }
            }
            PoolMsg::FromWorker(_id, WorkerEvent::Done(value)) => state.results.push(value),
            PoolMsg::WorkerExited(id) => {
                state.workers.remove(&id);
            }
            PoolMsg::Results(reply) => reply.send(state.results.clone()),
            PoolMsg::WorkerCount(reply) => reply.send(state.workers.len()),
        }
    }
}

// ---------------------------------------------------------------------------
// The test
// ---------------------------------------------------------------------------

/// Retries `check` until it returns true, failing after one second.
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while !check().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for: {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_pool_lifecycle() {
    let recorder = Recorder::default();

    let app = App::builder()
        .register::<Worker>()
        .provide(recorder.clone())
        .mount::<Pool>(PoolArgs)
        .await
        .expect("root actor should mount");
    let pool = app.root();

    // Spawn children dynamically and give them work.
    pool.send(PoolMsg::AddWorker(1));
    pool.send(PoolMsg::AddWorker(2));
    pool.send(PoolMsg::Square { worker: 1, n: 3 });
    pool.send(PoolMsg::Square { worker: 2, n: 4 });

    // Results come back as worker events, mapped into the pool's messages.
    eventually("both results", || async {
        pool.ask(PoolMsg::Results).await.unwrap().len() == 2
    })
    .await;
    let mut results = pool.ask(PoolMsg::Results).await.unwrap();
    results.sort();
    assert_eq!(results, vec![9, 16]);
    assert_eq!(pool.ask(PoolMsg::WorkerCount).await.unwrap(), 2);

    // Both workers got the injected resource.
    assert!(recorder.position("worker 1 started").is_some());
    assert!(recorder.position("worker 2 started").is_some());

    // Stopping a child runs its cleanup and notifies the parent through on_exit.
    pool.send(PoolMsg::StopWorker(1));
    eventually("worker 1 removed", || async {
        pool.ask(PoolMsg::WorkerCount).await.unwrap() == 1
    })
    .await;
    assert!(recorder.position("worker 1 cleanup").is_some());

    // Shutdown drops running tasks and cleans up children before their parent.
    pool.send(PoolMsg::HangAll);
    // The pool handles messages in order, so once this ask returns it has
    // forwarded Hang. Then give the worker a moment to start the task.
    pool.ask(PoolMsg::WorkerCount).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    app.shutdown().await;

    let task_dropped = recorder
        .position("worker 2 task dropped")
        .expect("hanging task should be dropped on shutdown");
    let worker_cleanup = recorder
        .position("worker 2 cleanup")
        .expect("worker 2 should be cleaned up on shutdown");
    let pool_cleanup = recorder
        .position("pool cleanup")
        .expect("pool should be cleaned up on shutdown");

    assert!(
        task_dropped < worker_cleanup,
        "tasks are dropped before cleanup hooks run"
    );
    assert!(
        worker_cleanup < pool_cleanup,
        "children are cleaned up before their parent"
    );

    // Nothing is left alive after shutdown.
    assert!(pool.ask(PoolMsg::WorkerCount).await.is_err());
}
