use darin::prelude::*;
use darin::{ActorAddr, Error};
use serde::{Deserialize, Serialize};

use crate::job::{Bucket, Bytes};
use crate::worker::{ReduceFailure, Worker, WorkerEvent, WorkerMsg};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CoordinatorArgs {
    /// The nodes to spawn a worker on. Each must be set up with
    /// [`AppBuilderExt::mapreduce`](crate::AppBuilderExt::mapreduce). A node
    /// may be listed more than once to get more workers on it.
    pub worker_nodes: Vec<NodeId>,
    /// How many reduce tasks each job has.
    pub partitions: usize,
}

#[derive(Serialize, Deserialize)]
pub enum CoordinatorMsg {
    /// Runs job `job` over encoded `inputs`, one map task per input, and
    /// replies with the encoded output of each key. Fails right away if
    /// another job is running.
    Run {
        job: String,
        inputs: Vec<Bytes>,
        reply: ReplyTo<Result<Bucket, Error>>,
    },
    Status(ReplyTo<Status>),
    #[doc(hidden)]
    FromWorker {
        worker: usize,
        event: WorkerEvent,
    },
    #[doc(hidden)]
    Peer(PeerChange),
    #[doc(hidden)]
    WorkerExited {
        worker: usize,
        addr: ActorAddr,
        reason: ExitReason,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub live_workers: usize,
    pub running: bool,
}

/// What the coordinator tells its subscribers.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum JobEvent {
    WorkerLost {
        node: NodeId,
        reason: ExitReason,
    },
    /// A worker was spawned again on a node that came back.
    WorkerUp {
        node: NodeId,
    },
    Finished {
        job: u64,
        ok: bool,
    },
}

/// Runs jobs, one at a time, on one worker per node. Mount it as the root of
/// a driver node, or spawn it as a child of your own actor. It knows nothing
/// about the jobs' types: start them with [`run`](crate::run).
pub struct Coordinator {
    workers: Vec<Slot>,
    partitions: usize,
    next_job: u64,
    job: Option<RunningJob>,
}

struct Slot {
    node: NodeId,
    /// The worker, while it runs. `None` until the node comes up.
    worker: Option<ActorRef<Worker>>,
    busy: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Task {
    Pending,
    Running(usize),
    Done(usize),
}

struct RunningJob {
    id: u64,
    name: String,
    inputs: Vec<Bytes>,
    maps: Vec<Task>,
    reduces: Vec<Task>,
    output: Bucket,
    reply: ReplyTo<Result<Bucket, Error>>,
}

impl Actor for Coordinator {
    const NAME: &'static str = "darin_mapreduce.coordinator";
    type Args = CoordinatorArgs;
    type Msg = CoordinatorMsg;
    type Event = JobEvent;

    async fn setup(cx: &mut Setup<Self>, args: CoordinatorArgs) -> Result<Self, Error> {
        if args.worker_nodes.is_empty() {
            return Err(Error::custom(
                "a coordinator needs at least one worker node",
            ));
        }
        if args.partitions == 0 {
            return Err(Error::custom("a job needs at least one partition"));
        }
        // Workers start on the nodes that are up. The others, and any node
        // lost later, get a worker when they come up.
        cx.on_peer(CoordinatorMsg::Peer);
        let up = cx.peers();
        let here = cx.node_id();
        let workers = args
            .worker_nodes
            .into_iter()
            .enumerate()
            .map(|(index, node)| Slot {
                node,
                worker: (node == here || up.contains(&node)).then(|| spawn_worker(cx, index, node)),
                busy: false,
            })
            .collect();
        Ok(Coordinator {
            workers,
            partitions: args.partitions,
            next_job: 0,
            job: None,
        })
    }

    fn handle(&mut self, msg: CoordinatorMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            CoordinatorMsg::Run { job, inputs, reply } => {
                if self.job.is_some() {
                    reply.send(Err(Error::custom("a job is already running")));
                    return Ok(());
                }
                self.next_job += 1;
                self.job = Some(RunningJob {
                    id: self.next_job,
                    name: job,
                    maps: vec![Task::Pending; inputs.len()],
                    reduces: vec![Task::Pending; self.partitions],
                    inputs,
                    output: Vec::new(),
                    reply,
                });
            }
            CoordinatorMsg::Status(reply) => reply.send(Status {
                live_workers: self.workers.iter().filter(|w| w.worker.is_some()).count(),
                running: self.job.is_some(),
            }),
            CoordinatorMsg::FromWorker { worker, event } => {
                self.workers[worker].busy = false;
                if let Err(error) = on_worker_event(self, worker, event) {
                    finish(self, ctx, Err(error));
                }
            }
            CoordinatorMsg::Peer(PeerChange::Up(node)) => {
                for (index, slot) in self.workers.iter_mut().enumerate() {
                    if slot.node == node && slot.worker.is_none() {
                        slot.worker = Some(spawn_worker(ctx, index, node));
                        slot.busy = false;
                        ctx.emit(JobEvent::WorkerUp { node });
                    }
                }
            }
            // Lost workers are reported one by one through `on_exit`.
            CoordinatorMsg::Peer(PeerChange::Down(_)) => {}
            CoordinatorMsg::WorkerExited {
                worker,
                addr,
                reason,
            } => {
                let slot = &mut self.workers[worker];
                // Only the slot's current worker; not one it replaced.
                if slot.worker.as_ref().map(|w| w.addr()) != Some(addr) {
                    return Ok(());
                }
                slot.worker = None;
                slot.busy = false;
                let node = slot.node;
                ctx.emit(JobEvent::WorkerLost { node, reason });
                if let Some(job) = &mut self.job {
                    job.requeue_tasks_of(worker);
                }
            }
        }
        schedule(self, ctx);
        Ok(())
    }
}

/// Spawns the worker of slot `index` on `node` and listens to it.
fn spawn_worker(ctx: &mut Ctx<Coordinator>, index: usize, node: NodeId) -> ActorRef<Worker> {
    let worker = ctx.spawn_child_on::<Worker>(node, ());
    // Awaits nothing, so each event is handled in the order it arrived,
    // before the worker's exit if it stops right after.
    ctx.on_event(&worker, move |event, _| async move {
        Some(CoordinatorMsg::FromWorker {
            worker: index,
            event,
        })
    });
    let addr = worker.addr();
    ctx.on_exit(&worker, move |reason| CoordinatorMsg::WorkerExited {
        worker: index,
        addr,
        reason,
    });
    worker
}

impl RunningJob {
    /// Puts back in the queue what a lost worker was running, and the map
    /// output it held if a reduce still needs it.
    fn requeue_tasks_of(&mut self, worker: usize) {
        let output_needed = self.reduces.iter().any(|t| !matches!(t, Task::Done(_)));
        for task in &mut self.maps {
            match *task {
                Task::Running(w) if w == worker => *task = Task::Pending,
                Task::Done(w) if w == worker && output_needed => *task = Task::Pending,
                _ => {}
            }
        }
        for task in &mut self.reduces {
            if *task == Task::Running(worker) {
                *task = Task::Pending;
            }
        }
    }
}

/// Records what a worker reports. Reports from earlier jobs, or about tasks
/// given to another worker since, are ignored. An error fails the job.
fn on_worker_event(
    coordinator: &mut Coordinator,
    worker: usize,
    event: WorkerEvent,
) -> Result<(), Error> {
    let Some(job) = &mut coordinator.job else {
        return Ok(());
    };
    match event {
        WorkerEvent::MapDone { job: id, task } if id == job.id => {
            if job.maps[task] == Task::Running(worker) {
                job.maps[task] = Task::Done(worker);
            }
        }
        WorkerEvent::MapFailed {
            job: id,
            task,
            error,
        } if id == job.id => {
            return Err(Error::custom(format!("map task {task} failed: {error}")));
        }
        WorkerEvent::ReduceDone {
            job: id,
            partition,
            output,
        } if id == job.id => {
            if job.reduces[partition] == Task::Running(worker) {
                job.reduces[partition] = Task::Done(worker);
                job.output.extend(output);
            }
        }
        WorkerEvent::ReduceFailed {
            job: id,
            partition,
            failure,
        } if id == job.id => match failure {
            ReduceFailure::SourceLost { task, .. } => {
                if job.reduces[partition] == Task::Running(worker) {
                    job.reduces[partition] = Task::Pending;
                }
                if matches!(job.maps[task], Task::Done(_)) {
                    job.maps[task] = Task::Pending;
                }
            }
            ReduceFailure::Failed(error) => {
                return Err(Error::custom(format!(
                    "reduce task {partition} failed: {error}"
                )));
            }
        },
        _ => {}
    }
    Ok(())
}

/// Gives work to idle workers: map tasks first, then, once every map is
/// done, reduce tasks. Ends the job when every reduce is done.
fn schedule(coordinator: &mut Coordinator, ctx: &mut Ctx<Coordinator>) {
    let Some(job) = &mut coordinator.job else {
        return;
    };
    if job.reduces.iter().all(|t| matches!(t, Task::Done(_))) {
        let output = std::mem::take(&mut job.output);
        finish(coordinator, ctx, Ok(output));
        return;
    }
    if coordinator.workers.iter().all(|w| w.worker.is_none()) {
        finish(
            coordinator,
            ctx,
            Err(Error::custom("every worker was lost")),
        );
        return;
    }

    let refs: Vec<Option<ActorRef<Worker>>> = coordinator
        .workers
        .iter()
        .map(|w| w.worker.clone())
        .collect();
    for (index, slot) in coordinator.workers.iter_mut().enumerate() {
        let Some(worker) = &slot.worker else {
            continue;
        };
        if slot.busy {
            continue;
        }
        if let Some(task) = job.maps.iter().position(|t| *t == Task::Pending) {
            job.maps[task] = Task::Running(index);
            worker.send(WorkerMsg::Map {
                job: job.id,
                name: job.name.clone(),
                task,
                input: job.inputs[task].clone(),
                partitions: job.reduces.len(),
            });
        } else if let Some(sources) = map_sources(&job.maps, &refs)
            && let Some(partition) = job.reduces.iter().position(|t| *t == Task::Pending)
        {
            job.reduces[partition] = Task::Running(index);
            worker.send(WorkerMsg::Reduce {
                job: job.id,
                name: job.name.clone(),
                partition,
                sources,
            });
        } else {
            break;
        }
        slot.busy = true;
    }
}

/// The worker holding each map task's output, once every map is done.
fn map_sources(
    maps: &[Task],
    workers: &[Option<ActorRef<Worker>>],
) -> Option<Vec<(ActorRef<Worker>, usize)>> {
    maps.iter()
        .enumerate()
        .map(|(task, t)| match t {
            Task::Done(worker) => workers[*worker].clone().map(|w| (w, task)),
            _ => None,
        })
        .collect()
}

fn finish(
    coordinator: &mut Coordinator,
    ctx: &mut Ctx<Coordinator>,
    result: Result<Bucket, Error>,
) {
    let Some(job) = coordinator.job.take() else {
        return;
    };
    ctx.emit(JobEvent::Finished {
        job: job.id,
        ok: result.is_ok(),
    });
    job.reply.send(result);
    for worker in coordinator.workers.iter().filter_map(|w| w.worker.as_ref()) {
        worker.send(WorkerMsg::Forget { job: job.id });
    }
}
