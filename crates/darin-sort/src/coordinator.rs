use core::num;

use darin::prelude::*;
use darin::{ActorAddr, Error};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};

use crate::WorkerMsg;
use crate::worker::{Worker, WorkerEvent};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CoordinatorArgs {
    /// The nodes to spawn a worker on. Each must be set up with
    /// [`AppBuilderExt::distributed_sort`](crate::AppBuilderExt::distributed_sort).
    pub worker_nodes: Vec<NodeId>,
}

#[derive(Serialize, Deserialize)]
pub enum CoordinatorMsg {
    /// Sorts `numbers`. Fails right away if another sort is running.
    Sort {
        numbers: Vec<u64>,
        reply: ReplyTo<Result<Vec<u64>, Error>>,
    },
    #[doc(hidden)]
    FromWorker { worker: usize, event: WorkerEvent },
    #[doc(hidden)]
    WorkerExited {
        worker: usize,
        addr: ActorAddr,
        reason: ExitReason,
    },
}

/// Runs sorts, one at a time, on one worker per node.
pub struct Coordinator {
    workers: Vec<ActorRef<Worker>>,
    next_job: u64,
    job: Option<RunningSort>,
}

struct RunningSort {
    id: u64,
    phase: Phase,
    reply: ReplyTo<Result<Vec<u64>, Error>>,
}

/// What the coordinator is waiting for, by worker index.
enum Phase {
    Sampling { samples: Vec<Option<Vec<u64>>> },
    Partitioning { done: Vec<bool> },
    Merging { ranges: Vec<Option<Vec<u64>>> },
}

impl Actor for Coordinator {
    const NAME: &'static str = "darin_sort.coordinator";
    type Args = CoordinatorArgs;
    type Msg = CoordinatorMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, args: CoordinatorArgs) -> Result<Self, Error> {
        let children: Vec<ActorRef<Worker>> = (0..10)
            .map(|i| return cx.spawn_child::<Worker>(()))
            .collect();

        children.iter().for_each(|v| {
            cx.on_event(v, async |e, cx| {
                return Some(CoordinatorMsg::FromWorker {
                    worker: 0,
                    event: e,
                });
            });
        });
        return Ok(Coordinator {
            workers: children,
            next_job: 1,
            job: None,
        });
    }

    fn handle(&mut self, msg: CoordinatorMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            CoordinatorMsg::Sort { numbers, reply } => {
                let job = self.next_job;
                self.next_job += 1;
                let workers = self.workers.clone();
                ctx.spawn_task(async move {
                    let n = workers.len();
                    let asks = workers.iter().enumerate().map(|(i, worker)| {
                        let window = get_window(&numbers, i, n);
                        worker.ask(move |reply| WorkerMsg::Sample {
                            job,
                            numbers: window,
                            reply,
                        })
                    });
                    let samples: Result<Vec<Vec<u64>>, Error> =
                        join_all(asks).await.into_iter().collect();

                    // TODO: pick the splitters from `samples` and go on to
                    // the partition step.
                    reply.send(Err(match samples {
                        Ok(_) => Error::custom("sorting stops after sampling for now"),
                        Err(error) => error,
                    }));
                    None
                });
                return Ok(());
            }
            CoordinatorMsg::FromWorker { worker, event } => return Ok(()),
            _ => return Err(Error::NoReply),
        }
    }
}

/// The part of `numbers` for worker `i` of `n`. The `n` windows are in order,
/// cover every number once and differ in length by at most one.
fn get_window(numbers: &[u64], i: usize, n: usize) -> Vec<u64> {
    let start = i * numbers.len() / n;
    let end = (i + 1) * numbers.len() / n;
    numbers[start..end].to_vec()
}
