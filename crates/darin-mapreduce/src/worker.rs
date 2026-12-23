use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

use crate::JOBS;
use crate::job::{Bucket, Bytes, ErasedJob, Jobs};

/// The worker's protocol. `Map`, `Reduce` and `Forget` come from the
/// coordinator, `Fetch` from reducers. `job` is a run of a job, numbered by
/// the coordinator; `name` is the job's [`Job::NAME`](crate::Job::NAME).
#[derive(Serialize, Deserialize)]
pub enum WorkerMsg {
    Map {
        job: u64,
        name: String,
        task: usize,
        input: Bytes,
        partitions: usize,
    },
    /// Reduce `partition`, fetching it from the mapper of each map task.
    Reduce {
        job: u64,
        name: String,
        partition: usize,
        sources: Vec<(ActorRef<Worker>, usize)>,
    },
    /// One partition of a map task's output. `None` if this worker does not
    /// have it.
    Fetch {
        job: u64,
        task: usize,
        partition: usize,
        reply: ReplyTo<Option<Bucket>>,
    },
    /// Drops the map output of `job` and of every job before it.
    Forget { job: u64 },
    #[doc(hidden)]
    Mapped {
        job: u64,
        task: usize,
        result: Result<Vec<Bucket>, Error>,
    },
    #[doc(hidden)]
    Reduced {
        job: u64,
        partition: usize,
        result: Result<Bucket, ReduceFailure>,
    },
}

/// What a worker tells the coordinator.
#[derive(Serialize, Deserialize)]
pub enum WorkerEvent {
    MapDone {
        job: u64,
        task: usize,
    },
    MapFailed {
        job: u64,
        task: usize,
        error: Error,
    },
    /// The encoded output of each key of the partition.
    ReduceDone {
        job: u64,
        partition: usize,
        output: Bucket,
    },
    ReduceFailed {
        job: u64,
        partition: usize,
        failure: ReduceFailure,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ReduceFailure {
    /// The output of map task `task` could not be fetched: it has to run
    /// again.
    SourceLost { task: usize, error: Error },
    /// `reduce` returned an error, or the job is not set up on this node.
    Failed(Error),
}

/// Runs map and reduce tasks, one at a time, for any job set up on its
/// node, and serves its map output to reducers. Spawned by the
/// [`Coordinator`](crate::Coordinator), one per worker node.
pub struct Worker {
    jobs: Jobs,
    /// Map output by (job, task), one bucket per partition.
    outputs: HashMap<(u64, usize), Vec<Bucket>>,
    /// Map output of jobs before this one is dropped.
    forgotten_below: u64,
}

impl Worker {
    fn job(&self, name: &str, ctx: &Ctx<Worker>) -> Result<Arc<dyn ErasedJob>, Error> {
        self.jobs.get(name).ok_or_else(|| {
            Error::custom(format!(
                "job `{name}` is not set up on node {}",
                ctx.node_id().0
            ))
        })
    }
}

impl Actor for Worker {
    const NAME: &'static str = "darin_mapreduce.worker";
    type Args = ();
    type Msg = WorkerMsg;
    type Event = WorkerEvent;

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<Self, Error> {
        let jobs = cx
            .resource::<Jobs>(JOBS)?
            .ok_or_else(|| Error::missing(JOBS))?;
        Ok(Worker {
            jobs,
            outputs: HashMap::new(),
            forgotten_below: 0,
        })
    }

    fn handle(&mut self, msg: WorkerMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            WorkerMsg::Map {
                job,
                name,
                task,
                input,
                partitions,
            } => match self.job(&name, ctx) {
                Ok(runner) => {
                    let mapping = runner.map(input, partitions);
                    ctx.spawn_task(async move {
                        let result = mapping.await;
                        Some(WorkerMsg::Mapped { job, task, result })
                    });
                }
                Err(error) => ctx.emit(WorkerEvent::MapFailed { job, task, error }),
            },
            WorkerMsg::Mapped { job, task, result } => match result {
                Ok(buckets) => {
                    if job >= self.forgotten_below {
                        self.outputs.insert((job, task), buckets);
                    }
                    ctx.emit(WorkerEvent::MapDone { job, task });
                }
                Err(error) => ctx.emit(WorkerEvent::MapFailed { job, task, error }),
            },
            WorkerMsg::Reduce {
                job,
                name,
                partition,
                sources,
            } => match self.job(&name, ctx) {
                Ok(runner) => ctx.spawn_task(async move {
                    let result = reduce_partition(runner, job, partition, sources).await;
                    Some(WorkerMsg::Reduced {
                        job,
                        partition,
                        result,
                    })
                }),
                Err(error) => ctx.emit(WorkerEvent::ReduceFailed {
                    job,
                    partition,
                    failure: ReduceFailure::Failed(error),
                }),
            },
            WorkerMsg::Reduced {
                job,
                partition,
                result,
            } => ctx.emit(match result {
                Ok(output) => WorkerEvent::ReduceDone {
                    job,
                    partition,
                    output,
                },
                Err(failure) => WorkerEvent::ReduceFailed {
                    job,
                    partition,
                    failure,
                },
            }),
            WorkerMsg::Fetch {
                job,
                task,
                partition,
                reply,
            } => reply.send(
                self.outputs
                    .get(&(job, task))
                    .and_then(|buckets| buckets.get(partition))
                    .cloned(),
            ),
            WorkerMsg::Forget { job } => {
                self.forgotten_below = self.forgotten_below.max(job + 1);
                self.outputs.retain(|(j, _), _| *j > job);
            }
        }
        Ok(())
    }
}

/// Fetches `partition` from every mapper, groups it by key and reduces it.
async fn reduce_partition(
    runner: Arc<dyn ErasedJob>,
    job: u64,
    partition: usize,
    sources: Vec<(ActorRef<Worker>, usize)>,
) -> Result<Bucket, ReduceFailure> {
    let mut grouped: BTreeMap<Bytes, Vec<Bytes>> = BTreeMap::new();
    for (source, task) in sources {
        let fetched = source
            .ask(|reply| WorkerMsg::Fetch {
                job,
                task,
                partition,
                reply,
            })
            .await;
        let pairs = match fetched {
            Ok(Some(pairs)) => pairs,
            Ok(None) => {
                let error = Error::custom("the mapper no longer has this output");
                return Err(ReduceFailure::SourceLost { task, error });
            }
            Err(error) => return Err(ReduceFailure::SourceLost { task, error }),
        };
        for (key, value) in pairs {
            grouped.entry(key).or_default().push(value);
        }
    }
    grouped
        .into_iter()
        .map(|(key, values)| {
            let output = runner.reduce(&key, values)?;
            Ok((key, output))
        })
        .collect::<Result<_, Error>>()
        .map_err(ReduceFailure::Failed)
}
