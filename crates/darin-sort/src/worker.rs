use std::collections::HashMap;

use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

use crate::partition::sample;

/// The worker's protocol. `Fetch` comes from other workers, the rest from the
/// coordinator. `job` numbers one sort.
#[derive(Serialize, Deserialize)]
pub enum WorkerMsg {
    /// Keeps `numbers` and replies with a sample of them.
    Sample {
        job: u64,
        numbers: Vec<u64>,
        reply: ReplyTo<Vec<u64>>,
    },
    /// Splits the numbers into one range more than there are `splitters`.
    Partition { job: u64, splitters: Vec<u64> },
    /// Fetches range `range` from every source and sorts it.
    Merge {
        job: u64,
        range: usize,
        sources: Vec<ActorRef<Worker>>,
    },
    /// One range of this worker's numbers. `None` if it does not have it.
    Fetch {
        job: u64,
        range: usize,
        reply: ReplyTo<Option<Vec<u64>>>,
    },
    /// Drops the numbers of `job`.
    Forget { job: u64 },
    #[doc(hidden)]
    Merged {
        job: u64,
        result: Result<Vec<u64>, Error>,
    },
}

/// What a worker tells the coordinator.
#[derive(Serialize, Deserialize)]
pub enum WorkerEvent {
    Partitioned {
        job: u64,
    },
    /// The worker's range, sorted.
    Merged {
        job: u64,
        numbers: Vec<u64>,
    },
    Failed {
        job: u64,
        error: Error,
    },
}

/// Holds part of the numbers and sorts one range of them. Spawned by the
/// [`Coordinator`](crate::Coordinator), one per worker node.
pub struct Worker {
    /// Numbers not yet partitioned, by job.
    numbers: HashMap<u64, Vec<u64>>,
    /// Partitioned numbers by job, one vector per range.
    ranges: HashMap<u64, Vec<Vec<u64>>>,
}

impl Actor for Worker {
    const NAME: &'static str = "darin_sort.worker";
    type Args = ();
    type Msg = WorkerMsg;
    type Event = WorkerEvent;

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<Self, Error> {
        return Ok(Self {
            numbers: Default::default(),
            ranges: Default::default(),
        });
    }

    fn handle(&mut self, msg: WorkerMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            WorkerMsg::Sample {
                job,
                numbers,
                reply,
            } => {
                let s = sample(&numbers, 3);
                self.numbers.insert(job, numbers);
                reply.send(s);
                return Ok(());
            }
            _ => return Err(Error::NoReply),
        }
    }
}
