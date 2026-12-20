//! MapReduce on darin actors.
//!
//! A [`Job`] says how to map one input into key/value pairs and how to reduce
//! all the values of one key. Two actor types run every job:
//!
//! - a [`Coordinator`], which spawns one [`Worker`] on each worker node,
//!   hands out map tasks and then reduce tasks, and replies with the result;
//! - [`Worker`]s, which run map tasks and keep their output, partitioned by
//!   key, until the reducers fetch it from them.
//!
//! Neither is generic: they move encoded inputs, keys, values and outputs,
//! and a worker looks the job up by name in the [`Jobs`] of its node. So one
//! cluster runs any number of job types, and only the worker nodes need to
//! know them. [`run`] encodes the inputs and decodes the result.
//!
//! Intermediate data never goes through the coordinator: a reducer asks each
//! mapper for its partition directly, wherever it runs. Keys are grouped by
//! their encoding, so equal keys must encode the same way (true of the usual
//! key types; not of floats like `-0.0` and `0.0`, or of hash maps).
//!
//! When a worker's node is lost, its running tasks go back to the queue, and
//! so do the map tasks it finished whose output is still needed, as in the
//! original MapReduce. When the node comes back, or joins only after the
//! coordinator started, it gets a new worker. The job fails only if a map
//! or reduce returns an error, or if every worker is lost.
//!
//! ```ignore
//! // On every worker node:
//! App::builder()
//!     .node_id(NodeId(2))
//!     .transport(t)
//!     .mapreduce(Jobs::new().with(WordCount))
//!     .start();
//! // On the driver node:
//! let app = App::builder()
//!     .node_id(NodeId(1))
//!     .transport(t)
//!     .mount::<Coordinator>(CoordinatorArgs {
//!         worker_nodes: vec![NodeId(2), NodeId(3)],
//!         partitions: 4,
//!     })
//!     .await?;
//! let counts = darin_mapreduce::run::<WordCount>(&app.root(), lines, timeout).await?;
//! ```

mod coordinator;
mod job;
mod worker;

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use darin::{ActorRef, AppBuilder, Error};
use serde::Serialize;
use serde::de::DeserializeOwned;

pub use coordinator::{Coordinator, CoordinatorArgs, CoordinatorMsg, JobEvent, Status};
pub use job::{Bucket, Bytes, Jobs};
pub use worker::{ReduceFailure, Worker, WorkerEvent, WorkerMsg};

/// The resource key under which a node's [`Jobs`] are provided.
pub const JOBS: &str = "darin_mapreduce.jobs";

/// A MapReduce job. One value of it is given to each worker node in its
/// [`Jobs`], so it can hold node-local things such as a client to the data
/// the node is close to.
pub trait Job: Send + Sync + 'static {
    /// The name the job is looked up by on the worker nodes.
    const NAME: &'static str;

    /// One split of the input.
    type Input: Serialize + DeserializeOwned + Send + 'static;
    type Key: Serialize + DeserializeOwned + Ord + Send + 'static;
    type Value: Serialize + DeserializeOwned + Send + 'static;
    type Output: Serialize + DeserializeOwned + Send + 'static;

    /// Maps one input into key/value pairs. Runs as a task of the worker, so
    /// it can await. It may run more than once for the same input.
    fn map(&self, input: Self::Input) -> impl Future<Output = Result<Pairs<Self>, Error>> + Send;

    /// Reduces every value emitted for `key`, from every map task.
    fn reduce(&self, key: &Self::Key, values: Vec<Self::Value>) -> Result<Self::Output, Error>;
}

/// The key/value pairs a map emits.
pub type Pairs<J> = Vec<(<J as Job>::Key, <J as Job>::Value)>;

/// What a job produces: one output per key, in key order.
pub type JobResult<J> = Result<BTreeMap<<J as Job>::Key, <J as Job>::Output>, Error>;

/// Sets a node up for MapReduce: registers the worker and the coordinator,
/// and provides the jobs this node's workers can run. A node that only runs
/// a coordinator can pass `Jobs::new()`.
pub trait AppBuilderExt {
    fn mapreduce(self, jobs: Jobs) -> Self;
}

impl AppBuilderExt for AppBuilder {
    fn mapreduce(self, jobs: Jobs) -> Self {
        self.register::<Worker>()
            .register::<Coordinator>()
            .provide_resource(JOBS, jobs)
    }
}

/// Runs job `J` on `coordinator` and waits at most `timeout` for its result.
/// On a timeout the job keeps running, and the coordinator refuses new jobs
/// until it ends.
pub async fn run<J: Job>(
    coordinator: &ActorRef<Coordinator>,
    inputs: Vec<J::Input>,
    timeout: Duration,
) -> JobResult<J> {
    let inputs = inputs
        .iter()
        .map(job::encode)
        .collect::<Result<Vec<_>, _>>()?;
    let output = coordinator
        .ask_with_timeout(
            |reply| CoordinatorMsg::Run {
                job: J::NAME.to_owned(),
                inputs,
                reply,
            },
            timeout,
        )
        .await??;
    output
        .iter()
        .map(|(key, value)| Ok((job::decode(key)?, job::decode(value)?)))
        .collect()
}
