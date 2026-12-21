//! Word count on a driver node and three worker nodes, connected by an
//! in-memory network.
//!
//! Covers:
//! - a job split across every worker node, with reducers fetching map
//!   output from the other nodes
//! - one job at a time, and a second job on the same coordinator
//! - a node lost in the middle of a job: its tasks run again elsewhere,
//!   including the map it had finished, and the result is still right
//! - a map that returns an error fails the job, not the coordinator
//! - several job types on one cluster, and a job no node is set up for
//! - every worker lost, seen through the coordinator's events
//! - a lost node that comes back, and worker nodes that start after the
//!   coordinator, get a worker again

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{Recorder, eventually};
use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use darin_mapreduce::{
    AppBuilderExt, Coordinator, CoordinatorArgs, CoordinatorMsg, Job, JobEvent, Jobs, Status,
};
use tokio::sync::watch;

const DRIVER: NodeId = NodeId(1);
const WORKERS: [NodeId; 3] = [NodeId(2), NodeId(3), NodeId(4)];
const TIMEOUT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// The job. Each node gets its own value, which can misbehave on purpose.
// ---------------------------------------------------------------------------

struct WordCount {
    node: String,
    recorder: Recorder,
    behavior: Behavior,
}

enum Behavior {
    Normal,
    /// Waits until the flag is set before mapping.
    WaitFor(watch::Receiver<bool>),
    /// Maps the first input, then sets the flag and never finishes the next.
    HangOnSecond {
        calls: AtomicUsize,
        hung: Arc<watch::Sender<bool>>,
    },
    /// Fails to map this input.
    FailOn(&'static str),
}

impl Job for WordCount {
    const NAME: &'static str = "word_count";
    type Input = String;
    type Key = String;
    type Value = u64;
    type Output = u64;

    async fn map(&self, line: String) -> Result<Vec<(String, u64)>, Error> {
        match &self.behavior {
            Behavior::Normal => {}
            Behavior::WaitFor(flag) => {
                let mut flag = flag.clone();
                let _ = flag.wait_for(|set| *set).await.is_ok();
            }
            Behavior::HangOnSecond { calls, hung } => {
                if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                    self.recorder.log(format!("{} hung", self.node));
                    hung.send_replace(true);
                    std::future::pending::<()>().await;
                }
            }
            Behavior::FailOn(bad) if line == *bad => return Err(Error::custom("unreadable line")),
            Behavior::FailOn(_) => {}
        }
        self.recorder.log(format!("{} mapped {line}", self.node));
        Ok(line
            .split_whitespace()
            .map(|word| (word.to_owned(), 1))
            .collect())
    }

    fn reduce(&self, _word: &String, counts: Vec<u64>) -> Result<u64, Error> {
        Ok(counts.into_iter().sum())
    }
}

/// A second job type, set up on every worker node next to `WordCount`.
struct LetterCount;

impl Job for LetterCount {
    const NAME: &'static str = "letter_count";
    type Input = String;
    type Key = char;
    type Value = u64;
    type Output = u64;

    async fn map(&self, line: String) -> Result<Vec<(char, u64)>, Error> {
        Ok(line
            .chars()
            .filter(|c| c.is_alphabetic())
            .map(|c| (c, 1))
            .collect())
    }

    fn reduce(&self, _letter: &char, counts: Vec<u64>) -> Result<u64, Error> {
        Ok(counts.into_iter().sum())
    }
}

/// A job no worker node is set up for.
struct NotInstalled;

impl Job for NotInstalled {
    const NAME: &'static str = "not_installed";
    type Input = String;
    type Key = String;
    type Value = ();
    type Output = ();

    async fn map(&self, _line: String) -> Result<Vec<(String, ())>, Error> {
        Ok(Vec::new())
    }

    fn reduce(&self, _key: &String, _values: Vec<()>) -> Result<(), Error> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const TEXT: [&str; 6] = [
    "the quick brown fox",
    "jumps over the lazy dog",
    "the dog sleeps",
    "a fox is quick and a dog is lazy",
    "over and over",
    "the end",
];

fn lines(text: &[&str]) -> Vec<String> {
    text.iter().map(|l| l.to_string()).collect()
}

fn expected(text: &[&str]) -> BTreeMap<String, u64> {
    let mut counts = BTreeMap::new();
    for word in text.iter().flat_map(|l| l.split_whitespace()) {
        *counts.entry(word.to_owned()).or_default() += 1;
    }
    counts
}

fn name(node: NodeId) -> String {
    format!("node-{}", node.0)
}

struct Cluster {
    app: AppHandle<Coordinator>,
    workers: Vec<Option<NodeHandle>>,
}

fn worker_node(
    net: &InMemoryNetwork,
    recorder: &Recorder,
    id: NodeId,
    behavior: Behavior,
) -> NodeHandle {
    let job = WordCount {
        node: name(id),
        recorder: recorder.clone(),
        behavior,
    };
    App::builder()
        .node_id(id)
        .transport(net.endpoint())
        .mapreduce(Jobs::new().with(job).with(LetterCount))
        .start()
}

async fn mount_driver(net: &InMemoryNetwork) -> AppHandle<Coordinator> {
    App::builder()
        .node_id(DRIVER)
        .transport(net.endpoint())
        .mount::<Coordinator>(CoordinatorArgs {
            worker_nodes: WORKERS.to_vec(),
            partitions: 3,
        })
        .await
        .expect("coordinator should mount")
}

/// Waits for the first coordinator event that `wanted` accepts.
async fn wait_for(
    events: &mut Events<Coordinator>,
    wanted: impl Fn(&JobEvent) -> bool,
) -> JobEvent {
    let wait = async {
        loop {
            match events.next().await {
                Some(event) if wanted(&event) => return event,
                Some(_) => {}
                None => panic!("the coordinator stopped: {:?}", events.exit_reason()),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(2), wait)
        .await
        .expect("timed out waiting for a coordinator event")
}

impl Cluster {
    /// Starts the worker nodes, each with the job `behavior` gives it, then
    /// mounts the coordinator on the driver node.
    async fn start(
        net: &InMemoryNetwork,
        recorder: &Recorder,
        mut behavior: impl FnMut(NodeId) -> Behavior,
    ) -> Self {
        let workers = WORKERS
            .iter()
            .map(|&id| Some(worker_node(net, recorder, id, behavior(id))))
            .collect();
        let app = mount_driver(net).await;
        Cluster { app, workers }
    }

    fn coordinator(&self) -> ActorRef<Coordinator> {
        self.app.root()
    }

    async fn status(&self) -> Status {
        self.coordinator()
            .ask(CoordinatorMsg::Status)
            .await
            .unwrap()
    }

    fn stop_worker(&mut self, index: usize) {
        if let Some(node) = self.workers[index].take() {
            node.stop();
        }
    }

    async fn shutdown(self) {
        self.app.shutdown().await;
        for node in self.workers.into_iter().flatten() {
            node.stop();
        }
    }
}

async fn run(cluster: &Cluster, text: &[&str]) -> Result<BTreeMap<String, u64>, Error> {
    darin_mapreduce::run::<WordCount>(&cluster.coordinator(), lines(text), TIMEOUT).await
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn word_count_across_nodes() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let cluster = Cluster::start(&net, &recorder, |_| Behavior::Normal).await;

    assert_eq!(run(&cluster, &TEXT).await.unwrap(), expected(&TEXT));

    // There are more inputs than workers, so every node mapped some.
    for id in WORKERS {
        let mapped = recorder.starting_with(&format!("{} mapped", name(id)));
        assert!(mapped > 0, "{} mapped nothing", name(id));
    }
    assert_eq!(recorder.starting_with("node-"), TEXT.len());

    // One job at a time: a job sent while another runs is refused.
    let second = ["to be or not to be"];
    let (first, refused) = tokio::join!(run(&cluster, &TEXT), run(&cluster, &second));
    assert_eq!(first.unwrap(), expected(&TEXT));
    assert_eq!(refused, Err(Error::custom("a job is already running")));

    // Once it is done, the coordinator takes the next one.
    assert_eq!(run(&cluster, &second).await.unwrap(), expected(&second));
    assert_eq!(run(&cluster, &[]).await.unwrap(), BTreeMap::new());

    assert_eq!(
        cluster.status().await,
        Status {
            live_workers: 3,
            running: false
        }
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_lost_mid_job() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let hung = Arc::new(watch::Sender::new(false));

    // Node 3 maps one input and hangs on the next. The other nodes wait for
    // that before mapping anything, so node 3 surely gets a second input.
    let mut cluster = Cluster::start(&net, &recorder, |id| {
        if id == NodeId(3) {
            Behavior::HangOnSecond {
                calls: AtomicUsize::new(0),
                hung: hung.clone(),
            }
        } else {
            Behavior::WaitFor(hung.subscribe())
        }
    })
    .await;

    let mut events = cluster.coordinator().subscribe();
    let node_3 = cluster.workers[1].take().unwrap();
    let job = run(&cluster, &TEXT);
    let crash = async {
        eventually("node 3 hung", || async { recorder.contains("node-3 hung") }).await;
        node_3.stop();
    };
    let (result, ()) = tokio::join!(job, crash);

    // The result is complete even though node 3 had already mapped an input.
    assert_eq!(result.unwrap(), expected(&TEXT));
    assert_eq!(recorder.starting_with("node-3 mapped"), 1);

    // Both of node 3's inputs ran again on the other nodes: the one it hung
    // on, and the one it had finished, whose output was lost with it.
    let healthy = recorder.starting_with("node-2 mapped") + recorder.starting_with("node-4 mapped");
    assert_eq!(healthy, TEXT.len());
    assert_eq!(cluster.status().await.live_workers, 2);

    // Subscribers saw the loss, then the job finish.
    assert!(matches!(
        events.next().await,
        Some(JobEvent::WorkerLost {
            node: NodeId(3),
            reason: ExitReason::NodeLost
        })
    ));
    assert!(matches!(
        events.next().await,
        Some(JobEvent::Finished { ok: true, .. })
    ));

    // The coordinator goes on with the nodes it has left.
    assert_eq!(
        run(&cluster, &TEXT[..2]).await.unwrap(),
        expected(&TEXT[..2])
    );

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_map_fails_the_job() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let cluster = Cluster::start(&net, &recorder, |_| Behavior::FailOn("the dog sleeps")).await;

    let error = run(&cluster, &TEXT).await.unwrap_err();
    assert_eq!(error, Error::custom("map task 2 failed: unreadable line"));

    // The coordinator and its workers are still up for the next job.
    let good = ["the end", "over and over"];
    assert_eq!(run(&cluster, &good).await.unwrap(), expected(&good));

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_worker_lost() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let mut cluster = Cluster::start(&net, &recorder, |_| Behavior::Normal).await;

    // Subscribed before the nodes stop, so no loss is missed.
    let mut events = cluster.coordinator().subscribe();
    for index in 0..WORKERS.len() {
        cluster.stop_worker(index);
    }
    let mut lost = Vec::new();
    while lost.len() < WORKERS.len() {
        match events.next().await {
            Some(JobEvent::WorkerLost { node, reason }) => {
                assert_eq!(reason, ExitReason::NodeLost);
                lost.push(node);
            }
            Some(_) => {}
            None => panic!("the coordinator stopped"),
        }
    }
    lost.sort();
    assert_eq!(lost, WORKERS);

    assert_eq!(
        run(&cluster, &TEXT).await,
        Err(Error::custom("every worker was lost"))
    );

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn several_jobs_on_one_cluster() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let cluster = Cluster::start(&net, &recorder, |_| Behavior::Normal).await;
    let coordinator = cluster.coordinator();

    // The same coordinator and workers run jobs of different types.
    assert_eq!(run(&cluster, &TEXT).await.unwrap(), expected(&TEXT));
    let letters =
        darin_mapreduce::run::<LetterCount>(&coordinator, lines(&["abba", "cab"]), TIMEOUT)
            .await
            .unwrap();
    assert_eq!(letters, BTreeMap::from([('a', 3), ('b', 3), ('c', 1)]));

    // A job the workers do not know fails, and the cluster goes on.
    let error = darin_mapreduce::run::<NotInstalled>(&coordinator, lines(&TEXT), TIMEOUT)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("job `not_installed` is not set up on node"),
        "{error}"
    );
    assert_eq!(run(&cluster, &TEXT).await.unwrap(), expected(&TEXT));

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_node_comes_back() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();
    let cluster = Cluster::start(&net, &recorder, |_| Behavior::Normal).await;
    let mut events = cluster.coordinator().subscribe();

    // Without node 3, jobs run on the other two.
    net.disconnect(DRIVER, NodeId(3));
    wait_for(&mut events, |e| {
        matches!(
            e,
            JobEvent::WorkerLost {
                node: NodeId(3),
                ..
            }
        )
    })
    .await;
    assert_eq!(run(&cluster, &TEXT).await.unwrap(), expected(&TEXT));
    assert_eq!(recorder.starting_with("node-3 mapped"), 0);

    // Once it is back, it gets a new worker and takes part again.
    net.reconnect(DRIVER, NodeId(3));
    wait_for(&mut events, |e| {
        matches!(e, JobEvent::WorkerUp { node: NodeId(3) })
    })
    .await;
    assert_eq!(cluster.status().await.live_workers, 3);
    assert_eq!(run(&cluster, &TEXT).await.unwrap(), expected(&TEXT));
    assert!(recorder.starting_with("node-3 mapped") > 0);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_start_after_the_coordinator() {
    let net = InMemoryNetwork::new();
    let recorder = Recorder::default();

    // No worker node is up yet, so the coordinator waits for them.
    let app = mount_driver(&net).await;
    let mut events = app.root().subscribe();
    let status = app.root().ask(CoordinatorMsg::Status).await.unwrap();
    assert_eq!(status.live_workers, 0);

    let workers = WORKERS
        .iter()
        .map(|&id| Some(worker_node(&net, &recorder, id, Behavior::Normal)))
        .collect();
    let mut joined = Vec::new();
    while joined.len() < WORKERS.len() {
        if let JobEvent::WorkerUp { node } =
            wait_for(&mut events, |e| matches!(e, JobEvent::WorkerUp { .. })).await
        {
            joined.push(node);
        }
    }
    joined.sort();
    assert_eq!(joined, WORKERS);

    let cluster = Cluster { app, workers };
    assert_eq!(run(&cluster, &TEXT).await.unwrap(), expected(&TEXT));
    for id in WORKERS {
        assert!(recorder.starting_with(&format!("{} mapped", name(id))) > 0);
    }

    cluster.shutdown().await;
}
