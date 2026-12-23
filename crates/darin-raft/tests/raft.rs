//! How a state machine replicated on several nodes should behave.

use std::time::Duration;

use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use darin_raft::{AppBuilderExt, MemoryStorage, Raft, RaftActor, StateMachine, use_raft};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

const VOTERS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

/// Remembers every command, so that a copy that missed, repeated or
/// reordered one differs from the others.
#[derive(Default, Serialize, Deserialize)]
struct Journal {
    lines: Vec<String>,
}

impl StateMachine for Journal {
    const NAME: &'static str = "journal";

    type Command = String;
    /// The number of the line.
    type Output = usize;
    type Query = ();
    type Answer = Vec<String>;

    fn apply(&mut self, line: Self::Command) -> Self::Output {
        self.lines.push(line);
        self.lines.len()
    }

    fn query(&self, _query: ()) -> Self::Answer {
        self.lines.clone()
    }
}

/// An ordinary actor that uses raft.
struct Writer {
    raft: Raft<Journal>,
}

#[derive(Serialize, Deserialize)]
enum WriterMsg {
    Write(String, ReplyTo<Result<usize, Error>>),
    Written(Result<usize, Error>, ReplyTo<Result<usize, Error>>),
    Read(ReplyTo<Result<Vec<String>, Error>>),
    WasRead(
        Result<Vec<String>, Error>,
        ReplyTo<Result<Vec<String>, Error>>,
    ),
}

impl Actor for Writer {
    const NAME: &'static str = "writer";

    type Args = Vec<NodeId>;
    type Msg = WriterMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, voters: Vec<NodeId>) -> Result<Self, Error> {
        let raft = use_raft(cx, "journal", &voters)?;
        Ok(Writer { raft })
    }

    fn handle(&mut self, msg: WriterMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            WriterMsg::Write(line, reply) => {
                ctx.spawn_task(self.raft.propose(line), |result| {
                    WriterMsg::Written(result, reply)
                });
            }
            WriterMsg::Written(result, reply) => reply.send(result),
            WriterMsg::Read(reply) => {
                ctx.spawn_task(self.raft.query(()), |result| {
                    WriterMsg::WasRead(result, reply)
                });
            }
            WriterMsg::WasRead(result, reply) => reply.send(result),
        }
        Ok(())
    }
}

async fn start(net: &InMemoryNetwork, node: NodeId, storage: &MemoryStorage) -> AppHandle<Writer> {
    App::builder()
        .node_id(node)
        .transport(net.endpoint())
        .raft_storage(storage.clone())
        .register::<RaftActor<Journal>>()
        .mount::<Writer>(VOTERS.to_vec())
        .await
        .unwrap()
}

struct Cluster {
    net: InMemoryNetwork,
    storages: [MemoryStorage; 3],
    apps: Vec<AppHandle<Writer>>,
}

impl Cluster {
    async fn start() -> Self {
        let mut cluster = Cluster {
            net: InMemoryNetwork::new(),
            storages: Default::default(),
            apps: Vec::new(),
        };
        cluster.start_apps().await;
        cluster
    }

    async fn start_apps(&mut self) {
        for (node, storage) in VOTERS.into_iter().zip(&self.storages) {
            self.apps.push(start(&self.net, node, storage).await);
        }
    }

    /// Stops every node, then starts them with what they had saved.
    async fn restart(&mut self) {
        for app in self.apps.drain(..) {
            app.shutdown().await;
        }
        self.start_apps().await;
    }

    fn node(&self, index: usize) -> ActorRef<Writer> {
        self.apps[index].root()
    }

    fn cut_off(&self, index: usize) {
        for other in VOTERS.into_iter().filter(|node| *node != VOTERS[index]) {
            self.net.disconnect(VOTERS[index], other);
        }
    }

    fn bring_back(&self, index: usize) {
        for other in VOTERS.into_iter().filter(|node| *node != VOTERS[index]) {
            self.net.reconnect(VOTERS[index], other);
        }
    }
}

/// More than a request gets, so that its own timeout is seen.
const PATIENCE: Duration = Duration::from_secs(8);

/// Tries again if the leader is lost. These tests cut nodes off only between
/// writes, so a lost leader never got the line.
async fn write(writer: &ActorRef<Writer>, line: impl Into<String>) -> usize {
    let line = line.into();
    loop {
        let result = writer
            .ask_with_timeout(|reply| WriterMsg::Write(line.clone(), reply), PATIENCE)
            .await
            .unwrap();
        if result != Err(Error::NodeLost) {
            return result.unwrap();
        }
    }
}

async fn read(writer: &ActorRef<Writer>) -> Vec<String> {
    writer
        .ask_with_timeout(WriterMsg::Read, PATIENCE)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_is_seen_at_once_on_every_node() {
    let cluster = Cluster::start().await;

    for index in 0..3 {
        let line = format!("from {index}");
        assert_eq!(write(&cluster.node(index), &line).await, index + 1);
        for reader in 0..3 {
            assert_eq!(read(&cluster.node(reader)).await.last(), Some(&line));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_are_applied_once_in_one_order() {
    let cluster = Cluster::start().await;

    let mut writes = tokio::task::JoinSet::new();
    for i in 0..60 {
        let writer = cluster.node(i % 3);
        writes.spawn(async move { (write(&writer, i.to_string()).await, i.to_string()) });
    }
    let mut written = writes.join_all().await;
    written.sort();

    let (numbers, lines): (Vec<usize>, Vec<String>) = written.into_iter().unzip();
    assert_eq!(numbers, (1..=60).collect::<Vec<_>>());
    for index in 0..3 {
        assert_eq!(read(&cluster.node(index)).await, lines);
    }
}

/// One of the three is the leader, whichever it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_group_survives_the_loss_of_any_node() {
    let cluster = Cluster::start().await;
    let mut lines = vec!["start".to_owned()];
    write(&cluster.node(0), "start").await;

    for lost in 0..3 {
        cluster.cut_off(lost);
        let line = format!("without {lost}");
        write(&cluster.node((lost + 1) % 3), &line).await;
        lines.push(line);
        assert_eq!(read(&cluster.node((lost + 2) % 3)).await, lines);

        // It cannot know what it missed, so it must not answer.
        let alone = cluster.node(lost);
        let answer = timeout(Duration::from_millis(500), read(&alone)).await;
        assert!(answer.is_err(), "a node that was cut off read {answer:?}");

        cluster.bring_back(lost);
        assert_eq!(read(&alone).await, lines);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_survives_a_restart_of_every_node() {
    let mut cluster = Cluster::start().await;
    write(&cluster.node(0), "before").await;

    cluster.restart().await;

    assert_eq!(read(&cluster.node(1)).await, ["before"]);
    assert_eq!(write(&cluster.node(2), "after").await, 2);
}

/// Enough writes for the log to be replaced by a snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_log_is_replaced_by_a_snapshot() {
    let mut cluster = Cluster::start().await;
    write(&cluster.node(2), "first").await;
    cluster.cut_off(2);

    let mut writes = tokio::task::JoinSet::new();
    for i in 0..1500 {
        let writer = cluster.node(i % 2);
        writes.spawn(async move { write(&writer, i.to_string()).await });
    }
    writes.join_all().await;
    let lines = read(&cluster.node(0)).await;
    assert_eq!(lines.len(), 1501);
    for storage in &cluster.storages[..2] {
        let saved = saved(storage);
        assert!(saved.snapshot.is_some());
        assert!(saved.entries.len() < 1000, "{}", saved.entries.len());
    }

    // The entries it needs are gone, so it gets the snapshot.
    cluster.bring_back(2);
    assert_eq!(read(&cluster.node(2)).await, lines);
    assert!(saved(&cluster.storages[2]).snapshot.is_some());

    cluster.restart().await;
    for index in 0..3 {
        assert_eq!(read(&cluster.node(index)).await, lines);
    }
}

fn saved(storage: &MemoryStorage) -> darin_raft::Saved {
    use darin_raft::RaftStorage;
    storage.load("journal").unwrap().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_needs_a_storage_and_to_be_a_voter() {
    let without_storage = App::builder()
        .register::<RaftActor<Journal>>()
        .mount::<Writer>(VOTERS.to_vec())
        .await;
    let not_a_voter = App::builder()
        .node_id(NodeId(4))
        .raft_storage(MemoryStorage::default())
        .register::<RaftActor<Journal>>()
        .mount::<Writer>(VOTERS.to_vec())
        .await;

    for (app, expected) in [(without_storage, "Missing"), (not_a_voter, "not a voter")] {
        let error = app.err().expect("the app started").to_string();
        assert!(error.contains(expected), "{error}");
    }
}
