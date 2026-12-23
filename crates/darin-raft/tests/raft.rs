//! How a state machine replicated on several nodes should behave.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use darin::{ActorAddr, Error};
use darin_raft::{
    AppBuilderExt, MemoryStorage, Raft, RaftActor, RaftStorage, Saved, StateMachine, Write,
    use_raft,
};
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
    Read(ReplyTo<Result<Vec<String>, Error>>),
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
                let result = self.raft.propose(line);
                ctx.spawn_task(async move {
                    reply.send(result.await);
                    None
                });
            }
            WriterMsg::Read(reply) => {
                let lines = self.raft.query(());
                ctx.spawn_task(async move {
                    reply.send(lines.await);
                    None
                });
            }
        }
        Ok(())
    }
}

async fn start(net: &InMemoryNetwork, node: NodeId, storage: &MemoryStorage) -> AppHandle<Writer> {
    start_with(net, node, storage.clone(), &VOTERS).await
}

async fn start_with(
    net: &InMemoryNetwork,
    node: NodeId,
    storage: impl RaftStorage,
    voters: &[NodeId],
) -> AppHandle<Writer> {
    App::builder()
        .node_id(node)
        .transport(net.endpoint())
        .raft_storage(storage)
        .register::<RaftActor<Journal>>()
        .mount::<Writer>(voters.to_vec())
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

async fn write(writer: &ActorRef<Writer>, line: impl Into<String>) -> usize {
    try_write(writer, line).await.unwrap()
}

async fn try_write(writer: &ActorRef<Writer>, line: impl Into<String>) -> Result<usize, Error> {
    let line = line.into();
    writer
        .ask_with_timeout(|reply| WriterMsg::Write(line, reply), PATIENCE)
        .await?
}

async fn read(writer: &ActorRef<Writer>) -> Vec<String> {
    try_read(writer).await.unwrap()
}

async fn try_read(writer: &ActorRef<Writer>) -> Result<Vec<String>, Error> {
    writer.ask_with_timeout(WriterMsg::Read, PATIENCE).await?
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
        let saved = storage.saved("journal").unwrap();
        assert!(saved.snapshot.is_some());
        assert!(saved.entries.len() < 1000, "{}", saved.entries.len());
    }

    // The entries it needs are gone, so it gets the snapshot.
    cluster.bring_back(2);
    assert_eq!(read(&cluster.node(2)).await, lines);
    assert!(
        cluster.storages[2]
            .saved("journal")
            .unwrap()
            .snapshot
            .is_some()
    );

    cluster.restart().await;
    for index in 0..3 {
        assert_eq!(read(&cluster.node(index)).await, lines);
    }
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

/// Saves in memory, with trouble.
#[derive(Clone, Default)]
struct BadDisk {
    memory: MemoryStorage,
    slow: bool,
    broken: Arc<AtomicBool>,
}

impl RaftStorage for BadDisk {
    fn load(&self, group: &str, owner: ActorAddr) -> Result<Option<Saved>, Error> {
        self.memory.load(group, owner)
    }

    fn save(&self, group: &str, owner: ActorAddr, write: Write) -> Result<(), Error> {
        if self.slow {
            std::thread::sleep(Duration::from_millis(20));
        }
        if self.broken.load(Ordering::SeqCst) {
            return Err(Error::custom("the disk is broken"));
        }
        self.memory.save(group, owner, write)
    }
}

/// A node that cannot save must not go on, but the others can.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_stops_when_it_cannot_save() {
    let net = InMemoryNetwork::new();
    let disk = BadDisk::default();
    let bad = start_with(&net, VOTERS[0], disk.clone(), &VOTERS).await;
    let good = [
        start(&net, VOTERS[1], &MemoryStorage::default()).await,
        start(&net, VOTERS[2], &MemoryStorage::default()).await,
    ];
    write(&bad.root(), "before").await;

    disk.broken.store(true, Ordering::SeqCst);
    assert_eq!(write(&good[0].root(), "after").await, 2);
    assert_eq!(write(&good[1].root(), "later").await, 3);

    assert!(try_write(&bad.root(), "lost").await.is_err());
    assert!(try_read(&bad.root()).await.is_err());
    assert_eq!(read(&good[0].root()).await, ["before", "after", "later"]);

    // With its disk repaired, it goes on from what it had saved.
    bad.shutdown().await;
    disk.broken.store(false, Ordering::SeqCst);
    let repaired = start_with(&net, VOTERS[0], disk, &VOTERS).await;
    assert_eq!(read(&repaired.root()).await, ["before", "after", "later"]);
}

/// Messages keep coming while each save takes long.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_disks_do_not_stop_a_busy_group() {
    let net = InMemoryNetwork::new();
    let mut apps = Vec::new();
    for node in VOTERS {
        let disk = BadDisk {
            slow: true,
            ..BadDisk::default()
        };
        apps.push(start_with(&net, node, disk, &VOTERS).await);
    }

    let mut writes = tokio::task::JoinSet::new();
    for i in 0..600 {
        let writer = apps[i % 3].root();
        writes.spawn(async move { write(&writer, i.to_string()).await });
    }
    let mut numbers = writes.join_all().await;
    numbers.sort();
    assert_eq!(numbers, (1..=600).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_can_have_one_node() {
    let net = InMemoryNetwork::new();
    let storage = MemoryStorage::default();
    let app = start_with(&net, NodeId(1), storage.clone(), &[NodeId(1)]).await;
    assert_eq!(write(&app.root(), "one").await, 1);
    app.shutdown().await;

    let app = start_with(&net, NodeId(1), storage, &[NodeId(1)]).await;
    assert_eq!(write(&app.root(), "two").await, 2);
    assert_eq!(read(&app.root()).await, ["one", "two"]);
}

/// Counting votes of a group with other voters could give two leaders.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_with_other_voters_do_not_mix() {
    let net = InMemoryNetwork::new();
    let storage = MemoryStorage::default();
    let other = [NodeId(1), NodeId(2), NodeId(4)];
    let first = start(&net, NodeId(1), &storage).await;
    let _second = start_with(&net, NodeId(2), MemoryStorage::default(), &other).await;

    let alone = timeout(Duration::from_secs(2), try_write(&first.root(), "x")).await;
    assert!(alone.is_err(), "{alone:?}");

    // With a third node that agrees there is a majority.
    let third = start(&net, NodeId(3), &MemoryStorage::default()).await;
    write(&third.root(), "y").await;
    first.shutdown().await;

    // What was saved belongs to the voters it was saved for.
    let changed = start_with(&net, NodeId(1), storage, &other).await;
    assert!(try_read(&changed.root()).await.is_err());
}

/// Writes and reads on every node while nodes are cut off and restarted.
/// The simulation goes much further, but without the real actors.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promises_hold_while_nodes_come_and_go() {
    let mut cluster = Cluster::start().await;
    write(&cluster.node(0), "start").await;

    // How many lines are known to be written.
    let known = Arc::new(AtomicUsize::new(1));
    let mut written: Vec<(usize, String)> = Vec::new();
    for round in 0..9 {
        let mut clients = tokio::task::JoinSet::new();
        for client in 0..12 {
            let (node, known) = (cluster.node(client % 3), known.clone());
            clients.spawn(async move {
                let mut written = Vec::new();
                for i in 0..5 {
                    let line = format!("{round}.{client}.{i}");
                    let before = known.load(Ordering::SeqCst);
                    if let Ok(number) = try_write(&node, &line).await {
                        assert!(number > before, "written before it was asked");
                        known.fetch_max(number, Ordering::SeqCst);
                        written.push((number, line));
                    }
                    let before = known.load(Ordering::SeqCst);
                    if let Ok(lines) = try_read(&node).await {
                        assert!(lines.len() >= before, "read old lines");
                        known.fetch_max(lines.len(), Ordering::SeqCst);
                    }
                }
                written
            });
        }

        let victim = round % 3;
        match round / 3 {
            0 => {
                cluster.cut_off(victim);
                tokio::time::sleep(Duration::from_millis(800)).await;
                cluster.bring_back(victim);
            }
            1 => {
                let app = cluster.apps.remove(victim);
                app.shutdown().await;
                let app = start(&cluster.net, VOTERS[victim], &cluster.storages[victim]).await;
                cluster.apps.insert(victim, app);
            }
            _ => {
                for index in 0..3 {
                    cluster.cut_off(index);
                }
                for index in 0..3 {
                    cluster.bring_back(index);
                }
            }
        }
        for client in clients.join_all().await {
            written.extend(client);
        }
    }

    let lines = read(&cluster.node(0)).await;
    for index in 1..3 {
        assert_eq!(read(&cluster.node(index)).await, lines);
    }
    assert!(written.len() > 300, "only {} writes worked", written.len());
    for (number, line) in written {
        assert_eq!(lines[number - 1], line);
    }
    let mut unique = lines.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), lines.len(), "a line was written twice");
}

/// Holds what looks like data but cannot be read back.
#[derive(Default, Serialize, Deserialize)]
struct Refs;

impl StateMachine for Refs {
    const NAME: &'static str = "refs";
    type Command = ActorRef<Writer>;
    type Output = ();
    type Query = ();
    type Answer = ();
    fn apply(&mut self, _command: ActorRef<Writer>) {}
    fn query(&self, _query: ()) {}
}

/// Uses two groups, and tries to use one of them wrongly.
struct Mixed {
    refs: Raft<Refs>,
    journal: Raft<Journal>,
}

#[derive(Serialize, Deserialize)]
enum MixedMsg {
    ProposeRef(ActorRef<Writer>, ReplyTo<Result<(), Error>>),
    Write(String, ReplyTo<Result<usize, Error>>),
}

impl Actor for Mixed {
    const NAME: &'static str = "mixed";
    type Args = ();
    type Msg = MixedMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<Self, Error> {
        let me = [cx.node_id()];
        let refs = use_raft(cx, "refs", &me)?;
        let journal = use_raft(cx, "journal", &me)?;
        // The same group again is the same copy.
        use_raft::<_, Journal>(cx, "journal", &me)?;
        let with_others = use_raft::<_, Journal>(cx, "journal", &[me[0], NodeId(9)]);
        assert!(with_others.is_err());
        assert!(use_raft::<_, Refs>(cx, "journal", &me).is_err());
        assert!(use_raft::<_, Refs>(cx, "zero", &[me[0], NodeId(0)]).is_err());
        Ok(Mixed { refs, journal })
    }

    fn handle(&mut self, msg: MixedMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            MixedMsg::ProposeRef(actor, reply) => {
                let result = self.refs.propose(actor);
                ctx.spawn_task(async move {
                    reply.send(result.await);
                    None
                });
            }
            MixedMsg::Write(line, reply) => {
                let result = self.journal.propose(line);
                ctx.spawn_task(async move {
                    reply.send(result.await);
                    None
                });
            }
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_use_is_an_error_and_harms_nothing() {
    let net = InMemoryNetwork::new();
    let writer = start_with(&net, NodeId(2), MemoryStorage::default(), &[NodeId(2)]).await;
    let app = App::builder()
        .node_id(NodeId(1))
        .transport(net.endpoint())
        .raft_storage(MemoryStorage::default())
        .register::<RaftActor<Journal>>()
        .register::<RaftActor<Refs>>()
        .mount::<Mixed>(())
        .await
        .unwrap();

    // It could never be applied, so it must not get into the log.
    for _ in 0..2 {
        let result = app
            .root()
            .ask(|reply| MixedMsg::ProposeRef(writer.root(), reply))
            .await
            .unwrap();
        assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
    }
    let written = app
        .root()
        .ask(|reply| MixedMsg::Write("fine".to_owned(), reply))
        .await
        .unwrap();
    assert_eq!(written, Ok(1));
}
