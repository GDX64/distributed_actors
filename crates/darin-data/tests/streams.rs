//! How streams between actors on several nodes should behave.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use darin_data::{
    ByteStream, DATA_NODE, Data, InMemoryDataNetwork, StreamError, StreamId, use_data_transport,
};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};

/// Sends streams of numbered parts, and hands out its handle for reading.
struct Library {
    data: Data,
    written: Arc<AtomicUsize>,
}

#[derive(Serialize, Deserialize)]
enum LibraryMsg {
    /// Answered by a stream of `parts` parts of `size` bytes. It is never
    /// finished unless `finish` is set.
    Get {
        parts: usize,
        size: usize,
        finish: bool,
        reply: ReplyTo<StreamId>,
    },
}

impl Actor for Library {
    const NAME: &'static str = "library";
    type Args = ();
    type Msg = LibraryMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, _: ()) -> Result<Self, Error> {
        let data = use_data_transport(cx)?;
        // Tests read from outside any actor, with the handle of this one.
        cx.resource::<Handles>("handles")?
            .ok_or_else(|| Error::missing("handles"))?
            .send(data.clone())
            .map_err(Error::custom)?;
        let written = cx.resource("written")?;
        Ok(Self {
            data,
            written: written.ok_or_else(|| Error::missing("written"))?,
        })
    }

    fn handle(&mut self, msg: LibraryMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        let LibraryMsg::Get {
            parts,
            size,
            finish,
            reply,
        } = msg;
        let (id, mut sink) = self.data.create_stream();
        reply.send(id);
        let written = self.written.clone();
        ctx.spawn_task(async move {
            for i in 0..parts {
                sink.write(part(i, size)).await.ok()?;
                written.fetch_add(1, Ordering::SeqCst);
            }
            if finish {
                sink.finish().await.ok()?;
            }
            None
        });
        Ok(())
    }
}

type Handles = tokio::sync::mpsc::UnboundedSender<Data>;

fn part(i: usize, size: usize) -> Bytes {
    Bytes::from(vec![i as u8; size])
}

struct Node {
    app: AppHandle<Library>,
    data: Data,
    written: Arc<AtomicUsize>,
}

impl Node {
    async fn get(&self, parts: usize, size: usize, finish: bool) -> StreamId {
        let get = |reply| LibraryMsg::Get {
            parts,
            size,
            finish,
            reply,
        };
        self.app.root().ask(get).await.unwrap()
    }
}

struct Net {
    actors: InMemoryNetwork,
    data: InMemoryDataNetwork,
}

impl Net {
    fn new() -> Self {
        Self {
            actors: InMemoryNetwork::new(),
            data: InMemoryDataNetwork::new(),
        }
    }

    async fn start(&self, node: u64) -> Node {
        let (handles, mut handle) = tokio::sync::mpsc::unbounded_channel::<Data>();
        let written = Arc::new(AtomicUsize::new(0));
        let app = App::builder()
            .node_id(NodeId(node))
            .transport(self.actors.endpoint())
            .provide_resource(DATA_NODE, self.data.join(NodeId(node)))
            .provide_resource("handles", handles)
            .provide_resource("written", written.clone())
            .mount::<Library>(())
            .await
            .unwrap();
        let data = handle.recv().await.unwrap();
        Node { app, data, written }
    }
}

/// Everything that arrives, and how it ends.
async fn read(mut stream: ByteStream) -> (Vec<Bytes>, Result<(), StreamError>) {
    let mut parts = Vec::new();
    let read = async {
        loop {
            match stream.try_next().await {
                Ok(Some(part)) => parts.push(part),
                Ok(None) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    };
    let end = tokio::time::timeout(Duration::from_secs(5), read).await;
    (parts, end.expect("the stream never ends"))
}

async fn eventually(what: &str, mut happened: impl FnMut() -> bool) {
    let wait = async {
        while !happened() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(5), wait).await;
    assert!(result.is_ok(), "never happened: {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_arrives_whole_on_any_node() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let expected: Vec<Bytes> = (0..100).map(|i| part(i, 1000)).collect();
    for reader in [&a, &b] {
        let id = a.get(100, 1000, true).await;
        let stream = reader.data.read_stream(id).await.unwrap();
        assert_eq!(read(stream).await, (expected.clone(), Ok(())));
    }
    let id = a.get(0, 0, true).await;
    let stream = b.data.read_stream(id).await.unwrap();
    assert_eq!(read(stream).await, (vec![], Ok(())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_has_one_reader() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let id = a.get(1, 10, true).await;
    let stream = b.data.read_stream(id).await.unwrap();
    let again = b.data.read_stream(id).await;
    assert_eq!(again.err(), Some(StreamError::NotFound));
    assert_eq!(read(stream).await.1, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_reader_slows_down_the_sender() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let id = a.get(1000, 10, true).await;
    let mut stream = b.data.read_stream(id).await.unwrap();
    for _ in 0..10 {
        stream.try_next().await.unwrap().unwrap();
    }
    // It can only be a few parts ahead, however long it had.
    let written = a.written.load(Ordering::SeqCst);
    assert!((10..30).contains(&written), "{written}");
    // The actor is free meanwhile.
    a.get(1, 1, true).await;
    assert_eq!(read(stream).await.0.len(), 990);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sink_that_is_dropped_does_not_look_complete() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let id = a.get(3, 10, false).await;
    let stream = b.data.read_stream(id).await.unwrap();
    let (parts, end) = read(stream).await;
    assert_eq!((parts.len(), end), (3, Err(StreamError::Interrupted)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streams_end_with_their_actor() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let id = a.get(1000, 10, true).await;
    let unread = a.get(1000, 10, true).await;
    let mut stream = b.data.read_stream(id).await.unwrap();
    stream.try_next().await.unwrap().unwrap();
    a.app.shutdown().await;
    let (parts, end) = read(stream).await;
    assert!(parts.len() < 999);
    assert_eq!(end, Err(StreamError::Interrupted));
    let unread = b.data.read_stream(unread).await;
    assert_eq!(unread.err(), Some(StreamError::NotFound));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_reader_ends_the_work_of_the_sender() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let id = a.get(1000, 10, true).await;
    drop(b.data.read_stream(id).await.unwrap());
    eventually("the sink is dropped", || Arc::strong_count(&a.written) <= 3).await;
}

/// The two networks fail on their own: neither takes the other down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_and_messages_do_not_share_their_failures() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let (one, two) = (NodeId(1), NodeId(2));

    let id = a.get(1000, 10, true).await;
    let mut stream = b.data.read_stream(id).await.unwrap();
    stream.try_next().await.unwrap().unwrap();
    net.actors.disconnect(one, two);
    assert_eq!(read(stream).await.1, Ok(()));

    let id = a.get(1000, 10, true).await;
    let mut stream = b.data.read_stream(id).await.unwrap();
    stream.try_next().await.unwrap().unwrap();
    net.data.disconnect(one, two);
    let unreachable = |e: &StreamError| matches!(e, StreamError::Unreachable(_));
    assert!(read(stream).await.1.is_err_and(|e| unreachable(&e)));
    let id = a.get(1, 10, true).await;
    let refused = b.data.read_stream(id).await;
    assert!(refused.is_err_and(|e| unreachable(&e)));

    net.data.reconnect(one, two);
    let stream = b.data.read_stream(id).await.unwrap();
    assert_eq!(read(stream).await, (vec![part(0, 10)], Ok(())));
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_nobody_reads_expires() {
    let net = Net::new();
    let (a, b) = (net.start(1).await, net.start(2).await);
    let id = a.get(1000, 10, true).await;
    tokio::time::advance(darin_data::DEFAULT_EXPIRY * 2).await;
    eventually("the sink is dropped", || Arc::strong_count(&a.written) <= 3).await;
    let expired = b.data.read_stream(id).await;
    assert_eq!(expired.err(), Some(StreamError::NotFound));
}
