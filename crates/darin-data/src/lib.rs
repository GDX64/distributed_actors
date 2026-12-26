//! Large data between darin actors, as a hook: any actor calls
//! [`use_data_transport`] and can then create streams of bytes for others to
//! read, on any node.
//!
//! Actor messages are for deciding what happens. They wait in one queue
//! between two nodes, in order and without a limit, so a lot of data there
//! delays everything else. The bytes of a stream never go that way. They have
//! a [`DataTransport`] of their own, where a slow reader slows down the
//! sender, and where a failure only ends the streams it hits.
//!
//! What goes in a message is the [`StreamId`], which is small:
//!
//! ```ignore
//! // In the actor that has the data:
//! let (id, mut sink) = self.data.create_stream();
//! reply.send(id);
//! ctx.spawn_task(async move {
//!     for part in parts {
//!         sink.write(part).await.ok()?;
//!     }
//!     sink.finish().await.ok()?;
//!     None
//! });
//!
//! // In a task of the one that wants it:
//! let mut stream = data.read_stream(id).await?;
//! while let Some(part) = stream.try_next().await? { /* ... */ }
//! ```
//!
//! A stream belongs to the actor that created it, and breaks when that actor
//! stops. It has one reader: create one for each. Every node that uses the
//! hook gives a [`DataNode`] as a resource, under the key [`DATA_NODE`].

mod memory;

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use darin::{Actor, Ctx, Error, NodeId};
use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch};

pub use memory::InMemoryDataNetwork;

/// The key of the [`DataNode`] resource.
pub const DATA_NODE: &str = "darin-data.node";

/// How long a stream waits for its reader by default.
pub const DEFAULT_EXPIRY: Duration = Duration::from_secs(30);

/// How many parts wait for a slow reader before the sender has to.
const WAITING_PARTS: usize = 4;

/// Carries the bytes of streams between nodes. It knows nothing about actors,
/// nor what the bytes mean.
pub trait DataTransport: Send + Sync + 'static {
    /// Has [`DataNode::serve`] answer `request` on node `to`, and returns what
    /// it answers. The messages must arrive whole and in order, and a slow
    /// reader must slow down the other side. If the connection breaks, the
    /// last item must be an error, which says why. Dropping the stream must
    /// drop the one on the other side.
    fn call(&self, to: NodeId, request: Bytes) -> BoxStream<'static, Result<Bytes, String>>;
}

/// Identifies a stream. Small, to be sent in messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StreamId {
    /// The node that created it.
    node: NodeId,
    number: u64,
}

/// Why a stream ended too soon, or never started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamError {
    /// There is no such stream: it was read already, nobody read it in time,
    /// or its actor has stopped.
    NotFound,
    /// The other side gave up: the sink was dropped before `finish`, its
    /// actor stopped, or, for a sink, the reader is gone.
    Interrupted,
    /// The node cannot be reached, or the connection to it broke.
    Unreachable(String),
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamError::NotFound => write!(f, "there is no such stream"),
            StreamError::Interrupted => write!(f, "the other side of the stream gave up"),
            StreamError::Unreachable(why) => write!(f, "the stream's node is unreachable: {why}"),
        }
    }
}

impl std::error::Error for StreamError {}

/// The parts of a stream, in order. Only one that ends without an error is
/// complete. Nothing here has a timeout.
pub type ByteStream = BoxStream<'static, Result<Bytes, StreamError>>;

/// A node's side of the data transport. Clones share it.
#[derive(Clone)]
pub struct DataNode(Arc<Inner>);

struct Inner {
    transport: Box<dyn DataTransport>,
    expiry: Duration,
    /// The streams that nobody reads yet.
    waiting: Mutex<HashMap<u64, Outgoing>>,
    next: AtomicU64,
}

/// The end of a stream that a reader is served from.
struct Outgoing {
    parts: mpsc::Receiver<Part>,
    owner: Owner,
    /// Dropped when a reader comes, so that the stream does not expire.
    _unread: oneshot::Sender<()>,
}

enum Part {
    Data(Bytes),
    End,
}

/// Whether the actor that created a stream still runs.
#[derive(Clone)]
struct Owner(watch::Receiver<bool>);

impl Owner {
    async fn stopped(&mut self) {
        let _ = self.0.wait_for(|stopped| *stopped).await;
    }
}

// What `serve` answers: whether the stream was found, then its parts, and at
// last an empty message. If that is missing, the stream is not complete.
const FOUND: &[u8] = &[1];
const NOT_FOUND: &[u8] = &[0];

impl DataNode {
    pub fn new(transport: impl DataTransport) -> Self {
        Self::with_expiry(transport, DEFAULT_EXPIRY)
    }

    /// Streams that nobody starts to read for `expiry` are dropped.
    pub fn with_expiry(transport: impl DataTransport, expiry: Duration) -> Self {
        Self(Arc::new(Inner {
            transport: Box::new(transport),
            expiry,
            waiting: Mutex::default(),
            // Random, so that an id from before the node restarted does not
            // name a new stream.
            next: AtomicU64::new(RandomState::new().build_hasher().finish()),
        }))
    }

    /// Answers a request that a [`DataTransport`] brought from another node.
    pub fn serve(&self, request: Bytes) -> BoxStream<'static, Bytes> {
        let number = request[..].try_into().map(u64::from_le_bytes);
        let outgoing = number.ok().and_then(|number| self.take(number));
        let Some(outgoing) = outgoing else {
            return stream::iter([Bytes::from_static(NOT_FOUND)]).boxed();
        };
        let messages = stream::unfold(Some(outgoing), |outgoing| async move {
            let mut outgoing = outgoing?;
            let part = tokio::select! {
                biased;
                () = outgoing.owner.stopped() => None,
                part = outgoing.parts.recv() => part,
            };
            match part? {
                Part::Data(bytes) => Some((bytes, Some(outgoing))),
                Part::End => Some((Bytes::new(), None)),
            }
        });
        stream::iter([Bytes::from_static(FOUND)])
            .chain(messages)
            .boxed()
    }

    fn take(&self, number: u64) -> Option<Outgoing> {
        let outgoing = self.0.waiting.lock().unwrap().remove(&number)?;
        // Those of a stopped actor are still here for a moment.
        let stopped = *outgoing.owner.0.borrow();
        (!stopped).then_some(outgoing)
    }
}

/// An actor's handle to the data transport. Clones can be moved into tasks.
#[derive(Clone)]
pub struct Data {
    node: DataNode,
    me: NodeId,
    owner: Owner,
}

/// Gives the actor the data transport of its node. The streams it creates
/// belong to the actor. An error if the node has no [`DataNode`].
pub fn use_data_transport<A: Actor>(cx: &mut Ctx<A>) -> Result<Data, Error> {
    let node = cx
        .resource::<DataNode>(DATA_NODE)?
        .ok_or_else(|| Error::missing(DATA_NODE))?;
    let (stopped, owner) = watch::channel(false);
    cx.on_cleanup(move || {
        let _ = stopped.send(true);
    });
    Ok(Data {
        node,
        me: cx.node_id(),
        owner: Owner(owner),
    })
}

impl Data {
    /// Creates a stream. Whoever gets the id can read it, once, with
    /// [`read_stream`](Self::read_stream).
    pub fn create_stream(&self) -> (StreamId, Sink) {
        let number = self.node.0.next.fetch_add(1, Ordering::Relaxed);
        let (sender, parts) = mpsc::channel(WAITING_PARTS);
        let (unread, read) = oneshot::channel();
        let outgoing = Outgoing {
            parts,
            owner: self.owner.clone(),
            _unread: unread,
        };
        let mut waiting = self.node.0.waiting.lock().unwrap();
        waiting.insert(number, outgoing);
        drop(waiting);

        let (node, mut owner) = (self.node.clone(), self.owner.clone());
        tokio::spawn(async move {
            tokio::select! {
                _ = read => return,
                () = owner.stopped() => {}
                () = tokio::time::sleep(node.0.expiry) => {}
            }
            node.take(number);
        });
        let id = StreamId {
            node: self.me,
            number,
        };
        let sink = Sink {
            parts: sender,
            owner: self.owner.clone(),
        };
        (id, sink)
    }

    /// Starts to read a stream that an actor created, on this node or another.
    pub async fn read_stream(&self, id: StreamId) -> Result<ByteStream, StreamError> {
        let request = Bytes::copy_from_slice(&id.number.to_le_bytes());
        let mut messages = if id.node == self.me {
            self.node.serve(request).map(Ok).boxed()
        } else {
            self.node.0.transport.call(id.node, request)
        };
        match messages.next().await {
            Some(Ok(answer)) if answer == FOUND => {}
            Some(Ok(_)) => return Err(StreamError::NotFound),
            Some(Err(why)) => return Err(StreamError::Unreachable(why)),
            None => return Err(StreamError::Interrupted),
        }
        let parts = stream::unfold(Some(messages), |messages| async move {
            let mut messages = messages?;
            match messages.next().await {
                Some(Ok(part)) if part.is_empty() => None,
                Some(Ok(part)) => Some((Ok(part), Some(messages))),
                Some(Err(why)) => Some((Err(StreamError::Unreachable(why)), None)),
                None => Some((Err(StreamError::Interrupted), None)),
            }
        });
        Ok(parts.boxed())
    }
}

/// Where the actor that created a stream writes it. Dropping it without
/// [`finish`](Self::finish) breaks the stream.
pub struct Sink {
    parts: mpsc::Sender<Part>,
    owner: Owner,
}

impl Sink {
    /// Sends a part. Waits while there is no reader, or it is slow. The parts
    /// arrive as they were written, except that empty ones are left out.
    pub async fn write(&mut self, part: Bytes) -> Result<(), StreamError> {
        match part.is_empty() {
            true => Ok(()),
            false => self.send(Part::Data(part)).await,
        }
    }

    /// Says that the stream is complete.
    pub async fn finish(mut self) -> Result<(), StreamError> {
        self.send(Part::End).await
    }

    async fn send(&mut self, part: Part) -> Result<(), StreamError> {
        tokio::select! {
            biased;
            () = self.owner.stopped() => Err(StreamError::Interrupted),
            sent = self.parts.send(part) => sent.map_err(|_| StreamError::Interrupted),
        }
    }
}
