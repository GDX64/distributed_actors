//! Builds what only the runtime normally can, so that a unit test can call
//! [`Actor::handle`] itself. **For tests only**: nothing here is a stable
//! API, and none of it belongs in production code.
//!
//! Everything here needs a tokio runtime, so use it from a `#[tokio::test]`.
//! `darin-testkit` is the friendlier way to use it.

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::oneshot;

use crate::actor::{Actor, ExitReason};
use crate::actor_ref::{ActorRef, DEFAULT_ASK_TIMEOUT, ReplyTo};
use crate::codec;
use crate::context::Ctx;
use crate::error::Error;
use crate::frame::{Frame, Provided, ReplyAddr, Subscription, SubscriptionKind};
use crate::ids::{ActorAddr, ActorId, NodeId, SubscriptionId};
use crate::node::{Node, Resources};
use crate::transport::{NoNetwork, Outbound, Transport, TransportEvent, Undeliverable};

/// The fake actors of one test node: they are reachable whatever node they
/// are said to be on.
type Faked = Arc<Mutex<HashSet<ActorId>>>;

/// Puts a fake in place of a child that is being spawned.
type Spawner = Box<dyn Fn(&Node, ActorAddr) + Send>;

/// What a context needs to fake its children.
pub(crate) struct TestHooks {
    faked: Faked,
    spawners: HashMap<&'static str, Spawner>,
    exits: UnboundedSender<(ActorAddr, ExitReason)>,
    exited: UnboundedReceiver<(ActorAddr, ExitReason)>,
}

impl TestHooks {
    /// Fakes the child at `child` if its type is faked. Returns whether it
    /// did.
    pub(crate) fn fake(&self, name: &str, node: &Node, child: ActorAddr) -> bool {
        let Some(spawn) = self.spawners.get(name) else {
            return false;
        };
        self.faked.lock().unwrap().insert(child.actor);
        spawn(node, child);
        true
    }
}

/// A context for an actor that is not running, on a node of its own with no
/// network, resources or provided values.
///
/// It runs no other actors: children are never started unless they are faked
/// with [`fake_children`], messages sent to
/// [`Ctx::myself`] are dropped, and the results of tasks are never handled.
pub fn context<A: Actor>() -> Ctx<A> {
    let faked = Faked::default();
    let node = node_with(Box::new(FakesOnly(faked.clone())));
    let me = node.new_actor_addr(node.id());
    let mut ctx = Ctx::new(node, me, None, Provided::new());
    let (exits, exited) = mpsc::unbounded_channel();
    ctx.test_hooks = Some(Box::new(TestHooks {
        faked,
        spawners: HashMap::new(),
        exits,
        exited,
    }));
    ctx
}

/// A [`ReplyTo`] to put in a message, and the [`Reply`] to read it with.
pub fn reply_to<T: DeserializeOwned>() -> (ReplyTo<T>, Reply<T>) {
    let node = node();
    let (request, response) = node.register_request(node.id());
    let to = ReplyAddr {
        node: node.id(),
        request,
    };
    let reply = Reply {
        node: node.clone(),
        response,
        _reply: PhantomData,
    };
    (ReplyTo::new(node, to), reply)
}

/// The answer to a [`ReplyTo`] made by [`reply_to`].
pub struct Reply<T> {
    node: Node,
    response: oneshot::Receiver<Result<Vec<u8>, Error>>,
    _reply: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> Reply<T> {
    /// What was replied, or the error an `ask` would get: [`Error::NoReply`]
    /// if the `ReplyTo` was dropped, [`Error::Timeout`] if it is still held.
    pub async fn recv(self) -> Result<T, Error> {
        match tokio::time::timeout(DEFAULT_ASK_TIMEOUT, self.response).await {
            Ok(Ok(Ok(bytes))) => {
                codec::decode(&self.node, &bytes).map_err(|e| Error::Decode(e.to_string()))
            }
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(Error::NodeStopped),
            Err(_) => Err(Error::Timeout),
        }
    }
}

/// Collects what is sent to an address that no actor is behind: the messages
/// for a ref made by [`mailbox`], or the events seen through [`events`].
pub struct Mailbox<T> {
    node: Node,
    me: ActorAddr,
    frames: UnboundedReceiver<Frame>,
    _item: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> Mailbox<T> {
    /// The next item, waiting for one for at most [`DEFAULT_ASK_TIMEOUT`].
    pub async fn next(&mut self) -> Option<T> {
        let next_item = async {
            loop {
                let frame = self.frames.recv().await?;
                // Others, such as a subscription, are not items.
                if let Some(item) = self.decode(frame) {
                    return Some(item);
                }
            }
        };
        tokio::time::timeout(DEFAULT_ASK_TIMEOUT, next_item)
            .await
            .ok()?
    }

    /// Everything sent so far and not read yet, without waiting for more.
    pub async fn drain(&mut self) -> Vec<T> {
        // A node handles what it sends itself in order, so once this marker
        // is back, everything sent before it has arrived.
        // Nothing else sends a `Start` here, unlike a `Stop`.
        self.node
            .send(self.me.node, &Frame::Start { to: self.me.actor });
        let mut items = Vec::new();
        while let Some(frame) = self.frames.recv().await {
            if matches!(frame, Frame::Start { .. }) {
                break;
            }
            items.extend(self.decode(frame));
        }
        items
    }

    fn decode(&self, frame: Frame) -> Option<T> {
        let (Frame::Deliver { payload, .. } | Frame::Event { payload, .. }) = frame else {
            return None;
        };
        Some(codec::decode(&self.node, &payload).expect("could not decode what was sent"))
    }
}

/// A ref that runs no actor, and the [`Mailbox`] of what is sent to it. It
/// is on the node of `ctx`, so hand it to that actor only.
pub fn mailbox<A: Actor, B: Actor>(ctx: &Ctx<A>) -> (ActorRef<B>, Mailbox<B::Msg>) {
    let mailbox = new_mailbox(&ctx.node);
    (ActorRef::new(ctx.node.clone(), mailbox.me), mailbox)
}

/// A child that runs no actor, made by [`fake_children`]: the test reads what
/// it is sent, and says when it stops.
pub struct Fake<A: Actor> {
    mailbox: Mailbox<A::Msg>,
    exits: UnboundedSender<(ActorAddr, ExitReason)>,
}

impl<A: Actor> Fake<A> {
    /// The node the child was spawned on.
    pub fn node(&self) -> NodeId {
        self.mailbox.me.node
    }

    /// The next message, waiting for one for at most
    /// [`DEFAULT_ASK_TIMEOUT`].
    pub async fn next(&mut self) -> Option<A::Msg> {
        self.mailbox.next().await
    }

    /// Everything sent so far and not read yet, without waiting for more.
    pub async fn drain(&mut self) -> Vec<A::Msg> {
        self.mailbox.drain().await
    }

    /// Says the child stopped, or that its node was lost. The parent's
    /// `on_exit` message is then read with [`next_exit_message`]. Only this
    /// child is affected, also by [`ExitReason::NodeLost`].
    pub fn exit(&self, reason: ExitReason) {
        let _ = self.exits.send((self.mailbox.me, reason));
    }
}

/// The fakes of one actor type, in the order they were spawned.
pub struct Fakes<A: Actor> {
    spawned: UnboundedReceiver<Fake<A>>,
}

impl<A: Actor> Fakes<A> {
    /// The fakes spawned since the last call.
    ///
    /// # Panics
    ///
    /// If there are not exactly `N` of them.
    pub fn take<const N: usize>(&mut self) -> [Fake<A>; N] {
        let spawned: Vec<Fake<A>> = std::iter::from_fn(|| self.spawned.try_recv().ok()).collect();
        let count = spawned.len();
        spawned
            .try_into()
            .unwrap_or_else(|_| panic!("expected {N} `{}` children, got {count}", A::NAME))
    }
}

/// Fakes every child of type `B` that the actor of `ctx` spawns from now on,
/// on any node. `ctx` must come from [`context`].
pub fn fake_children<A: Actor, B: Actor>(ctx: &mut Ctx<A>) -> Fakes<B> {
    let hooks = ctx.test_hooks.as_mut().expect("not a test context");
    let (send, spawned) = mpsc::unbounded_channel();
    let exits = hooks.exits.clone();
    hooks.spawners.insert(
        B::NAME,
        Box::new(move |node, child| {
            let _ = send.send(Fake {
                mailbox: mailbox_at(node, child),
                exits: exits.clone(),
            });
        }),
    );
    Fakes { spawned }
}

/// The message the actor's `on_exit` makes for the next fake that exited.
/// `None` if no fake exited, or the actor was not watching it.
pub fn next_exit_message<A: Actor>(ctx: &mut Ctx<A>) -> Option<A::Msg> {
    loop {
        let (child, reason) = ctx.test_hooks.as_mut()?.exited.try_recv().ok()?;
        ctx.children.remove(&child);
        ctx.watched_children.remove(&child);
        // Like a running actor: the first `on_exit` runs, and the rest of
        // what was registered for the child is dropped.
        let first = ctx.watching.get(&child).and_then(|ids| {
            ids.iter()
                .find(|id| ctx.exit_handlers.contains_key(id))
                .copied()
        });
        let handler = first.and_then(|id| ctx.exit_handlers.remove(&id));
        ctx.forget(child);
        if let Some(handler) = handler {
            return Some(handler(reason));
        }
    }
}

/// Subscribes to what the actor of `ctx` emits from now on.
pub fn events<A: Actor>(ctx: &mut Ctx<A>) -> Mailbox<A::Event> {
    let mailbox = new_mailbox(&ctx.node);
    ctx.add_subscriber(Subscription {
        id: SubscriptionId(ctx.node.next_id()),
        subscriber: mailbox.me,
        kind: SubscriptionKind::Event,
    });
    mailbox
}

/// Waits for a task spawned on `ctx` to end and returns its message. `None`
/// if no task is left. A panic in the task carries on here.
pub async fn next_task_message<A: Actor>(ctx: &mut Ctx<A>) -> Option<A::Msg> {
    while let Some(done) = ctx.tasks.join_next().await {
        match done {
            Ok(Some(msg)) => return Some(msg),
            Ok(None) => {}
            Err(error) => std::panic::resume_unwind(error.into_panic()),
        }
    }
    None
}

/// Whether the actor asked to stop.
pub fn stop_requested<A: Actor>(ctx: &Ctx<A>) -> bool {
    ctx.stop_requested
}

/// How many children the actor has spawned. None of them runs.
pub fn child_count<A: Actor>(ctx: &Ctx<A>) -> usize {
    ctx.children.len()
}

fn new_mailbox<T>(node: &Node) -> Mailbox<T> {
    mailbox_at(node, node.new_actor_addr(node.id()))
}

fn mailbox_at<T>(node: &Node, me: ActorAddr) -> Mailbox<T> {
    let (inbox, frames) = mpsc::unbounded_channel();
    node.register(me.actor, inbox);
    Mailbox {
        node: node.clone(),
        me,
        frames,
        _item: PhantomData,
    }
}

fn node() -> Node {
    node_with(Box::new(NoNetwork))
}

fn node_with(transport: Box<dyn Transport>) -> Node {
    Node::start(NodeId(1), transport, HashMap::new(), Resources::new())
}

/// A network on which only the fakes can be reached, whatever their node.
struct FakesOnly(Faked);

impl Transport for FakesOnly {
    fn start(
        self: Box<Self>,
        _local: NodeId,
        events: UnboundedSender<TransportEvent>,
    ) -> Arc<dyn Outbound> {
        Arc::new(FakesOutbound {
            faked: self.0,
            events,
        })
    }
}

struct FakesOutbound {
    faked: Faked,
    events: UnboundedSender<TransportEvent>,
}

impl Outbound for FakesOutbound {
    fn send(&self, to: NodeId, frame: Bytes) -> Result<(), Undeliverable> {
        let target = postcard::from_bytes::<Frame>(&frame)
            .ok()
            .and_then(|frame| frame.target());
        if !target.is_some_and(|actor| self.faked.lock().unwrap().contains(&actor)) {
            return Err(Undeliverable);
        }
        let _ = self.events.send(TransportEvent::Frame { from: to, frame });
        Ok(())
    }
}
