//! Builds what only the runtime normally can, so that a unit test can call
//! [`Actor::handle`] itself. **For tests only**: nothing here is a stable
//! API, and none of it belongs in production code.
//!
//! Everything here needs a tokio runtime, so use it from a `#[tokio::test]`.
//! `darin-testkit` is the friendlier way to use it.

use std::collections::HashMap;
use std::marker::PhantomData;

use serde::de::DeserializeOwned;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::sync::oneshot;

use crate::actor::Actor;
use crate::actor_ref::{ActorRef, DEFAULT_ASK_TIMEOUT, ReplyTo};
use crate::codec;
use crate::context::Ctx;
use crate::error::Error;
use crate::frame::{Frame, Provided, ReplyAddr, Subscription, SubscriptionKind};
use crate::ids::{ActorAddr, NodeId, SubscriptionId};
use crate::node::{Node, Resources};
use crate::transport::NoNetwork;

/// A context for an actor that is not running, on a node of its own with no
/// network, resources or provided values.
///
/// It runs no other actors: children are never started, messages sent to
/// [`Ctx::myself`] are dropped, and the results of tasks are never handled.
pub fn context<A: Actor>() -> Ctx<A> {
    let node = node();
    let me = node.new_actor_addr(node.id());
    Ctx::new(node, me, None, Provided::new())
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
        let frame = tokio::time::timeout(DEFAULT_ASK_TIMEOUT, self.frames.recv())
            .await
            .ok()??;
        self.decode(frame)
    }

    /// Everything sent so far and not read yet, without waiting for more.
    pub async fn drain(&mut self) -> Vec<T> {
        // A node handles what it sends itself in order, so once this marker
        // is back, everything sent before it has arrived.
        self.node
            .send(self.me.node, &Frame::Stop { to: self.me.actor });
        let mut items = Vec::new();
        while let Some(frame) = self.frames.recv().await {
            if matches!(frame, Frame::Stop { .. }) {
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
    let me = node.new_actor_addr(node.id());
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
    Node::start(
        NodeId(1),
        Box::new(NoNetwork),
        HashMap::new(),
        Resources::new(),
    )
}
