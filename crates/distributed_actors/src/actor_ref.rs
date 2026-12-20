use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::actor::Actor;
use crate::codec;
use crate::frame::{Frame, ReplyAddr};
use crate::ids::ActorAddr;
use crate::node::Node;

/// How long `ask` waits for a reply by default.
pub const DEFAULT_ASK_TIMEOUT: Duration = Duration::from_secs(5);

/// A typed address of an actor. Serializable, so it can be sent inside
/// messages to other actors.
pub struct ActorRef<A> {
    addr: ActorAddr,
    node: Node,
    _actor: PhantomData<fn() -> A>,
}

impl<A> ActorRef<A> {
    pub(crate) fn new(node: Node, addr: ActorAddr) -> Self {
        Self {
            addr,
            node,
            _actor: PhantomData,
        }
    }

    pub fn addr(&self) -> ActorAddr {
        self.addr
    }

    /// Asks the actor to stop. Its children stop first.
    pub fn stop(&self) {
        self.node.send(
            self.addr.node,
            &Frame::Stop {
                to: self.addr.actor,
            },
        );
    }
}

impl<A: Actor> ActorRef<A> {
    /// Sends a message without waiting for anything.
    pub fn send(&self, msg: A::Msg) {
        self.node.send(
            self.addr.node,
            &Frame::Deliver {
                to: self.addr.actor,
                payload: codec::encode(&msg),
                reply: None,
            },
        );
    }

    /// Sends a message carrying a `ReplyTo` and waits for the reply, for at
    /// most [`DEFAULT_ASK_TIMEOUT`]. Pass the message variant directly:
    /// `actor.ask(Msg::Get).await`.
    pub async fn ask<R, F>(&self, make: F) -> Result<R, AskError>
    where
        R: DeserializeOwned,
        F: FnOnce(ReplyTo<R>) -> A::Msg,
    {
        self.ask_with_timeout(make, DEFAULT_ASK_TIMEOUT).await
    }

    pub async fn ask_with_timeout<R, F>(&self, make: F, timeout: Duration) -> Result<R, AskError>
    where
        R: DeserializeOwned,
        F: FnOnce(ReplyTo<R>) -> A::Msg,
    {
        if self.node.is_stopped() {
            return Err(AskError::NodeStopped);
        }
        let (request, response) = self.node.register_request(self.addr.node);
        let reply_addr = ReplyAddr {
            node: self.node.id(),
            request,
        };
        let msg = make(ReplyTo::new(self.node.clone(), reply_addr));
        self.node.send(
            self.addr.node,
            &Frame::Deliver {
                to: self.addr.actor,
                payload: codec::encode(&msg),
                reply: Some(reply_addr),
            },
        );
        drop(msg);

        match tokio::time::timeout(timeout, response).await {
            Ok(Ok(Ok(bytes))) => {
                codec::decode(&self.node, &bytes).map_err(|e| AskError::Decode(e.to_string()))
            }
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(AskError::NodeStopped),
            Err(_) => {
                self.node.forget_request(request);
                Err(AskError::Timeout)
            }
        }
    }
}

impl<A> Clone for ActorRef<A> {
    fn clone(&self) -> Self {
        Self::new(self.node.clone(), self.addr)
    }
}

impl<A> fmt::Debug for ActorRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ActorRef").field(&self.addr).finish()
    }
}

impl<A> Serialize for ActorRef<A> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.addr.serialize(serializer)
    }
}

impl<'de, A> Deserialize<'de> for ActorRef<A> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let addr = ActorAddr::deserialize(deserializer)?;
        let node = codec::decoding_node().ok_or_else(|| {
            serde::de::Error::custom("ActorRef can only be deserialized by a node")
        })?;
        Ok(Self::new(node, addr))
    }
}

/// Where to send the answer to an `ask`. Put it in a message variant and
/// call `send` once. Dropping it without replying fails the ask with
/// [`AskError::NoReply`].
pub struct ReplyTo<T> {
    to: ReplyAddr,
    node: Node,
    /// Whether this value is responsible for the reply. Serializing it hands
    /// that responsibility to the serialized copy.
    armed: AtomicBool,
    _reply: PhantomData<fn(T)>,
}

impl<T> ReplyTo<T> {
    fn new(node: Node, to: ReplyAddr) -> Self {
        Self {
            to,
            node,
            armed: AtomicBool::new(true),
            _reply: PhantomData,
        }
    }

    fn respond(&self, result: Result<Vec<u8>, AskError>) {
        self.node.send(
            self.to.node,
            &Frame::Reply {
                request: self.to.request,
                result,
            },
        );
    }
}

impl<T: Serialize> ReplyTo<T> {
    pub fn send(self, value: T) {
        if self.armed.swap(false, Ordering::AcqRel) {
            self.respond(Ok(codec::encode(&value)));
        }
    }
}

impl<T> Drop for ReplyTo<T> {
    fn drop(&mut self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            self.respond(Err(AskError::NoReply));
        }
    }
}

impl<T> fmt::Debug for ReplyTo<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyTo").field("to", &self.to).finish()
    }
}

impl<T> Serialize for ReplyTo<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.armed.store(false, Ordering::Release);
        self.to.serialize(serializer)
    }
}

impl<'de, T> Deserialize<'de> for ReplyTo<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let to = ReplyAddr::deserialize(deserializer)?;
        let node = codec::decoding_node().ok_or_else(|| {
            serde::de::Error::custom("ReplyTo can only be deserialized by a node")
        })?;
        Ok(Self::new(node, to))
    }
}

/// Why an `ask` failed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AskError {
    /// No reply arrived in time.
    Timeout,
    /// The actor dropped the `ReplyTo` without replying.
    NoReply,
    /// The actor does not exist.
    ActorNotFound,
    /// The actor was stopping and did not handle the message.
    ActorStopped,
    /// The local node has stopped.
    NodeStopped,
    /// The node hosting the actor became unreachable.
    NodeLost,
    /// The message or the reply could not be decoded.
    Decode(String),
}

impl fmt::Display for AskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AskError::Timeout => write!(f, "no reply before the timeout"),
            AskError::NoReply => write!(f, "the actor dropped the request without replying"),
            AskError::ActorNotFound => write!(f, "the actor does not exist"),
            AskError::ActorStopped => write!(f, "the actor was stopping"),
            AskError::NodeStopped => write!(f, "the node has stopped"),
            AskError::NodeLost => write!(f, "the actor's node is unreachable"),
            AskError::Decode(e) => write!(f, "could not decode: {e}"),
        }
    }
}

impl std::error::Error for AskError {}
