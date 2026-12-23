//! The wire protocol between nodes. Every interaction between actors is one
//! of these frames, serialized and sent through the transport.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::actor::ExitReason;
use crate::error::Error;
use crate::ids::{ActorAddr, ActorId, NodeId, RequestId, SubscriptionId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum SubscriptionKind {
    Event,
    Exit,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct Subscription {
    pub id: SubscriptionId,
    pub subscriber: ActorAddr,
    pub kind: SubscriptionKind,
}

/// Values an actor's ancestors provided, by key. Copied into every spawn.
pub(crate) type Provided = BTreeMap<String, ProvidedValue>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ProvidedValue {
    /// Rust type name of the value, to report reads with the wrong type.
    pub type_name: String,
    pub bytes: Vec<u8>,
}

/// Where a reply to an `ask` must be sent.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct ReplyAddr {
    pub node: NodeId,
    pub request: RequestId,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Frame {
    /// Create an actor. It waits for `Start` before running `setup`.
    Spawn {
        actor: ActorId,
        type_name: String,
        args: Vec<u8>,
        parent: Option<ActorAddr>,
        /// What the actor can `inject`.
        provided: Provided,
    },
    /// Sent by the parent once the call that spawned the actor has returned,
    /// so subscriptions registered in that call are in place before `setup`.
    Start {
        to: ActorId,
    },
    /// A user message. `reply` is set for asks, so the request can fail fast
    /// if the message cannot be delivered.
    Deliver {
        to: ActorId,
        payload: Vec<u8>,
        reply: Option<ReplyAddr>,
    },
    Event {
        to: ActorId,
        subscription: SubscriptionId,
        payload: Vec<u8>,
    },
    Subscribe {
        to: ActorId,
        subscription: Subscription,
    },
    /// Removes every subscription `subscriber` holds on the actor.
    Unsubscribe {
        to: ActorId,
        subscriber: ActorAddr,
    },
    /// Sent to an exit subscriber when the actor it watches has stopped.
    Exited {
        to: ActorId,
        from: ActorAddr,
        subscription: SubscriptionId,
        reason: ExitReason,
    },
    /// Sent to the parent when one of its children has fully stopped, or
    /// could not be spawned.
    ChildExited {
        to: ActorId,
        child: ActorAddr,
        reason: ExitReason,
    },
    Stop {
        to: ActorId,
    },
    Reply {
        request: RequestId,
        result: Result<Vec<u8>, Error>,
    },
    /// Tells a node that a discoverable actor is there to be found.
    Announce {
        actor: ActorAddr,
        type_name: String,
        key: String,
    },
    /// Tells a node that an announced actor is stopping.
    Withdraw {
        actor: ActorAddr,
        type_name: String,
        key: String,
    },
    /// Given by a node to its own actors when a discoverable actor appears
    /// in its directory. Never sent between nodes.
    Found {
        actor: ActorAddr,
        type_name: String,
        key: String,
    },
    /// Given by a node to its own actors when a discoverable actor leaves
    /// its directory. Never sent between nodes.
    Lost {
        actor: ActorAddr,
        type_name: String,
        key: String,
    },
    /// Given by a node to its own actors when a peer becomes reachable, or
    /// reachable again. Never sent between nodes.
    PeerUp {
        node: NodeId,
    },
    /// Given by a node to its own actors when a peer is lost. Never sent
    /// between nodes.
    PeerDown {
        node: NodeId,
    },
}

impl Frame {
    /// The actor this frame is for, when it is for an existing actor.
    pub(crate) fn target(&self) -> Option<ActorId> {
        match self {
            Frame::Start { to }
            | Frame::Deliver { to, .. }
            | Frame::Event { to, .. }
            | Frame::Subscribe { to, .. }
            | Frame::Unsubscribe { to, .. }
            | Frame::Exited { to, .. }
            | Frame::ChildExited { to, .. }
            | Frame::Stop { to } => Some(*to),
            Frame::Spawn { .. }
            | Frame::Reply { .. }
            | Frame::Announce { .. }
            | Frame::Withdraw { .. }
            | Frame::Found { .. }
            | Frame::Lost { .. }
            | Frame::PeerUp { .. }
            | Frame::PeerDown { .. } => None,
        }
    }
}
