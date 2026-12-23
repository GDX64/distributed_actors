//! Darin: distributed actors with a component-style lifecycle and hooks.
//!
//! An actor is declared with the [`Actor`] trait. `setup` runs once and
//! registers hooks (children, subscriptions, tasks, cleanup) on the context;
//! `handle` is the only place where state changes, one message at a time.
//! Both return `Result<_, darin::Error>`; an error stops the actor.
//!
//! Actors share values in two ways, both by string key:
//! - resources, given to a node with `provide_resource` or created on first
//!   use with `resource_or_insert_with`, and read with `resource`: anything,
//!   but only on that node;
//! - provided values, given by an actor with `provide` and read with
//!   `inject` by its descendants on any node: must be serializable.
//!
//! Actors find each other without being handed a ref through a
//! [`discovery_key`](Actor::discovery_key): each node keeps a directory of
//! the actors with a key on the nodes it can reach, read by type and key
//! with `discover` and followed with `on_discover`. Nodes tell their direct
//! peers only.
//!
//! Everything addressed to an [`ActorRef`] is serialized and goes through a
//! transport, even on a single node, so local and remote actors follow the
//! same code path. Frames a node sends to itself skip the transport but are
//! still serialized; [`transport::InMemoryNetwork`] connects several nodes in
//! one process.

mod actor;
mod actor_ref;
mod app;
mod codec;
mod context;
mod error;
mod events;
mod frame;
mod ids;
pub mod internals_for_tests_only;
mod node;
mod runtime;
pub mod transport;

pub use actor::{Actor, ExitReason};
pub use actor_ref::{ActorRef, DEFAULT_ASK_TIMEOUT, ReplyTo};
pub use app::{App, AppBuilder, AppHandle, NodeHandle};
pub use context::{Ctx, Discovery, NodeCtx, PeerChange, Setup, TaskCtx};
pub use error::Error;
pub use events::Events;
pub use ids::{ActorAddr, ActorId, NodeId};

pub mod prelude {
    pub use crate::{
        Actor, ActorRef, App, AppHandle, Ctx, Discovery, Events, ExitReason, NodeHandle, NodeId,
        PeerChange, ReplyTo, Setup, TaskCtx,
    };
}
