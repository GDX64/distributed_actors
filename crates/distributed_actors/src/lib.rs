//! Actors with a component-style lifecycle and hooks.
//!
//! An actor is declared with the [`Actor`] trait. `setup` runs once and
//! registers hooks (children, subscriptions, tasks, cleanup) on the context;
//! `handle` is the only place where state changes, one message at a time.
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
mod frame;
mod ids;
mod node;
mod runtime;
pub mod transport;

pub use actor::{Actor, ExitReason};
pub use actor_ref::{ActorRef, AskError, DEFAULT_ASK_TIMEOUT, ReplyTo};
pub use app::{App, AppBuilder, AppHandle, MountError, NodeHandle};
pub use context::{Ctx, Setup};
pub use ids::{ActorAddr, ActorId, NodeId};

pub mod prelude {
    pub use crate::{
        Actor, ActorRef, App, AppHandle, AskError, Ctx, ExitReason, NodeHandle, NodeId, ReplyTo,
        Setup,
    };
}
