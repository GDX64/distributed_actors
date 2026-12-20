//! Actors with a component-style lifecycle and hooks.
//!
//! An actor is declared with the [`Actor`] trait. `setup` runs once and
//! registers hooks (children, subscriptions, tasks, cleanup) on the context;
//! `handle` is the only place where state changes, one message at a time.
//!
//! Everything addressed to an [`ActorRef`] is serialized and goes through a
//! transport, even on a single node, so local and remote actors follow the
//! same code path. The only transport for now is an in-memory loopback.

mod actor;
mod actor_ref;
mod app;
mod codec;
mod context;
mod frame;
mod ids;
mod node;
mod runtime;
mod transport;

pub use actor::{Actor, ExitReason};
pub use actor_ref::{ActorRef, AskError, ReplyTo};
pub use app::{App, AppBuilder, AppHandle, MountError};
pub use context::{Ctx, Setup};
pub use ids::{ActorAddr, ActorId, NodeId};

pub mod prelude {
    pub use crate::{Actor, ActorRef, App, AppHandle, AskError, Ctx, ExitReason, ReplyTo, Setup};
}
