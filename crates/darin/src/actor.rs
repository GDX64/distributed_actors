use std::future::Future;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::context::{Ctx, Setup};
use crate::error::Error;

/// An actor. Implement it on the type that holds the actor's data: `setup`
/// creates the value, and the runtime owns it and passes it to `handle`.
pub trait Actor: Sized + Send + 'static {
    /// Stable name the actor type is registered under on every node.
    const NAME: &'static str;

    /// Props given when the actor is spawned.
    type Args: Serialize + DeserializeOwned + Send + 'static;
    /// Messages the actor handles.
    type Msg: Serialize + DeserializeOwned + Send + 'static;
    /// Events the actor emits to its subscribers.
    type Event: Serialize + DeserializeOwned + Send + 'static;
    /// The key this actor can be found by from any node, with
    /// [`Ctx::discover`] and [`Ctx::on_discover`], or `None`, the default,
    /// to not be found. Actors of one type can share a key or not.
    ///
    /// Read once, when `setup` succeeds. The actor is found from then until
    /// it starts to stop.
    fn discovery_key(&self) -> Option<String> {
        None
    }

    /// Runs once before any message is handled. Registers hooks on `cx` and
    /// returns the actor. An error stops the actor with
    /// [`ExitReason::Failed`] before it handles anything.
    fn setup(
        cx: &mut Setup<Self>,
        args: Self::Args,
    ) -> impl Future<Output = Result<Self, Error>> + Send;

    /// Handles one message. The only place where the actor changes. Async work
    /// goes in `ctx.spawn_task`, whose result comes back as a message. An
    /// error stops the actor with [`ExitReason::Failed`].
    fn handle(&mut self, msg: Self::Msg, ctx: &mut Ctx<Self>) -> Result<(), Error>;

    /// Called during shutdown, after the cleanup hooks.
    fn stopped(&mut self) {}
}

/// Why an actor stopped.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExitReason {
    /// Stopped on request, or because its parent stopped.
    Stopped,
    /// `setup` or `handle` returned an error.
    Failed(Error),
    /// `setup`, `handle` or a task panicked.
    Panicked(String),
    /// The actor could not be created, for example because its type is not
    /// registered on the node or its args could not be decoded.
    SpawnFailed(String),
    /// The actor did not exist when it was watched.
    NotFound,
    /// The node hosting the actor became unreachable. For a child, this is
    /// also why it stops when its parent's node is lost.
    NodeLost,
}
