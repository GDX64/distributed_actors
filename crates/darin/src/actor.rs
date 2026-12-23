use std::future::Future;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::context::{Ctx, Setup};
use crate::error::Error;

/// An actor type. Implement it on a marker type that is never created:
/// the runtime owns the actor's `State` and passes it to `handle`.
pub trait Actor: Sized + 'static {
    /// Stable name the actor type is registered under on every node.
    const NAME: &'static str;

    /// Props given when the actor is spawned.
    type Args: Serialize + DeserializeOwned + Send + 'static;
    /// Messages the actor handles.
    type Msg: Serialize + DeserializeOwned + Send + 'static;
    /// Events the actor emits to its subscribers.
    type Event: Serialize + DeserializeOwned + Send + 'static;
    /// State owned by the runtime and passed to `handle`.
    type State: Send + 'static;

    /// The key this actor can be found by from any node, with
    /// [`Ctx::discover`] and [`Ctx::on_discover`], or `None`, the default,
    /// to not be found. Actors of one type can share a key or not.
    ///
    /// Read once, when `setup` succeeds. The actor is found from then until
    /// it starts to stop.
    fn discovery_key(_state: &Self::State) -> Option<String> {
        None
    }

    /// Runs once before any message is handled. Registers hooks on `cx` and
    /// returns the initial state. An error stops the actor with
    /// [`ExitReason::Failed`] before it handles anything.
    fn setup(
        cx: &mut Setup<Self>,
        args: Self::Args,
    ) -> impl Future<Output = Result<Self::State, Error>> + Send;

    /// Handles one message. The only place where state changes. Async work
    /// goes in `ctx.spawn_task`, whose result comes back as a message. An
    /// error stops the actor with [`ExitReason::Failed`].
    fn handle(state: &mut Self::State, msg: Self::Msg, ctx: &mut Ctx<Self>) -> Result<(), Error>;

    /// Called during shutdown, after the cleanup hooks.
    fn stopped(_state: &mut Self::State) {}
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
