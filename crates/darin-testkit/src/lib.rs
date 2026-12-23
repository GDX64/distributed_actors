//! Unit tests for darin actors: call `setup` and `handle` yourself, then look
//! at what they did. Add it as a dev-dependency and use it from a
//! `#[tokio::test]`.
//!
//! ```ignore
//! let mut ctx = TestCtx::<Counter>::new();
//! let mut counter = ctx.setup(()).await?;
//! let (reply, answer) = reply_to();
//! ctx.handle(&mut counter, Msg::Get(reply))?;
//! assert_eq!(answer.recv().await, Ok(0));
//! ```
//!
//! No other actor runs: children are counted but never started (the log says
//! they could not be spawned), and a [`probe`](TestCtx::probe) stands in for
//! an actor to talk to. To talk to the children the actor spawns, fake them
//! with [`fake_children`](TestCtx::fake_children).

use darin::internals_for_tests_only as internals;
use darin::{Actor, ActorRef, Ctx, Error};

pub use internals::{Fake, Fakes, Mailbox, Reply, reply_to};

/// An actor's context, for a test to run the actor with.
pub struct TestCtx<A: Actor> {
    ctx: Ctx<A>,
    events: Mailbox<A::Event>,
}

impl<A: Actor> TestCtx<A> {
    #[allow(clippy::new_without_default)] // It needs a tokio runtime.
    pub fn new() -> Self {
        let mut ctx = internals::context::<A>();
        let events = internals::events(&mut ctx);
        Self { ctx, events }
    }

    /// Runs the actor's `setup`, which creates the actor.
    pub async fn setup(&mut self, args: A::Args) -> Result<A, Error> {
        A::setup(&mut self.ctx, args).await
    }

    /// Runs the actor's `handle` for one message.
    pub fn handle(&mut self, actor: &mut A, msg: A::Msg) -> Result<(), Error> {
        actor.handle(msg, &mut self.ctx)
    }

    /// The events emitted since the last call, in order.
    pub async fn emitted(&mut self) -> Vec<A::Event> {
        self.events.drain().await
    }

    /// A ref to give the actor, and the messages it sends to it.
    pub fn probe<B: Actor>(&self) -> (ActorRef<B>, Mailbox<B::Msg>) {
        internals::mailbox(&self.ctx)
    }

    /// Fakes every child of type `B` spawned from now on, on any node, so
    /// the test can read what it is sent and say when it stops.
    pub fn fake_children<B: Actor>(&mut self) -> Fakes<B> {
        internals::fake_children(&mut self.ctx)
    }

    /// The message the actor's `on_exit` makes for the next fake that
    /// [exited](Fake::exit), ready to pass to [`handle`](Self::handle).
    pub fn next_exit_message(&mut self) -> Option<A::Msg> {
        internals::next_exit_message(&mut self.ctx)
    }

    /// Waits for a task of the actor to end and returns its message, ready
    /// to pass to [`handle`](Self::handle). `None` if no task is left.
    pub async fn next_task_message(&mut self) -> Option<A::Msg> {
        internals::next_task_message(&mut self.ctx).await
    }

    /// Whether the actor asked to stop.
    pub fn stop_requested(&self) -> bool {
        internals::stop_requested(&self.ctx)
    }

    /// How many children the actor has spawned.
    pub fn child_count(&self) -> usize {
        internals::child_count(&self.ctx)
    }
}
