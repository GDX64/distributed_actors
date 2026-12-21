//! `on_event` handlers: async work started by an event, which may end in a
//! message for the actor, or in none.
//!
//! Covers:
//! - ignoring events by returning `None`
//! - async work in the handler (an ask to another actor), whose result comes
//!   back as a message
//! - sending several messages from the handler through `TaskCtx::myself`
//! - handlers that await nothing keep the order of events and exits
//! - a handler still running when the actor stops is dropped before the
//!   cleanup hooks run

mod common;

use common::{Recorder, eventually, test_on_both_runtimes, use_recorder};
use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

/// Logs a line to the recorder when dropped, to check that work is cancelled.
struct DropGuard(Recorder, &'static str);

impl Drop for DropGuard {
    fn drop(&mut self) {
        self.0.log(self.1);
    }
}

// ---------------------------------------------------------------------------
// Source: emits what it is told to, and stops when told.
// ---------------------------------------------------------------------------

struct Source;

#[derive(Clone, Debug, Serialize, Deserialize)]
enum SourceEvent {
    /// Only even values are wanted.
    Value(u64),
    /// Needs the squarer, so it is async.
    Square(u64),
    /// Becomes two messages.
    Pair(u64),
    /// Never finishes.
    Hang,
}

#[derive(Serialize, Deserialize)]
enum SourceMsg {
    Emit(SourceEvent),
    Finish,
}

impl Actor for Source {
    const NAME: &'static str = "source";
    type Args = ();
    type Msg = SourceMsg;
    type Event = SourceEvent;
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        Ok(())
    }

    fn handle(_state: &mut (), msg: SourceMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            SourceMsg::Emit(event) => ctx.emit(event),
            SourceMsg::Finish => ctx.stop(),
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Squarer: answers asks.
// ---------------------------------------------------------------------------

struct Squarer;

#[derive(Serialize, Deserialize)]
enum SquarerMsg {
    Square(u64, ReplyTo<u64>),
}

impl Actor for Squarer {
    const NAME: &'static str = "squarer";
    type Args = ();
    type Msg = SquarerMsg;
    type Event = ();
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        Ok(())
    }

    fn handle(_state: &mut (), msg: SquarerMsg, _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            SquarerMsg::Square(n, reply) => reply.send(n * n),
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Listener: the root, listening to the source's events.
// ---------------------------------------------------------------------------

struct Listener;

#[derive(Serialize, Deserialize)]
enum ListenerMsg {
    Emit(SourceEvent),
    FinishSource,
    Seen(u64),
    Squared(u64),
    SourceExited(ExitReason),
    Log(ReplyTo<Vec<String>>),
}

struct ListenerState {
    source: ActorRef<Source>,
    log: Vec<String>,
}

impl Actor for Listener {
    const NAME: &'static str = "listener";
    type Args = ();
    type Msg = ListenerMsg;
    type Event = ();
    type State = ListenerState;

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<ListenerState, Error> {
        let recorder = use_recorder(cx)?;
        cx.on_cleanup(move || recorder.log("listener cleanup"));

        let source = cx.spawn_child::<Source>(());
        let squarer = cx.spawn_child::<Squarer>(());
        cx.on_event(&source, move |event, cx| {
            let squarer = squarer.clone();
            async move {
                match event {
                    SourceEvent::Value(n) if n % 2 == 0 => Some(ListenerMsg::Seen(n)),
                    SourceEvent::Value(_) => None,
                    SourceEvent::Square(n) => {
                        let squared = squarer.ask(|reply| SquarerMsg::Square(n, reply)).await;
                        squared.ok().map(ListenerMsg::Squared)
                    }
                    SourceEvent::Pair(n) => {
                        cx.myself().send(ListenerMsg::Seen(n));
                        cx.myself().send(ListenerMsg::Seen(n + 1));
                        None
                    }
                    SourceEvent::Hang => {
                        let recorder = cx.resource::<Recorder>("recorder").ok().flatten()?;
                        let _guard = DropGuard(recorder.clone(), "hang dropped");
                        recorder.log("hang started");
                        std::future::pending::<()>().await;
                        None
                    }
                }
            }
        });
        cx.on_exit(&source, ListenerMsg::SourceExited);

        Ok(ListenerState {
            source,
            log: Vec::new(),
        })
    }

    fn handle(
        state: &mut ListenerState,
        msg: ListenerMsg,
        _ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        match msg {
            ListenerMsg::Emit(event) => state.source.send(SourceMsg::Emit(event)),
            ListenerMsg::FinishSource => state.source.send(SourceMsg::Finish),
            ListenerMsg::Seen(n) => state.log.push(format!("seen {n}")),
            ListenerMsg::Squared(n) => state.log.push(format!("squared {n}")),
            ListenerMsg::SourceExited(reason) => state.log.push(format!("exited {reason:?}")),
            ListenerMsg::Log(reply) => reply.send(state.log.clone()),
        }
        Ok(())
    }
}

async fn mount(recorder: &Recorder) -> AppHandle<Listener> {
    App::builder()
        .register::<Source>()
        .register::<Squarer>()
        .provide_resource("recorder", recorder.clone())
        .mount::<Listener>(())
        .await
        .expect("root actor should mount")
}

async fn log(listener: &ActorRef<Listener>) -> Vec<String> {
    listener.ask(ListenerMsg::Log).await.unwrap()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test_on_both_runtimes!(handlers_filter_and_do_async_work);

async fn handlers_filter_and_do_async_work() {
    let recorder = Recorder::default();
    let app = mount(&recorder).await;
    let listener = app.root();

    // Odd values are ignored; the square needs an ask to another actor.
    for event in [
        SourceEvent::Value(1),
        SourceEvent::Value(2),
        SourceEvent::Square(3),
        SourceEvent::Pair(10),
    ] {
        listener.send(ListenerMsg::Emit(event));
    }
    eventually("every handler done", || async {
        log(&listener).await.len() == 4
    })
    .await;
    let mut entries = log(&listener).await;
    // The value and the pair await nothing, so they keep their order; the
    // square comes whenever its ask is answered.
    let squared = entries.iter().position(|e| e == "squared 9").unwrap();
    entries.remove(squared);
    assert_eq!(entries, ["seen 2", "seen 10", "seen 11"]);

    app.shutdown().await;
}

test_on_both_runtimes!(handlers_that_await_nothing_keep_order);

async fn handlers_that_await_nothing_keep_order() {
    let recorder = Recorder::default();
    let app = mount(&recorder).await;
    let listener = app.root();

    // Events emitted right before the source stops are handled before its
    // exit, because their handlers are done on the first poll.
    listener.send(ListenerMsg::Emit(SourceEvent::Value(2)));
    listener.send(ListenerMsg::Emit(SourceEvent::Value(4)));
    listener.send(ListenerMsg::FinishSource);
    eventually("the source exited", || async {
        log(&listener).await.len() == 3
    })
    .await;
    assert_eq!(log(&listener).await, ["seen 2", "seen 4", "exited Stopped"]);

    app.shutdown().await;
}

test_on_both_runtimes!(running_handlers_are_dropped_on_stop);

async fn running_handlers_are_dropped_on_stop() {
    let recorder = Recorder::default();
    let app = mount(&recorder).await;
    let listener = app.root();

    listener.send(ListenerMsg::Emit(SourceEvent::Hang));
    eventually("the handler started", || async {
        recorder.contains("hang started")
    })
    .await;

    app.shutdown().await;
    let dropped = recorder
        .position("hang dropped")
        .expect("the handler is dropped");
    let cleanup = recorder
        .position("listener cleanup")
        .expect("the listener cleans up");
    assert!(
        dropped < cleanup,
        "running handlers are dropped before cleanup hooks"
    );
}
