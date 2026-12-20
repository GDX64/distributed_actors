//! What happens when things go wrong: a child whose type is not registered,
//! a child that panics, and asks that are never answered.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::test_on_both_runtimes;
use distributed_actors::DEFAULT_ASK_TIMEOUT;
use distributed_actors::prelude::*;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Fragile: panics when told to. Deliberately not registered for one test.
// ---------------------------------------------------------------------------

struct Fragile;

#[derive(Serialize, Deserialize)]
enum FragileMsg {
    Panic,
}

impl Actor for Fragile {
    const NAME: &'static str = "fragile";
    type Args = ();
    type Msg = FragileMsg;
    type Event = ();
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) {}

    fn handle(_state: &mut (), msg: FragileMsg, _ctx: &mut Ctx<Self>) {
        match msg {
            FragileMsg::Panic => panic!("fragile was told to panic"),
        }
    }
}

struct Unregistered;

impl Actor for Unregistered {
    const NAME: &'static str = "unregistered";
    type Args = ();
    type Msg = ();
    type Event = ();
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) {}

    fn handle(_state: &mut (), _msg: (), _ctx: &mut Ctx<Self>) {}
}

// ---------------------------------------------------------------------------
// Supervisor: records why each child exited.
// ---------------------------------------------------------------------------

struct Supervisor;

#[derive(Serialize, Deserialize)]
enum SupervisorMsg {
    SpawnUnregistered,
    SpawnFragile,
    BreakFragile,
    Exited(String, ExitReason),
    ExitReasons(ReplyTo<HashMap<String, ExitReason>>),
    /// Drops the reply handle without answering.
    Ignore(ReplyTo<u32>),
    /// Keeps the reply handle and never answers.
    Hold(ReplyTo<u32>),
}

#[derive(Default)]
struct SupervisorState {
    fragile: Option<ActorRef<Fragile>>,
    exits: HashMap<String, ExitReason>,
    held: Vec<ReplyTo<u32>>,
}

impl Actor for Supervisor {
    const NAME: &'static str = "supervisor";
    type Args = ();
    type Msg = SupervisorMsg;
    type Event = ();
    type State = SupervisorState;

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> SupervisorState {
        SupervisorState::default()
    }

    fn handle(state: &mut SupervisorState, msg: SupervisorMsg, ctx: &mut Ctx<Self>) {
        match msg {
            SupervisorMsg::SpawnUnregistered => {
                let child = ctx.spawn_child::<Unregistered>(());
                ctx.on_exit(&child, |reason| {
                    SupervisorMsg::Exited("unregistered".into(), reason)
                });
            }
            SupervisorMsg::SpawnFragile => {
                let child = ctx.spawn_child::<Fragile>(());
                ctx.on_exit(&child, |reason| {
                    SupervisorMsg::Exited("fragile".into(), reason)
                });
                state.fragile = Some(child);
            }
            SupervisorMsg::BreakFragile => {
                if let Some(fragile) = &state.fragile {
                    fragile.send(FragileMsg::Panic);
                }
            }
            SupervisorMsg::Exited(name, reason) => {
                state.exits.insert(name, reason);
            }
            SupervisorMsg::ExitReasons(reply) => reply.send(state.exits.clone()),
            SupervisorMsg::Ignore(_reply) => {}
            SupervisorMsg::Hold(reply) => state.held.push(reply),
        }
    }
}

async fn exit_reason(supervisor: &ActorRef<Supervisor>, child: &str) -> ExitReason {
    for _ in 0..200 {
        let exits = supervisor.ask(SupervisorMsg::ExitReasons).await.unwrap();
        if let Some(reason) = exits.get(child) {
            return reason.clone();
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("`{child}` never exited");
}

test_on_both_runtimes!(failures_are_reported_not_hidden);

async fn failures_are_reported_not_hidden() {
    let app = App::builder()
        .register::<Fragile>()
        .mount::<Supervisor>(())
        .await
        .expect("root actor should mount");
    let supervisor = app.root();

    // Spawning a type the node does not know fails through on_exit.
    supervisor.send(SupervisorMsg::SpawnUnregistered);
    assert!(matches!(
        exit_reason(&supervisor, "unregistered").await,
        ExitReason::SpawnFailed(_)
    ));

    // A panic in a child stops only that child, and the parent learns why.
    supervisor.send(SupervisorMsg::SpawnFragile);
    supervisor.send(SupervisorMsg::BreakFragile);
    assert_eq!(
        exit_reason(&supervisor, "fragile").await,
        ExitReason::Panicked("fragile was told to panic".into())
    );

    // A dropped ReplyTo fails the ask right away instead of timing out.
    assert_eq!(
        supervisor.ask(SupervisorMsg::Ignore).await,
        Err(AskError::NoReply)
    );

    assert_eq!(app.shutdown().await, ExitReason::Stopped);
}

/// The default ask timeout, tested on paused time so it takes no real time.
#[tokio::test(start_paused = true)]
async fn unanswered_ask_times_out() {
    let app = App::builder()
        .mount::<Supervisor>(())
        .await
        .expect("root actor should mount");
    let supervisor = app.root();

    let started = tokio::time::Instant::now();
    assert_eq!(
        supervisor.ask(SupervisorMsg::Hold).await,
        Err(AskError::Timeout)
    );
    assert!(started.elapsed() >= DEFAULT_ASK_TIMEOUT);

    // The actor is still fine after a timed-out ask.
    assert!(supervisor.ask(SupervisorMsg::ExitReasons).await.is_ok());
    app.shutdown().await;
}
