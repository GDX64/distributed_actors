//! What happens when things go wrong: a child whose type is not registered,
//! a child that panics, and an ask that is never answered.

use std::collections::HashMap;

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
}

#[derive(Default)]
struct SupervisorState {
    fragile: Option<ActorRef<Fragile>>,
    exits: HashMap<String, ExitReason>,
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
        }
    }
}

async fn exit_reason(supervisor: &ActorRef<Supervisor>, child: &str) -> ExitReason {
    for _ in 0..200 {
        let exits = supervisor.ask(SupervisorMsg::ExitReasons).await.unwrap();
        if let Some(reason) = exits.get(child) {
            return reason.clone();
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("`{child}` never exited");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
