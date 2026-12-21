//! What happens when things go wrong: a child whose type is not registered,
//! watched or not, children that fail or panic, setup errors, and asks that
//! are never answered.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::test_on_both_runtimes;
use darin::DEFAULT_ASK_TIMEOUT;
use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Fragile: fails or panics when told to.
// ---------------------------------------------------------------------------

struct Fragile;

#[derive(Serialize, Deserialize)]
enum FragileMsg {
    Panic,
    Fail,
}

impl Actor for Fragile {
    const NAME: &'static str = "fragile";
    type Args = ();
    type Msg = FragileMsg;
    type Event = ();
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        Ok(())
    }

    fn handle(_state: &mut (), msg: FragileMsg, _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            FragileMsg::Panic => panic!("fragile was told to panic"),
            FragileMsg::Fail => Err(Error::custom("fragile was told to fail")),
        }
    }
}

/// Never registered on any node.
struct Unregistered;

impl Actor for Unregistered {
    const NAME: &'static str = "unregistered";
    type Args = ();
    type Msg = ();
    type Event = ();
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        Ok(())
    }

    fn handle(_state: &mut (), _msg: (), _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        Ok(())
    }
}

/// Needs a `license` resource to start.
struct Picky;

impl Actor for Picky {
    const NAME: &'static str = "picky";
    type Args = ();
    type Msg = ();
    type Event = ();
    type State = String;

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<String, Error> {
        cx.resource::<String>("license")?
            .ok_or_else(|| Error::missing("license"))
    }

    fn handle(_state: &mut String, _msg: (), _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Supervisor: records why each child exited.
// ---------------------------------------------------------------------------

struct Supervisor;

#[derive(Serialize, Deserialize)]
enum SupervisorMsg {
    SpawnUnregistered,
    SpawnPicky,
    SpawnFragile(String),
    Tell(String, FragileMsg),
    Exited(String, ExitReason),
    ExitReasons(ReplyTo<HashMap<String, ExitReason>>),
    /// Drops the reply handle without answering.
    Ignore(ReplyTo<u32>),
    /// Keeps the reply handle and never answers.
    Hold(ReplyTo<u32>),
}

#[derive(Default)]
struct SupervisorState {
    fragile: HashMap<String, ActorRef<Fragile>>,
    exits: HashMap<String, ExitReason>,
    held: Vec<ReplyTo<u32>>,
}

impl Actor for Supervisor {
    const NAME: &'static str = "supervisor";
    type Args = ();
    type Msg = SupervisorMsg;
    type Event = ();
    type State = SupervisorState;

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<SupervisorState, Error> {
        Ok(SupervisorState::default())
    }

    fn handle(
        state: &mut SupervisorState,
        msg: SupervisorMsg,
        ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        match msg {
            SupervisorMsg::SpawnUnregistered => {
                let child = ctx.spawn_child::<Unregistered>(());
                ctx.on_exit(&child, |reason| {
                    SupervisorMsg::Exited("unregistered".into(), reason)
                });
            }
            SupervisorMsg::SpawnPicky => {
                let child = ctx.spawn_child::<Picky>(());
                ctx.on_exit(&child, |reason| {
                    SupervisorMsg::Exited("picky".into(), reason)
                });
            }
            SupervisorMsg::SpawnFragile(name) => {
                let child = ctx.spawn_child::<Fragile>(());
                let exited = name.clone();
                ctx.on_exit(&child, move |reason| SupervisorMsg::Exited(exited, reason));
                state.fragile.insert(name, child);
            }
            SupervisorMsg::Tell(name, msg) => {
                if let Some(fragile) = state.fragile.get(&name) {
                    fragile.send(msg);
                }
            }
            SupervisorMsg::Exited(name, reason) => {
                state.exits.insert(name, reason);
            }
            SupervisorMsg::ExitReasons(reply) => reply.send(state.exits.clone()),
            SupervisorMsg::Ignore(_reply) => {}
            SupervisorMsg::Hold(reply) => state.held.push(reply),
        }
        Ok(())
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
        .register::<Picky>()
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
    supervisor.send(SupervisorMsg::SpawnFragile("panics".into()));
    supervisor.send(SupervisorMsg::Tell("panics".into(), FragileMsg::Panic));
    assert_eq!(
        exit_reason(&supervisor, "panics").await,
        ExitReason::Panicked("fragile was told to panic".into())
    );

    // An error returned by handle does the same, with the error as reason.
    supervisor.send(SupervisorMsg::SpawnFragile("fails".into()));
    supervisor.send(SupervisorMsg::Tell("fails".into(), FragileMsg::Fail));
    assert_eq!(
        exit_reason(&supervisor, "fails").await,
        ExitReason::Failed(Error::custom("fragile was told to fail"))
    );

    // So does an error returned by setup, here for a missing resource.
    supervisor.send(SupervisorMsg::SpawnPicky);
    assert_eq!(
        exit_reason(&supervisor, "picky").await,
        ExitReason::Failed(Error::missing("license"))
    );

    // A dropped ReplyTo fails the ask right away instead of timing out.
    assert_eq!(
        supervisor.ask(SupervisorMsg::Ignore).await,
        Err(Error::NoReply)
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
        Err(Error::Timeout)
    );
    assert!(started.elapsed() >= DEFAULT_ASK_TIMEOUT);

    // The actor is still fine after a timed-out ask.
    assert!(supervisor.ask(SupervisorMsg::ExitReasons).await.is_ok());
    app.shutdown().await;
}

test_on_both_runtimes!(root_setup_errors_fail_mount);

async fn root_setup_errors_fail_mount() {
    let missing = App::builder().mount::<Picky>(()).await;
    assert_eq!(
        missing.err(),
        Some(Error::RootFailed(Box::new(ExitReason::Failed(
            Error::missing("license")
        ))))
    );

    // A resource provided with another type is an error, not a missing value.
    let mistyped = App::builder()
        .provide_resource("license", 42u32)
        .mount::<Picky>(())
        .await;
    let Err(Error::RootFailed(reason)) = mistyped else {
        panic!("mount should fail");
    };
    assert!(
        matches!(
            &*reason,
            ExitReason::Failed(Error::TypeMismatch { key, provided, .. })
                if key == "license" && provided == "u32"
        ),
        "{reason:?}"
    );

    let app = App::builder()
        .provide_resource("license", "MIT".to_owned())
        .mount::<Picky>(())
        .await
        .expect("root actor should mount with its resource");
    app.shutdown().await;
}

// ---------------------------------------------------------------------------
// Careless: spawns a child it does not watch.
// ---------------------------------------------------------------------------

struct Careless;

#[derive(Serialize, Deserialize)]
enum CarelessMsg {
    SpawnUnregistered,
    SpawnFragile,
    Ping(ReplyTo<()>),
}

impl Actor for Careless {
    const NAME: &'static str = "careless";
    type Args = ();
    type Msg = CarelessMsg;
    type Event = ();
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        Ok(())
    }

    fn handle(_state: &mut (), msg: CarelessMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            CarelessMsg::SpawnUnregistered => {
                ctx.spawn_child::<Unregistered>(());
            }
            CarelessMsg::SpawnFragile => {
                ctx.spawn_child::<Fragile>(());
            }
            CarelessMsg::Ping(reply) => reply.send(()),
        }
        Ok(())
    }
}

test_on_both_runtimes!(unwatched_spawn_failure_fails_the_parent);

async fn unwatched_spawn_failure_fails_the_parent() {
    let app = App::builder()
        .register::<Fragile>()
        .mount::<Careless>(())
        .await
        .expect("root actor should mount");
    let careless = app.root();

    // A child that spawns fine needs no watching.
    careless.send(CarelessMsg::SpawnFragile);
    careless.ask(CarelessMsg::Ping).await.unwrap();

    // One that cannot be spawned, and that nothing watches, fails its parent.
    careless.send(CarelessMsg::SpawnUnregistered);
    let ExitReason::Failed(Error::ChildSpawnFailed(why)) = app.join().await else {
        panic!("the parent should fail with ChildSpawnFailed");
    };
    assert!(why.contains("`unregistered` is not registered"), "{why}");
}
