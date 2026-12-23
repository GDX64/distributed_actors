//! Resources created on first use with `ctx.resource_or_insert_with`.
//!
//! Covers:
//! - one singleton actor per node, however many actors ask for it
//! - it outlives the actor that created it, and stops with the node
//! - asking with another type is an error
//! - a singleton that cannot be spawned does not take the root down

mod common;

use common::{Recorder, eventually, test_on_both_runtimes, use_recorder};
use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

/// The singleton: counts the hits from everyone.
struct Counter {
    hits: u32,
}

#[derive(Serialize, Deserialize)]
enum CounterMsg {
    Hit(ReplyTo<u32>),
}

impl Actor for Counter {
    const NAME: &'static str = "counter";
    type Args = ();
    type Msg = CounterMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<Self, Error> {
        let recorder = use_recorder(cx)?;
        recorder.log("counter started");
        cx.on_cleanup(move || recorder.log("counter stopped"));
        Ok(Counter { hits: 0 })
    }

    fn handle(&mut self, msg: CounterMsg, _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        let CounterMsg::Hit(reply) = msg;
        self.hits += 1;
        reply.send(self.hits);
        Ok(())
    }
}

/// Gets hold of the singleton in `setup`.
struct User {
    counter: ActorRef<Counter>,
}

#[derive(Serialize, Deserialize)]
enum UserMsg {
    Counter(ReplyTo<ActorRef<Counter>>),
    SpawnUser(ReplyTo<ActorRef<User>>),
    WrongType(ReplyTo<Result<String, Error>>),
}

impl Actor for User {
    const NAME: &'static str = "user";
    type Args = ();
    type Msg = UserMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<Self, Error> {
        let counter = cx.resource_or_insert_with("counter", |node| node.spawn::<Counter>(()))?;
        Ok(User { counter })
    }

    fn handle(&mut self, msg: UserMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            UserMsg::Counter(reply) => reply.send(self.counter.clone()),
            UserMsg::SpawnUser(reply) => reply.send(ctx.spawn_child::<User>(())),
            UserMsg::WrongType(reply) => {
                reply.send(ctx.resource_or_insert_with("counter", |_| String::new()))
            }
        }
        Ok(())
    }
}

async fn start(recorder: &Recorder) -> AppHandle<User> {
    App::builder()
        .provide_resource("recorder", recorder.clone())
        .register::<Counter>()
        .mount::<User>(())
        .await
        .unwrap()
}

async fn hit(user: &ActorRef<User>) -> u32 {
    let counter = user.ask(UserMsg::Counter).await.unwrap();
    counter.ask(CounterMsg::Hit).await.unwrap()
}

test_on_both_runtimes!(one_singleton_per_node);

async fn one_singleton_per_node() {
    let recorder = Recorder::default();
    let app = start(&recorder).await;
    let root = app.root();

    // Children created at once, each asking for the counter.
    let mut users = Vec::new();
    for _ in 0..8 {
        users.push(root.ask(UserMsg::SpawnUser).await.unwrap());
    }
    for (i, user) in users.iter().enumerate() {
        assert_eq!(hit(user).await, i as u32 + 1, "they share one counter");
    }

    // The counter is nobody's child: it survives the actors that used it.
    for user in &users {
        user.stop();
    }
    assert_eq!(hit(&root).await, 9);

    app.shutdown().await;
    eventually("the counter stops with the node", || async {
        recorder.contains("counter stopped")
    })
    .await;
}

test_on_both_runtimes!(another_type_under_the_key_is_an_error);

async fn another_type_under_the_key_is_an_error() {
    let app = start(&Recorder::default()).await;
    let answer = app.root().ask(UserMsg::WrongType).await.unwrap();
    assert!(matches!(answer, Err(Error::TypeMismatch { .. })));
    app.shutdown().await;
}

test_on_both_runtimes!(an_unregistered_singleton_leaves_the_root_running);

async fn an_unregistered_singleton_leaves_the_root_running() {
    // `Counter` is not registered, so it cannot be spawned.
    let app = App::builder().mount::<User>(()).await.unwrap();
    let root = app.root();
    let counter = root.ask(UserMsg::Counter).await.unwrap();
    assert_eq!(
        counter.ask(CounterMsg::Hit).await,
        Err(Error::ActorNotFound)
    );
    assert_eq!(app.shutdown().await, ExitReason::Stopped);
}
