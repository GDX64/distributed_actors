//! Each thing the testkit can show about an actor.

use darin::prelude::*;
use darin::{Error, ExitReason};
use darin_testkit::{TestCtx, reply_to};
use serde::{Deserialize, Serialize};

/// Counts, and reports to another counter.
struct Counter {
    total: u64,
}

#[derive(Serialize, Deserialize)]
enum Msg {
    Add(u64),
    Get(ReplyTo<u64>),
    ReportTo(ActorRef<Counter>),
    /// Asks another counter for its total and adds it, in a task.
    Pull(ActorRef<Counter>),
    Pulled(Result<u64, Error>),
    SpawnAndStop,
    /// Spawns a child on a node, watches it and sends it a number.
    Delegate(NodeId, u64),
    ChildGone(ExitReason),
}

impl Actor for Counter {
    const NAME: &'static str = "counter";
    type Args = u64;
    type Msg = Msg;
    type Event = u64;

    async fn setup(_cx: &mut Setup<Self>, start: u64) -> Result<Self, Error> {
        Ok(Counter { total: start })
    }

    fn handle(&mut self, msg: Msg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            Msg::Add(n) => {
                self.total += n;
                ctx.emit(self.total);
            }
            Msg::Get(reply) => reply.send(self.total),
            Msg::ReportTo(other) => other.send(Msg::Add(self.total)),
            Msg::Pull(other) => {
                ctx.spawn_task(async move { Some(Msg::Pulled(other.ask(Msg::Get).await)) })
            }
            Msg::Pulled(result) => self.total += result?,
            Msg::SpawnAndStop => {
                ctx.spawn_child::<Counter>(0);
                ctx.stop();
            }
            Msg::Delegate(node, n) => {
                let child = ctx.spawn_child_on::<Counter>(node, 0);
                ctx.on_exit(&child, Msg::ChildGone);
                child.send(Msg::Add(n));
            }
            Msg::ChildGone(reason) => {
                ctx.emit(u64::from(reason == ExitReason::NodeLost));
            }
        }
        Ok(())
    }
}

async fn counter(start: u64) -> (TestCtx<Counter>, Counter) {
    let mut ctx = TestCtx::new();
    let counter = ctx.setup(start).await.expect("setup failed");
    (ctx, counter)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_and_events() {
    let (mut ctx, mut counter) = counter(1).await;

    ctx.handle(&mut counter, Msg::Add(2)).unwrap();
    ctx.handle(&mut counter, Msg::Add(3)).unwrap();
    assert_eq!(ctx.emitted().await, [3, 6]);
    assert!(ctx.emitted().await.is_empty(), "each event is seen once");

    let (reply, answer) = reply_to();
    ctx.handle(&mut counter, Msg::Get(reply)).unwrap();
    assert_eq!(answer.recv().await, Ok(6));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_to_other_actors() {
    let (mut ctx, mut counter) = counter(5).await;
    let (other, mut sent) = ctx.probe::<Counter>();
    assert!(sent.drain().await.is_empty());

    ctx.handle(&mut counter, Msg::ReportTo(other)).unwrap();
    assert!(matches!(sent.drain().await[..], [Msg::Add(5)]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tasks_that_ask_another_actor() {
    let (mut ctx, mut counter) = counter(1).await;
    let (other, mut asked) = ctx.probe::<Counter>();

    ctx.handle(&mut counter, Msg::Pull(other)).unwrap();
    let Some(Msg::Get(reply)) = asked.next().await else {
        panic!("expected to be asked for the total");
    };
    reply.send(41);

    let msg = ctx.next_task_message().await.expect("the task ends");
    ctx.handle(&mut counter, msg).unwrap();
    assert_eq!(counter.total, 42);
    assert!(ctx.next_task_message().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn children_and_stopping() {
    let (mut ctx, mut counter) = counter(0).await;
    assert_eq!((ctx.child_count(), ctx.stop_requested()), (0, false));

    ctx.handle(&mut counter, Msg::SpawnAndStop).unwrap();
    assert_eq!((ctx.child_count(), ctx.stop_requested()), (1, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fake_children() {
    let (mut ctx, mut counter) = counter(0).await;
    let mut spawned = ctx.fake_children::<Counter>();

    // One on this node and one on another.
    for (node, n) in [(NodeId(1), 7), (NodeId(2), 8)] {
        ctx.handle(&mut counter, Msg::Delegate(node, n)).unwrap();
    }
    let [mut here, mut there] = spawned.take();
    assert_eq!((here.node(), there.node()), (NodeId(1), NodeId(2)));
    assert!(matches!(here.next().await, Some(Msg::Add(7))));
    assert!(matches!(there.drain().await[..], [Msg::Add(8)]));

    assert!(ctx.next_exit_message().is_none());
    there.exit(ExitReason::NodeLost);
    let msg = ctx.next_exit_message().expect("the child is watched");
    ctx.handle(&mut counter, msg).unwrap();
    assert_eq!(ctx.emitted().await, [1]);
    assert_eq!(ctx.child_count(), 1);
}
