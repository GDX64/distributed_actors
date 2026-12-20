//! Subscribing to an actor's events from outside any actor, with
//! `ActorRef::subscribe`.
//!
//! Covers:
//! - events in the order they were emitted, from the same node and from
//!   another node
//! - the subscription ending with the actor's exit reason: stopped, failed
//! - an actor that is already gone, and a node that is lost
//! - several subscribers, and dropping one while the others keep receiving

mod common;

use common::test_on_both_runtimes;
use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use serde::{Deserialize, Serialize};

const NODE_A: NodeId = NodeId(1);
const NODE_B: NodeId = NodeId(2);

// ---------------------------------------------------------------------------
// Emitter: emits what it is told to.
// ---------------------------------------------------------------------------

struct Emitter;

#[derive(Serialize, Deserialize)]
enum EmitterMsg {
    Emit(u32),
    Fail,
    Ping(ReplyTo<()>),
}

impl Actor for Emitter {
    const NAME: &'static str = "emitter";
    type Args = ();
    type Msg = EmitterMsg;
    type Event = u32;
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        Ok(())
    }

    fn handle(_state: &mut (), msg: EmitterMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            EmitterMsg::Emit(n) => ctx.emit(n),
            EmitterMsg::Fail => return Err(Error::custom("told to fail")),
            EmitterMsg::Ping(reply) => reply.send(()),
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Host: root on node A, with an emitter child on node B.
// ---------------------------------------------------------------------------

struct Host;

#[derive(Serialize, Deserialize)]
enum HostMsg {
    Child(ReplyTo<ActorRef<Emitter>>),
}

impl Actor for Host {
    const NAME: &'static str = "host";
    type Args = NodeId;
    type Msg = HostMsg;
    type Event = ();
    type State = ActorRef<Emitter>;

    async fn setup(cx: &mut Setup<Self>, node: NodeId) -> Result<ActorRef<Emitter>, Error> {
        Ok(cx.spawn_child_on::<Emitter>(node, ()))
    }

    fn handle(
        child: &mut ActorRef<Emitter>,
        msg: HostMsg,
        _ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        match msg {
            HostMsg::Child(reply) => reply.send(child.clone()),
        }
        Ok(())
    }
}

async fn next_events(events: &mut Events<Emitter>, count: usize) -> Vec<u32> {
    let mut received = Vec::new();
    for _ in 0..count {
        received.push(events.next().await.expect("an event"));
    }
    received
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test_on_both_runtimes!(events_from_a_local_actor);

async fn events_from_a_local_actor() {
    let app = App::builder().mount::<Emitter>(()).await.unwrap();
    let emitter = app.root();

    // The subscription is sent before the messages, so it sees them all.
    let mut first = emitter.subscribe();
    let mut second = emitter.subscribe();
    for n in 1..=3 {
        emitter.send(EmitterMsg::Emit(n));
    }
    assert_eq!(next_events(&mut first, 3).await, vec![1, 2, 3]);
    assert_eq!(next_events(&mut second, 3).await, vec![1, 2, 3]);
    assert_eq!(first.exit_reason(), None);

    // Dropping one subscriber leaves the other.
    drop(first);
    emitter.send(EmitterMsg::Emit(4));
    assert_eq!(second.next().await, Some(4));

    // The subscription ends with the actor, and says why.
    emitter.send(EmitterMsg::Fail);
    assert_eq!(second.next().await, None);
    assert_eq!(
        second.exit_reason(),
        Some(&ExitReason::Failed(Error::custom("told to fail")))
    );
    assert_eq!(second.next().await, None);

    // Subscribing to an actor that is gone ends right away.
    let mut late = emitter.subscribe();
    assert_eq!(late.next().await, None);
    assert_eq!(late.exit_reason(), Some(&ExitReason::NotFound));

    app.join().await;
}

test_on_both_runtimes!(events_from_another_node);

async fn events_from_another_node() {
    let net = InMemoryNetwork::new();
    let node_b = App::builder()
        .node_id(NODE_B)
        .transport(net.endpoint())
        .register::<Emitter>()
        .start();
    let app = App::builder()
        .node_id(NODE_A)
        .transport(net.endpoint())
        .register::<Emitter>()
        .mount::<Host>(NODE_B)
        .await
        .unwrap();

    let emitter = app.root().ask(HostMsg::Child).await.unwrap();
    assert_eq!(emitter.addr().node, NODE_B);

    let mut events = emitter.subscribe();
    emitter.send(EmitterMsg::Emit(7));
    emitter.send(EmitterMsg::Emit(8));
    assert_eq!(next_events(&mut events, 2).await, vec![7, 8]);

    // Stopping the actor ends the subscription on the other node.
    let mut stopped = emitter.subscribe();
    emitter.ask(EmitterMsg::Ping).await.unwrap();
    emitter.stop();
    assert_eq!(stopped.next().await, None);
    assert_eq!(stopped.exit_reason(), Some(&ExitReason::Stopped));
    assert_eq!(events.next().await, None);

    app.shutdown().await;
    node_b.stop();
}

test_on_both_runtimes!(events_from_a_lost_node);

async fn events_from_a_lost_node() {
    let net = InMemoryNetwork::new();
    let node_b = App::builder()
        .node_id(NODE_B)
        .transport(net.endpoint())
        .register::<Emitter>()
        .start();
    let app = App::builder()
        .node_id(NODE_A)
        .transport(net.endpoint())
        .register::<Emitter>()
        .mount::<Host>(NODE_B)
        .await
        .unwrap();
    let emitter = app.root().ask(HostMsg::Child).await.unwrap();

    let mut events = emitter.subscribe();
    emitter.send(EmitterMsg::Emit(1));
    assert_eq!(events.next().await, Some(1));

    net.disconnect(NODE_A, NODE_B);
    assert_eq!(events.next().await, None);
    assert_eq!(events.exit_reason(), Some(&ExitReason::NodeLost));

    // Subscribing while the node is unreachable ends right away too.
    let mut unreachable = emitter.subscribe();
    assert_eq!(unreachable.next().await, None);
    assert_eq!(unreachable.exit_reason(), Some(&ExitReason::NodeLost));

    app.shutdown().await;
    node_b.stop();
}
