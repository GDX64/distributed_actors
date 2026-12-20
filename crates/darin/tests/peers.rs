//! Reacting to peers coming up and going down with `ctx.on_peer`.
//!
//! Covers:
//! - `Up` for a node that joins after the actor started
//! - `Down` when the link is cut, after the `on_exit` of actors on that node
//! - `Up` again on reconnect, and spawning a new child on the node then

mod common;

use common::{eventually, test_on_both_runtimes};
use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use serde::{Deserialize, Serialize};

const NODE_A: NodeId = NodeId(1);
const NODE_B: NodeId = NodeId(2);

// ---------------------------------------------------------------------------
// Echo: a child that answers pings.
// ---------------------------------------------------------------------------

struct Echo;

#[derive(Serialize, Deserialize)]
enum EchoMsg {
    Ping(ReplyTo<NodeId>),
}

impl Actor for Echo {
    const NAME: &'static str = "echo";
    type Args = ();
    type Msg = EchoMsg;
    type Event = ();
    type State = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        Ok(())
    }

    fn handle(_state: &mut (), msg: EchoMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            EchoMsg::Ping(reply) => reply.send(ctx.node_id()),
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Watcher: keeps an Echo child on `host` whenever that node is up.
// ---------------------------------------------------------------------------

struct Watcher;

#[derive(Serialize, Deserialize)]
enum WatcherMsg {
    Peer(PeerChange),
    ChildExited(ExitReason),
    Log(ReplyTo<Vec<String>>),
    Child(ReplyTo<Option<ActorRef<Echo>>>),
}

struct WatcherState {
    host: NodeId,
    child: Option<ActorRef<Echo>>,
    log: Vec<String>,
}

impl Actor for Watcher {
    const NAME: &'static str = "watcher";
    type Args = NodeId;
    type Msg = WatcherMsg;
    type Event = ();
    type State = WatcherState;

    async fn setup(cx: &mut Setup<Self>, host: NodeId) -> Result<WatcherState, Error> {
        cx.on_peer(WatcherMsg::Peer);
        Ok(WatcherState {
            host,
            child: None,
            log: Vec::new(),
        })
    }

    fn handle(state: &mut WatcherState, msg: WatcherMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            WatcherMsg::Peer(change) => {
                state.log.push(format!("{change:?}"));
                if change == PeerChange::Up(state.host) {
                    let child = ctx.spawn_child_on::<Echo>(state.host, ());
                    ctx.on_exit(&child, WatcherMsg::ChildExited);
                    state.child = Some(child);
                }
            }
            WatcherMsg::ChildExited(reason) => {
                state.log.push(format!("child exited: {reason:?}"));
                state.child = None;
            }
            WatcherMsg::Log(reply) => reply.send(state.log.clone()),
            WatcherMsg::Child(reply) => reply.send(state.child.clone()),
        }
        Ok(())
    }
}

async fn log(watcher: &ActorRef<Watcher>) -> Vec<String> {
    watcher.ask(WatcherMsg::Log).await.unwrap()
}

/// Waits for the watcher's child to answer from `host`.
async fn child_answers(watcher: &ActorRef<Watcher>, host: NodeId) {
    eventually("the child answers", || async {
        match watcher.ask(WatcherMsg::Child).await.unwrap() {
            Some(child) => child.ask(EchoMsg::Ping).await == Ok(host),
            None => false,
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test_on_both_runtimes!(peers_up_and_down);

async fn peers_up_and_down() {
    let net = InMemoryNetwork::new();

    // Node A starts alone: nothing to report yet.
    let app = App::builder()
        .node_id(NODE_A)
        .transport(net.endpoint())
        .mount::<Watcher>(NODE_B)
        .await
        .unwrap();
    let watcher = app.root();
    assert_eq!(log(&watcher).await, Vec::<String>::new());

    // Node B joins: the watcher hears of it and puts a child there.
    let node_b = App::builder()
        .node_id(NODE_B)
        .transport(net.endpoint())
        .register::<Echo>()
        .start();
    child_answers(&watcher, NODE_B).await;
    assert_eq!(log(&watcher).await, ["Up(NodeId(2))"]);

    // The link is cut: the child is reported lost before the node is.
    net.disconnect(NODE_A, NODE_B);
    eventually("node B reported down", || async {
        log(&watcher).await.len() == 3
    })
    .await;
    assert_eq!(
        log(&watcher).await,
        ["Up(NodeId(2))", "child exited: NodeLost", "Down(NodeId(2))"]
    );

    // Reconnected: node B is up again, and gets a new child.
    net.reconnect(NODE_A, NODE_B);
    child_answers(&watcher, NODE_B).await;
    assert_eq!(log(&watcher).await.last().unwrap(), "Up(NodeId(2))");
    assert_eq!(log(&watcher).await.len(), 4);

    app.shutdown().await;
    node_b.stop();
}
