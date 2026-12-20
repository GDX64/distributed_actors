//! Values provided to a subtree reach descendants on other nodes.
//!
//! The pool on node A provides its own ref and a greeting. A worker on node B
//! overrides the greeting for its own subtree, and its helper, back on node
//! A, sees the worker's greeting and the pool's ref.

mod common;

use common::{eventually, test_on_both_runtimes};
use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use serde::{Deserialize, Serialize};

const NODE_A: NodeId = NodeId(1);
const NODE_B: NodeId = NodeId(2);

/// What each descendant found, sent back to the pool.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Report {
    who: String,
    node: String,
    greeting: Option<String>,
    wrong_type_is_error: bool,
    missing_is_none: bool,
}

/// A hook used by both descendants.
fn report<A: Actor>(cx: &Ctx<A>, who: &str) -> Result<Report, Error> {
    let node = cx
        .resource::<String>("node_name")?
        .ok_or_else(|| Error::missing("node_name"))?;
    Ok(Report {
        who: who.to_owned(),
        node,
        greeting: cx.inject::<String>("greeting")?,
        wrong_type_is_error: matches!(
            cx.inject::<u32>("greeting"),
            Err(Error::TypeMismatch { .. })
        ),
        missing_is_none: cx.inject::<String>("nothing")?.is_none(),
    })
}

fn use_pool<A: Actor>(cx: &Ctx<A>) -> Result<ActorRef<Pool>, Error> {
    cx.inject::<ActorRef<Pool>>("pool")?
        .ok_or_else(|| Error::missing("pool"))
}

// ---------------------------------------------------------------------------
// Helper: a grandchild of the pool, back on node A.
// ---------------------------------------------------------------------------

struct Helper;

impl Actor for Helper {
    const NAME: &'static str = "helper";
    type Args = ();
    type Msg = ();
    type Event = ();
    type State = ();

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        use_pool(cx)?.send(PoolMsg::Report(report(cx, "helper")?));
        Ok(())
    }

    fn handle(_state: &mut (), _msg: (), _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Worker: a child of the pool, on node B.
// ---------------------------------------------------------------------------

struct Worker;

impl Actor for Worker {
    const NAME: &'static str = "worker";
    type Args = ();
    type Msg = ();
    type Event = ();
    type State = ();

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<(), Error> {
        // Overrides the greeting for its own subtree only: the worker itself
        // still sees the pool's.
        cx.provide("greeting", "from worker".to_owned());
        use_pool(cx)?.send(PoolMsg::Report(report(cx, "worker")?));

        cx.spawn_child_on::<Helper>(NODE_A, ());
        Ok(())
    }

    fn handle(_state: &mut (), _msg: (), _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Pool: the root, on node A.
// ---------------------------------------------------------------------------

struct Pool;

#[derive(Serialize, Deserialize)]
enum PoolMsg {
    Report(Report),
    Reports(ReplyTo<Vec<Report>>),
}

impl Actor for Pool {
    const NAME: &'static str = "pool";
    type Args = ();
    type Msg = PoolMsg;
    type Event = ();
    type State = Vec<Report>;

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<Vec<Report>, Error> {
        cx.provide("pool", cx.myself());
        cx.provide("greeting", "from pool".to_owned());
        cx.spawn_child_on::<Worker>(NODE_B, ());
        Ok(Vec::new())
    }

    fn handle(reports: &mut Vec<Report>, msg: PoolMsg, _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            PoolMsg::Report(report) => reports.push(report),
            PoolMsg::Reports(reply) => reply.send(reports.clone()),
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The test
// ---------------------------------------------------------------------------

test_on_both_runtimes!(provided_values_reach_descendants_on_any_node);

async fn provided_values_reach_descendants_on_any_node() {
    let net = InMemoryNetwork::new();
    let node_b = App::builder()
        .node_id(NODE_B)
        .transport(net.endpoint())
        .register::<Worker>()
        .provide_resource("node_name", "node-b".to_owned())
        .start();
    let app = App::builder()
        .node_id(NODE_A)
        .transport(net.endpoint())
        .register::<Helper>()
        .provide_resource("node_name", "node-a".to_owned())
        .mount::<Pool>(())
        .await
        .expect("root actor should mount");
    let pool = app.root();

    eventually("both reports", || async {
        pool.ask(PoolMsg::Reports).await.unwrap().len() == 2
    })
    .await;
    let reports = pool.ask(PoolMsg::Reports).await.unwrap();
    let find = |who: &str| reports.iter().find(|r| r.who == who).cloned().unwrap();

    assert_eq!(
        find("worker"),
        Report {
            who: "worker".into(),
            node: "node-b".into(),
            greeting: Some("from pool".into()),
            wrong_type_is_error: true,
            missing_is_none: true,
        }
    );
    assert_eq!(
        find("helper"),
        Report {
            who: "helper".into(),
            node: "node-a".into(),
            greeting: Some("from worker".into()),
            wrong_type_is_error: true,
            missing_is_none: true,
        }
    );

    app.shutdown().await;
    node_b.stop();
}
