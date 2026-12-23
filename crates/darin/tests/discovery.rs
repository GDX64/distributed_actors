//! Finding actors on any node with `ctx.discover` and `ctx.on_discover`.
//!
//! Covers:
//! - actors found across nodes, the earlier node learning of the later one
//!   and the other way round, and reachable through the refs found
//! - `Lost` when the link is cut or an actor stops, `Found` on reconnect
//! - actors of one type told apart by their keys, and those without a key
//!   staying hidden

mod common;

use common::{eventually, test_on_both_runtimes};
use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use serde::{Deserialize, Serialize};

const NODE_A: NodeId = NodeId(1);
const NODE_B: NodeId = NodeId(2);
const USERS: &str = "users";

/// Found by the key it is given, or not at all without one. The root of each
/// node has the key "users" and watches for others with it.
struct Member;

#[derive(Serialize, Deserialize)]
enum MemberMsg {
    Found(NodeId),
    Lost(NodeId),
    /// What `discover` lists.
    Members(String, ReplyTo<Vec<ActorRef<Member>>>),
    /// What `on_discover` reported so far.
    Log(ReplyTo<Vec<String>>),
    Where(ReplyTo<NodeId>),
    /// Spawns a child with this key.
    Spawn(Option<String>),
}

struct MemberState {
    key: Option<String>,
    log: Vec<String>,
}

impl Actor for Member {
    const NAME: &'static str = "member";
    type Args = Option<String>;
    type Msg = MemberMsg;
    type Event = ();
    type State = MemberState;

    fn discovery_key(state: &MemberState) -> Option<String> {
        state.key.clone()
    }

    async fn setup(cx: &mut Setup<Self>, key: Option<String>) -> Result<MemberState, Error> {
        cx.on_discover::<Member>(USERS, |change| match change {
            Discovery::Found(member) => MemberMsg::Found(member.addr().node),
            Discovery::Lost(member) => MemberMsg::Lost(member.addr().node),
        });
        Ok(MemberState {
            key,
            log: Vec::new(),
        })
    }

    fn handle(state: &mut MemberState, msg: MemberMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            MemberMsg::Found(node) => state.log.push(format!("found {}", node.0)),
            MemberMsg::Lost(node) => state.log.push(format!("lost {}", node.0)),
            MemberMsg::Members(key, reply) => reply.send(ctx.discover::<Member>(&key)),
            MemberMsg::Log(reply) => reply.send(state.log.clone()),
            MemberMsg::Where(reply) => reply.send(ctx.node_id()),
            MemberMsg::Spawn(key) => {
                ctx.spawn_child::<Member>(key);
            }
        }
        Ok(())
    }
}

async fn start(net: &InMemoryNetwork, node: NodeId) -> AppHandle<Member> {
    App::builder()
        .node_id(node)
        .transport(net.endpoint())
        .mount::<Member>(Some(USERS.to_owned()))
        .await
        .unwrap()
}

/// The nodes of the members found by "users".
async fn members(from: &ActorRef<Member>) -> Vec<NodeId> {
    members_with(from, USERS).await
}

/// The nodes of the members found by `key`, asking each one through its ref.
async fn members_with(from: &ActorRef<Member>, key: &str) -> Vec<NodeId> {
    let key = key.to_owned();
    let found = from
        .ask(|reply| MemberMsg::Members(key, reply))
        .await
        .unwrap();
    let mut nodes = Vec::new();
    for member in found {
        nodes.extend(member.ask(MemberMsg::Where).await.ok());
    }
    nodes.sort();
    nodes
}

async fn logged(member: &ActorRef<Member>, entry: &str) {
    eventually(entry, || async {
        let log = member.ask(MemberMsg::Log).await.unwrap();
        log.last().is_some_and(|last| last == entry)
    })
    .await;
}

test_on_both_runtimes!(members_find_each_other);

async fn members_find_each_other() {
    let net = InMemoryNetwork::new();
    let app_a = start(&net, NODE_A).await;
    let a = app_a.root();
    eventually("A finds itself", || async { members(&a).await == [NODE_A] }).await;

    let app_b = start(&net, NODE_B).await;
    let b = app_b.root();
    for member in [&a, &b] {
        eventually("both members found", || async {
            members(member).await == [NODE_A, NODE_B]
        })
        .await;
    }
    logged(&a, "found 2").await;

    net.disconnect(NODE_A, NODE_B);
    logged(&a, "lost 2").await;
    logged(&b, "lost 1").await;
    assert_eq!(members(&a).await, [NODE_A]);

    net.reconnect(NODE_A, NODE_B);
    logged(&a, "found 2").await;
    logged(&b, "found 1").await;
    assert_eq!(members(&b).await, [NODE_A, NODE_B]);

    // A member that stops is lost, although its node stays up.
    b.stop();
    logged(&a, "lost 2").await;
    assert_eq!(members(&a).await, [NODE_A]);

    app_a.shutdown().await;
    app_b.shutdown().await;
}

test_on_both_runtimes!(keys_tell_actors_apart);

async fn keys_tell_actors_apart() {
    let net = InMemoryNetwork::new();
    let app_a = start(&net, NODE_A).await;
    let app_b = start(&net, NODE_B).await;
    let (a, b) = (app_a.root(), app_b.root());

    // The child without a key is spawned first, so it has started, unseen,
    // by the time the one after it is found.
    b.send(MemberMsg::Spawn(None));
    b.send(MemberMsg::Spawn(Some("orders".to_owned())));
    eventually("the child with a key is found", || async {
        members_with(&a, "orders").await == [NODE_B]
    })
    .await;
    eventually("both roots are found", || async {
        members(&a).await == [NODE_A, NODE_B]
    })
    .await;
    assert_eq!(members_with(&a, "invoices").await, []);
    // on_discover asked for "users", so never heard of "orders".
    assert_eq!(a.ask(MemberMsg::Log).await.unwrap(), ["found 1", "found 2"]);

    app_a.shutdown().await;
    app_b.shutdown().await;
}
