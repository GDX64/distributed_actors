//! How replicas on several nodes should behave.

use std::time::Duration;

use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use darin_replication::ReplicatorActor;
use darin_replication::{Replicator, use_replication};
use serde::{Deserialize, Serialize};

/// An ordinary actor that uses replication.
struct Users {
    replicator: Replicator,
}

#[derive(Serialize, Deserialize)]
enum UsersMsg {
    Set {
        key: String,
        value: String,
        reply: ReplyTo<()>,
    },
    Get {
        key: String,
        reply: ReplyTo<Option<String>>,
    },
    /// What the replicator answered to a `Get`.
    Got {
        value: Result<Option<String>, Error>,
        reply: ReplyTo<Option<String>>,
    },
}

impl Actor for Users {
    const NAME: &'static str = "users";

    type Args = ();
    type Msg = UsersMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, _args: ()) -> Result<Self, Error> {
        let replicator = use_replication(cx, "my_state")?;
        Ok(Users { replicator })
    }

    fn handle(&mut self, msg: UsersMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            UsersMsg::Set { key, value, reply } => {
                self.replicator.set(&key, value);
                reply.send(());
            }
            UsersMsg::Get { key, reply } => {
                ctx.spawn_task(self.replicator.get(&key), |value| UsersMsg::Got {
                    value,
                    reply,
                });
            }
            UsersMsg::Got { value, reply } => reply.send(value?),
        }
        Ok(())
    }
}

async fn start(net: &InMemoryNetwork, node: u64) -> AppHandle<Users> {
    App::builder()
        .node_id(NodeId(node))
        .transport(net.endpoint())
        .register::<ReplicatorActor>()
        .mount::<Users>(())
        .await
        .unwrap()
}

async fn set(users: &ActorRef<Users>, key: &str, value: &str) {
    let (key, value) = (key.to_owned(), value.to_owned());
    users
        .ask(|reply| UsersMsg::Set { key, value, reply })
        .await
        .unwrap();
}

async fn get(users: &ActorRef<Users>, key: &str) -> Option<String> {
    let key = key.to_owned();
    users
        .ask(|reply| UsersMsg::Get { key, reply })
        .await
        .unwrap()
}

/// Waits until `users` has `value` under `key`.
async fn wait_for(users: &ActorRef<Users>, key: &str, value: &str) {
    let arrives = async {
        while get(users, key).await.as_deref() != Some(value) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(2), arrives)
        .await
        .unwrap_or_else(|_| panic!("`{key}` never became `{value}`"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_reaches_every_node() {
    let net = InMemoryNetwork::new();
    let apps = [
        start(&net, 1).await,
        start(&net, 2).await,
        start(&net, 3).await,
    ];

    set(&apps[0].root(), "ana", "admin").await;

    for app in &apps {
        wait_for(&app.root(), "ana", "admin").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_joins_later_gets_the_data() {
    let net = InMemoryNetwork::new();
    let first = start(&net, 1).await;
    set(&first.root(), "ana", "admin").await;

    let second = start(&net, 2).await;

    wait_for(&second.root(), "ana", "admin").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copies_agree_again_after_a_network_split() {
    let net = InMemoryNetwork::new();
    let first = start(&net, 1).await;
    let second = start(&net, 2).await;
    let (a, b) = (first.root(), second.root());

    net.disconnect(NodeId(1), NodeId(2));
    set(&a, "ana", "admin").await;
    set(&b, "bob", "guest").await;
    set(&a, "carl", "one").await;
    set(&b, "carl", "two").await;
    net.reconnect(NodeId(1), NodeId(2));

    wait_for(&a, "bob", "guest").await;
    wait_for(&b, "ana", "admin").await;
    // Both wrote `carl` while apart: either may win, but on both nodes.
    let agree = async {
        while get(&a, "carl").await != get(&b, "carl").await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(2), agree)
        .await
        .expect("the copies of `carl` still differ");
}
