//! The `Coordinator` actor, which runs the store. So far it runs one storage
//! actor, on the first storage node, and passes every request on to it.

use std::collections::BTreeSet;

use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

use crate::storage::{Data, Key, Storage, StorageMsg};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CoordinatorArgs {
    /// The nodes that hold objects. Only the first is used for now.
    pub storage_nodes: Vec<NodeId>,
    /// How many nodes hold each object. Ignored for now: there is one copy.
    pub replicas: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum CoordinatorMsg {
    Put {
        key: Key,
        data: Data,
        reply: ReplyTo<()>,
    },
    Get {
        key: Key,
        reply: ReplyTo<Option<Data>>,
    },
    Delete {
        key: Key,
        reply: ReplyTo<bool>,
    },
    Holders {
        key: Key,
        reply: ReplyTo<Vec<NodeId>>,
    },
    LiveNodes(ReplyTo<Vec<NodeId>>),
}

pub struct CoordinatorState {
    node: NodeId,
    storage: ActorRef<Storage>,
    keys: BTreeSet<Key>,
}

pub struct Coordinator;

impl Actor for Coordinator {
    const NAME: &'static str = "darin_s3.coordinator";

    type Args = CoordinatorArgs;
    type Msg = CoordinatorMsg;
    type Event = ();
    type State = CoordinatorState;

    async fn setup(cx: &mut Setup<Self>, args: CoordinatorArgs) -> Result<CoordinatorState, Error> {
        let Some(&node) = args.storage_nodes.first() else {
            return Err(Error::custom("the store needs a storage node"));
        };
        Ok(CoordinatorState {
            node,
            storage: cx.spawn_child_on::<Storage>(node, ()),
            keys: BTreeSet::new(),
        })
    }

    fn handle(
        state: &mut CoordinatorState,
        msg: CoordinatorMsg,
        _ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        // The `ReplyTo` goes along, so the storage actor answers the caller.
        match msg {
            CoordinatorMsg::Put { key, data, reply } => {
                state.keys.insert(key.clone());
                state.storage.send(StorageMsg::Put { key, data, reply });
            }
            CoordinatorMsg::Get { key, reply } => {
                state.storage.send(StorageMsg::Get { key, reply });
            }
            CoordinatorMsg::Delete { key, reply } => {
                state.keys.remove(&key);
                state.storage.send(StorageMsg::Delete { key, reply });
            }
            CoordinatorMsg::Holders { key, reply } => {
                let holders = state.keys.get(&key).map(|_| state.node);
                reply.send(holders.into_iter().collect());
            }
            CoordinatorMsg::LiveNodes(reply) => reply.send(vec![state.node]),
        }
        Ok(())
    }
}
