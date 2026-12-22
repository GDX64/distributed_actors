//! The `Storage` actor: the objects one storage node holds. It knows nothing
//! about replication.

use std::collections::BTreeMap;

use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

/// The name of an object.
pub type Key = String;
/// The contents of an object.
pub type Data = Vec<u8>;

#[derive(Debug, Serialize, Deserialize)]
pub enum StorageMsg {
    /// Stores `data` under `key`, replacing what was there.
    Put {
        key: Key,
        data: Data,
        reply: ReplyTo<()>,
    },
    /// The object under `key`, or `None` if this node does not have it.
    Get {
        key: Key,
        reply: ReplyTo<Option<Data>>,
    },
    /// Removes the object under `key`. Replies whether there was one.
    Delete { key: Key, reply: ReplyTo<bool> },
    /// The keys held here that start with `prefix`, in order.
    List {
        prefix: String,
        reply: ReplyTo<Vec<Key>>,
    },
}

#[derive(Default)]
pub struct StorageState {
    pub objects: BTreeMap<Key, Data>,
}

impl StorageState {
    pub fn empty() -> Self {
        return StorageState {
            objects: BTreeMap::new(),
        };
    }

    pub fn put(&mut self, key: Key, data: Data) {
        self.objects.insert(key, data);
    }

    pub fn get(&self, key: &str) -> Option<Data> {
        return self.objects.get(key).cloned();
    }

    pub fn delete(&mut self, key: &str) -> bool {
        self.objects.remove(key).is_some()
    }

    pub fn list(&self, _prefix: &str) -> Vec<Key> {
        todo!()
    }
}

pub struct Storage;

impl Actor for Storage {
    const NAME: &'static str = "darin_s3.storage";

    type Args = ();
    type Msg = StorageMsg;
    type Event = ();
    type State = StorageState;

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<StorageState, Error> {
        return Ok(StorageState::empty());
    }

    fn handle(
        state: &mut StorageState,
        msg: StorageMsg,
        _ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        match msg {
            StorageMsg::Get { key, reply } => {
                reply.send(state.get(&key));
                return Ok(());
            }
            StorageMsg::Put { key, data, reply } => {
                state.put(key, data);
                reply.send(());
                return Ok(());
            }
            StorageMsg::Delete { key, reply } => {
                reply.send(state.delete(&key));
                return Ok(());
            }
            _ => return Err(Error::custom("Not implemented")),
        }
    }
}

#[cfg(test)]
mod tests {
    use darin_testkit::{TestCtx, reply_to};

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn gets_back_what_was_put() {
        let mut ctx = TestCtx::<Storage>::new();
        let mut state = ctx.setup(()).await.expect("setup failed");

        let (reply, stored) = reply_to();
        let put = StorageMsg::Put {
            key: "a".into(),
            data: b"one".to_vec(),
            reply,
        };
        ctx.handle(&mut state, put).expect("put failed");
        assert_eq!(stored.recv().await, Ok(()));

        let (reply, data) = reply_to();
        let get = StorageMsg::Get {
            key: "a".into(),
            reply,
        };
        ctx.handle(&mut state, get).expect("get failed");
        assert_eq!(data.recv().await, Ok(Some(b"one".to_vec())));
    }
}
