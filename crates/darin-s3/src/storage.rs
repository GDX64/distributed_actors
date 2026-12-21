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
    pub fn put(&mut self, _key: Key, _data: Data) {
        todo!()
    }

    pub fn get(&self, _key: &str) -> Option<Data> {
        todo!()
    }

    pub fn delete(&mut self, _key: &str) -> bool {
        todo!()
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
        todo!()
    }

    fn handle(
        _state: &mut StorageState,
        _msg: StorageMsg,
        _ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        todo!()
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
