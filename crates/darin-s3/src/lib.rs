//! A small replicated object store on darin actors. So far replication is
//! basic: writes need a majority of the copies, and lost copies are not made
//! again. `tests/store.rs` says how the whole store should behave.

mod coordinator;
mod storage;

use darin::prelude::*;
use darin::{AppBuilder, Error};

pub use coordinator::{Coordinator, CoordinatorArgs, CoordinatorMsg, CoordinatorState};
pub use storage::{Data, Key, Storage, StorageMsg, StorageState};

/// Sets a node up to run the store, as its driver or as a storage node.
pub trait AppBuilderExt {
    fn s3(self) -> Self;
}

impl AppBuilderExt for AppBuilder {
    fn s3(self) -> Self {
        self.register::<Coordinator>().register::<Storage>()
    }
}

/// Stores `data` under `key`, replacing what was there.
pub async fn put(store: &ActorRef<Coordinator>, key: &str, data: Data) -> Result<(), Error> {
    let key = key.to_owned();
    store
        .ask(|reply| CoordinatorMsg::Put { key, data, reply })
        .await
}

/// The object under `key`, or `Ok(None)` if there is none.
pub async fn get(store: &ActorRef<Coordinator>, key: &str) -> Result<Option<Data>, Error> {
    let key = key.to_owned();
    store.ask(|reply| CoordinatorMsg::Get { key, reply }).await
}

/// Removes the object under `key`. Returns whether there was one.
pub async fn delete(store: &ActorRef<Coordinator>, key: &str) -> Result<bool, Error> {
    let key = key.to_owned();
    store
        .ask(|reply| CoordinatorMsg::Delete { key, reply })
        .await
}

/// The keys that start with `prefix`, in order.
pub async fn list(_store: &ActorRef<Coordinator>, _prefix: &str) -> Result<Vec<Key>, Error> {
    todo!()
}

/// The nodes that hold a copy of `key`.
pub async fn holders(store: &ActorRef<Coordinator>, key: &str) -> Result<Vec<NodeId>, Error> {
    let key = key.to_owned();
    store
        .ask(|reply| CoordinatorMsg::Holders { key, reply })
        .await
}

/// The storage nodes that hold objects.
pub async fn live_nodes(store: &ActorRef<Coordinator>) -> Result<Vec<NodeId>, Error> {
    store.ask(CoordinatorMsg::LiveNodes).await
}
