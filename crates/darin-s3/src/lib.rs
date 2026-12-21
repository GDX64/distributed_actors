//! A small replicated object store on darin actors. Only the storage actor's
//! interface is here so far: `tests/store.rs` says how the store should behave.

mod storage;

pub use storage::{Data, Key, Storage, StorageMsg, StorageState};
