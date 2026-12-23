//! Where a node keeps what it must remember of its Raft groups.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use darin::{Actor, ActorAddr, AppBuilder, Ctx, Error};

const KEY: &str = "raft_storage";

/// Keeps a node's part of its Raft groups across restarts: the votes it gave
/// and its copy of the log. Give it to the app with
/// [`raft_storage`](crate::AppBuilderExt::raft_storage).
///
/// Each node needs its own. A node that comes back without its data can
/// break the group's promises, by voting twice or by forgetting a command
/// that others counted on it to have.
///
/// Both methods may block: they run on a thread for blocking work.
pub trait RaftStorage: Send + Sync + 'static {
    /// What was saved for `group`, or `None` if nothing was. From then on
    /// `owner` is the only one that can save the group: the last owner may
    /// still be stopping, and must not write over what the new one saves.
    fn load(&self, group: &str, owner: ActorAddr) -> Result<Option<Saved>, Error>;

    /// Saves all of `write` or none of it, and returns once it would survive
    /// a crash. Fails if `owner` was not the last to load the group. Called
    /// for one write of an owner at a time. An error stops the group on this
    /// node.
    fn save(&self, group: &str, owner: ActorAddr, write: Write) -> Result<(), Error>;
}

/// Everything saved for a group.
#[derive(Clone, Debug, Default)]
pub struct Saved {
    pub state: Vec<u8>,
    pub snapshot: Option<Vec<u8>>,
    /// In order of index, with no gaps.
    pub entries: Vec<LogEntry>,
}

/// A change to what is saved for a group, in the order of the fields.
#[derive(Clone, Debug)]
pub struct Write {
    /// Replaces the state.
    pub state: Vec<u8>,
    /// Replaces the snapshot, and removes every entry.
    pub snapshot: Option<Vec<u8>>,
    /// Added to the log, after removing the entries with the index of the
    /// first of these or a later one. May be empty.
    pub entries: Vec<LogEntry>,
}

/// An entry of a group's log.
#[derive(Clone, Debug)]
pub struct LogEntry {
    pub index: u64,
    pub data: Vec<u8>,
}

/// Keeps everything in memory, so it is lost with the process. For tests:
/// clones share their data, so a node can be stopped and started again with
/// a clone of its storage.
#[derive(Clone, Default)]
pub struct MemoryStorage {
    groups: Arc<Mutex<HashMap<String, Group>>>,
}

struct Group {
    owner: ActorAddr,
    saved: Option<Saved>,
}

impl MemoryStorage {
    /// What is saved for `group`, for a test to look at.
    pub fn saved(&self, group: &str) -> Option<Saved> {
        self.groups.lock().unwrap().get(group)?.saved.clone()
    }
}

impl RaftStorage for MemoryStorage {
    fn load(&self, group: &str, owner: ActorAddr) -> Result<Option<Saved>, Error> {
        let mut groups = self.groups.lock().unwrap();
        let group = groups
            .entry(group.to_owned())
            .or_insert(Group { owner, saved: None });
        group.owner = owner;
        Ok(group.saved.clone())
    }

    fn save(&self, group: &str, owner: ActorAddr, write: Write) -> Result<(), Error> {
        let mut groups = self.groups.lock().unwrap();
        let group = groups
            .get_mut(group)
            .filter(|group| group.owner == owner)
            .ok_or_else(|| Error::custom("the raft storage has another owner"))?;
        let saved = group.saved.get_or_insert_default();
        saved.state = write.state;
        if let Some(snapshot) = write.snapshot {
            saved.snapshot = Some(snapshot);
            saved.entries.clear();
        }
        if let Some(first) = write.entries.first() {
            saved.entries.retain(|entry| entry.index < first.index);
            saved.entries.extend(write.entries);
        }
        Ok(())
    }
}

pub(crate) fn provide(app: AppBuilder, storage: impl RaftStorage) -> AppBuilder {
    let storage: Arc<dyn RaftStorage> = Arc::new(storage);
    app.provide_resource(KEY, storage)
}

/// The storage of the node `cx` is on.
pub(crate) fn storage_of<A: Actor>(cx: &Ctx<A>) -> Result<Arc<dyn RaftStorage>, Error> {
    cx.resource(KEY)?.ok_or_else(|| Error::missing(KEY))
}
