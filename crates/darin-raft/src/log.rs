//! The part of a group's log that raft-rs reads. It is kept in memory, and
//! the actor saves each change to it in the node's `RaftStorage`.

use std::collections::BTreeSet;

use darin::{Error, NodeId};
use protobuf::Message;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use serde::{Deserialize, Serialize};

use crate::storage::{LogEntry, Saved, Write};

pub(crate) struct Log {
    node: NodeId,
    voters: BTreeSet<NodeId>,
    pub(crate) hard_state: HardState,
    /// The state that replaces the entries before `entries`. Its index is 0
    /// until there is one.
    snapshot: Snapshot,
    entries: Vec<Entry>,
}

/// What `Saved::state` holds.
#[derive(Serialize, Deserialize)]
struct SavedState {
    /// Whose data this is, to not start with that of another node or group.
    node: NodeId,
    voters: BTreeSet<NodeId>,
    term: u64,
    vote: u64,
    commit: u64,
}

impl Log {
    pub(crate) fn new(node: NodeId, voters: BTreeSet<NodeId>) -> Self {
        Self {
            node,
            voters,
            hard_state: HardState::default(),
            snapshot: Snapshot::default(),
            entries: Vec::new(),
        }
    }

    pub(crate) fn load(&mut self, saved: Saved) -> Result<(), Error> {
        let state: SavedState = decode(&saved.state)?;
        if state.node != self.node || state.voters != self.voters {
            return Err(Error::custom(format!(
                "the raft storage has the data of {:?} with voters {:?}, not of {:?} with {:?}",
                state.node, state.voters, self.node, self.voters
            )));
        }
        if let Some(snapshot) = saved.snapshot {
            self.snapshot = parse(&snapshot)?;
        }
        for entry in saved.entries {
            self.entries.push(parse(&entry.data)?);
        }
        self.hard_state.term = state.term;
        self.hard_state.vote = state.vote;
        self.hard_state.commit = state.commit.max(self.snapshot_index());
        Ok(())
    }

    /// The change to save. `entries` replace what follows them, and all of
    /// the log if there is a snapshot.
    pub(crate) fn write(
        &self,
        snapshot: Option<&Snapshot>,
        entries: &[Entry],
    ) -> Result<Write, Error> {
        let mut saved = Vec::new();
        for entry in entries {
            saved.push(LogEntry {
                index: entry.index,
                data: to_bytes(entry)?,
            });
        }
        Ok(Write {
            state: encode(&SavedState {
                node: self.node,
                voters: self.voters.clone(),
                term: self.hard_state.term,
                vote: self.hard_state.vote,
                commit: self.hard_state.commit,
            })?,
            snapshot: snapshot.map(to_bytes).transpose()?,
            entries: saved,
        })
    }

    pub(crate) fn append(&mut self, entries: &[Entry]) {
        if let Some(first) = entries.first() {
            let kept = first.index - self.first();
            self.entries.truncate(kept as usize);
            self.entries.extend_from_slice(entries);
        }
    }

    /// Starts again from a snapshot of another node.
    pub(crate) fn restore(&mut self, snapshot: Snapshot) {
        self.snapshot = snapshot;
        self.entries.clear();
    }

    /// Replaces the entries up to `index` by `data`, the state they led to.
    pub(crate) fn compact(&mut self, index: u64, data: Vec<u8>) -> Result<(), Error> {
        let term = self.term(index).map_err(Error::custom)?;
        self.entries.drain(..(index + 1 - self.first()) as usize);
        let mut snapshot = Snapshot {
            data: data.into(),
            ..Snapshot::default()
        };
        let metadata = snapshot.mut_metadata();
        metadata.index = index;
        metadata.term = term;
        metadata.set_conf_state(self.conf_state());
        self.snapshot = snapshot;
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    pub(crate) fn snapshot_index(&self) -> u64 {
        self.snapshot.get_metadata().index
    }

    pub(crate) fn entries(&self) -> &[Entry] {
        &self.entries
    }

    fn first(&self) -> u64 {
        self.snapshot_index() + 1
    }

    fn last(&self) -> u64 {
        self.snapshot_index() + self.entries.len() as u64
    }

    fn conf_state(&self) -> ConfState {
        let voters: Vec<u64> = self.voters.iter().map(|node| node.0).collect();
        ConfState::from((voters, Vec::new()))
    }
}

impl Storage for Log {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState::new(self.hard_state.clone(), self.conf_state()))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low < self.first() {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if high > self.last() + 1 {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        let range = (low - self.first()) as usize..(high - self.first()) as usize;
        let mut entries = self.entries[range].to_vec();
        raft::util::limit_size(&mut entries, max_size.into());
        Ok(entries)
    }

    fn term(&self, index: u64) -> raft::Result<u64> {
        if index == self.snapshot_index() {
            return Ok(self.snapshot.get_metadata().term);
        }
        if index < self.first() {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        self.entries
            .get((index - self.first()) as usize)
            .map(|entry| entry.term)
            .ok_or(raft::Error::Store(StorageError::Unavailable))
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.first())
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.last())
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        if self.snapshot_index() < request_index.max(1) {
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        Ok(self.snapshot.clone())
    }
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, Error> {
    postcard::to_allocvec(value).map_err(Error::custom)
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    postcard::from_bytes(bytes).map_err(|e| Error::Decode(e.to_string()))
}

/// Encodes one of raft-rs's own types.
pub(crate) fn to_bytes<T: Message>(message: &T) -> Result<Vec<u8>, Error> {
    message.write_to_bytes().map_err(Error::custom)
}

pub(crate) fn parse<T: Message>(bytes: &[u8]) -> Result<T, Error> {
    T::parse_from_bytes(bytes).map_err(|e| Error::Decode(e.to_string()))
}
