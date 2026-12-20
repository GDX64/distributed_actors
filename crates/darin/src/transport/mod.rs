//! Transports move opaque frames between nodes. They know nothing about
//! actors: serialization, routing, asks and exit handling live in the node.
//!
//! A transport must deliver frames between two nodes in order, without
//! duplicates, at most once. When a connection is lost it reports
//! `PeerDown`; frames in flight may be lost and are never resent. Any later
//! connection is a new session.

mod memory;

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc::UnboundedSender;

use crate::ids::NodeId;

pub use memory::{InMemoryEndpoint, InMemoryNetwork};

/// What a transport reports to its node.
#[derive(Debug)]
pub enum TransportEvent {
    Frame { from: NodeId, frame: Bytes },
    PeerUp(NodeId),
    PeerDown(NodeId),
}

/// Configured on the app builder and started once by the node.
pub trait Transport: Send + 'static {
    /// Starts the transport for node `local`. Incoming frames and peer
    /// changes are reported on `events`.
    fn start(
        self: Box<Self>,
        local: NodeId,
        events: UnboundedSender<TransportEvent>,
    ) -> Arc<dyn Outbound>;
}

/// The sending half of a transport, shared by everything on the node.
pub trait Outbound: Send + Sync + 'static {
    /// Queues a frame for `to` and returns immediately. Fails if `to` is
    /// not reachable right now.
    fn send(&self, to: NodeId, frame: Bytes) -> Result<(), Undeliverable>;

    /// Called when the node stops.
    fn close(&self) {}
}

/// The peer is not reachable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Undeliverable;

/// The default: a node on its own, with no peers.
pub struct NoNetwork;

impl Transport for NoNetwork {
    fn start(
        self: Box<Self>,
        _local: NodeId,
        _events: UnboundedSender<TransportEvent>,
    ) -> Arc<dyn Outbound> {
        Arc::new(NoNetwork)
    }
}

impl Outbound for NoNetwork {
    fn send(&self, _to: NodeId, _frame: Bytes) -> Result<(), Undeliverable> {
        Err(Undeliverable)
    }
}

/// Checks the sequence numbers of incoming frames, per peer and session.
/// A gap or repeat means the transport is broken, so the session is closed
/// and the peer reported as down instead of delivering frames out of order.
#[derive(Default)]
pub(crate) struct SessionTracker {
    peers: HashMap<NodeId, PeerSession>,
}

struct PeerSession {
    session: u64,
    next_seq: u64,
    open: bool,
}

pub(crate) enum Accept {
    Deliver,
    /// From a session that is already closed or replaced.
    Stale,
    /// Out of order: the session has just been closed.
    Gap,
}

impl SessionTracker {
    pub(crate) fn open(&mut self, peer: NodeId, session: u64) {
        if self.peers.get(&peer).is_some_and(|p| p.session > session) {
            return;
        }
        self.peers.insert(
            peer,
            PeerSession {
                session,
                next_seq: 0,
                open: true,
            },
        );
    }

    /// Returns whether an open session was closed.
    pub(crate) fn close(&mut self, peer: NodeId, session: u64) -> bool {
        match self.peers.get_mut(&peer) {
            Some(p) if p.session == session && p.open => {
                p.open = false;
                true
            }
            _ => false,
        }
    }

    pub(crate) fn accept(&mut self, peer: NodeId, session: u64, seq: u64) -> Accept {
        let Some(p) = self.peers.get_mut(&peer) else {
            return Accept::Stale;
        };
        if p.session != session || !p.open {
            return Accept::Stale;
        }
        if seq != p.next_seq {
            p.open = false;
            return Accept::Gap;
        }
        p.next_seq += 1;
        Accept::Deliver
    }
}
