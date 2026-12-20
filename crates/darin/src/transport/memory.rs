//! Several nodes in one process, connected through channels. For tests: it
//! can cut and restore links between nodes.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use super::{Accept, Outbound, SessionTracker, Transport, TransportEvent, Undeliverable};
use crate::ids::NodeId;

/// An in-process network. Give each node an `endpoint()`.
#[derive(Clone, Default)]
pub struct InMemoryNetwork {
    state: Arc<Mutex<Network>>,
}

#[derive(Default)]
struct Network {
    endpoints: HashMap<NodeId, UnboundedSender<Wire>>,
    /// By node pair, smallest id first.
    links: HashMap<(NodeId, NodeId), Link>,
    /// By (from, to): the session the counter belongs to and the next number.
    next_seq: HashMap<(NodeId, NodeId), (u64, u64)>,
}

#[derive(Clone, Copy, Default)]
struct Link {
    session: u64,
    cut: bool,
}

/// What travels to an endpoint. Peer changes go through the same channel
/// as frames, so they stay in order with them.
enum Wire {
    Frame {
        from: NodeId,
        session: u64,
        seq: u64,
        frame: Bytes,
    },
    Up {
        from: NodeId,
        session: u64,
    },
    Down {
        from: NodeId,
        session: u64,
    },
}

impl Network {
    fn link(&mut self, a: NodeId, b: NodeId) -> &mut Link {
        let key = if a.0 <= b.0 { (a, b) } else { (b, a) };
        self.links.entry(key).or_default()
    }

    fn notify(&self, to: NodeId, wire: Wire) {
        if let Some(endpoint) = self.endpoints.get(&to) {
            let _ = endpoint.send(wire);
        }
    }
}

impl InMemoryNetwork {
    pub fn new() -> Self {
        Self::default()
    }

    /// A transport for one node on this network.
    pub fn endpoint(&self) -> InMemoryEndpoint {
        InMemoryEndpoint {
            network: self.clone(),
        }
    }

    /// Cuts the link between two nodes. Both see the other as down.
    pub fn disconnect(&self, a: NodeId, b: NodeId) {
        let mut net = self.state.lock().unwrap();
        let link = net.link(a, b);
        if link.cut {
            return;
        }
        link.cut = true;
        let session = link.session;
        net.notify(a, Wire::Down { from: b, session });
        net.notify(b, Wire::Down { from: a, session });
    }

    /// Restores a cut link, as a new session.
    pub fn reconnect(&self, a: NodeId, b: NodeId) {
        let mut net = self.state.lock().unwrap();
        let link = net.link(a, b);
        if !link.cut {
            return;
        }
        link.cut = false;
        link.session += 1;
        let session = link.session;
        net.notify(a, Wire::Up { from: b, session });
        net.notify(b, Wire::Up { from: a, session });
    }
}

/// One node's connection to an [`InMemoryNetwork`].
pub struct InMemoryEndpoint {
    network: InMemoryNetwork,
}

impl Transport for InMemoryEndpoint {
    fn start(
        self: Box<Self>,
        local: NodeId,
        events: UnboundedSender<TransportEvent>,
    ) -> Arc<dyn Outbound> {
        let (wire, incoming) = mpsc::unbounded_channel();
        {
            let mut net = self.network.state.lock().unwrap();
            assert!(
                !net.endpoints.contains_key(&local),
                "node {local:?} is already on this network"
            );
            let peers: Vec<NodeId> = net.endpoints.keys().copied().collect();
            net.endpoints.insert(local, wire);
            for peer in peers {
                let link = *net.link(local, peer);
                if !link.cut {
                    net.notify(
                        peer,
                        Wire::Up {
                            from: local,
                            session: link.session,
                        },
                    );
                    net.notify(
                        local,
                        Wire::Up {
                            from: peer,
                            session: link.session,
                        },
                    );
                }
            }
        }
        tokio::spawn(receive(incoming, events));
        Arc::new(InMemoryOutbound {
            local,
            network: self.network,
        })
    }
}

struct InMemoryOutbound {
    local: NodeId,
    network: InMemoryNetwork,
}

impl Outbound for InMemoryOutbound {
    fn send(&self, to: NodeId, frame: Bytes) -> Result<(), Undeliverable> {
        let mut net = self.network.state.lock().unwrap();
        if !net.endpoints.contains_key(&to) {
            return Err(Undeliverable);
        }
        let link = *net.link(self.local, to);
        if link.cut {
            return Err(Undeliverable);
        }
        let counter = net
            .next_seq
            .entry((self.local, to))
            .or_insert((link.session, 0));
        if counter.0 != link.session {
            *counter = (link.session, 0);
        }
        let seq = counter.1;
        counter.1 += 1;
        net.notify(
            to,
            Wire::Frame {
                from: self.local,
                session: link.session,
                seq,
                frame,
            },
        );
        Ok(())
    }

    fn close(&self) {
        let mut net = self.network.state.lock().unwrap();
        if net.endpoints.remove(&self.local).is_none() {
            return;
        }
        let peers: Vec<NodeId> = net.endpoints.keys().copied().collect();
        for peer in peers {
            let link = net.link(self.local, peer);
            let (session, cut) = (link.session, link.cut);
            // A node that comes back with the same id starts a new session.
            link.session += 1;
            if !cut {
                net.notify(
                    peer,
                    Wire::Down {
                        from: self.local,
                        session,
                    },
                );
            }
        }
    }
}

/// Turns what arrives on the wire into transport events, checking that
/// frames are in order.
async fn receive(mut incoming: UnboundedReceiver<Wire>, events: UnboundedSender<TransportEvent>) {
    let mut sessions = SessionTracker::default();
    while let Some(wire) = incoming.recv().await {
        let event = match wire {
            Wire::Up { from, session } => {
                sessions.open(from, session);
                Some(TransportEvent::PeerUp(from))
            }
            Wire::Down { from, session } => sessions
                .close(from, session)
                .then_some(TransportEvent::PeerDown(from)),
            Wire::Frame {
                from,
                session,
                seq,
                frame,
            } => match sessions.accept(from, session, seq) {
                Accept::Deliver => Some(TransportEvent::Frame { from, frame }),
                Accept::Stale => None,
                Accept::Gap => Some(TransportEvent::PeerDown(from)),
            },
        };
        if let Some(event) = event
            && events.send(event).is_err()
        {
            break;
        }
    }
}
