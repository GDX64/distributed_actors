//! A node hosts actors and routes the frames it receives to them.

use std::any::{Any, type_name};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::actor::{Actor, ExitReason};
use crate::codec;
use crate::error::Error;
use crate::frame::{Frame, Provided, SubscriptionKind};
use crate::ids::{ActorAddr, ActorId, NodeId, RequestId, new_incarnation};
use crate::runtime::run_actor;
use crate::transport::{Outbound, Transport, TransportEvent};

/// Creates an actor of one registered type.
pub(crate) type Factory = Arc<dyn Fn(&Node, ActorAddr, Spawned) + Send + Sync>;

/// What a spawn request gives the new actor.
pub(crate) struct Spawned {
    pub args: Vec<u8>,
    pub parent: Option<ActorAddr>,
    pub provided: Provided,
}

/// Node-local resources, by key.
pub(crate) type Resources = HashMap<String, Resource>;

pub(crate) struct Resource {
    pub value: Box<dyn Any + Send + Sync>,
    pub type_name: &'static str,
    /// Created by an actor, not given to the app. Dropped when the node
    /// stops.
    pub dynamic: bool,
}

impl Resource {
    fn read<T: Clone + 'static>(&self, key: &str) -> Result<T, Error> {
        match self.value.downcast_ref::<T>() {
            Some(value) => Ok(value.clone()),
            None => Err(Error::TypeMismatch {
                key: key.to_owned(),
                provided: self.type_name.to_owned(),
                requested: type_name::<T>().to_owned(),
            }),
        }
    }
}

type Directory = BTreeMap<(String, String), BTreeSet<ActorAddr>>;

type ReplySender = oneshot::Sender<Result<Vec<u8>, Error>>;

struct PendingAsk {
    /// The node the ask was sent to, so the ask fails if that node is lost.
    target: NodeId,
    reply: ReplySender,
}

pub(crate) fn factory_for<A: Actor>() -> Factory {
    Arc::new(|node, me, spawned| {
        let (inbox, frames) = mpsc::unbounded_channel();
        // Registered before the actor runs, so frames sent right after the
        // spawn are queued for it.
        node.register(me.actor, inbox);
        tokio::spawn(run_actor::<A>(node.clone(), me, spawned, frames));
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RootStatus {
    Starting,
    Running,
    Exited(ExitReason),
}

pub(crate) struct NodeInner {
    id: NodeId,
    incarnation: u64,
    /// Frames this node sends to itself skip the transport, but are still
    /// serialized.
    local: UnboundedSender<TransportEvent>,
    outbound: Arc<dyn Outbound>,
    registry: HashMap<&'static str, Factory>,
    resources: Mutex<Resources>,
    /// The actor the app mounted, if any. The node's status follows it.
    root: OnceLock<ActorId>,
    actors: Mutex<HashMap<ActorId, UnboundedSender<Frame>>>,
    pending: Mutex<HashMap<RequestId, PendingAsk>>,
    /// The peers that are up. Updated before actors are told of a change.
    peers: Mutex<BTreeSet<NodeId>>,
    /// The discoverable actors running on this node, to announce to peers.
    /// Held while sending, so a peer gets the changes in order and misses
    /// none. Locked before `peers`.
    published: Mutex<HashMap<ActorAddr, (&'static str, String)>>,
    /// The discoverable actors on every reachable node, by type name and
    /// discovery key.
    directory: Mutex<Directory>,
    /// Why actors that failed to spawn are gone, for late exit subscribers.
    tombstones: Mutex<HashMap<ActorId, ExitReason>>,
    next_id: AtomicU64,
    stopped: AtomicBool,
    root_status: watch::Sender<RootStatus>,
    router: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Clone)]
pub(crate) struct Node {
    inner: Arc<NodeInner>,
}

impl Node {
    pub(crate) fn start(
        id: NodeId,
        transport: Box<dyn Transport>,
        registry: HashMap<&'static str, Factory>,
        resources: Resources,
    ) -> Node {
        let (local, events) = mpsc::unbounded_channel();
        let outbound = transport.start(id, local.clone());
        let node = Node {
            inner: Arc::new(NodeInner {
                id,
                incarnation: new_incarnation(),
                local,
                outbound,
                registry,
                resources: Mutex::new(resources),
                root: OnceLock::new(),
                actors: Mutex::new(HashMap::new()),
                pending: Mutex::new(HashMap::new()),
                peers: Mutex::new(BTreeSet::new()),
                published: Mutex::new(HashMap::new()),
                directory: Mutex::new(BTreeMap::new()),
                tombstones: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
                stopped: AtomicBool::new(false),
                root_status: watch::Sender::new(RootStatus::Starting),
                router: Mutex::new(None),
            }),
        };
        let router = tokio::spawn(route_incoming(node.clone(), events));
        *node.inner.router.lock().unwrap() = Some(router);
        node
    }

    pub(crate) fn id(&self) -> NodeId {
        self.inner.id
    }

    /// A new number, unique on this node, for requests and subscriptions.
    pub(crate) fn next_id(&self) -> u64 {
        self.inner.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// A new address for an actor this node spawns on `host`.
    pub(crate) fn new_actor_addr(&self, host: NodeId) -> ActorAddr {
        ActorAddr {
            node: host,
            actor: ActorId {
                origin: self.inner.incarnation,
                seq: self.next_id(),
            },
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.inner.stopped.load(Ordering::Acquire)
    }

    pub(crate) fn send(&self, to: NodeId, frame: &Frame) {
        if self.is_stopped() {
            return;
        }
        let bytes = Bytes::from(codec::encode(frame));
        if to == self.id() {
            let _ = self.inner.local.send(TransportEvent::Frame {
                from: to,
                frame: bytes,
            });
        } else if self.inner.outbound.send(to, bytes).is_err() {
            self.undeliverable(to, frame);
        }
    }

    pub(crate) fn resource<T: Clone + 'static>(&self, key: &str) -> Result<Option<T>, Error> {
        let resources = self.inner.resources.lock().unwrap();
        resources.get(key).map(|r| r.read(key)).transpose()
    }

    /// The resource under `key`, made by `create` if there is none. The
    /// table stays locked meanwhile, so only one caller creates it.
    pub(crate) fn resource_or_insert_with<T: Clone + Send + Sync + 'static>(
        &self,
        key: &str,
        create: impl FnOnce() -> T,
    ) -> Result<T, Error> {
        let mut resources = self.inner.resources.lock().unwrap();
        if let Some(resource) = resources.get(key) {
            return resource.read(key);
        }
        let value = create();
        resources.insert(
            key.to_owned(),
            Resource {
                value: Box::new(value.clone()),
                type_name: type_name::<T>(),
                dynamic: true,
            },
        );
        Ok(value)
    }

    pub(crate) fn set_root(&self, actor: ActorId) {
        let _ = self.inner.root.set(actor);
    }

    pub(crate) fn is_root(&self, actor: ActorId) -> bool {
        self.inner.root.get() == Some(&actor)
    }

    pub(crate) fn register_request(
        &self,
        target: NodeId,
    ) -> (RequestId, oneshot::Receiver<Result<Vec<u8>, Error>>) {
        let request = RequestId(self.next_id());
        let (reply, response) = oneshot::channel();
        self.inner
            .pending
            .lock()
            .unwrap()
            .insert(request, PendingAsk { target, reply });
        (request, response)
    }

    pub(crate) fn forget_request(&self, request: RequestId) {
        self.inner.pending.lock().unwrap().remove(&request);
    }

    /// Routes frames for `actor` to `inbox`. Used by actors and by
    /// subscriptions held outside actors.
    pub(crate) fn register(&self, actor: ActorId, inbox: UnboundedSender<Frame>) {
        self.inner.actors.lock().unwrap().insert(actor, inbox);
    }

    pub(crate) fn unregister(&self, actor: ActorId) {
        self.inner.actors.lock().unwrap().remove(&actor);
    }

    /// The peers that are up right now, by id.
    pub(crate) fn peers(&self) -> Vec<NodeId> {
        self.inner.peers.lock().unwrap().iter().copied().collect()
    }

    /// Makes a local actor discoverable, here and on every peer.
    pub(crate) fn publish(&self, actor: ActorAddr, type_name: &'static str, key: String) {
        let mut published = self.inner.published.lock().unwrap();
        self.broadcast(&Frame::Announce {
            actor,
            type_name: type_name.to_owned(),
            key: key.clone(),
        });
        published.insert(actor, (type_name, key));
    }

    /// Undoes `publish`. Does nothing for an actor that is not published.
    pub(crate) fn unpublish(&self, actor: ActorAddr) {
        let mut published = self.inner.published.lock().unwrap();
        if let Some((type_name, key)) = published.remove(&actor) {
            self.broadcast(&Frame::Withdraw {
                actor,
                type_name: type_name.to_owned(),
                key,
            });
        }
    }

    /// Sends a frame to this node and every peer.
    fn broadcast(&self, frame: &Frame) {
        self.send(self.id(), frame);
        for peer in self.peers() {
            self.send(peer, frame);
        }
    }

    /// The actors of a type with a discovery key that this node knows of,
    /// in order.
    pub(crate) fn discovered(&self, type_name: &str, key: &str) -> Vec<ActorAddr> {
        let directory = self.inner.directory.lock().unwrap();
        directory
            .get(&(type_name.to_owned(), key.to_owned()))
            .map(|actors| actors.iter().copied().collect())
            .unwrap_or_default()
    }

    pub(crate) fn root_status(&self) -> watch::Receiver<RootStatus> {
        self.inner.root_status.subscribe()
    }

    pub(crate) fn set_root_status(&self, status: RootStatus) {
        self.inner.root_status.send_replace(status);
    }

    /// Stops routing, fails every pending ask and leaves the network.
    pub(crate) fn stop(&self) {
        if self.inner.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.inner.outbound.close();
        if let Some(router) = self.inner.router.lock().unwrap().take() {
            router.abort();
        }
        self.inner.pending.lock().unwrap().clear();
        self.inner.actors.lock().unwrap().clear();
        // They can hold refs to this node, which would keep it alive.
        self.inner
            .resources
            .lock()
            .unwrap()
            .retain(|_, resource| !resource.dynamic);
    }

    fn route(&self, frame: Frame) {
        match frame {
            Frame::Reply { request, result } => {
                if let Some(pending) = self.inner.pending.lock().unwrap().remove(&request) {
                    let _ = pending.reply.send(result);
                }
            }
            Frame::Spawn {
                actor,
                type_name,
                args,
                parent,
                provided,
            } => {
                let me = ActorAddr {
                    node: self.id(),
                    actor,
                };
                match self.inner.registry.get(type_name.as_str()) {
                    Some(factory) => factory(
                        self,
                        me,
                        Spawned {
                            args,
                            parent,
                            provided,
                        },
                    ),
                    None => self.spawn_failed(
                        me,
                        parent,
                        ExitReason::SpawnFailed(format!(
                            "actor type `{type_name}` is not registered on this node"
                        )),
                    ),
                }
            }
            Frame::Announce {
                actor,
                type_name,
                key,
            } => {
                let new = self
                    .inner
                    .directory
                    .lock()
                    .unwrap()
                    .entry((type_name.clone(), key.clone()))
                    .or_default()
                    .insert(actor);
                if new {
                    self.tell_actors(|| Frame::Found {
                        actor,
                        type_name: type_name.clone(),
                        key: key.clone(),
                    });
                }
            }
            Frame::Withdraw {
                actor,
                type_name,
                key,
            } => {
                let entry = (type_name, key);
                let removed = self
                    .inner
                    .directory
                    .lock()
                    .unwrap()
                    .get_mut(&entry)
                    .is_some_and(|actors| actors.remove(&actor));
                if removed {
                    self.tell_actors(|| Frame::Lost {
                        actor,
                        type_name: entry.0.clone(),
                        key: entry.1.clone(),
                    });
                }
            }
            frame => {
                let Some(to) = frame.target() else { return };
                let inbox = self.inner.actors.lock().unwrap().get(&to).cloned();
                match inbox {
                    Some(inbox) => {
                        if let Err(undelivered) = inbox.send(frame) {
                            self.dead_letter(undelivered.0);
                        }
                    }
                    None => self.dead_letter(frame),
                }
            }
        }
    }

    /// A peer is gone: asks to it fail, and every local actor is told so it
    /// can fail its own watches, children and subscribers on that node.
    fn peer_down(&self, peer: NodeId) {
        self.inner.peers.lock().unwrap().remove(&peer);
        let lost: Vec<ReplySender> = {
            let mut pending = self.inner.pending.lock().unwrap();
            let ids: Vec<RequestId> = pending
                .iter()
                .filter(|(_, p)| p.target == peer)
                .map(|(id, _)| *id)
                .collect();
            ids.iter()
                .filter_map(|id| pending.remove(id))
                .map(|p| p.reply)
                .collect()
        };
        for reply in lost {
            let _ = reply.send(Err(Error::NodeLost));
        }

        self.tell_actors(|| Frame::PeerDown { node: peer });
        self.forget_discovered(peer);
    }

    /// Removes the actors of a lost node from the directory.
    fn forget_discovered(&self, peer: NodeId) {
        let mut lost = Vec::new();
        for (entry, actors) in self.inner.directory.lock().unwrap().iter_mut() {
            actors.retain(|&actor| {
                if actor.node == peer {
                    lost.push((actor, entry.clone()));
                }
                actor.node != peer
            });
        }
        for (actor, (type_name, key)) in lost {
            self.tell_actors(|| Frame::Lost {
                actor,
                type_name: type_name.clone(),
                key: key.clone(),
            });
        }
    }

    /// A peer is reachable, for the first time or again in a new session.
    fn peer_up(&self, peer: NodeId) {
        {
            let published = self.inner.published.lock().unwrap();
            self.inner.peers.lock().unwrap().insert(peer);
            for (&actor, (type_name, key)) in published.iter() {
                let announce = Frame::Announce {
                    actor,
                    type_name: (*type_name).to_owned(),
                    key: key.clone(),
                };
                self.send(peer, &announce);
            }
        }
        self.tell_actors(|| Frame::PeerUp { node: peer });
    }

    /// Gives every local actor, and every local event subscription, a frame.
    fn tell_actors(&self, frame: impl Fn() -> Frame) {
        let actors: Vec<UnboundedSender<Frame>> = self
            .inner
            .actors
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for inbox in actors {
            let _ = inbox.send(frame());
        }
    }

    fn spawn_failed(&self, me: ActorAddr, parent: Option<ActorAddr>, reason: ExitReason) {
        eprintln!(
            "darin: could not spawn an actor on node {}: {reason:?}",
            self.id().0
        );
        self.inner
            .tombstones
            .lock()
            .unwrap()
            .insert(me.actor, reason.clone());
        match parent {
            Some(parent) => self.send(
                parent.node,
                &Frame::ChildExited {
                    to: parent.actor,
                    child: me,
                    reason,
                },
            ),
            None if self.is_root(me.actor) => self.set_root_status(RootStatus::Exited(reason)),
            None => {}
        }
    }

    /// Handles a frame for a local actor that does not exist (anymore).
    pub(crate) fn dead_letter(&self, frame: Frame) {
        match frame {
            Frame::Deliver {
                reply: Some(reply), ..
            } => self.send(
                reply.node,
                &Frame::Reply {
                    request: reply.request,
                    result: Err(Error::ActorNotFound),
                },
            ),
            Frame::Subscribe { to, subscription }
                if subscription.kind == SubscriptionKind::Exit =>
            {
                let reason = self
                    .inner
                    .tombstones
                    .lock()
                    .unwrap()
                    .get(&to)
                    .cloned()
                    .unwrap_or(ExitReason::NotFound);
                self.send(
                    subscription.subscriber.node,
                    &Frame::Exited {
                        to: subscription.subscriber.actor,
                        from: ActorAddr {
                            node: self.id(),
                            actor: to,
                        },
                        subscription: subscription.id,
                        reason,
                    },
                );
            }
            _ => {}
        }
    }

    /// Handles a frame that could not be sent because node `to` is not
    /// reachable: whoever was waiting on it learns that the node is lost.
    fn undeliverable(&self, to: NodeId, frame: &Frame) {
        match frame {
            Frame::Deliver {
                reply: Some(reply), ..
            } => self.send(
                reply.node,
                &Frame::Reply {
                    request: reply.request,
                    result: Err(Error::NodeLost),
                },
            ),
            Frame::Subscribe {
                to: actor,
                subscription,
            } if subscription.kind == SubscriptionKind::Exit => self.send(
                subscription.subscriber.node,
                &Frame::Exited {
                    to: subscription.subscriber.actor,
                    from: ActorAddr {
                        node: to,
                        actor: *actor,
                    },
                    subscription: subscription.id,
                    reason: ExitReason::NodeLost,
                },
            ),
            Frame::Spawn {
                actor,
                parent: Some(parent),
                ..
            } => self.send(
                parent.node,
                &Frame::ChildExited {
                    to: parent.actor,
                    child: ActorAddr {
                        node: to,
                        actor: *actor,
                    },
                    reason: ExitReason::NodeLost,
                },
            ),
            _ => {}
        }
    }
}

async fn route_incoming(node: Node, mut events: UnboundedReceiver<TransportEvent>) {
    while let Some(event) = events.recv().await {
        match event {
            TransportEvent::Frame { frame, .. } => match postcard::from_bytes::<Frame>(&frame) {
                Ok(frame) => node.route(frame),
                Err(error) => {
                    eprintln!("darin: dropping a frame that could not be decoded: {error}")
                }
            },
            TransportEvent::PeerUp(peer) => node.peer_up(peer),
            TransportEvent::PeerDown(peer) => node.peer_down(peer),
        }
    }
}
