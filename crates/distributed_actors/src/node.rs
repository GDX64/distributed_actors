//! A node hosts actors and routes the frames it receives to them.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::actor::{Actor, ExitReason};
use crate::actor_ref::AskError;
use crate::codec;
use crate::frame::{Frame, SubscriptionKind};
use crate::ids::{ActorAddr, ActorId, NodeId, RequestId};
use crate::runtime::run_actor;
use crate::transport::{Loopback, Transport};

/// Creates an actor of one registered type from its serialized args.
pub(crate) type Factory = Arc<dyn Fn(&Node, ActorAddr, Vec<u8>, Option<ActorAddr>) + Send + Sync>;

pub(crate) type Resources = HashMap<TypeId, Box<dyn Any + Send + Sync>>;

type PendingReply = oneshot::Sender<Result<Vec<u8>, AskError>>;

pub(crate) fn factory_for<A: Actor>() -> Factory {
    Arc::new(|node, me, args, parent| {
        let (inbox, frames) = mpsc::unbounded_channel();
        // Registered before the actor runs, so frames sent right after the
        // spawn are queued for it.
        node.inner.actors.lock().unwrap().insert(me.actor, inbox);
        tokio::spawn(run_actor::<A>(node.clone(), me, parent, args, frames));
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
    transport: Box<dyn Transport>,
    registry: HashMap<&'static str, Factory>,
    resources: Resources,
    actors: Mutex<HashMap<ActorId, UnboundedSender<Frame>>>,
    pending: Mutex<HashMap<RequestId, PendingReply>>,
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
    /// Starts a node on the loopback transport.
    pub(crate) fn start(registry: HashMap<&'static str, Factory>, resources: Resources) -> Node {
        let id = NodeId(1);
        let (inbox, frames) = mpsc::unbounded_channel();
        let node = Node {
            inner: Arc::new(NodeInner {
                id,
                transport: Box::new(Loopback { node: id, inbox }),
                registry,
                resources,
                actors: Mutex::new(HashMap::new()),
                pending: Mutex::new(HashMap::new()),
                tombstones: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
                stopped: AtomicBool::new(false),
                root_status: watch::Sender::new(RootStatus::Starting),
                router: Mutex::new(None),
            }),
        };
        let router = tokio::spawn(route_incoming(node.clone(), frames));
        *node.inner.router.lock().unwrap() = Some(router);
        node
    }

    pub(crate) fn id(&self) -> NodeId {
        self.inner.id
    }

    /// A new id, unique on this node, for actors, requests and subscriptions.
    pub(crate) fn next_id(&self) -> u64 {
        self.inner.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn new_actor_addr(&self) -> ActorAddr {
        ActorAddr {
            node: self.id(),
            actor: ActorId(self.next_id()),
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.inner.stopped.load(Ordering::Acquire)
    }

    pub(crate) fn send(&self, to: NodeId, frame: &Frame) {
        if !self.is_stopped() {
            self.inner.transport.send(to, codec::encode(frame));
        }
    }

    pub(crate) fn resource<T: Clone + 'static>(&self) -> Option<T> {
        self.inner
            .resources
            .get(&TypeId::of::<T>())
            .and_then(|r| r.downcast_ref::<T>())
            .cloned()
    }

    pub(crate) fn register_request(
        &self,
    ) -> (RequestId, oneshot::Receiver<Result<Vec<u8>, AskError>>) {
        let request = RequestId(self.next_id());
        let (tx, rx) = oneshot::channel();
        self.inner.pending.lock().unwrap().insert(request, tx);
        (request, rx)
    }

    pub(crate) fn forget_request(&self, request: RequestId) {
        self.inner.pending.lock().unwrap().remove(&request);
    }

    pub(crate) fn unregister(&self, actor: ActorId) {
        self.inner.actors.lock().unwrap().remove(&actor);
    }

    pub(crate) fn root_status(&self) -> watch::Receiver<RootStatus> {
        self.inner.root_status.subscribe()
    }

    pub(crate) fn set_root_status(&self, status: RootStatus) {
        self.inner.root_status.send_replace(status);
    }

    /// Stops routing and fails every pending ask.
    pub(crate) fn stop(&self) {
        self.inner.stopped.store(true, Ordering::Release);
        if let Some(router) = self.inner.router.lock().unwrap().take() {
            router.abort();
        }
        self.inner.pending.lock().unwrap().clear();
        self.inner.actors.lock().unwrap().clear();
    }

    fn route(&self, frame: Frame) {
        match frame {
            Frame::Reply { request, result } => {
                if let Some(pending) = self.inner.pending.lock().unwrap().remove(&request) {
                    let _ = pending.send(result);
                }
            }
            Frame::Spawn {
                actor,
                type_name,
                args,
                parent,
            } => {
                let me = ActorAddr {
                    node: self.id(),
                    actor,
                };
                match self.inner.registry.get(type_name.as_str()) {
                    Some(factory) => factory(self, me, args, parent),
                    None => self.spawn_failed(
                        me,
                        parent,
                        ExitReason::SpawnFailed(format!(
                            "actor type `{type_name}` is not registered on this node"
                        )),
                    ),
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

    fn spawn_failed(&self, me: ActorAddr, parent: Option<ActorAddr>, reason: ExitReason) {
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
                },
            ),
            None => self.set_root_status(RootStatus::Exited(reason)),
        }
    }

    /// Handles a frame for an actor that does not exist (anymore).
    pub(crate) fn dead_letter(&self, frame: Frame) {
        match frame {
            Frame::Deliver {
                reply: Some(reply), ..
            } => self.send(
                reply.node,
                &Frame::Reply {
                    request: reply.request,
                    result: Err(AskError::ActorNotFound),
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
}

async fn route_incoming(node: Node, mut frames: UnboundedReceiver<Vec<u8>>) {
    while let Some(bytes) = frames.recv().await {
        match postcard::from_bytes::<Frame>(&bytes) {
            Ok(frame) => node.route(frame),
            Err(error) => {
                eprintln!("distributed_actors: dropping a frame that could not be decoded: {error}")
            }
        }
    }
}
