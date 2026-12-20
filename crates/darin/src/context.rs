use std::any::type_name;
use std::collections::{HashMap, HashSet};
use std::future::Future;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::actor::{Actor, ExitReason};
use crate::actor_ref::ActorRef;
use crate::codec::{self, DecodeError};
use crate::error::Error;
use crate::frame::{Frame, Provided, ProvidedValue, Subscription, SubscriptionKind};
use crate::ids::{ActorAddr, NodeId, SubscriptionId};
use crate::node::Node;

/// The context `setup` receives. The same hooks are available in `handle`.
pub type Setup<A> = Ctx<A>;

type EventHandler<A> = Box<dyn Fn(&Node, &[u8]) -> Result<<A as Actor>::Msg, DecodeError> + Send>;
pub(crate) type ExitHandler<A> = Box<dyn FnOnce(ExitReason) -> <A as Actor>::Msg + Send>;
pub(crate) type PeerHandler<A> = Box<dyn Fn(PeerChange) -> <A as Actor>::Msg + Send>;

/// A change in which nodes this node can reach, reported by `on_peer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PeerChange {
    /// The node is reachable: it joined, or came back after being lost.
    /// Actors on it from before it was lost are gone.
    Up(NodeId),
    /// The node is lost.
    Down(NodeId),
}

/// An actor's context: its hooks, children, subscriptions and tasks.
/// Everything registered here lives no longer than the actor.
pub struct Ctx<A: Actor> {
    pub(crate) node: Node,
    pub(crate) me: ActorAddr,
    pub(crate) parent: Option<ActorAddr>,
    pub(crate) tasks: JoinSet<A::Msg>,
    pub(crate) event_handlers: HashMap<SubscriptionId, EventHandler<A>>,
    pub(crate) exit_handlers: HashMap<SubscriptionId, ExitHandler<A>>,
    pub(crate) peer_handlers: Vec<PeerHandler<A>>,
    /// Subscriptions this actor holds, by the actor they watch.
    pub(crate) watching: HashMap<ActorAddr, Vec<SubscriptionId>>,
    /// Actors subscribed to this actor's events.
    pub(crate) event_subscribers: Vec<Subscription>,
    /// Actors to notify when this actor stops.
    pub(crate) exit_subscribers: Vec<Subscription>,
    pub(crate) children: HashSet<ActorAddr>,
    /// Children spawned during the current `setup` or `handle` call. They
    /// are started when it returns.
    unstarted: Vec<ActorAddr>,
    pub(crate) cleanups: Vec<Box<dyn FnOnce() + Send>>,
    pub(crate) stop_requested: bool,
    /// What the ancestors provided. Read by `inject`.
    inherited: Provided,
    /// What this actor provides to its descendants, on top of `inherited`.
    provided: Provided,
}

impl<A: Actor> Ctx<A> {
    pub(crate) fn new(
        node: Node,
        me: ActorAddr,
        parent: Option<ActorAddr>,
        inherited: Provided,
    ) -> Self {
        Self {
            node,
            me,
            parent,
            tasks: JoinSet::new(),
            event_handlers: HashMap::new(),
            exit_handlers: HashMap::new(),
            peer_handlers: Vec::new(),
            watching: HashMap::new(),
            event_subscribers: Vec::new(),
            exit_subscribers: Vec::new(),
            children: HashSet::new(),
            unstarted: Vec::new(),
            cleanups: Vec::new(),
            stop_requested: false,
            inherited,
            provided: Provided::new(),
        }
    }

    /// A ref to this actor.
    pub fn myself(&self) -> ActorRef<A> {
        ActorRef::new(self.node.clone(), self.me)
    }

    /// A resource of the node this actor runs on, given to the app with
    /// `provide_resource`. `Ok(None)` if nothing was provided under `key`;
    /// an error if it was provided with another type.
    pub fn resource<T: Clone + Send + Sync + 'static>(
        &self,
        key: &str,
    ) -> Result<Option<T>, Error> {
        self.node.resource::<T>(key)
    }

    /// Provides a value to this actor's descendants, on any node, read with
    /// `inject`. Children get a copy when they are spawned, so only children
    /// spawned after this call see it. A descendant can provide another
    /// value under the same key for its own subtree.
    ///
    /// To share something that changes, provide an `ActorRef` to an actor
    /// that holds it.
    pub fn provide<T: Serialize>(&mut self, key: impl Into<String>, value: T) {
        self.provided.insert(
            key.into(),
            ProvidedValue {
                type_name: type_name::<T>().to_owned(),
                bytes: codec::encode(&value),
            },
        );
    }

    /// A value provided by the closest ancestor that provided `key`.
    /// `Ok(None)` if none did; an error if it was provided with another type
    /// or cannot be decoded. An actor does not see its own `provide`s.
    pub fn inject<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, Error> {
        let Some(value) = self.inherited.get(key) else {
            return Ok(None);
        };
        if value.type_name != type_name::<T>() {
            return Err(Error::TypeMismatch {
                key: key.to_owned(),
                provided: value.type_name.clone(),
                requested: type_name::<T>().to_owned(),
            });
        }
        codec::decode(&self.node, &value.bytes)
            .map(Some)
            .map_err(|e| Error::Decode(format!("`{key}`: {e}")))
    }

    /// Runs when the actor stops, after its tasks are dropped and its
    /// children have stopped. Cleanups run in reverse order of registration.
    pub fn on_cleanup(&mut self, cleanup: impl FnOnce() + Send + 'static) {
        self.cleanups.push(Box::new(cleanup));
    }

    /// The node this actor runs on.
    pub fn node_id(&self) -> NodeId {
        self.node.id()
    }

    /// Spawns a child actor on this node. It starts once the current `setup`
    /// or `handle` call returns, so subscriptions registered in the same call
    /// never miss an event. Messages sent to it before then are queued.
    pub fn spawn_child<C: Actor>(&mut self, args: C::Args) -> ActorRef<C> {
        self.spawn_child_on(self.node.id(), args)
    }

    /// Spawns a child actor on node `host`, which must have `C` registered.
    /// Behaves like [`spawn_child`](Self::spawn_child); if the node cannot be
    /// reached, `on_exit` reports [`ExitReason::NodeLost`].
    pub fn spawn_child_on<C: Actor>(&mut self, host: NodeId, args: C::Args) -> ActorRef<C> {
        let child = self.node.new_actor_addr(host);
        self.node.send(
            child.node,
            &Frame::Spawn {
                actor: child.actor,
                type_name: C::NAME.to_owned(),
                args: codec::encode(&args),
                parent: Some(self.me),
                provided: self.provided_to_children(),
            },
        );
        self.children.insert(child);
        self.unstarted.push(child);
        ActorRef::new(self.node.clone(), child)
    }

    /// Turns the events of `target` into messages for this actor.
    pub fn on_event<C: Actor>(
        &mut self,
        target: &ActorRef<C>,
        map: impl Fn(C::Event) -> A::Msg + Send + 'static,
    ) {
        let id = self.subscribe(target.addr(), SubscriptionKind::Event);
        self.event_handlers.insert(
            id,
            Box::new(move |node, bytes| codec::decode::<C::Event>(node, bytes).map(&map)),
        );
    }

    /// Sends this actor a message when `target` stops.
    pub fn on_exit<C>(
        &mut self,
        target: &ActorRef<C>,
        map: impl FnOnce(ExitReason) -> A::Msg + Send + 'static,
    ) {
        let id = self.subscribe(target.addr(), SubscriptionKind::Exit);
        self.exit_handlers.insert(id, Box::new(map));
    }

    /// Sends this actor a message when a peer node comes up or is lost. A
    /// peer that comes up after `setup` starts is reported, even if it
    /// came up before `setup` returned. On `Down`, the `on_exit` handlers of
    /// actors on that node run first.
    pub fn on_peer(&mut self, map: impl Fn(PeerChange) -> A::Msg + Send + 'static) {
        self.peer_handlers.push(Box::new(map));
    }

    /// Turns a peer change into this actor's messages, one per `on_peer`.
    pub(crate) fn peer_messages(&self, change: PeerChange) -> Vec<A::Msg> {
        self.peer_handlers.iter().map(|map| map(change)).collect()
    }

    /// Runs a future as a task owned by this actor. Its output is turned
    /// into a message by `map`. The task is dropped if the actor stops first.
    pub fn spawn_task<F, T>(&mut self, task: F, map: impl FnOnce(T) -> A::Msg + Send + 'static)
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.tasks.spawn(async move { map(task.await) });
    }

    /// Sends an event to every subscriber.
    pub fn emit(&mut self, event: A::Event) {
        if self.event_subscribers.is_empty() {
            return;
        }
        let payload = codec::encode(&event);
        for sub in &self.event_subscribers {
            self.node.send(
                sub.subscriber.node,
                &Frame::Event {
                    to: sub.subscriber.actor,
                    subscription: sub.id,
                    payload: payload.clone(),
                },
            );
        }
    }

    /// Stops this actor once the current call returns.
    pub fn stop(&mut self) {
        self.stop_requested = true;
    }

    fn subscribe(&mut self, target: ActorAddr, kind: SubscriptionKind) -> SubscriptionId {
        let id = SubscriptionId(self.node.next_id());
        self.watching.entry(target).or_default().push(id);
        self.node.send(
            target.node,
            &Frame::Subscribe {
                to: target.actor,
                subscription: Subscription {
                    id,
                    subscriber: self.me,
                    kind,
                },
            },
        );
        id
    }

    /// What children inherit: the ancestors' values, overridden by this
    /// actor's own.
    fn provided_to_children(&self) -> Provided {
        let mut provided = self.inherited.clone();
        provided.extend(self.provided.iter().map(|(k, v)| (k.clone(), v.clone())));
        provided
    }

    pub(crate) fn add_subscriber(&mut self, subscription: Subscription) {
        match subscription.kind {
            SubscriptionKind::Event => self.event_subscribers.push(subscription),
            SubscriptionKind::Exit => self.exit_subscribers.push(subscription),
        }
    }

    /// Drops the handlers for an actor that has stopped.
    pub(crate) fn forget(&mut self, target: ActorAddr) {
        for id in self.watching.remove(&target).unwrap_or_default() {
            self.event_handlers.remove(&id);
            self.exit_handlers.remove(&id);
        }
    }

    pub(crate) fn remove_subscriber(&mut self, subscriber: ActorAddr) {
        self.event_subscribers
            .retain(|s| s.subscriber != subscriber);
        self.exit_subscribers.retain(|s| s.subscriber != subscriber);
    }

    /// Forgets everything on a lost node: subscribers, children and watched
    /// actors. Returns the exit handlers to run for the watched actors.
    pub(crate) fn lose_node(&mut self, node: NodeId) -> Vec<ExitHandler<A>> {
        self.event_subscribers.retain(|s| s.subscriber.node != node);
        self.exit_subscribers.retain(|s| s.subscriber.node != node);
        self.children.retain(|c| c.node != node);
        let lost: Vec<ActorAddr> = self
            .watching
            .keys()
            .filter(|a| a.node == node)
            .copied()
            .collect();
        let mut handlers = Vec::new();
        for target in lost {
            for id in self.watching.remove(&target).unwrap_or_default() {
                self.event_handlers.remove(&id);
                handlers.extend(self.exit_handlers.remove(&id));
            }
        }
        handlers
    }

    /// Tells every actor this one watches that it no longer listens.
    pub(crate) fn unsubscribe_all(&mut self) {
        for target in self.watching.keys() {
            self.node.send(
                target.node,
                &Frame::Unsubscribe {
                    to: target.actor,
                    subscriber: self.me,
                },
            );
        }
        self.watching.clear();
    }

    /// Starts the children spawned during the call that just returned.
    pub(crate) fn start_children(&mut self) {
        for child in self.unstarted.drain(..) {
            self.node
                .send(child.node, &Frame::Start { to: child.actor });
        }
    }
}
