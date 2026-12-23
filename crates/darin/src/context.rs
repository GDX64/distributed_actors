use std::any::type_name;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::actor::{Actor, ExitReason};
use crate::actor_ref::ActorRef;
use crate::codec::{self, DecodeError};
use crate::error::Error;
use crate::frame::{Frame, Provided, ProvidedValue, Subscription, SubscriptionKind};
use crate::ids::{ActorAddr, NodeId, SubscriptionId};
use crate::internals_for_tests_only::TestHooks;
use crate::node::Node;

/// The context `setup` receives. The same hooks are available in `handle`.
pub type Setup<A> = Ctx<A>;

/// What an event handler returns: work that may end in a message.
pub(crate) type EventWork<A> = Pin<Box<dyn Future<Output = Option<<A as Actor>::Msg>> + Send>>;
pub(crate) type EventHandler<A> =
    Box<dyn Fn(&Node, &[u8], TaskCtx<A>) -> Result<EventWork<A>, DecodeError> + Send>;
pub(crate) type ExitHandler<A> = Box<dyn FnOnce(ExitReason) -> <A as Actor>::Msg + Send>;
pub(crate) type PeerHandler<A> = Box<dyn Fn(PeerChange) -> <A as Actor>::Msg + Send>;
/// Told that an actor was found or lost, with its type name and key. `None`
/// if it is not what the handler asked for.
pub(crate) type DiscoveryHandler<A> =
    Box<dyn Fn(&Node, (&str, &str), bool, ActorAddr) -> Option<<A as Actor>::Msg> + Send>;

/// A change in which nodes this node can reach, reported by `on_peer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PeerChange {
    /// The node is reachable: it joined, or came back after being lost.
    /// Actors on it from before it was lost are gone.
    Up(NodeId),
    /// The node is lost.
    Down(NodeId),
}

/// A discoverable actor appearing or disappearing, reported by
/// `on_discover`.
pub enum Discovery<C> {
    /// The actor can be reached: it started, or its node came up.
    Found(ActorRef<C>),
    /// The actor is stopping, or its node is lost.
    Lost(ActorRef<C>),
}

/// What a resource created by
/// [`resource_or_insert_with`](Ctx::resource_or_insert_with) can use: the
/// node, and nothing of the actor that happened to ask first.
pub struct NodeCtx {
    node: Node,
}

impl NodeCtx {
    pub fn node_id(&self) -> NodeId {
        self.node.id()
    }

    /// Spawns an actor owned by the node: it has no parent, inherits no
    /// provided values, and stops when the node does. `A` must be registered
    /// on the node. Nothing restarts it if it stops.
    pub fn spawn<A: Actor>(&self, args: A::Args) -> ActorRef<A> {
        let addr = self.node.new_actor_addr(self.node.id());
        self.node.send(
            addr.node,
            &Frame::Spawn {
                actor: addr.actor,
                type_name: A::NAME.to_owned(),
                args: codec::encode(&args),
                parent: None,
                provided: Provided::new(),
            },
        );
        self.node.send(addr.node, &Frame::Start { to: addr.actor });
        ActorRef::new(self.node.clone(), addr)
    }
}

/// An actor's context: its hooks, children, subscriptions and tasks.
/// Everything registered here lives no longer than the actor.
pub struct Ctx<A: Actor> {
    pub(crate) node: Node,
    pub(crate) me: ActorAddr,
    pub(crate) parent: Option<ActorAddr>,
    /// Tasks owned by the actor. Each may end in a message for `handle`.
    pub(crate) tasks: JoinSet<Option<A::Msg>>,
    pub(crate) event_handlers: HashMap<SubscriptionId, EventHandler<A>>,
    pub(crate) exit_handlers: HashMap<SubscriptionId, ExitHandler<A>>,
    pub(crate) peer_handlers: Vec<PeerHandler<A>>,
    pub(crate) discovery_handlers: Vec<DiscoveryHandler<A>>,
    /// Subscriptions this actor holds, by the actor they watch.
    pub(crate) watching: HashMap<ActorAddr, Vec<SubscriptionId>>,
    /// Actors subscribed to this actor's events.
    pub(crate) event_subscribers: Vec<Subscription>,
    /// Actors to notify when this actor stops.
    pub(crate) exit_subscribers: Vec<Subscription>,
    pub(crate) children: HashSet<ActorAddr>,
    /// Children watched with `on_exit`, until they have exited. A child
    /// that fails to spawn and is not in here fails this actor.
    pub(crate) watched_children: HashSet<ActorAddr>,
    /// Children spawned during the current `setup` or `handle` call. They
    /// are started when it returns.
    unstarted: Vec<ActorAddr>,
    pub(crate) cleanups: Vec<Box<dyn FnOnce() + Send>>,
    pub(crate) stop_requested: bool,
    /// Set by a test, to fake children. `None` in a running actor.
    pub(crate) test_hooks: Option<Box<TestHooks>>,
    /// What the ancestors provided. Read by `inject`.
    inherited: Arc<Provided>,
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
            discovery_handlers: Vec::new(),
            watching: HashMap::new(),
            event_subscribers: Vec::new(),
            exit_subscribers: Vec::new(),
            children: HashSet::new(),
            watched_children: HashSet::new(),
            unstarted: Vec::new(),
            cleanups: Vec::new(),
            stop_requested: false,
            test_hooks: None,
            inherited: Arc::new(inherited),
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

    /// The resource under `key`, made by `create` the first time an actor
    /// on this node asks for it. Every later call gets a clone of it. An
    /// error if the resource under `key` has another type.
    ///
    /// Through the [`NodeCtx`] it gets, `create` can spawn actors that belong
    /// to the node, which makes them singletons:
    ///
    /// ```ignore
    /// let cache = ctx.resource_or_insert_with("cache", |node| node.spawn::<Cache>(()))?;
    /// ```
    ///
    /// Other actors on the node wait while `create` runs, so it must not
    /// block.
    pub fn resource_or_insert_with<T: Clone + Send + Sync + 'static>(
        &mut self,
        key: &str,
        create: impl FnOnce(&NodeCtx) -> T,
    ) -> Result<T, Error> {
        let node = NodeCtx {
            node: self.node.clone(),
        };
        self.node.resource_or_insert_with(key, || create(&node))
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
        inject(&self.node, &self.inherited, key)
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
        if let Some(hooks) = &self.test_hooks
            && hooks.fake(C::NAME, &self.node, child)
        {
            self.children.insert(child);
            return ActorRef::new(self.node.clone(), child);
        }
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

    /// Handles the events of `target`. For each event, `handler` gets the
    /// event and a [`TaskCtx`], and returns a future that may end in a
    /// message for this actor: `None` ignores the event. The future can do
    /// async work, such as asking other actors, but it cannot change state:
    /// only `handle`, given the message, does that.
    ///
    /// The future is polled once right away. If it is already done, which
    /// is the case for one that awaits nothing, its message is handled at
    /// once, in the order the event arrived. Otherwise it runs as a task of
    /// this actor, dropped if the actor stops, and its message comes when
    /// it is done, after later messages and events.
    ///
    /// ```ignore
    /// ctx.on_event(&worker, |event, _| async move { Some(Msg::FromWorker(event)) });
    /// ```
    pub fn on_event<C, F, Fut>(&mut self, target: &ActorRef<C>, handler: F)
    where
        C: Actor,
        F: Fn(C::Event, TaskCtx<A>) -> Fut + Send + 'static,
        Fut: Future<Output = Option<A::Msg>> + Send + 'static,
    {
        let id = self.subscribe(target.addr(), SubscriptionKind::Event);
        self.event_handlers.insert(
            id,
            Box::new(move |node, bytes, cx| {
                let event = codec::decode::<C::Event>(node, bytes)?;
                Ok(Box::pin(handler(event, cx)) as EventWork<A>)
            }),
        );
    }

    /// What an event handler's future can use.
    pub(crate) fn task_ctx(&self) -> TaskCtx<A> {
        TaskCtx {
            node: self.node.clone(),
            me: self.me,
            inherited: self.inherited.clone(),
            _actor: PhantomData,
        }
    }

    /// Sends this actor a message when `target` stops.
    ///
    /// A child that cannot be spawned, for example because its type is not
    /// registered on its node, fails its parent with
    /// [`Error::ChildSpawnFailed`], unless the parent watches it with
    /// `on_exit` in the same call that spawned it: then it gets
    /// [`ExitReason::SpawnFailed`] here instead.
    pub fn on_exit<C>(
        &mut self,
        target: &ActorRef<C>,
        map: impl FnOnce(ExitReason) -> A::Msg + Send + 'static,
    ) {
        let id = self.subscribe(target.addr(), SubscriptionKind::Exit);
        self.exit_handlers.insert(id, Box::new(map));
        if self.children.contains(&target.addr()) {
            self.watched_children.insert(target.addr());
        }
    }

    /// Sends this actor a message when a peer node comes up or is lost. A
    /// peer that comes up after the actor is spawned is reported, even if
    /// it came up before `setup` returned. Peers already up before then are
    /// not: read them with [`peers`](Self::peers). On `Down`, the `on_exit` handlers of
    /// actors on that node run first.
    pub fn on_peer(&mut self, map: impl Fn(PeerChange) -> A::Msg + Send + 'static) {
        self.peer_handlers.push(Box::new(map));
    }

    /// The peer nodes that are up right now, by id, not counting this node.
    ///
    /// `on_peer` reports only changes that reach the actor after it is
    /// spawned. To know every peer, read this in `setup`, where `on_peer` is
    /// registered: a peer that comes up around that time can be both listed
    /// here and reported as `Up`, so handle `Up` for a known peer.
    pub fn peers(&self) -> Vec<NodeId> {
        self.node.peers()
    }

    /// Turns a peer change into this actor's messages, one per `on_peer`.
    pub(crate) fn peer_messages(&self, change: PeerChange) -> Vec<A::Msg> {
        self.peer_handlers.iter().map(|map| map(change)).collect()
    }

    /// The actors of type `C` that can be found by `key` right now, on any
    /// node, this one included. See
    /// [`discovery_key`](Actor::discovery_key).
    ///
    /// News from other nodes takes a moment to arrive, so nodes can briefly
    /// disagree.
    pub fn discover<C: Actor>(&self, key: &str) -> Vec<ActorRef<C>> {
        discover(&self.node, key)
    }

    /// Sends this actor a message when an actor of type `C` with this `key`
    /// is found or lost. As with [`on_peer`](Self::on_peer), read the ones
    /// already there with [`discover`](Self::discover) in `setup`: one that
    /// appears around that time can be both listed and reported, so handle
    /// `Found` for a known actor.
    pub fn on_discover<C: Actor>(
        &mut self,
        key: impl Into<String>,
        map: impl Fn(Discovery<C>) -> A::Msg + Send + 'static,
    ) {
        let key = key.into();
        self.discovery_handlers
            .push(Box::new(move |node, entry, found, addr| {
                if entry != (C::NAME, key.as_str()) {
                    return None;
                }
                let actor = ActorRef::new(node.clone(), addr);
                Some(map(match found {
                    true => Discovery::Found(actor),
                    false => Discovery::Lost(actor),
                }))
            }));
    }

    /// Turns a directory change into this actor's messages.
    pub(crate) fn discovery_messages(
        &self,
        entry: (&str, &str),
        found: bool,
        actor: ActorAddr,
    ) -> Vec<A::Msg> {
        self.discovery_handlers
            .iter()
            .filter_map(|map| map(&self.node, entry, found, actor))
            .collect()
    }

    /// Runs a future as a task owned by this actor, dropped if the actor
    /// stops first. It may end in a message for this actor, to change its
    /// state, or in `None` when there is nothing left to do:
    ///
    /// ```ignore
    /// ctx.spawn_task(async move { Some(Msg::Loaded(load(id).await)) });
    ///
    /// ctx.spawn_task(async move {
    ///     reply.send(load(id).await);
    ///     None
    /// });
    /// ```
    pub fn spawn_task(&mut self, task: impl Future<Output = Option<A::Msg>> + Send + 'static) {
        self.tasks.spawn(task);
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
        let mut provided = (*self.inherited).clone();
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
        self.watched_children.retain(|c| c.node != node);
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

/// The context of work an actor runs outside its turn, such as the future
/// of an `on_event` handler. It can reach other actors and read what the
/// actor can read, but not change the actor: that is for `handle`, through
/// the message the work returns or sends.
pub struct TaskCtx<A> {
    node: Node,
    me: ActorAddr,
    inherited: Arc<Provided>,
    _actor: PhantomData<fn() -> A>,
}

impl<A: Actor> TaskCtx<A> {
    /// A ref to the actor, to send it more messages.
    pub fn myself(&self) -> ActorRef<A> {
        ActorRef::new(self.node.clone(), self.me)
    }

    /// Like [`Ctx::resource`].
    pub fn resource<T: Clone + Send + Sync + 'static>(
        &self,
        key: &str,
    ) -> Result<Option<T>, Error> {
        self.node.resource::<T>(key)
    }

    /// Like [`Ctx::inject`].
    pub fn inject<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, Error> {
        inject(&self.node, &self.inherited, key)
    }

    /// The node the actor runs on.
    pub fn node_id(&self) -> NodeId {
        self.node.id()
    }

    /// Like [`Ctx::peers`].
    pub fn peers(&self) -> Vec<NodeId> {
        self.node.peers()
    }

    /// Like [`Ctx::discover`].
    pub fn discover<C: Actor>(&self, key: &str) -> Vec<ActorRef<C>> {
        discover(&self.node, key)
    }
}

impl<A> Clone for TaskCtx<A> {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            me: self.me,
            inherited: self.inherited.clone(),
            _actor: PhantomData,
        }
    }
}

fn discover<C: Actor>(node: &Node, key: &str) -> Vec<ActorRef<C>> {
    node.discovered(C::NAME, key)
        .into_iter()
        .map(|addr| ActorRef::new(node.clone(), addr))
        .collect()
}

fn inject<T: DeserializeOwned>(
    node: &Node,
    inherited: &Provided,
    key: &str,
) -> Result<Option<T>, Error> {
    let Some(value) = inherited.get(key) else {
        return Ok(None);
    };
    if value.type_name != type_name::<T>() {
        return Err(Error::TypeMismatch {
            key: key.to_owned(),
            provided: value.type_name.clone(),
            requested: type_name::<T>().to_owned(),
        });
    }
    codec::decode(node, &value.bytes)
        .map(Some)
        .map_err(|e| Error::Decode(format!("`{key}`: {e}")))
}
