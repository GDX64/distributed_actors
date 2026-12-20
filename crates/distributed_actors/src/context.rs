use std::collections::{HashMap, HashSet};
use std::future::Future;

use tokio::task::JoinSet;

use crate::actor::{Actor, ExitReason};
use crate::actor_ref::ActorRef;
use crate::codec::{self, DecodeError};
use crate::frame::{Frame, Subscription, SubscriptionKind};
use crate::ids::{ActorAddr, SubscriptionId};
use crate::node::Node;

/// The context `setup` receives. The same hooks are available in `handle`.
pub type Setup<A> = Ctx<A>;

type EventHandler<A> = Box<dyn Fn(&Node, &[u8]) -> Result<<A as Actor>::Msg, DecodeError> + Send>;
type ExitHandler<A> = Box<dyn FnOnce(ExitReason) -> <A as Actor>::Msg + Send>;

/// An actor's context: its hooks, children, subscriptions and tasks.
/// Everything registered here lives no longer than the actor.
pub struct Ctx<A: Actor> {
    pub(crate) node: Node,
    pub(crate) me: ActorAddr,
    pub(crate) parent: Option<ActorAddr>,
    pub(crate) tasks: JoinSet<A::Msg>,
    pub(crate) event_handlers: HashMap<SubscriptionId, EventHandler<A>>,
    pub(crate) exit_handlers: HashMap<SubscriptionId, ExitHandler<A>>,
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
}

impl<A: Actor> Ctx<A> {
    pub(crate) fn new(node: Node, me: ActorAddr, parent: Option<ActorAddr>) -> Self {
        Self {
            node,
            me,
            parent,
            tasks: JoinSet::new(),
            event_handlers: HashMap::new(),
            exit_handlers: HashMap::new(),
            watching: HashMap::new(),
            event_subscribers: Vec::new(),
            exit_subscribers: Vec::new(),
            children: HashSet::new(),
            unstarted: Vec::new(),
            cleanups: Vec::new(),
            stop_requested: false,
        }
    }

    /// A ref to this actor.
    pub fn myself(&self) -> ActorRef<A> {
        ActorRef::new(self.node.clone(), self.me)
    }

    /// A resource given to the app with `provide`.
    pub fn inject<T: Clone + Send + Sync + 'static>(&self) -> Option<T> {
        self.node.resource::<T>()
    }

    /// Runs when the actor stops, after its tasks are dropped and its
    /// children have stopped. Cleanups run in reverse order of registration.
    pub fn on_cleanup(&mut self, cleanup: impl FnOnce() + Send + 'static) {
        self.cleanups.push(Box::new(cleanup));
    }

    /// Spawns a child actor. It starts once the current `setup` or `handle`
    /// call returns, so subscriptions registered in the same call never miss
    /// an event. Messages sent to it before then are queued.
    pub fn spawn_child<C: Actor>(&mut self, args: C::Args) -> ActorRef<C> {
        let child = self.node.new_actor_addr();
        self.node.send(
            child.node,
            &Frame::Spawn {
                actor: child.actor,
                type_name: C::NAME.to_owned(),
                args: codec::encode(&args),
                parent: Some(self.me),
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

    /// Starts the children spawned during the call that just returned.
    pub(crate) fn start_children(&mut self) {
        for child in self.unstarted.drain(..) {
            self.node
                .send(child.node, &Frame::Start { to: child.actor });
        }
    }
}
