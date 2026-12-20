//! Event subscriptions held by code that is not an actor.

use std::fmt;
use std::marker::PhantomData;

use tokio::sync::mpsc::{self, UnboundedReceiver};

use crate::actor::{Actor, ExitReason};
use crate::codec;
use crate::frame::{Frame, Subscription, SubscriptionKind};
use crate::ids::{ActorAddr, SubscriptionId};
use crate::node::Node;

/// The events of one actor, for code outside any actor: tests, a `main`, a
/// request handler. Made by [`ActorRef::subscribe`](crate::ActorRef::subscribe).
///
/// It subscribes like an actor does, from an address of its own on the
/// local node, so events reach it as frames from wherever the actor runs.
/// It ends when the actor stops, when the actor's node is lost, or when the
/// local node stops. Dropping it unsubscribes.
pub struct Events<A: Actor> {
    node: Node,
    me: ActorAddr,
    target: ActorAddr,
    event: SubscriptionId,
    frames: UnboundedReceiver<Frame>,
    exit: Option<ExitReason>,
    _actor: PhantomData<fn() -> A>,
}

impl<A: Actor> Events<A> {
    pub(crate) fn new(node: Node, target: ActorAddr) -> Self {
        let me = node.new_actor_addr(node.id());
        let (inbox, frames) = mpsc::unbounded_channel();
        node.register(me.actor, inbox);

        let event = SubscriptionId(node.next_id());
        for (id, kind) in [
            (event, SubscriptionKind::Event),
            (SubscriptionId(node.next_id()), SubscriptionKind::Exit),
        ] {
            node.send(
                target.node,
                &Frame::Subscribe {
                    to: target.actor,
                    subscription: Subscription {
                        id,
                        subscriber: me,
                        kind,
                    },
                },
            );
        }

        Self {
            node,
            me,
            target,
            event,
            frames,
            exit: None,
            _actor: PhantomData,
        }
    }

    /// The next event, or `None` once the subscription has ended. Events
    /// the actor emitted before the subscription reached it are not seen.
    pub async fn next(&mut self) -> Option<A::Event> {
        if self.exit.is_some() {
            return None;
        }
        loop {
            let Some(frame) = self.frames.recv().await else {
                self.exit = Some(ExitReason::Stopped);
                return None;
            };
            match frame {
                Frame::Event {
                    subscription,
                    payload,
                    ..
                } if subscription == self.event => {
                    match codec::decode::<A::Event>(&self.node, &payload) {
                        Ok(event) => return Some(event),
                        Err(error) => {
                            eprintln!("darin: could not decode an event of `{}`: {error}", A::NAME)
                        }
                    }
                }
                Frame::Exited { from, reason, .. } if from == self.target => {
                    self.exit = Some(reason);
                    return None;
                }
                Frame::PeerDown { node } if node == self.target.node => {
                    self.exit = Some(ExitReason::NodeLost);
                    return None;
                }
                _ => {}
            }
        }
    }

    /// Why the subscription ended: how the actor stopped, or `NodeLost`.
    /// `Stopped` too if the local node stopped. `None` while it is running.
    pub fn exit_reason(&self) -> Option<&ExitReason> {
        self.exit.as_ref()
    }
}

impl<A: Actor> Drop for Events<A> {
    fn drop(&mut self) {
        self.node.unregister(self.me.actor);
        if self.exit.is_none() {
            self.node.send(
                self.target.node,
                &Frame::Unsubscribe {
                    to: self.target.actor,
                    subscriber: self.me,
                },
            );
        }
    }
}

impl<A: Actor> fmt::Debug for Events<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Events")
            .field("target", &self.target)
            .field("exit", &self.exit)
            .finish()
    }
}
