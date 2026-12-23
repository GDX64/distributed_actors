//! The loop that runs one actor: start, setup, messages, shutdown.

use std::any::Any;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::actor::{Actor, ExitReason};
use crate::codec;
use crate::context::{Ctx, PeerChange};
use crate::error::Error;
use crate::frame::{Frame, ReplyAddr};
use crate::ids::{ActorAddr, NodeId, SubscriptionId};
use crate::node::{Node, RootStatus, Spawned};

/// How long an actor waits for its children to stop during shutdown.
const CHILD_STOP_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn run_actor<A: Actor>(
    node: Node,
    me: ActorAddr,
    spawned: Spawned,
    mut inbox: UnboundedReceiver<Frame>,
) {
    let Spawned {
        args,
        parent,
        provided,
    } = spawned;
    let mut ctx = Ctx::<A>::new(node, me, parent, provided);
    let mut state = None;

    let reason = match wait_for_start(&mut ctx, &mut inbox).await {
        Ok(early) => run(&mut ctx, &mut state, args, early, &mut inbox).await,
        Err(reason) => reason,
    };
    shut_down::<A>(&mut ctx, state.as_mut(), &mut inbox, reason).await;
}

/// Waits for the parent to start this actor. Returns the frames that arrived
/// in the meantime, or `None` if the actor was stopped before starting.
async fn wait_for_start<A: Actor>(
    ctx: &mut Ctx<A>,
    inbox: &mut UnboundedReceiver<Frame>,
) -> Result<VecDeque<Frame>, ExitReason> {
    let mut early = VecDeque::new();
    loop {
        match inbox.recv().await {
            Some(Frame::Start { .. }) => return Ok(early),
            Some(Frame::Stop { .. }) | None => return Err(ExitReason::Stopped),
            Some(Frame::PeerDown { node }) if parent_on(ctx, node) => {
                return Err(ExitReason::NodeLost);
            }
            Some(Frame::Subscribe { subscription, .. }) => ctx.add_subscriber(subscription),
            Some(frame) => early.push_back(frame),
        }
    }
}

/// Whether this actor's parent runs on `node`.
fn parent_on<A: Actor>(ctx: &Ctx<A>, node: NodeId) -> bool {
    ctx.parent.is_some_and(|parent| parent.node == node)
}

enum Next<M> {
    Frame(Option<Frame>),
    Task(Result<M, tokio::task::JoinError>),
}

async fn run<A: Actor>(
    ctx: &mut Ctx<A>,
    state: &mut Option<A::State>,
    args: Vec<u8>,
    mut early: VecDeque<Frame>,
    inbox: &mut UnboundedReceiver<Frame>,
) -> ExitReason {
    let args = match codec::decode::<A::Args>(&ctx.node, &args) {
        Ok(args) => args,
        Err(error) => {
            let reason = format!("could not decode the args of `{}`: {error}", A::NAME);
            eprintln!(
                "darin: could not spawn an actor on node {}: {reason}",
                ctx.node.id().0
            );
            return ExitReason::SpawnFailed(reason);
        }
    };
    // Children spawned by a failed setup are never started; shutdown stops them.
    match AssertUnwindSafe(A::setup(ctx, args)).catch_unwind().await {
        Ok(Ok(initial)) => *state = Some(initial),
        Ok(Err(error)) => return ExitReason::Failed(error),
        Err(panic) => return ExitReason::Panicked(panic_message(panic)),
    }
    ctx.start_children();
    if ctx.node.is_root(ctx.me.actor) {
        ctx.node.set_root_status(RootStatus::Running);
    }
    if ctx.stop_requested {
        return ExitReason::Stopped;
    }
    let state = state.as_mut().expect("state was just set");
    match catch_unwind(AssertUnwindSafe(|| A::discovery_key(state))) {
        Ok(Some(key)) => ctx.node.publish(ctx.me, A::NAME, key),
        Ok(None) => {}
        Err(panic) => return ExitReason::Panicked(panic_message(panic)),
    }

    while let Some(frame) = early.pop_front() {
        if let Some(reason) = on_frame(ctx, state, frame) {
            return reason;
        }
    }

    loop {
        let next = tokio::select! {
            biased;
            frame = inbox.recv() => Next::Frame(frame),
            Some(done) = ctx.tasks.join_next(), if !ctx.tasks.is_empty() => Next::Task(done),
        };
        let exit = match next {
            Next::Frame(None) => Some(ExitReason::Stopped),
            Next::Frame(Some(frame)) => on_frame(ctx, state, frame),
            Next::Task(Ok(Some(msg))) => dispatch(ctx, state, msg),
            Next::Task(Ok(None)) => None,
            Next::Task(Err(error)) if error.is_panic() => {
                Some(ExitReason::Panicked(panic_message(error.into_panic())))
            }
            Next::Task(Err(_)) => None,
        };
        if let Some(reason) = exit {
            return reason;
        }
    }
}

/// Handles one frame. Returns the exit reason if the actor must stop.
fn on_frame<A: Actor>(ctx: &mut Ctx<A>, state: &mut A::State, frame: Frame) -> Option<ExitReason> {
    match frame {
        Frame::Deliver { payload, reply, .. } => match codec::decode::<A::Msg>(&ctx.node, &payload)
        {
            Ok(msg) => dispatch(ctx, state, msg),
            Err(error) => {
                eprintln!("darin: `{}` could not decode a message: {error}", A::NAME);
                if let Some(reply) = reply {
                    reply_error(&ctx.node, reply, Error::Decode(error.to_string()));
                }
                None
            }
        },
        Frame::Event {
            subscription,
            payload,
            ..
        } => on_event(ctx, state, subscription, &payload),
        Frame::Exited {
            from,
            subscription,
            reason,
            ..
        } => {
            let handler = ctx.exit_handlers.remove(&subscription);
            ctx.forget(from);
            dispatch(ctx, state, handler?(reason))
        }
        Frame::ChildExited { child, reason, .. } => {
            ctx.children.remove(&child);
            let watched = ctx.watched_children.remove(&child);
            match reason {
                ExitReason::SpawnFailed(why) if !watched => {
                    Some(ExitReason::Failed(Error::ChildSpawnFailed(why)))
                }
                _ => None,
            }
        }
        Frame::Subscribe { subscription, .. } => {
            ctx.add_subscriber(subscription);
            None
        }
        Frame::Unsubscribe { subscriber, .. } => {
            ctx.remove_subscriber(subscriber);
            None
        }
        Frame::PeerDown { node } => {
            // A child never outlives its parent, even when the parent's node
            // is cut off rather than stopped.
            if parent_on(ctx, node) {
                return Some(ExitReason::NodeLost);
            }
            for handler in ctx.lose_node(node) {
                if let Some(reason) = dispatch(ctx, state, handler(ExitReason::NodeLost)) {
                    return Some(reason);
                }
            }
            dispatch_all(ctx, state, ctx.peer_messages(PeerChange::Down(node)))
        }
        Frame::PeerUp { node } => dispatch_all(ctx, state, ctx.peer_messages(PeerChange::Up(node))),
        Frame::Found {
            actor,
            type_name,
            key,
        } => {
            let msgs = ctx.discovery_messages((&type_name, &key), true, actor);
            dispatch_all(ctx, state, msgs)
        }
        Frame::Lost {
            actor,
            type_name,
            key,
        } => {
            let msgs = ctx.discovery_messages((&type_name, &key), false, actor);
            dispatch_all(ctx, state, msgs)
        }
        Frame::Stop { .. } => Some(ExitReason::Stopped),
        Frame::Start { .. }
        | Frame::Spawn { .. }
        | Frame::Reply { .. }
        | Frame::Announce { .. }
        | Frame::Withdraw { .. } => None,
    }
}

/// Runs the handler of an event. Its future is polled once: if it is done,
/// its message is handled now, in the order the event arrived; otherwise it
/// becomes one of the actor's tasks.
fn on_event<A: Actor>(
    ctx: &mut Ctx<A>,
    state: &mut A::State,
    subscription: SubscriptionId,
    payload: &[u8],
) -> Option<ExitReason> {
    let handler = ctx.event_handlers.get(&subscription)?;
    let task_ctx = ctx.task_ctx();
    let polled = catch_unwind(AssertUnwindSafe(|| {
        handler(&ctx.node, payload, task_ctx).map(|mut work| match (&mut work).now_or_never() {
            Some(msg) => Ok(msg),
            None => Err(work),
        })
    }));
    match polled {
        Err(panic) => Some(ExitReason::Panicked(panic_message(panic))),
        Ok(Err(error)) => {
            eprintln!("darin: `{}` could not decode an event: {error}", A::NAME);
            None
        }
        Ok(Ok(Ok(Some(msg)))) => dispatch(ctx, state, msg),
        Ok(Ok(Ok(None))) => None,
        Ok(Ok(Err(work))) => {
            ctx.tasks.spawn(work);
            None
        }
    }
}

/// Runs `handle` for each message in turn, until one stops the actor.
fn dispatch_all<A: Actor>(
    ctx: &mut Ctx<A>,
    state: &mut A::State,
    msgs: Vec<A::Msg>,
) -> Option<ExitReason> {
    msgs.into_iter().find_map(|msg| dispatch(ctx, state, msg))
}

/// Runs `handle` for one message, then starts any children it spawned.
fn dispatch<A: Actor>(ctx: &mut Ctx<A>, state: &mut A::State, msg: A::Msg) -> Option<ExitReason> {
    let result = catch_unwind(AssertUnwindSafe(|| A::handle(state, msg, ctx)));
    ctx.start_children();
    match result {
        Err(panic) => Some(ExitReason::Panicked(panic_message(panic))),
        Ok(Err(error)) => Some(ExitReason::Failed(error)),
        Ok(Ok(())) if ctx.stop_requested => Some(ExitReason::Stopped),
        Ok(Ok(())) => None,
    }
}

/// Stops the actor in a fixed order: drop tasks, stop children, run cleanup
/// hooks, then notify exit subscribers and the parent.
async fn shut_down<A: Actor>(
    ctx: &mut Ctx<A>,
    state: Option<&mut A::State>,
    inbox: &mut UnboundedReceiver<Frame>,
    reason: ExitReason,
) {
    // First, so that nobody finds an actor that is on its way out.
    ctx.node.unpublish(ctx.me);
    ctx.tasks.shutdown().await;

    for child in &ctx.children {
        ctx.node.send(child.node, &Frame::Stop { to: child.actor });
    }
    let wait_for_children = async {
        while !ctx.children.is_empty() {
            match inbox.recv().await {
                Some(Frame::ChildExited { child, .. }) => {
                    ctx.children.remove(&child);
                    ctx.watched_children.remove(&child);
                }
                Some(frame) => reject_while_stopping(ctx, frame),
                None => break,
            }
        }
    };
    let _ = tokio::time::timeout(CHILD_STOP_TIMEOUT, wait_for_children).await;

    while let Some(cleanup) = ctx.cleanups.pop() {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(cleanup)) {
            eprintln!(
                "darin: a cleanup hook of `{}` panicked: {}",
                A::NAME,
                panic_message(panic)
            );
        }
    }
    if let Some(state) = state
        && let Err(panic) = catch_unwind(AssertUnwindSafe(|| A::stopped(state)))
    {
        eprintln!(
            "darin: `{}::stopped` panicked: {}",
            A::NAME,
            panic_message(panic)
        );
    }

    ctx.unsubscribe_all();

    // From here on, frames for this actor are dead letters.
    ctx.node.unregister(ctx.me.actor);
    inbox.close();
    while let Ok(frame) = inbox.try_recv() {
        reject_while_stopping(ctx, frame);
    }

    for sub in ctx.exit_subscribers.drain(..) {
        ctx.node.send(
            sub.subscriber.node,
            &Frame::Exited {
                to: sub.subscriber.actor,
                from: ctx.me,
                subscription: sub.id,
                reason: reason.clone(),
            },
        );
    }
    match ctx.parent {
        Some(parent) => ctx.node.send(
            parent.node,
            &Frame::ChildExited {
                to: parent.actor,
                child: ctx.me,
                reason,
            },
        ),
        None if ctx.node.is_root(ctx.me.actor) => {
            ctx.node.set_root_status(RootStatus::Exited(reason))
        }
        None => {}
    }
}

/// Handles a frame that arrives while the actor is stopping: asks fail right
/// away, and late exit subscribers are still notified.
fn reject_while_stopping<A: Actor>(ctx: &mut Ctx<A>, frame: Frame) {
    match frame {
        Frame::Deliver {
            reply: Some(reply), ..
        } => reply_error(&ctx.node, reply, Error::ActorStopped),
        Frame::Subscribe { subscription, .. } => ctx.add_subscriber(subscription),
        Frame::Unsubscribe { subscriber, .. } => ctx.remove_subscriber(subscriber),
        Frame::PeerDown { node } => {
            ctx.lose_node(node);
        }
        _ => {}
    }
}

fn reply_error(node: &Node, reply: ReplyAddr, error: Error) {
    node.send(
        reply.node,
        &Frame::Reply {
            request: reply.request,
            result: Err(error),
        },
    );
}

fn panic_message(panic: Box<dyn Any + Send>) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_owned()
    }
}
