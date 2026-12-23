//! Decentralized replication on darin actors, as a hook: any actor calls
//! [`use_replication`] and gets a key-value map shared by every actor, on
//! any node, that uses the same name. There is no coordinator.
//!
//! Each node runs one [`ReplicatorActor`] per name, with a full copy of the
//! map, so every node must register it. The replicators find each other
//! through discovery. A write is applied to the local copy and then sent to
//! the others, and two replicators that find each other, for example after a
//! network split, exchange their copies. Where two nodes wrote the same key,
//! the later write wins on every copy.
//!
//! The data is kept in memory only, and keys cannot be removed.

use std::collections::BTreeMap;
use std::collections::btree_map;
use std::future::Future;
use std::time::{SystemTime, UNIX_EPOCH};

use darin::Error;
use darin::prelude::*;
use serde::Deserialize;
use serde::Serialize;

/// An actor's handle to the copy of a replicated map on its node.
pub struct Replicator {
    actor_ref: ActorRef<ReplicatorActor>,
}

/// Gives the actor the map called `name`, starting the node's replicator for
/// it if this is the first actor to ask.
pub fn use_replication<A: Actor>(cx: &mut Setup<A>, name: &str) -> Result<Replicator, Error> {
    let actor_ref = cx.resource_or_insert_with(&format!("replicator.{name}"), |cx| {
        cx.spawn::<ReplicatorActor>(name.to_owned())
    })?;

    Ok(Replicator { actor_ref })
}

impl Replicator {
    /// Stores `value` under `key`, on this copy and then on the others. A
    /// later `get` here sees it.
    pub fn set(&self, key: &str, value: String) {
        let key = key.to_owned();
        self.actor_ref.send(ReplicatorMessage::Set { key, value });
    }

    /// What this copy has under `key`. The future borrows nothing, so
    /// `handle` can run it with `spawn_task`.
    pub fn get(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<String>, Error>> + Send + 'static + use<> {
        let actor_ref = self.actor_ref.clone();
        let key = key.to_owned();
        async move {
            actor_ref
                .ask(|reply| ReplicatorMessage::Get { key, reply })
                .await
        }
    }
}

/// When a write was made, to pick the same winner on every copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Stamp {
    /// Microseconds since 1970, pushed forward so that it is later than
    /// every write the replicator had seen.
    time: u64,
    /// Settles writes made at the same time.
    node: NodeId,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    value: String,
    stamp: Stamp,
}

type Entries = BTreeMap<String, Entry>;

/// One node's copy of a replicated map. Use it through [`use_replication`].
pub struct ReplicatorActor {}

pub struct ReplicatorActorState {
    name: String,
    entries: Entries,
    /// The latest time of any write seen.
    clock: u64,
}

#[derive(Serialize, Deserialize)]
pub enum ReplicatorMessage {
    /// A write by an actor on this node.
    Set {
        key: String,
        value: String,
    },
    Get {
        key: String,
        reply: ReplyTo<Option<String>>,
    },
    /// A replicator of the same map can be reached.
    PeerFound(ActorRef<ReplicatorActor>),
    PeerLost,
    /// Writes another replicator has.
    Merge(Entries),
}

impl Actor for ReplicatorActor {
    const NAME: &'static str = "replicator_actor";
    type Args = String;
    type Event = ();
    type Msg = ReplicatorMessage;
    type State = ReplicatorActorState;

    async fn setup(cx: &mut Setup<Self>, args: Self::Args) -> Result<Self::State, Error> {
        let name = format!("replicator_actor_{args}");
        // A replicator that was there already is not reported here. It finds
        // this one, and sends its copy.
        cx.on_discover::<ReplicatorActor>(&name, |change| match change {
            Discovery::Found(peer) => ReplicatorMessage::PeerFound(peer),
            Discovery::Lost(_) => ReplicatorMessage::PeerLost,
        });
        Ok(ReplicatorActorState {
            name,
            entries: Entries::new(),
            clock: 0,
        })
    }

    fn handle(state: &mut Self::State, msg: Self::Msg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            ReplicatorMessage::Set { key, value } => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |since| since.as_micros() as u64);
                state.clock = now.max(state.clock + 1);
                let stamp = Stamp {
                    time: state.clock,
                    node: ctx.node_id(),
                };
                let entry = Entry { value, stamp };
                state.entries.insert(key.clone(), entry.clone());
                for peer in peers(&state.name, ctx) {
                    let write = Entries::from([(key.clone(), entry.clone())]);
                    peer.send(ReplicatorMessage::Merge(write));
                }
            }
            ReplicatorMessage::Get { key, reply } => {
                reply.send(state.entries.get(&key).map(|entry| entry.value.clone()));
            }
            ReplicatorMessage::PeerFound(peer) => {
                if peer.addr() != ctx.myself().addr() {
                    peer.send(ReplicatorMessage::Merge(state.entries.clone()));
                }
            }
            // Its copy is sent again when it is found again.
            ReplicatorMessage::PeerLost => {}
            ReplicatorMessage::Merge(entries) => merge(state, entries),
        }
        Ok(())
    }

    fn discovery_key(state: &Self::State) -> Option<String> {
        Some(state.name.clone())
    }
}

/// The other replicators of the same map that can be reached.
fn peers(name: &str, ctx: &Ctx<ReplicatorActor>) -> Vec<ActorRef<ReplicatorActor>> {
    let me = ctx.myself().addr();
    let mut found = ctx.discover::<ReplicatorActor>(name);
    found.retain(|peer| peer.addr() != me);
    found
}

/// Keeps the later write of each key.
fn merge(state: &mut ReplicatorActorState, entries: Entries) {
    for (key, theirs) in entries {
        state.clock = state.clock.max(theirs.stamp.time);
        match state.entries.entry(key) {
            btree_map::Entry::Vacant(ours) => {
                ours.insert(theirs);
            }
            btree_map::Entry::Occupied(mut ours) => {
                if theirs.stamp > ours.get().stamp {
                    ours.insert(theirs);
                }
            }
        }
    }
}
