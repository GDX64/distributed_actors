# Roadmap

Notes from a review of the library on 2026-12-22, first made at commit
`7184fea` and checked again at `4cba5bf`. Every item below was still present.
The review did not cover the other crates.

## Bugs, reproduced

- [ ] **A second `on_exit` on the same actor never fires.** The first
  `Exited` calls `ctx.forget(from)` (`runtime.rs`, `on_frame`), which drops
  every handler for that target.
  Possible fix: remove only the exit handler that fired.
- [ ] **A busy actor starves its own tasks and timers.** The `select!` in
  `runtime.rs` is `biased` toward the inbox, so task results wait until the
  inbox is empty. With a flooded inbox, a 10 ms timer arrived after about
  10 s. This includes `on_event` handlers that await something, which run as
  tasks.
  Possible fix: drop `biased`, so the inbox and tasks take turns at random.
- [ ] **Asking a child from `setup` always times out.** Children start only
  after `setup` returns. The docs on `spawn_child` say messages are queued,
  but don't warn about this.
- [ ] **A `ReplyTo` forwarded to a dead actor gives `Timeout`** instead of a
  quick `ActorNotFound`. A forward is a plain `send`, so the node doesn't
  know a reply depends on it.
- [ ] **Cancelled asks leak.** The pending entry is removed on reply, timeout
  or lost peer, but not when the `ask` future is dropped. 100 cancelled asks
  left 100 entries.
  Possible fix: a guard that removes the entry on drop.
- [ ] **Event handlers pile up.** When a watched actor stops, `ctx.on_event`
  subscribers without an `on_exit` aren't told, so they keep the handler for
  as long as they live: 100 stopped children left 100 handlers. An actor
  also has no way to unsubscribe. (`ActorRef::subscribe`, for code outside
  actors, does clean up.)
- [ ] **`NodeHandle::stop` breaks the shutdown order.** Parents don't wait for
  children: a parent ran its cleanup before its child's. `stop` also returns
  before any cleanup has finished.
- [ ] **A failed node-owned actor stays dead.** (Found on 2026-12-23.) An
  actor made with `resource_or_insert_with` and `NodeCtx::spawn` has no
  parent to restart it, and nothing removes its `ActorRef` from the node's
  resources. Everyone who asks for the resource keeps getting the dead ref,
  and `ActorNotFound` from it, until the node restarts. `use_replication` and
  `use_raft` both work this way: after one failed save, a node's raft copy is
  gone (`a_node_stops_when_it_cannot_save` in `darin-raft`).
  Possible fix: let the node drop the resource when the actor stops, so that
  the next use creates it again. Those who already hold the ref would still
  need to be told, or the node could restart the actor under the same address.

## Found by reading, not reproduced

- [ ] **Mixed builds are fragile.** `inject` compares `type_name` strings,
  which Rust doesn't guarantee to be stable across compiler versions, and
  frames carry no protocol version. This matters once nodes run different
  binaries.

## Improvements

- [ ] **Spawn local actors without registering them.** (Added on 2026-12-26.)
  `spawn_child` and `NodeCtx::spawn` know the actor's type at compile time,
  but the type still has to be registered on the node. A hook that keeps its
  state in an actor of its own, such as `use_replication` or `use_raft`, has
  to ask its users to register that actor, which should be a private detail.
  - A local spawn should use the type directly, and not add it to the
    registry. Otherwise, whether another node can spawn the actor here would
    depend on what was spawned here before. `register` would then mean one
    thing: other nodes may spawn this actor here.
  - `Frame::Spawn` only has the name of the type, also for local spawns, so
    the node needs another way to get from the frame to the type. Args and
    messages stay serialized.
  - `spawn_child_on` with the node's own id should work like `spawn_child`.

## Suggested order

The first two bugs come first: both silently lose behaviour that users rely
on, and both fixes are small. The cancelled-ask leak is also cheap to fix.
Each fix should add a scenario to `crates/darin/tests`.
