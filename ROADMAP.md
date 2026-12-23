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

## Found by reading, not reproduced

- [ ] **Mixed builds are fragile.** `inject` compares `type_name` strings,
  which Rust doesn't guarantee to be stable across compiler versions, and
  frames carry no protocol version. This matters once nodes run different
  binaries.

## darin-raft

- [ ] **A leader can wait forever for a node that needs nothing.** Found by
  the simulation on 2026-12-23, in 1 of 36,000 clusters. The leader took a
  node for one that was behind and sent it a snapshot. The node already had
  all of it, so its answers brought nothing new, and the leader (raft-rs
  0.7.0) kept its progress in `Snapshot`, sending it no entries. With two
  nodes nothing is committed any more, until the link drops or the leader
  changes. No data is lost or wrong.
  To repeat it, which fails with "stuck":
  `RAFT_FIRST_SEED=501360 RAFT_SEEDS=1 cargo test -p darin-raft --lib two_nodes`
  Not known yet: the exact line in raft-rs, whether it is reported or fixed
  there, and whether it can happen with darin's transports, which keep
  messages in order. The simulation reorders them.
  Possible fix, not tested: on each tick in `replica.rs`, call
  `report_snapshot(id, SnapshotStatus::Finish)` for every peer whose progress
  `is_snapshot_caught_up()`. Add a test that sends a late refusal to a leader
  with a compacted log.

## Suggested order

The first two bugs come first: both silently lose behaviour that users rely
on, and both fixes are small. The cancelled-ask leak is also cheap to fix.
Each fix should add a scenario to `crates/darin/tests`.
