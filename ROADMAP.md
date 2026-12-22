# Roadmap

Notes from a review of the library on 2026-12-22, at commit `7184fea`.
Nothing here has been fixed yet.

## Bugs, reproduced

- [ ] **A second `on_exit` on the same actor never fires.** The first
  `Exited` calls `ctx.forget(from)` (`runtime.rs`, `on_frame`), which drops
  every handler for that target.
  Possible fix: remove only the exit handler that fired.
- [ ] **A busy actor starves its own tasks and timers.** The `select!` in
  `runtime.rs` is `biased` toward the inbox, so task results wait until the
  inbox is empty. With a flooded inbox, a 10 ms timer arrived after 10.6 s.
  Possible fix: drop `biased`, so the inbox and tasks take turns at random.
- [ ] **Asking a child from `setup` always times out.** Children start only
  after `setup` returns. The docs on `spawn_child` say messages are queued,
  but don't warn about this.
- [ ] **A `ReplyTo` forwarded to a dead actor gives `Timeout`** instead of a
  quick `ActorNotFound`. A forward is a plain `send`, so the node doesn't
  know a reply depends on it.

## Found by reading, not reproduced

- [ ] **Cancelled asks leak.** The pending entry is removed on reply, timeout
  or lost peer, but not when the `ask` future is dropped.
  Possible fix: a guard that removes the entry on drop.
- [ ] **Event subscriptions pile up.** When a watched actor stops, `on_event`
  subscribers without an `on_exit` aren't told, so they keep the handler for
  as long as they live. There is also no way to unsubscribe.
- [ ] **`NodeHandle::stop` breaks the shutdown order.** Parents don't wait for
  children, so their cleanups can run at the same time. It also returns
  before any cleanup has finished.
- [ ] **Mixed builds are fragile.** `inject` compares `type_name` strings,
  which Rust doesn't guarantee to be stable across compiler versions, and
  frames carry no protocol version. This matters once nodes run different
  binaries.

## Suggested order

The first two bugs come first: both silently lose behaviour that users rely
on, and both fixes are small. The cancelled-ask leak is also cheap to fix.
Each fix should add a scenario to `crates/darin/tests`.
