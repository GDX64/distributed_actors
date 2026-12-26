# AGENTS.md

Darin is a Rust library for distributed actors with a component-style
lifecycle and hooks, inspired by Vue/React components and Erlang supervision.
The name comes from Ricardo Darín, the actor who is in every movie.

## Layout

- `crates/darin`: the library. The workspace uses `crates/*`, so new crates
  go there.
- `crates/darin-mapreduce`: MapReduce built on darin, to use the library as
  a user would. `Job` trait and `Jobs` registry; non-generic `Coordinator`
  and `Worker` actors that move encoded data and look jobs up by name;
  tests in `tests/word_count.rs`, a runnable `examples/word_count.rs`.
- `crates/darin-sort`: distributed sample sort of `u64`, a skeleton not yet
  implemented. `Coordinator` and `Worker` actors.
- `crates/darin-replication`: a key-value map replicated on every node with
  no coordinator, used through the `use_replication` hook. Every node
  registers `ReplicatorActor`; tests in `tests/replication.rs`.
- `crates/darin-raft`: a user-written `StateMachine` kept identical on a
  fixed set of nodes with raft-rs, used through the `use_raft` hook. Every
  node registers `RaftActor<M>` and gives a `RaftStorage`; only
  `MemoryStorage` exists. The logic is in `replica.rs`, with no I/O, so that
  `simulation.rs` can run it with random faults from a seed: after changing
  it, run many seeds in release as described there. Tests of the real actors
  are in `tests/raft.rs`.
- `crates/darin-data`: streams of bytes between actors, through the
  `use_data_transport` hook, beside their messages and on a `DataTransport`
  of their own. Each node gives a `DataNode` as a resource. It has
  `InMemoryDataNetwork` for tests, and users bring the transport for a real
  network; tests in `tests/streams.rs`.
- `crates/darin-testkit`: `TestCtx`, to unit test an actor's `setup` and
  `handle` with no running actor. Built on `internals_for_tests_only`.
- `crates/darin/src`:
  - `actor.rs`: the `Actor` trait and `ExitReason`
  - `context.rs`: `Ctx`/`Setup` and the hooks (`spawn_child`, `on_event`,
    `on_exit`, `on_peer`, `peers`, `discover`, `on_discover`,
    `spawn_task`, `emit`, `provide`, `inject`, `resource`, `resource_or_insert_with`, ...), and `TaskCtx` for `on_event` handlers
  - `runtime.rs`: each actor's run loop and its shutdown order
  - `node.rs`: routes frames to actors, pending asks, lost peers
  - `frame.rs`: the wire protocol between nodes
  - `actor_ref.rs`: `ActorRef` (`send`, `ask`, `stop`, `subscribe`) and `ReplyTo`
  - `events.rs`: `Events`, an event subscription held outside any actor
  - `transport/`: the `Transport` trait and `InMemoryNetwork`
  - `app.rs`: `App::builder()`, `mount`, `start`
  - `error.rs`: `darin::Error`
  - `internals_for_tests_only.rs`: public, unstable helpers to call `handle`
    directly in a unit test (`context`, `reply_to`)
- `crates/darin/tests`: integration tests, with shared helpers in `common/`.

## Commands

```bash
cargo build
cargo test
cargo clippy --all-targets
cargo fmt
```

Keep clippy at zero warnings and run `cargo fmt` before committing.

## Design rules

- **Everything is remote.** Every interaction between actors is a serialized
  `Frame`, even on one node. Frames a node sends to itself skip the transport
  but are still serialized. Don't add shortcuts for local actors. The one
  thing that goes beside the frames is the content of a `darin-data` stream:
  a message carries its id, and another transport its bytes.
- **State changes only in `handle`**, which is synchronous and handles one
  message at a time. Async work goes in `ctx.spawn_task`, a future that may
  end in a message (`None` if it has nothing to say, for example because it
  replied itself). Hook callbacks map things into the actor's own `Msg`;
  they never touch state. `on_event` handlers return a future that may end
  in a message (`None` ignores the event) and get a `TaskCtx`, which can
  reach other actors but not the actor's state. A handler that awaits
  nothing keeps the order of events; one that does is run as a task.
- **Nothing outlives its owner.** Children, subscriptions, tasks and timers
  belong to the actor and are cleaned up when it stops, in this order: drop
  tasks, stop children, run cleanup hooks, notify watchers and the parent.
- **Transports only move bytes** between nodes, in order, at most once, and
  report peers going up and down. Actor semantics live in the node.
- **Nodes are peers.** There is no master node; hierarchy comes from the
  actor tree. Coordination, when needed, should be built from actors.
- **Discovery is opt-in and local to read.** An actor whose `discovery_key`
  returns a key is announced to every peer, and found by type and key. Each
  node keeps its own directory, with no registry node, so nodes can briefly
  disagree.
- **Spawns fail late.** `spawn_child` returns a ref at once; the host node
  decides. A child that cannot be spawned is logged, and fails its parent
  with `Error::ChildSpawnFailed` unless the parent watched it with `on_exit`
  in the same call.
- **Errors are values.** `setup` and `handle` return `Result<_, darin::Error>`.
  `darin::Error` is serializable because it crosses nodes, so it holds
  messages, not source errors. Missing values are `Ok(None)`; wrong types are
  errors.
- **Two ways to share values**, both by string key: node resources
  (`provide_resource` / `resource`, anything, node-local; or created on
  first use with `resource_or_insert_with`, which can spawn node-owned
  singleton actors) and subtree values
  (`provide` / `inject`, serializable, inherited by descendants on any node).

## Tests

- The project is driven by a few integration tests rather than many unit
  tests. Add a scenario to `crates/darin/tests` for each new feature.
- In `darin`, wrap each scenario in `test_on_both_runtimes!(name)`. It runs
  once on paused tokio time (deterministic, timeouts are instant) and once on
  four worker threads with the real clock.
- The other crates are examples: their tests run only on four worker threads,
  with `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]`.
- Never wait with a fixed sleep. Wait for an observable signal with
  `eventually(...)` or a logged entry in the shared `Recorder`.
- Several nodes in one test: give each an `InMemoryNetwork` endpoint, and
  use `disconnect` / `reconnect` to simulate network failures.
