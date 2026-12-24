//! Distributed sample sort of `u64` numbers on darin actors.
//!
//! Two actor types run a sort:
//!
//! - a [`Coordinator`], which spawns one [`Worker`] on each worker node,
//!   drives the phases and replies with the sorted numbers;
//! - [`Worker`]s, which hold the numbers and exchange them with each other.
//!
//! A sort goes through these phases:
//!
//! 1. **Sample.** The coordinator splits the input among the workers. Each
//!    keeps its share and replies with some of its numbers.
//! 2. **Partition.** The coordinator picks splitters from the samples, one
//!    fewer than the workers, so that each worker owns a range of values. Each
//!    worker splits its numbers by range.
//! 3. **Merge.** Each worker fetches its range from every worker, directly,
//!    and sorts it.
//!
//! The result is the workers' ranges, concatenated in order. The sort fails
//! if any worker is lost.

// Remove once the skeleton is implemented.
#![allow(dead_code, unused_variables)]

mod coordinator;
mod partition;
mod worker;

use std::time::Duration;

use darin::{ActorRef, AppBuilder, Error};

pub use coordinator::{Coordinator, CoordinatorArgs, CoordinatorMsg};
pub use worker::{Worker, WorkerEvent, WorkerMsg};

/// Sets a node up to run sorts.
pub trait AppBuilderExt {
    fn distributed_sort(self) -> Self;
}

impl AppBuilderExt for AppBuilder {
    fn distributed_sort(self) -> Self {
        todo!()
    }
}

/// Sorts `numbers` on `coordinator`, waiting at most `timeout`.
pub async fn sort(
    coordinator: &ActorRef<Coordinator>,
    numbers: Vec<u64>,
    timeout: Duration,
) -> Result<Vec<u64>, Error> {
    let r = coordinator
        .ask(|r| return CoordinatorMsg::Sort { numbers, reply: r })
        .await?;
    return r;
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use darin::transport::InMemoryNetwork;
    use darin::{App, NodeHandle, NodeId};

    use crate::{Coordinator, CoordinatorArgs, Worker, sort};

    /// `count` pseudo-random numbers (SplitMix64). The same `seed` gives the
    /// same numbers, so a failing test can be run again.
    fn random_numbers(count: usize, seed: u64) -> Vec<u64> {
        let mut state = seed;
        (0..count)
            .map(|_| {
                state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^ (z >> 31)
            })
            .collect()
    }

    #[tokio::test]
    async fn hello() {
        let net = InMemoryNetwork::new();
        let app = App::builder()
            .node_id(NodeId(1))
            .transport(net.endpoint())
            .register::<Coordinator>()
            .register::<Worker>()
            .mount::<Coordinator>(CoordinatorArgs {
                worker_nodes: vec![NodeId(1)],
            })
            .await
            .expect("should work");

        let numbers = random_numbers(1000, 42);
        let mut expected = numbers.clone();
        expected.sort_unstable();

        let sorted = sort(&app.root(), numbers, Duration::from_secs(10))
            .await
            .expect("should sort");
        assert_eq!(sorted, expected);
    }

    /// Starts a node that only runs workers. It stops when the handle's
    /// `stop` is called.
    fn new_worker_node(net: &InMemoryNetwork, id: NodeId) -> NodeHandle {
        App::builder()
            .node_id(id)
            .transport(net.endpoint())
            .register::<Worker>()
            .start()
    }
}
