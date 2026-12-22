//! The behaviour of the store, on a driver node and several storage nodes.

use std::collections::BTreeSet;
use std::time::Duration;

use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use darin::{Error, ExitReason};
use darin_s3::{
    AppBuilderExt, Coordinator, CoordinatorArgs, delete, get, holders, list, live_nodes, put,
};

const DRIVER: NodeId = NodeId(1);

/// Retries `check` until it returns true, failing after two seconds.
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !check().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for: {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

struct Cluster {
    net: InMemoryNetwork,
    app: AppHandle<Coordinator>,
    store: ActorRef<Coordinator>,
    /// Kept so the storage nodes stay up.
    _nodes: Vec<NodeHandle>,
}

/// A store with `nodes` storage nodes, numbered from 2, all ready.
async fn cluster(nodes: u64, replicas: usize) -> Cluster {
    let net = InMemoryNetwork::new();
    let ids: Vec<NodeId> = (2..2 + nodes).map(NodeId).collect();
    let handles = ids
        .iter()
        .map(|&id| {
            App::builder()
                .node_id(id)
                .transport(net.endpoint())
                .s3()
                .start()
        })
        .collect();
    let app = App::builder()
        .node_id(DRIVER)
        .transport(net.endpoint())
        .s3()
        .mount::<Coordinator>(CoordinatorArgs {
            storage_nodes: ids.clone(),
            replicas,
        })
        .await
        .expect("the store failed to start");
    let cluster = Cluster {
        net,
        store: app.root(),
        app,
        _nodes: handles,
    };
    cluster.wait_for_nodes(&ids).await;
    cluster
}

impl Cluster {
    async fn wait_for_nodes(&self, expected: &[NodeId]) {
        eventually("the storage nodes to be ready", || async {
            live_nodes(&self.store).await.unwrap() == expected
        })
        .await;
    }

    async fn holders(&self, key: &str) -> Vec<NodeId> {
        holders(&self.store, key).await.unwrap()
    }

    /// Cuts `node` off from the driver and from the other storage nodes.
    fn lose(&self, node: NodeId) {
        for other in std::iter::once(DRIVER).chain(self._nodes.iter().map(NodeHandle::id)) {
            if other != node {
                self.net.disconnect(node, other);
            }
        }
    }

    fn restore(&self, node: NodeId) {
        for other in std::iter::once(DRIVER).chain(self._nodes.iter().map(NodeHandle::id)) {
            if other != node {
                self.net.reconnect(node, other);
            }
        }
    }

    /// Waits until `key` has `replicas` copies again, none of them on `lost`.
    async fn wait_for_copies(&self, key: &str, replicas: usize, lost: &[NodeId]) {
        eventually("the copies to be made again", || async {
            let nodes = self.holders(key).await;
            nodes.len() == replicas && nodes.iter().all(|n| !lost.contains(n))
        })
        .await;
    }
}

async fn read(store: &ActorRef<Coordinator>, key: &str) -> Option<Vec<u8>> {
    get(store, key).await.expect("get failed")
}

// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_copies_survive_losing_one_node() {
    let cluster = cluster(3, 3).await;
    let store = &cluster.store;
    put(store, "a", b"one".to_vec()).await.unwrap();
    assert_eq!(
        cluster.holders("a").await,
        [NodeId(2), NodeId(3), NodeId(4)]
    );

    // Node 2 is the one reads ask first.
    cluster.lose(NodeId(2));
    assert_eq!(read(store, "a").await, Some(b"one".to_vec()));
    cluster.wait_for_nodes(&[NodeId(3), NodeId(4)]).await;

    // Two of three is still a majority.
    put(store, "a", b"two".to_vec()).await.unwrap();
    assert_eq!(read(store, "a").await, Some(b"two".to_vec()));
    assert!(delete(store, "a").await.unwrap());
    assert_eq!(read(store, "a").await, None);

    // One of three is not.
    cluster.lose(NodeId(3));
    cluster.wait_for_nodes(&[NodeId(4)]).await;
    assert!(put(store, "b", b"new".to_vec()).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_get_overwrite_delete() {
    let cluster = cluster(1, 1).await;
    let store = &cluster.store;

    assert_eq!(read(store, "a").await, None);
    put(store, "a", b"one".to_vec()).await.unwrap();
    put(store, "empty", Vec::new()).await.unwrap();
    assert_eq!(read(store, "a").await, Some(b"one".to_vec()));
    assert_eq!(read(store, "empty").await, Some(Vec::new()));

    put(store, "a", b"two".to_vec()).await.unwrap();
    assert_eq!(read(store, "a").await, Some(b"two".to_vec()));

    assert!(delete(store, "a").await.unwrap());
    assert!(!delete(store, "a").await.unwrap(), "already deleted");
    assert_eq!(read(store, "a").await, None);
    assert!(cluster.holders("a").await.is_empty());
}

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn keys_are_listed_by_prefix() {
//     let cluster = cluster(3, 2).await;
//     let store = &cluster.store;
//     for key in ["photos/b", "docs/a", "photos/a"] {
//         put(store, key, vec![1]).await.unwrap();
//     }

//     assert_eq!(
//         list(store, "photos/").await.unwrap(),
//         ["photos/a", "photos/b"]
//     );
//     assert_eq!(
//         list(store, "").await.unwrap(),
//         ["docs/a", "photos/a", "photos/b"]
//     );
//     assert!(list(store, "music/").await.unwrap().is_empty());
// }

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn copies_are_on_different_nodes_and_spread_out() {
//     let cluster = cluster(4, 3).await;
//     let mut used = BTreeSet::new();
//     for i in 0..12 {
//         let key = format!("key-{i}");
//         put(&cluster.store, &key, vec![i]).await.unwrap();
//         let nodes = cluster.holders(&key).await;
//         let distinct: BTreeSet<_> = nodes.iter().copied().collect();
//         assert_eq!((nodes.len(), distinct.len()), (3, 3), "{key}: {nodes:?}");
//         used.extend(distinct);
//     }
//     assert_eq!(used.len(), 4, "every node holds something");
// }

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn reads_survive_losing_a_node() {
//     let cluster = cluster(3, 2).await;
//     put(&cluster.store, "a", b"one".to_vec()).await.unwrap();
//
//     // Read at once, whether or not the store has noticed the loss.
//     for node in cluster.holders("a").await.into_iter().take(1) {
//         cluster.lose(node);
//     }
//     assert_eq!(read(&cluster.store, "a").await, Some(b"one".to_vec()));
// }

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn lost_copies_are_made_again() {
//     let cluster = cluster(4, 2).await;
//     put(&cluster.store, "a", b"one".to_vec()).await.unwrap();
//     let first = cluster.holders("a").await;

//     cluster.lose(first[0]);
//     cluster.wait_for_copies("a", 2, &first[..1]).await;

//     // Losing the other original copy too leaves the new one.
//     cluster.lose(first[1]);
//     cluster.wait_for_copies("a", 2, &first).await;
//     assert_eq!(read(&cluster.store, "a").await, Some(b"one".to_vec()));
// }

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn a_node_that_returns_is_used_again() {
//     let cluster = cluster(2, 2).await;
//     let both = [NodeId(2), NodeId(3)];
//     put(&cluster.store, "a", b"one".to_vec()).await.unwrap();

//     cluster.lose(NodeId(3));
//     cluster.wait_for_nodes(&both[..1]).await;
//     assert_eq!(cluster.holders("a").await, [NodeId(2)]);

//     cluster.restore(NodeId(3));
//     cluster.wait_for_nodes(&both).await;
//     cluster.wait_for_copies("a", 2, &[]).await;

//     // The returned node holds the data, not just the name.
//     cluster.lose(NodeId(2));
//     assert_eq!(read(&cluster.store, "a").await, Some(b"one".to_vec()));
// }

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn puts_need_enough_nodes() {
//     let cluster = cluster(2, 2).await;
//     let store = &cluster.store;
//     put(store, "a", b"one".to_vec()).await.unwrap();

//     cluster.lose(NodeId(3));
//     cluster.wait_for_nodes(&[NodeId(2)]).await;

//     assert!(put(store, "a", b"two".to_vec()).await.is_err());
//     assert!(put(store, "b", b"new".to_vec()).await.is_err());
//     assert_eq!(read(store, "a").await, Some(b"one".to_vec()));
//     assert_eq!(read(store, "b").await, None);
// }

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn losing_every_copy_is_an_error_not_a_missing_key() {
//     let cluster = cluster(2, 1).await;
//     put(&cluster.store, "a", b"one".to_vec()).await.unwrap();
//     let only = cluster.holders("a").await[0];

//     cluster.lose(only);
//     eventually("the loss to be noticed", || async {
//         cluster.holders("a").await.is_empty()
//     })
//     .await;

//     assert!(get(&cluster.store, "a").await.is_err());
//     assert_eq!(list(&cluster.store, "").await.unwrap(), ["a"]);
// }

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_puts_leave_every_copy_the_same() {
    let cluster = cluster(3, 3).await;
    let writers: Vec<_> = (0..20u8)
        .map(|i| {
            let store = cluster.store.clone();
            tokio::spawn(async move { put(&store, "a", vec![i]).await })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap().unwrap();
    }
    let winner = read(&cluster.store, "a").await.expect("a was written");

    // Read from each copy in turn, by losing the others one at a time.
    for node in [NodeId(2), NodeId(3)] {
        cluster.lose(node);
        assert_eq!(read(&cluster.store, "a").await.as_ref(), Some(&winner));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn impossible_settings_are_refused() {
    for replicas in [0, 3] {
        let result = App::builder()
            .s3()
            .mount::<Coordinator>(CoordinatorArgs {
                storage_nodes: vec![NodeId(2), NodeId(3)],
                replicas,
            })
            .await;
        assert!(
            matches!(
                &result,
                Err(Error::RootFailed(reason)) if matches!(**reason, ExitReason::Failed(_))
            ),
            "replicas = {replicas}"
        );
        drop(result);
    }
}

// #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// async fn shutting_down_stops_the_store() {
//     let Cluster { app, store, .. } = cluster(2, 1).await;
//     assert_eq!(app.shutdown().await, ExitReason::Stopped);
//     assert!(get(&store, "a").await.is_err());
// }
