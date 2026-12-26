use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use darin::NodeId;
use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use tokio::sync::watch;

use crate::{DataNode, DataTransport};

/// A data transport between nodes in one process. For tests: it can cut and
/// restore links between nodes, whatever happens to their actor messages.
#[derive(Clone)]
pub struct InMemoryDataNetwork {
    state: Arc<Mutex<State>>,
    /// Notified of every cut.
    changed: Arc<watch::Sender<()>>,
}

#[derive(Default)]
struct State {
    nodes: HashMap<NodeId, DataNode>,
    /// By node pair, smallest id first.
    cut: HashSet<(NodeId, NodeId)>,
    /// How often each pair was cut: a stream does not survive that, even if
    /// the link is restored right away.
    cuts: HashMap<(NodeId, NodeId), u64>,
}

fn pair(a: NodeId, b: NodeId) -> (NodeId, NodeId) {
    (a.min(b), a.max(b))
}

impl Default for InMemoryDataNetwork {
    fn default() -> Self {
        Self {
            state: Arc::default(),
            changed: Arc::new(watch::Sender::new(())),
        }
    }
}

impl InMemoryDataNetwork {
    pub fn new() -> Self {
        Self::default()
    }

    /// Puts a node on the network. Give the result to its app, as a resource.
    pub fn join(&self, node: NodeId) -> DataNode {
        let data = DataNode::new(Endpoint {
            node,
            network: self.clone(),
        });
        self.state.lock().unwrap().nodes.insert(node, data.clone());
        data
    }

    /// Cuts the link between two nodes, which breaks the streams on it.
    pub fn disconnect(&self, a: NodeId, b: NodeId) {
        let mut state = self.state.lock().unwrap();
        if state.cut.insert(pair(a, b)) {
            *state.cuts.entry(pair(a, b)).or_default() += 1;
        }
        drop(state);
        self.changed.send_replace(());
    }

    pub fn reconnect(&self, a: NodeId, b: NodeId) {
        self.state.lock().unwrap().cut.remove(&pair(a, b));
    }

    fn cuts(&self, a: NodeId, b: NodeId) -> u64 {
        let state = self.state.lock().unwrap();
        state.cuts.get(&pair(a, b)).copied().unwrap_or(0)
    }
}

struct Endpoint {
    node: NodeId,
    network: InMemoryDataNetwork,
}

impl DataTransport for Endpoint {
    fn call(&self, to: NodeId, request: Bytes) -> BoxStream<'static, Result<Bytes, String>> {
        let (network, from) = (self.network.clone(), self.node);
        let changes = network.changed.subscribe();
        let (peer, before) = {
            let state = network.state.lock().unwrap();
            let open = !state.cut.contains(&pair(from, to));
            let peer = state.nodes.get(&to).filter(|_| open).cloned();
            (peer, state.cuts.get(&pair(from, to)).copied().unwrap_or(0))
        };
        let Some(peer) = peer else {
            return stream::iter([Err("there is no link to it".to_owned())]).boxed();
        };
        let messages = Some(peer.serve(request));
        stream::unfold((messages, changes), move |(messages, mut changes)| {
            let network = network.clone();
            async move {
                let mut messages = messages?;
                let broken = async {
                    while network.cuts(from, to) == before {
                        // Never closed: `network` has the sender.
                        let _ = changes.changed().await;
                    }
                };
                tokio::select! {
                    biased;
                    () = broken => Some((Err("the link was cut".to_owned()), (None, changes))),
                    message = messages.next() => Some((Ok(message?), (Some(messages), changes))),
                }
            }
        })
        .boxed()
    }
}
