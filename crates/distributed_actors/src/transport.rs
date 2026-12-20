use tokio::sync::mpsc::UnboundedSender;

use crate::ids::NodeId;

/// Moves serialized frames between nodes. Must keep frames in order for each
/// pair of sender and receiver.
pub(crate) trait Transport: Send + Sync + 'static {
    fn send(&self, to: NodeId, frame: Vec<u8>);
}

/// Delivers frames back to the node that sent them.
pub(crate) struct Loopback {
    pub node: NodeId,
    pub inbox: UnboundedSender<Vec<u8>>,
}

impl Transport for Loopback {
    fn send(&self, to: NodeId, frame: Vec<u8>) {
        debug_assert_eq!(
            to, self.node,
            "the loopback transport only reaches its own node"
        );
        // The inbox is gone only once the node has stopped.
        let _ = self.inbox.send(frame);
    }
}
