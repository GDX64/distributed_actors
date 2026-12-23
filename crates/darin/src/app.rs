use std::any::type_name;
use std::collections::HashMap;

use crate::actor::{Actor, ExitReason};
use crate::actor_ref::ActorRef;
use crate::codec;
use crate::error::Error;
use crate::frame::{Frame, Provided};
use crate::ids::NodeId;
use crate::node::{Factory, Node, Resource, Resources, RootStatus, factory_for};
use crate::transport::{NoNetwork, Transport};

/// Entry point: configure a node, then mount the root actor, or start the
/// node without one to host actors spawned from other nodes.
pub struct App;

impl App {
    pub fn builder() -> AppBuilder {
        AppBuilder::default()
    }
}

pub struct AppBuilder {
    node_id: NodeId,
    transport: Box<dyn Transport>,
    registry: HashMap<&'static str, Factory>,
    resources: Resources,
}

impl Default for AppBuilder {
    fn default() -> Self {
        Self {
            node_id: NodeId(1),
            transport: Box::new(NoNetwork),
            registry: HashMap::new(),
            resources: Resources::new(),
        }
    }
}

impl AppBuilder {
    /// This node's id, unique in the cluster. Defaults to 1.
    pub fn node_id(mut self, id: NodeId) -> Self {
        self.node_id = id;
        self
    }

    /// How this node reaches its peers. Defaults to no network.
    pub fn transport(mut self, transport: impl Transport) -> Self {
        self.transport = Box::new(transport);
        self
    }

    /// Allows this node to host actors of type `A`. The root actor is
    /// registered automatically.
    pub fn register<A: Actor>(mut self) -> Self {
        self.registry.insert(A::NAME, factory_for::<A>());
        self
    }

    /// Makes a node-local resource available to every actor on this node,
    /// read with `resource::<T>(key)`. Resources never leave the node, so
    /// they can be anything: connection pools, clients, config.
    pub fn provide_resource<T: Clone + Send + Sync + 'static>(
        mut self,
        key: impl Into<String>,
        resource: T,
    ) -> Self {
        self.resources.insert(
            key.into(),
            Resource {
                value: Box::new(resource),
                type_name: type_name::<T>(),
                dynamic: false,
            },
        );
        self
    }

    /// Starts the node and the root actor, and waits until the root's
    /// `setup` has finished. Fails with [`Error::RootFailed`] if the root
    /// stops before that.
    pub async fn mount<A: Actor>(self, args: A::Args) -> Result<AppHandle<A>, Error> {
        let node = self.register::<A>().into_node();

        let root = node.new_actor_addr(node.id());
        node.set_root(root.actor);
        node.send(
            root.node,
            &Frame::Spawn {
                actor: root.actor,
                type_name: A::NAME.to_owned(),
                args: codec::encode(&args),
                parent: None,
                provided: Provided::new(),
            },
        );
        node.send(root.node, &Frame::Start { to: root.actor });

        let mut status = node.root_status();
        let started = status
            .wait_for(|s| *s != RootStatus::Starting)
            .await
            .map(|s| s.clone());
        match started {
            Ok(RootStatus::Running) => Ok(AppHandle {
                root: ActorRef::new(node.clone(), root),
                node,
            }),
            Ok(RootStatus::Exited(reason)) => {
                node.stop();
                Err(Error::RootFailed(Box::new(reason)))
            }
            _ => {
                node.stop();
                Err(Error::RootFailed(Box::new(ExitReason::Stopped)))
            }
        }
    }

    /// Starts the node without a root actor. It hosts actors spawned on it
    /// from other nodes.
    pub fn start(self) -> NodeHandle {
        NodeHandle {
            node: self.into_node(),
        }
    }

    fn into_node(self) -> Node {
        Node::start(self.node_id, self.transport, self.registry, self.resources)
    }
}

/// A node started without a root actor.
pub struct NodeHandle {
    node: Node,
}

impl NodeHandle {
    pub fn id(&self) -> NodeId {
        self.node.id()
    }

    /// Stops the node at once. Its actors run their cleanup hooks, and other
    /// nodes see this one as lost.
    pub fn stop(self) {
        self.node.stop();
    }
}

/// A running app. The node lives as long as its root actor.
pub struct AppHandle<A> {
    node: Node,
    root: ActorRef<A>,
}

impl<A: Actor> AppHandle<A> {
    pub fn root(&self) -> ActorRef<A> {
        self.root.clone()
    }

    /// Waits until the root actor stops, then stops the node.
    pub async fn join(self) -> ExitReason {
        let mut status = self.node.root_status();
        let reason = match status
            .wait_for(|s| matches!(s, RootStatus::Exited(_)))
            .await
            .map(|s| s.clone())
        {
            Ok(RootStatus::Exited(reason)) => reason,
            _ => ExitReason::Stopped,
        };
        self.node.stop();
        reason
    }

    /// Stops the root actor, which stops its whole tree, then the node.
    pub async fn shutdown(self) -> ExitReason {
        self.root.stop();
        self.join().await
    }
}
