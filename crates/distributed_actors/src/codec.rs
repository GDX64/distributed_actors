//! Serialization of messages, args, events and replies.
//!
//! Decoding happens with the receiving node set in a thread-local, so that
//! `ActorRef` and `ReplyTo` values inside a message can attach themselves to
//! that node when deserialized.

use std::cell::RefCell;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::node::Node;

thread_local! {
    static DECODING_NODE: RefCell<Option<Node>> = const { RefCell::new(None) };
}

pub(crate) type DecodeError = postcard::Error;

pub(crate) fn encode<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).expect("value could not be serialized")
}

pub(crate) fn decode<T: DeserializeOwned>(node: &Node, bytes: &[u8]) -> Result<T, DecodeError> {
    let previous = DECODING_NODE.with(|n| n.replace(Some(node.clone())));
    let result = postcard::from_bytes(bytes);
    DECODING_NODE.with(|n| *n.borrow_mut() = previous);
    result
}

/// The node currently decoding a value, if any.
pub(crate) fn decoding_node() -> Option<Node> {
    DECODING_NODE.with(|n| n.borrow().clone())
}
