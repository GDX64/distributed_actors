use std::fmt;

use serde::{Deserialize, Serialize};

use crate::actor::ExitReason;

/// The error type of darin.
///
/// It is serializable, because errors cross nodes: in replies to asks, and
/// in exit reasons. That is why it carries messages rather than source
/// errors. Wrap your own errors with [`Error::custom`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Error {
    /// No reply to an ask arrived in time.
    Timeout,
    /// The actor dropped the `ReplyTo` without replying.
    NoReply,
    /// The actor does not exist.
    ActorNotFound,
    /// The actor was stopping and did not handle the message.
    ActorStopped,
    /// The local node has stopped.
    NodeStopped,
    /// The node hosting the actor became unreachable.
    NodeLost,
    /// A message, reply or provided value could not be decoded.
    Decode(String),
    /// A value was provided under `key` with one type and read as another.
    TypeMismatch {
        key: String,
        provided: String,
        requested: String,
    },
    /// Nothing was provided under this key. `resource` and `inject` return
    /// `Ok(None)` in that case; this variant is for code that requires it.
    Missing(String),
    /// The root actor stopped before its `setup` finished.
    RootFailed(Box<ExitReason>),
    /// A child that nothing watched with `on_exit` could not be spawned,
    /// so its parent fails with this.
    ChildSpawnFailed(String),
    /// An error from user code.
    Custom(String),
}

impl Error {
    /// Wraps any error or message from user code.
    pub fn custom(error: impl fmt::Display) -> Self {
        Error::Custom(error.to_string())
    }

    /// The error for a value that is required but was not provided.
    pub fn missing(key: impl Into<String>) -> Self {
        Error::Missing(key.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Timeout => write!(f, "no reply before the timeout"),
            Error::NoReply => write!(f, "the actor dropped the request without replying"),
            Error::ActorNotFound => write!(f, "the actor does not exist"),
            Error::ActorStopped => write!(f, "the actor was stopping"),
            Error::NodeStopped => write!(f, "the node has stopped"),
            Error::NodeLost => write!(f, "the actor's node is unreachable"),
            Error::Decode(e) => write!(f, "could not decode: {e}"),
            Error::TypeMismatch {
                key,
                provided,
                requested,
            } => write!(
                f,
                "`{key}` was provided as `{provided}` but read as `{requested}`"
            ),
            Error::Missing(key) => write!(f, "nothing was provided under `{key}`"),
            Error::RootFailed(reason) => write!(f, "the root actor failed to start: {reason:?}"),
            Error::ChildSpawnFailed(reason) => write!(f, "a child could not be spawned: {reason}"),
            Error::Custom(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for Error {}
