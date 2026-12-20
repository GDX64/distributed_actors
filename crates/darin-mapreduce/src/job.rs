//! Jobs behind a type-erased interface, so that one `Worker` and one
//! `Coordinator` actor type can run any job: they move encoded inputs, keys,
//! values and outputs, and look the job up by name on each node.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use darin::Error;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::Job;

/// An encoded key or value.
pub type Bytes = Vec<u8>;
/// Encoded key/value pairs, all of one partition.
pub type Bucket = Vec<(Bytes, Bytes)>;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// A job with its types erased.
pub(crate) trait ErasedJob: Send + Sync {
    /// Decodes the input, maps it, and splits the encoded pairs into
    /// `partitions` buckets by key.
    fn map(
        self: Arc<Self>,
        input: Bytes,
        partitions: usize,
    ) -> BoxFuture<Result<Vec<Bucket>, Error>>;

    /// Decodes a key and its values, reduces them and encodes the output.
    fn reduce(&self, key: &[u8], values: Vec<Bytes>) -> Result<Bytes, Error>;
}

struct Typed<J>(J);

impl<J: Job> ErasedJob for Typed<J> {
    fn map(
        self: Arc<Self>,
        input: Bytes,
        partitions: usize,
    ) -> BoxFuture<Result<Vec<Bucket>, Error>> {
        Box::pin(async move {
            let input: J::Input = decode(&input)?;
            let pairs = self.0.map(input).await?;
            let mut buckets: Vec<Bucket> = vec![Vec::new(); partitions];
            for (key, value) in pairs {
                let key = encode(&key)?;
                buckets[partition_of(&key, partitions)].push((key, encode(&value)?));
            }
            Ok(buckets)
        })
    }

    fn reduce(&self, key: &[u8], values: Vec<Bytes>) -> Result<Bytes, Error> {
        let key: J::Key = decode(key)?;
        let values = values
            .iter()
            .map(|v| decode(v))
            .collect::<Result<Vec<J::Value>, Error>>()?;
        encode(&self.0.reduce(&key, values)?)
    }
}

/// The jobs a node can run, by [`Job::NAME`]. Give it to the node with
/// [`AppBuilderExt::mapreduce`](crate::AppBuilderExt::mapreduce).
#[derive(Clone, Default)]
pub struct Jobs {
    jobs: HashMap<&'static str, Arc<dyn ErasedJob>>,
}

impl Jobs {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a job, replacing any other job with the same name.
    pub fn with<J: Job>(mut self, job: J) -> Self {
        self.jobs.insert(J::NAME, Arc::new(Typed(job)));
        self
    }

    pub(crate) fn get(&self, name: &str) -> Option<Arc<dyn ErasedJob>> {
        self.jobs.get(name).cloned()
    }
}

/// The partition, out of `partitions`, that an encoded key goes to.
/// FNV-1a, so it does not depend on the build or the platform.
pub(crate) fn partition_of(key: &[u8], partitions: usize) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in key {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash % partitions as u64) as usize
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Bytes, Error> {
    postcard::to_allocvec(value).map_err(Error::custom)
}

pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    postcard::from_bytes(bytes).map_err(|e| Error::Decode(e.to_string()))
}
