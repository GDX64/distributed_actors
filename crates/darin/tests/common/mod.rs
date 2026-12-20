//! Helpers shared by the integration tests.
#![allow(dead_code)]

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use darin::{Actor, Ctx, Error};

/// Runs an async scenario `fn $name()` as two tests:
/// - `$name::paused_time`: single-threaded, with tokio's clock paused, so
///   sleeps and timeouts take no real time and the run is deterministic;
/// - `$name::multi_thread`: on worker threads with the real clock, to catch
///   bugs that only show up with real concurrency.
macro_rules! test_on_both_runtimes {
    ($name:ident) => {
        mod $name {
            #[tokio::test(start_paused = true)]
            async fn paused_time() {
                super::$name().await
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn multi_thread() {
                super::$name().await
            }
        }
    };
}
pub(crate) use test_on_both_runtimes;

/// A log shared through provide/inject, to check which hooks ran and in what
/// order.
#[derive(Clone, Default)]
pub struct Recorder(Arc<Mutex<Vec<String>>>);

impl Recorder {
    pub fn log(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    pub fn position(&self, entry: &str) -> Option<usize> {
        self.0.lock().unwrap().iter().position(|e| e == entry)
    }

    pub fn contains(&self, entry: &str) -> bool {
        self.position(entry).is_some()
    }
}

/// A hook: the recorder every test node provides as a resource.
pub fn use_recorder<A: Actor>(cx: &Ctx<A>) -> Result<Recorder, Error> {
    cx.resource::<Recorder>("recorder")?
        .ok_or_else(|| Error::missing("recorder"))
}

/// Retries `check` until it returns true, failing after two seconds of
/// tokio time (virtual when the clock is paused).
pub async fn eventually<F, Fut>(what: &str, mut check: F)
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
