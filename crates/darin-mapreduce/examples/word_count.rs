//! Counts words with one driver and three worker nodes in one process.
//!
//! ```bash
//! cargo run -p darin-mapreduce --example word_count
//! ```

use std::time::Duration;

use darin::Error;
use darin::prelude::*;
use darin::transport::InMemoryNetwork;
use darin_mapreduce::{AppBuilderExt, Coordinator, CoordinatorArgs, Job, Jobs};

struct WordCount;

impl Job for WordCount {
    const NAME: &'static str = "word_count";
    type Input = String;
    type Key = String;
    type Value = u64;
    type Output = u64;

    async fn map(&self, line: String) -> Result<Vec<(String, u64)>, Error> {
        Ok(line
            .split(|c: char| !c.is_alphanumeric())
            .filter(|w| !w.is_empty())
            .map(|w| (w.to_lowercase(), 1))
            .collect())
    }

    fn reduce(&self, _word: &String, counts: Vec<u64>) -> Result<u64, Error> {
        Ok(counts.into_iter().sum())
    }
}

const TEXT: &str = "\
Actors send messages to actors.
Every message between actors is serialized, even on one node.
A worker maps lines into words, and a reducer counts the words.
The coordinator hands out the tasks and the workers do the work.
If a node is lost, its tasks run again on the nodes that are left.";

#[tokio::main]
async fn main() -> Result<(), Error> {
    let net = InMemoryNetwork::new();
    let worker_nodes = vec![NodeId(2), NodeId(3), NodeId(4)];

    let workers: Vec<NodeHandle> = worker_nodes
        .iter()
        .map(|&id| {
            App::builder()
                .node_id(id)
                .transport(net.endpoint())
                .mapreduce(Jobs::new().with(WordCount))
                .start()
        })
        .collect();

    let app = App::builder()
        .node_id(NodeId(1))
        .transport(net.endpoint())
        .mount::<Coordinator>(CoordinatorArgs {
            worker_nodes,
            partitions: 4,
        })
        .await?;

    let lines = TEXT.lines().map(str::to_owned).collect();
    let counts =
        darin_mapreduce::run::<WordCount>(&app.root(), lines, Duration::from_secs(10)).await?;

    let mut top: Vec<_> = counts.into_iter().collect();
    top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for (word, count) in top.iter().take(10) {
        println!("{count:>3}  {word}");
    }

    app.shutdown().await;
    for node in workers {
        node.stop();
    }
    Ok(())
}
