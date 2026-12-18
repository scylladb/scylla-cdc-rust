// With `--cfg nightly_lints` (see `scripts/check-nightly-lints.sh`), a `match`
// that names a variant of a `#[non_exhaustive]` enum of another crate, for
// example of the Rust Driver, must name every known variant of that enum.
#![cfg_attr(
    nightly_lints,
    feature(non_exhaustive_omitted_patterns_lint),
    deny(non_exhaustive_omitted_patterns)
)]

mod replication_tests;
mod replicator;
pub mod replicator_consumer;

use std::time::Duration;

use clap::Parser;
use futures_util::StreamExt;
use tokio::select;

use crate::replicator::Replicator;

#[derive(Parser)]
struct Args {
    /// Keyspace name
    #[clap(short, long, action = clap::ArgAction::Set)]
    keyspace: String,

    /// Table names provided as a comma delimited string
    #[clap(short, long, action = clap::ArgAction::Set)]
    table: String,

    /// Address of a node in source cluster
    #[clap(short, long, action = clap::ArgAction::Set)]
    source: String,

    /// Address of a node in destination cluster
    #[clap(short, long, action = clap::ArgAction::Set)]
    destination: String,

    /// Window size in seconds
    #[clap(long, default_value_t = 60., action = clap::ArgAction::Set)]
    window_size: f64,

    /// Safety interval in seconds
    #[clap(long, default_value_t = 30., action = clap::ArgAction::Set)]
    safety_interval: f64,

    /// Sleep interval in seconds
    #[clap(long, default_value_t = 10., action = clap::ArgAction::Set)]
    sleep_interval: f64,

    /// Start datetime as RFC 3339 formatted string
    #[clap(long, action = clap::ArgAction::Set)]
    start_datetime: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let tables: Vec<_> = args.table.split(',').map(|s| s.to_string()).collect();
    assert!(!tables.is_empty(), "no tables were provided");
    let start_timestamp = match args.start_datetime {
        Some(s) => Duration::from_millis(
            u64::try_from(chrono::DateTime::parse_from_rfc3339(&s)?.timestamp_millis()).map_err(
                |_| anyhow::anyhow!("start datetime must be on or after the Unix epoch"),
            )?,
        ),
        None => std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time is before Unix epoch"),
    };
    let sleep_interval = Duration::from_secs_f64(args.sleep_interval);
    let mut result = Ok(());

    let (mut replicator, mut handles) = Replicator::new(
        args.source,
        args.keyspace.clone(),
        tables.clone(),
        args.destination,
        args.keyspace,
        tables,
        start_timestamp,
        Duration::from_secs_f64(args.window_size),
        Duration::from_secs_f64(args.safety_interval),
        sleep_interval,
    )
    .await?;

    select! {
        _ = tokio::signal::ctrl_c() => {
            println!("Shutting down...");
        }
        res = handles.next() => {
            // The only way this could have happened is an error in on of the CDCLogReaders so we
            // stop all of them.
            result = res.unwrap();
            println!("{result:?}");
        }
    }

    replicator.stop();
    while let Some(res) = handles.next().await {
        if res.is_err() {
            result = res;
            println!("{result:?}");
        }
    }
    result
}
