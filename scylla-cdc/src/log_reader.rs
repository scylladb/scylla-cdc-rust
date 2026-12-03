//! A module containing the logic behind reading and consuming the data.
//!
//! Only one stream generation is being read at a time,
//! while data from each stream is being read concurrently by different StreamReaders.
//!
//! Every StreamReader reads all CDC rows added in a time window
//! (not longer than `window_size`), then waiting for amount of time equal to `sleep_interval`
//! before reading the next window.
//! Before a newly added row is being read by the reader,
//! a set amount of time, represented by `safety_interval`, must pass.
//!
//! For more information about the stream generations,
//! please refer to the [Scylla CDC documentation](https://docs.scylladb.com/using-scylla/cdc/cdc-stream-generations/).

use std::cmp::max;
use std::sync::Arc;
use std::time;
use std::time::Duration;
use std::time::SystemTime;

use anyhow;
use futures::FutureExt;
use futures::future::RemoteHandle;
use scylla::client::session::Session;
use tokio::task::JoinSet;
use tracing::warn;

use crate::cdc_types::CqlTimestampExt;
use crate::cdc_types::GenerationTimestamp;
use crate::cdc_types::StreamID;
use crate::checkpoints::CDCCheckpointSaver;
use crate::consumer::ConsumerFactory;
use crate::stream_generations::GenerationFetcher;
use crate::stream_generations::get_generation_fetcher;
use crate::stream_reader::CDCReaderConfig;
use crate::stream_reader::StreamGroupReader;
use crate::stream_reader::StreamReader;
use scylla::value::CqlTimestamp;

const SECOND_IN_MILLIS: i64 = 1_000;
const DEFAULT_SLEEP_INTERVAL: i64 = SECOND_IN_MILLIS * 10;
const DEFAULT_WINDOW_SIZE: i64 = SECOND_IN_MILLIS * 60;
const DEFAULT_SAFETY_INTERVAL: i64 = SECOND_IN_MILLIS * 30;
const DEFAULT_PAUSE: u64 = 10;

/// To create a new CDCLogReader instance please see documentation for [`CDCLogReaderBuilder`]
pub struct CDCLogReader {
    // Tells the worker to stop
    // Usage of the "watch" channel will make it possible to change the the timestamp later,
    // for example if somebody loses patience and wants to stop now not later
    end_timestamp: tokio::sync::watch::Sender<CqlTimestamp>,
}

impl CDCLogReader {
    fn new(end_timestamp: tokio::sync::watch::Sender<CqlTimestamp>) -> Self {
        CDCLogReader { end_timestamp }
    }

    // Tell the worker to set the end timestamp and then stop
    pub fn stop_at(&mut self, when: Duration) {
        let _ = self
            .end_timestamp
            .send(CqlTimestamp::from_duration_since_epoch(when));
    }

    // Tell the worker to stop immediately
    pub fn stop(&mut self) {
        let _ = self.end_timestamp.send(CqlTimestamp::MIN);
    }
}

/// Creates the reader of one group of streams of a generation.
type ReaderFactory =
    Box<dyn Fn(Vec<StreamID>, CDCReaderConfig) -> Arc<dyn StreamGroupReader> + Send + Sync>;

struct CDCReaderWorker {
    keyspace: String,
    table_name: String,
    end_timestamp: CqlTimestamp,
    readers: Vec<Arc<dyn StreamGroupReader>>,
    end_timestamp_receiver: tokio::sync::watch::Receiver<CqlTimestamp>,
    consumer_factory: Arc<dyn ConsumerFactory>,
    config: CDCReaderConfig,
    // The generation that an earlier run saved as the reader's progress.
    resumed_generation: Option<GenerationTimestamp>,
    fetcher: Arc<dyn GenerationFetcher>,
    make_reader: ReaderFactory,
}

impl CDCReaderWorker {
    /// Spawns the CDC log reader worker for every stream for the given keyspace and table, configured in this struct.
    /// It updates the stream readers upon a new generation being available.
    ///
    /// Finishes when we encounter an error or when the end timestamp is reached. The timestamp can be updated,
    /// with the tokio sender inside [`CDCLogReader`](self::CDCLogReader),
    /// which was created alongside this worker inside a [`CDCLogReaderBuilder`](self::CDCLogReaderBuilder).
    /// After encountering first errors, all stream readers are gracefully stopped.
    /// If multiple errors were encountered, only the first one is returned and the following errors are logged at WARNING level.
    async fn run(&mut self) -> anyhow::Result<()> {
        let fetcher = Arc::clone(&self.fetcher);
        let mut start_timestamp =
            CqlTimestamp::from_duration_since_epoch(self.config.lower_timestamp);
        if let Some(generation) = &self.resumed_generation {
            start_timestamp = max(start_timestamp, generation.timestamp);
        }
        let (mut generation_receiver, _future_handle) = fetcher
            .clone()
            .fetch_generations_continuously(start_timestamp, self.config.sleep_interval)
            .await?;

        let mut stream_reader_tasks: JoinSet<anyhow::Result<()>> = JoinSet::new();

        let mut next_generation: Option<GenerationTimestamp> = None;
        let mut current_generation: Option<GenerationTimestamp> = None;

        let mut reader_config = self.config.clone();

        loop {
            tokio::select! {
                Some(evt) = stream_reader_tasks.join_next(), if !stream_reader_tasks.is_empty() => {
                    let err = match evt {
                        Err(join_error) => Some(anyhow::Error::new(join_error)),
                        Ok(Err(error)) => Some(error),
                        Ok(Ok(())) => None,
                    };
                    if let Some(err) = err {
                        self.stop_now().await;
                        // We only need to wait for other tasks to finish, we can ignore
                        // any changes to the generation_receiver or end_timestamp_receiver
                        while !stream_reader_tasks.is_empty() {
                            match stream_reader_tasks.join_next().await {
                                Some(Err(e)) => warn!("More than one failure occurred in CDCReaderWorker: A stream reader task panicked: {:#}", e),
                                Some(Ok(Err(e))) => warn!("More than one failure occurred in CDCReaderWorker: A stream reader returned an error: {:#}", e),
                                None | Some(Ok(Ok(_))) => {},
                            };
                        }
                        return Err(err);
                    }
                }
                Some(generation) = generation_receiver.recv(), if next_generation.is_none() => {
                    next_generation = Some(generation.clone());
                    self.set_upper_timestamp(generation.timestamp).await;
                }
                Ok(_) = self.end_timestamp_receiver.changed() => {
                    let timestamp = *self.end_timestamp_receiver.borrow_and_update();
                    self.end_timestamp = timestamp;
                    self.set_upper_timestamp(timestamp).await;
                }
            }

            if !stream_reader_tasks.is_empty() {
                continue;
            }

            // We make changes to the stream readers related to generation changes,
            // only when all of the current stream readers have finished their work.
            // When we encounter a new generation, all streams are closed, by setting
            // their upper timestamp to the generation's timestamp.
            // Because this is not instant, this means we must wait for all stream readers to finish.
            // If for some reason this will take a long time (for example the connection has closed,
            // and we need to wait for the timeout), the opening of streams for the new generation
            // will be delayed. On the other hand, we still may receive some important updates from
            // the current generation.
            //
            // One option would be to open streams for the new generation while we still wait for the
            // current generation's streams to close. To consider doing this, we would not break
            // any guarantees, by proving messages from old generation after new generation's messages.

            if let Some(generation) = next_generation.take() {
                current_generation = Some(generation.clone());
                if generation.timestamp > self.end_timestamp {
                    return Ok(());
                }

                if self.config.should_save_progress {
                    self.config
                        .checkpoint_saver
                        .as_ref()
                        .unwrap()
                        .save_new_generation(&generation)
                        .await?;
                }

                reader_config.lower_timestamp = max(
                    self.config.lower_timestamp,
                    generation.timestamp.to_duration_since_epoch(),
                );
                self.readers = fetcher
                    .fetch_stream_ids(&generation)
                    .await?
                    .into_iter()
                    .map(|stream_ids| (self.make_reader)(stream_ids, reader_config.clone()))
                    .collect();

                self.set_upper_timestamp(self.end_timestamp).await;

                // Spawn a task for each stream reader to fetch CDC rows
                stream_reader_tasks = JoinSet::new();
                for reader in self.readers.iter() {
                    let reader = Arc::clone(reader);
                    let keyspace = self.keyspace.clone();
                    let table_name = self.table_name.clone();
                    let factory = Arc::clone(&self.consumer_factory);
                    stream_reader_tasks.spawn(async move {
                        let consumer = factory.new_consumer().await;
                        reader.fetch_cdc(keyspace, table_name, consumer).await
                    });
                }
            } else if let Some(current) = current_generation.take() {
                if let Ok(Some(generation)) = fetcher.fetch_next_generation(&current).await {
                    if generation.timestamp <= self.end_timestamp {
                        // Fetched next generation with lower or equal timestamp than end_timestamp
                        next_generation = Some(generation.clone());
                        self.set_upper_timestamp(generation.timestamp).await;
                        continue;
                    } else {
                        // Fetched next generation with bigger timestamp than end_timestamp
                        return Ok(());
                    }
                } else {
                    // Current generation's next generation is not available
                    warn!(
                        "Next generation is not available, some rows in the CDC log table may be unread."
                    );
                    return Ok(());
                }
            } else {
                // First generation is not fetched
                return Ok(());
            }
        }
    }

    /// Updates all of the readers with the new upper timestamp.
    /// When the timestamp is reached, the readers will stop after finishing the current request.
    async fn set_upper_timestamp(&self, ts: CqlTimestamp) {
        for reader in self.readers.iter() {
            reader.set_upper_timestamp(ts).await;
        }
    }

    /// Updates all of the readers with the timestamp in the past, causing them to stop as soon as the current request finishes.
    async fn stop_now(&self) {
        self.set_upper_timestamp(CqlTimestamp::MIN).await;
    }
}

/// CDCLogReaderBuilder is used to create new [`CDCLogReader`] instances.
/// # Example
///
/// ```
/// # use scylla_cdc::log_reader::{CDCLogReader, CDCLogReaderBuilder};
/// # use scylla_cdc::consumer::{ConsumerFactory, Consumer, CDCRow};
/// # use futures::future::RemoteHandle;
/// # use scylla::client::session::Session;
/// # use scylla::client::session_builder::SessionBuilder;
/// # use std::sync::Arc;
/// # use async_trait::async_trait;
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// struct DummyConsumer;
///
/// #[async_trait]
/// impl Consumer for DummyConsumer {
///     async fn consume_cdc(&mut self, data: CDCRow<'_>) -> anyhow::Result<()> {
///         // ... consume received data ...
///         Ok(())
///     }
/// }
///
/// struct DummyConsumerFactory;
///
/// #[async_trait]
/// impl ConsumerFactory for DummyConsumerFactory {
///     async fn new_consumer(&self) -> Box<dyn Consumer> {
///         Box::new(DummyConsumer)
///     }
/// }
///
/// let session = SessionBuilder::new().known_node("127.0.0.1:9042").build().await.unwrap();
/// let (cdc_log_printer, handle): (CDCLogReader, RemoteHandle<anyhow::Result<()>>) = CDCLogReaderBuilder::new()
///     .session(Arc::new(session))
///     .keyspace("log_reader_ks")
///     .table_name("log_reader_table")
///     .consumer_factory(Arc::new(DummyConsumerFactory))
///     .build()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct CDCLogReaderBuilder {
    session: Option<Arc<Session>>,
    keyspace: Option<String>,
    table_name: Option<String>,
    start_timestamp: Duration,
    end_timestamp: Duration,
    window_size: time::Duration,
    safety_interval: time::Duration,
    sleep_interval: time::Duration,
    consumer_factory: Option<Arc<dyn ConsumerFactory>>,
    should_load_progress: bool,
    should_save_progress: bool,
    checkpoint_saver: Option<Arc<dyn CDCCheckpointSaver>>,
    pause_between_saves: time::Duration,
}

impl CDCLogReaderBuilder {
    /// Creates new CDCLogReaderBuilder with default configuration.
    ///
    /// # Default configuration
    /// * start_timestamp: current timestamp
    /// * window_size: 60 seconds
    /// * safety_interval: 30 seconds
    /// * sleep_interval: 10 seconds
    /// * end_timestamp: the maximum possible duration - i64::MAX milliseconds
    /// * should_load_progress: false
    /// * should_save_progress: false,
    /// * pause_between_saves: 10 seconds
    pub fn new() -> CDCLogReaderBuilder {
        let end_timestamp = Duration::MAX;
        let session = None;
        let keyspace = None;
        let table_name = None;
        let start_timestamp = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("system time is before Unix epoch");
        let window_size = time::Duration::from_millis(DEFAULT_WINDOW_SIZE as u64);
        let safety_interval = time::Duration::from_millis(DEFAULT_SAFETY_INTERVAL as u64);
        let sleep_interval = time::Duration::from_millis(DEFAULT_SLEEP_INTERVAL as u64);
        let consumer_factory = None;
        let should_load_progress = false;
        let should_save_progress = false;
        let checkpoint_saver = None;
        let pause_between_saves = time::Duration::from_secs(DEFAULT_PAUSE);
        CDCLogReaderBuilder {
            session,
            keyspace,
            table_name,
            start_timestamp,
            end_timestamp,
            window_size,
            safety_interval,
            sleep_interval,
            consumer_factory,
            should_load_progress,
            should_save_progress,
            checkpoint_saver,
            pause_between_saves,
        }
    }

    /// Set session to enable [`CDCLogReader`] perform queries.
    /// This is a required field for [`CDCLogReaderBuilder::build()`]
    /// In case it is not set [`CDCLogReaderBuilder::build()`] will return error message:
    /// `failed to create the cdc reader: missing session`
    pub fn session(mut self, session: Arc<Session>) -> Self {
        self.session = Some(session);
        self
    }

    /// Set keyspace of the CDC log table that [`CDCLogReader`] instance will read data from.
    /// This is a required field for [`CDCLogReaderBuilder::build()`]
    /// In case it is not set [`CDCLogReaderBuilder::build()`] will return error message:
    /// `failed to create the cdc reader: missing keyspace`
    pub fn keyspace(mut self, keyspace: &str) -> Self {
        self.keyspace = Some(keyspace.to_string());
        self
    }

    /// Set table name of the CDC log table that [`CDCLogReader`] instance will read data from.
    /// This is a required field for [`CDCLogReaderBuilder::build()`]
    /// In case it is not set [`CDCLogReaderBuilder::build()`] will return error message:
    /// `failed to create the cdc reader: missing table name`
    pub fn table_name(mut self, table_name: &str) -> Self {
        self.table_name = Some(table_name.to_string());
        self
    }

    /// Set start timestamp from which [`CDCLogReader`] instance will start reading
    /// from the user specified CDC log table.
    pub fn start_timestamp(mut self, start_timestamp: Duration) -> Self {
        self.start_timestamp = start_timestamp;
        self
    }

    /// Set end timestamp to stop [`CDCLogReader`] instance reading data
    /// from the user specified CDC log table.
    pub fn end_timestamp(mut self, end_timestamp: Duration) -> Self {
        self.end_timestamp = end_timestamp;
        self
    }

    /// Set window size for the [`CDCLogReader`] instance
    /// to read data from the user specified CDC log table window by window.
    /// Default window size is 60 seconds.
    pub fn window_size(mut self, window_size: time::Duration) -> Self {
        self.window_size = window_size;
        self
    }

    /// Set safety interval for the [`CDCLogReader`] instance
    /// to not read data from the CDC log table that has timestamp later than now.
    /// Default safety interval is 30 seconds.
    pub fn safety_interval(mut self, safety_interval: time::Duration) -> Self {
        self.safety_interval = safety_interval;
        self
    }

    /// Set sleep interval for the [`CDCLogReader`] instance
    /// to sleep for the specified amount of time after reading and consuming data from all
    /// streams from a certain time window.
    /// Default sleep interval is 10 seconds.
    pub fn sleep_interval(mut self, sleep_interval: time::Duration) -> Self {
        self.sleep_interval = sleep_interval;
        self
    }

    /// Set consumer factory which will be used in the [`CDCLogReader`] instance to create
    /// consumers and feed them with data fetched from the CDC log.
    pub fn consumer_factory(mut self, consumer_factory: Arc<dyn ConsumerFactory>) -> Self {
        self.consumer_factory = Some(consumer_factory);
        self
    }

    /// Set flag indicating whether the [`CDCLogReader`] instance should resume
    /// progress from set previously checkpoints.
    /// Default value is `false`.
    pub fn should_load_progress(mut self, value: bool) -> Self {
        self.should_load_progress = value;
        self
    }

    /// Set flag indicating whether the [`CDCLogReader`] instance should
    /// periodically save progress.
    /// Default value is `false`.
    pub fn should_save_progress(mut self, value: bool) -> Self {
        self.should_save_progress = value;
        self
    }

    /// Set duration of the pause between creating two consecutive checkpoints.
    /// Default value is 10 seconds.
    pub fn pause_between_saves(mut self, pause: time::Duration) -> Self {
        self.pause_between_saves = pause;
        self
    }

    /// Set instance of [`CDCCheckpointSaver`] trait object to load/save checkpoints.
    pub fn checkpoint_saver(mut self, cp_saver: Arc<dyn CDCCheckpointSaver>) -> Self {
        self.checkpoint_saver = Some(cp_saver);
        self
    }

    /// Build the CDCLogReader after setting all the options
    /// It will fail with an error message if all the required fields are not set.
    /// Currently required fields are the following:
    /// `session`, `keyspace`, `table_name`, `consumer_factory`
    pub async fn build(self) -> anyhow::Result<(CDCLogReader, RemoteHandle<anyhow::Result<()>>)> {
        let should_use_checkpoint_saver = self.should_save_progress || self.should_load_progress;

        let table_name = self.table_name.ok_or_else(|| {
            anyhow::anyhow!("failed to create the cdc reader: missing table name")
        })?;
        let keyspace = self.keyspace.ok_or_else(|| {
            anyhow::anyhow!("failed to create the cdc reader: missing keyspace name")
        })?;
        let session = self
            .session
            .ok_or_else(|| anyhow::anyhow!("failed to create the cdc reader: missing session"))?;

        if should_use_checkpoint_saver && self.checkpoint_saver.is_none() {
            return Err(anyhow::anyhow!(
                "to save or load progress you have to provide checkpoint_saver"
            ));
        }

        let consumer_factory = self.consumer_factory.ok_or_else(|| {
            anyhow::anyhow!("failed to create the cdc reader: missing consumer factory")
        })?;

        let end_timestamp = CqlTimestamp::from_duration_since_epoch(self.end_timestamp);
        let (end_timestamp_sender, end_timestamp_receiver) =
            tokio::sync::watch::channel(end_timestamp);
        let readers = vec![];

        let resumed_generation = if self.should_load_progress {
            self.checkpoint_saver
                .as_ref()
                .ok_or_else(|| {
                    anyhow::anyhow!("checkpoint_saver is not set, while should_load is true")
                })?
                .load_last_generation()
                .await?
        } else {
            None
        };

        let config = CDCReaderConfig {
            lower_timestamp: self.start_timestamp,
            window_size: self.window_size,
            safety_interval: self.safety_interval,
            sleep_interval: self.sleep_interval,
            should_load_progress: self.should_load_progress,
            should_save_progress: self.should_save_progress,
            checkpoint_saver: self.checkpoint_saver.clone(),
            pause_between_saves: self.pause_between_saves,
        };

        let fetcher = get_generation_fetcher(&session, &keyspace, &table_name);
        let make_reader: ReaderFactory = Box::new(move |stream_ids, config| {
            Arc::new(StreamReader::new(&session, stream_ids, config))
        });

        let mut cdc_reader_worker = CDCReaderWorker {
            keyspace,
            table_name,
            end_timestamp: CqlTimestamp::from_duration_since_epoch(self.end_timestamp),
            readers,
            end_timestamp_receiver,
            consumer_factory,
            config,
            resumed_generation,
            fetcher,
            make_reader,
        };

        let (fut, handle) = async move { cdc_reader_worker.run().await }.remote_handle();
        tokio::task::spawn(fut);
        let printer = CDCLogReader::new(end_timestamp_sender);

        Ok((printer, handle))
    }
}

/// Create a [`CDCLogReaderBuilder`] with default configuration, same as [`CDCLogReaderBuilder::new()`]
impl Default for CDCLogReaderBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::Duration;

    use crate::consumer::CDCRow;
    use crate::consumer::Consumer;
    use crate::consumer::ConsumerFactory;
    use crate::log_reader::CDCLogReaderBuilder;
    use anyhow::anyhow;
    use async_trait::async_trait;
    use scylla_cdc_test_utils::TEST_TABLE;
    use scylla_cdc_test_utils::now;
    use scylla_cdc_test_utils::populate_simple_db_with_pk;
    use scylla_cdc_test_utils::prepare_simple_db;

    struct ErrorConsumer {
        id: usize,
        condition: fn(usize) -> bool,
    }
    struct ErrorConsumerFactory {
        next_id: Arc<AtomicUsize>,
        condition: fn(usize) -> bool,
    }

    const ERR_MESSAGE: &str = "oops";
    const SAFETY_INTERVAL: u64 = 3000;

    #[async_trait]
    impl Consumer for ErrorConsumer {
        async fn consume_cdc(&mut self, _: CDCRow<'_>) -> anyhow::Result<()> {
            if (self.condition)(self.id) {
                Err(anyhow!(ERR_MESSAGE))
            } else {
                Ok(())
            }
        }
    }

    #[async_trait]
    impl ConsumerFactory for ErrorConsumerFactory {
        async fn new_consumer(&self) -> Box<dyn Consumer> {
            Box::new(ErrorConsumer {
                id: self.next_id.fetch_add(1, Relaxed),
                condition: self.condition,
            })
        }
    }

    async fn test_err(condition: fn(usize) -> bool, pk_count: u32, check_message: bool) {
        let factory = Arc::new(ErrorConsumerFactory {
            next_id: Arc::new(AtomicUsize::new(0)),
            condition,
        });
        let (session, ks) = prepare_simple_db(false).await.unwrap();
        let start = now();
        for i in 0..pk_count {
            populate_simple_db_with_pk(&session, i).await.unwrap();
        }

        let (_, handle) = CDCLogReaderBuilder::new()
            .session(session)
            .keyspace(&ks)
            .table_name(TEST_TABLE)
            .start_timestamp(start)
            .end_timestamp(now())
            .safety_interval(Duration::from_millis(SAFETY_INTERVAL))
            .consumer_factory(factory)
            .build()
            .await
            .unwrap();

        match handle.await {
            Ok(_) => panic!("The handle should have returned an error!"),
            Err(e) => {
                if check_message {
                    assert_eq!(e.to_string(), ERR_MESSAGE);
                }
            }
        };
    }

    #[tokio::test]
    async fn test_err_always() {
        test_err(|_| true, 3, true).await;
    }

    #[tokio::test]
    async fn test_err_every_third() {
        // If fails, try increasing pk_count.
        test_err(|x| x % 3 == 0, 150, true).await;
    }

    #[tokio::test]
    async fn test_panic() {
        let cond: fn(usize) -> bool = |x| {
            if x % 2 == 0 {
                panic!("Lo que pasó, pasó.")
            }
            false
        };
        // If fails, try increasing pk_count.
        test_err(cond, 150, false).await;
    }

    /* TEST CANCELLATION ON DROP */

    // A guard that fires a `Notify` when dropped. Used to detect task cancellation.
    struct DropNotify(Arc<tokio::sync::Notify>);
    impl Drop for DropNotify {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    // A factory whose `new_consumer` signals that it has started, then blocks
    // forever (simulating a long-running fetch). The `DropNotify` it holds
    // fires when the task owning it is aborted and the future is dropped.
    struct BlockingFactory {
        started: Arc<tokio::sync::Notify>,
        cancelled: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl ConsumerFactory for BlockingFactory {
        async fn new_consumer(&self) -> Box<dyn Consumer> {
            // Announce that we are running, then block until aborted.
            let _guard = DropNotify(Arc::clone(&self.cancelled));
            self.started.notify_one();
            std::future::pending::<()>().await;
            unreachable!()
        }
    }

    /// This verifies that dropping the RemoteHandle returned by CDCLogReaderBuilder::build()
    /// cancels the CDCReaderWorker and all of its stream reader tasks.
    ///
    /// This is a regression test for #165. Before, the cancellation propagation was broken,
    /// and dropping the handle would not cancel CDC fetchers, leading to leaks and orphaned tasks
    /// that would continue to run until the process exited or they finished on their own.
    #[tokio::test]
    async fn test_cancellation_on_drop() {
        let (session, ks) = prepare_simple_db(false).await.unwrap();

        let started = Arc::new(tokio::sync::Notify::new());
        let cancelled = Arc::new(tokio::sync::Notify::new());

        let factory = Arc::new(BlockingFactory {
            started: Arc::clone(&started),
            cancelled: Arc::clone(&cancelled),
        });

        let (_, handle) = CDCLogReaderBuilder::new()
            .session(session)
            .keyspace(&ks)
            .table_name(TEST_TABLE)
            .start_timestamp(now())
            .safety_interval(Duration::ZERO)
            .sleep_interval(Duration::from_millis(100))
            .consumer_factory(factory)
            .build()
            .await
            .unwrap();

        // Wait until at least one fetcher task is live before dropping.
        // Sanity check: if the fetcher task doesn't start within 5s, something is very wrong.
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("fetcher task did not start within 5s");

        // Dropping the RemoteHandle cancels CDCReaderWorker, which drops the
        // JoinSet, which aborts all member tasks, which drops the DropNotify.
        drop(handle);

        tokio::time::timeout(Duration::from_secs(5), cancelled.notified())
            .await
            .expect("fetcher task was not cancelled within 5s after handle drop");
    }

    /* END TEST CANCELLATION ON DROP */
}

/// Tests of the worker's handover between generations, with the vnode-based generations
/// and the table's stream sets faked in memory and readers that record what they read.
#[cfg(test)]
mod handover_tests {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use async_trait::async_trait;
    use futures::FutureExt;
    use futures::future::RemoteHandle;
    use scylla::value::CqlTimestamp;
    use tokio::sync::watch;

    use super::CDCReaderWorker;
    use super::ReaderFactory;
    use crate::cdc_types::GenerationTimestamp;
    use crate::cdc_types::StreamID;
    use crate::checkpoints::CDCCheckpointSaver;
    use crate::checkpoints::Checkpoint;
    use crate::consumer::CDCRow;
    use crate::consumer::Consumer;
    use crate::consumer::ConsumerFactory;
    use crate::stream_generations::HybridGenerationFetcher;
    use crate::stream_generations::fake::*;
    use crate::stream_reader::CDCReaderConfig;
    use crate::stream_reader::StreamGroupReader;

    const END: CqlTimestamp = CqlTimestamp(i64::MAX);

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Event {
        Started { streams: Vec<StreamID>, from: i64 },
        Finished { streams: Vec<StreamID>, at: i64 },
    }

    type Events = Arc<Mutex<Vec<Event>>>;

    struct FakeReader {
        streams: Vec<StreamID>,
        from: i64,
        upper: watch::Sender<Option<CqlTimestamp>>,
        events: Events,
    }

    #[async_trait]
    impl StreamGroupReader for FakeReader {
        async fn set_upper_timestamp(&self, ts: CqlTimestamp) {
            self.upper.send_replace(Some(ts));
        }

        // Returns once the upper timestamp is set to the next generation's.
        async fn fetch_cdc(
            &self,
            _keyspace: String,
            _table_name: String,
            _consumer: Box<dyn Consumer>,
        ) -> anyhow::Result<()> {
            self.events.lock().unwrap().push(Event::Started {
                streams: self.streams.clone(),
                from: self.from,
            });
            let mut upper = self.upper.subscribe();
            let reached: Option<CqlTimestamp> = *upper
                .wait_for(|upper| upper.is_some_and(|ts| ts != END))
                .await?;
            self.events.lock().unwrap().push(Event::Finished {
                streams: self.streams.clone(),
                at: reached.unwrap().0,
            });
            Ok(())
        }
    }

    struct NoConsumer;

    #[async_trait]
    impl Consumer for NoConsumer {
        async fn consume_cdc(&mut self, _: CDCRow<'_>) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[async_trait]
    impl ConsumerFactory for NoConsumer {
        async fn new_consumer(&self) -> Box<dyn Consumer> {
            Box::new(NoConsumer)
        }
    }

    /// Records the generations that the worker saves as the reader's progress.
    #[derive(Default)]
    struct SavedGenerations(Mutex<Vec<i64>>);

    #[async_trait]
    impl CDCCheckpointSaver for SavedGenerations {
        async fn save_checkpoint(&self, _: &Checkpoint) -> anyhow::Result<()> {
            Ok(())
        }

        async fn save_new_generation(
            &self,
            generation: &GenerationTimestamp,
        ) -> anyhow::Result<()> {
            self.0.lock().unwrap().push(generation.timestamp.0);
            Ok(())
        }

        async fn load_last_generation(&self) -> anyhow::Result<Option<GenerationTimestamp>> {
            unreachable!("the worker doesn't load progress")
        }

        async fn load_last_checkpoint(&self, _: &StreamID) -> anyhow::Result<Option<Duration>> {
            unreachable!("the worker doesn't load progress")
        }
    }

    struct Harness {
        vnodes: Arc<FakeFetcher>,
        tablets: Arc<FakeFetcher>,
        events: Events,
        saved: Arc<SavedGenerations>,
        _end_timestamp: watch::Sender<CqlTimestamp>,
        _worker: RemoteHandle<anyhow::Result<()>>,
    }

    /// Runs a worker that starts reading at `from`.
    fn run_worker(vnode_generations: &[i64], table_stream_sets: &[i64], from: i64) -> Harness {
        start_worker(vnode_generations, table_stream_sets, from, None)
    }

    /// Runs a worker that resumes from `saved`, the generation saved by an earlier run.
    fn resume_worker(vnode_generations: &[i64], table_stream_sets: &[i64], saved: i64) -> Harness {
        start_worker(vnode_generations, table_stream_sets, 0, Some(saved))
    }

    fn start_worker(
        vnode_generations: &[i64],
        table_stream_sets: &[i64],
        from: i64,
        saved: Option<i64>,
    ) -> Harness {
        let vnodes = Arc::new(FakeFetcher::new(
            &vnode_generations
                .iter()
                .map(|t| vnode_generation(*t))
                .collect::<Vec<_>>(),
        ));
        let tablets = Arc::new(FakeFetcher::new(
            &table_stream_sets
                .iter()
                .map(|t| tablet_stream_set(*t))
                .collect::<Vec<_>>(),
        ));
        let events = Events::default();
        let saved_generations = Arc::new(SavedGenerations::default());
        let (end_timestamp, end_timestamp_receiver) = watch::channel(END);

        let reader_events = Arc::clone(&events);
        let make_reader: ReaderFactory = Box::new(move |streams, config: CDCReaderConfig| {
            Arc::new(FakeReader {
                streams,
                from: config.lower_timestamp.as_millis() as i64,
                upper: watch::channel(None).0,
                events: Arc::clone(&reader_events),
            })
        });
        let mut worker = CDCReaderWorker {
            keyspace: "ks".to_string(),
            table_name: "t".to_string(),
            end_timestamp: END,
            readers: vec![],
            end_timestamp_receiver,
            consumer_factory: Arc::new(NoConsumer),
            config: CDCReaderConfig {
                lower_timestamp: Duration::from_millis(from as u64),
                window_size: Duration::from_secs(60),
                safety_interval: Duration::ZERO,
                sleep_interval: Duration::from_millis(2),
                should_load_progress: saved.is_some(),
                should_save_progress: true,
                checkpoint_saver: Some(saved_generations.clone()),
                pause_between_saves: Duration::from_secs(60),
            },
            resumed_generation: saved.map(|timestamp| GenerationTimestamp {
                timestamp: CqlTimestamp(timestamp),
            }),
            fetcher: Arc::new(HybridGenerationFetcher::new(
                "ks.t".to_string(),
                vnodes.clone(),
                tablets.clone(),
                keyspace_uses(&Arc::new(AtomicBool::new(false))),
            )),
            make_reader,
        };
        let (run, handle) = async move { worker.run().await }.remote_handle();
        tokio::spawn(run);

        Harness {
            vnodes,
            tablets,
            events,
            saved: saved_generations,
            _end_timestamp: end_timestamp,
            _worker: handle,
        }
    }

    impl Harness {
        fn events(&self) -> Vec<Event> {
            self.events.lock().unwrap().clone()
        }

        fn saved_generations(&self) -> Vec<i64> {
            self.saved.0.lock().unwrap().clone()
        }

        async fn wait_until(&self, what: &str, condition: impl Fn() -> bool) {
            let wait = async {
                while !condition() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            };
            if tokio::time::timeout(Duration::from_secs(10), wait)
                .await
                .is_err()
            {
                panic!("timed out waiting for {what}; events: {:#?}", self.events());
            }
        }

        async fn wait_for_readers_of(&self, (timestamp, groups): &StreamSet) {
            self.wait_until(&format!("the readers of {timestamp}"), || {
                started_readers(&self.events(), groups).len() == groups.len()
            })
            .await;
        }
    }

    /// The positions of the events that started a reader of one of `groups`.
    fn started_readers(events: &[Event], groups: &[Vec<StreamID>]) -> Vec<usize> {
        positions(
            events,
            |event| matches!(event, Event::Started { streams, .. } if groups.contains(streams)),
        )
    }

    fn positions(events: &[Event], f: impl Fn(&Event) -> bool) -> Vec<usize> {
        (0..events.len()).filter(|i| f(&events[*i])).collect()
    }

    /// Checks that every reader of `before` reached `at` before any reader of `after`
    /// started, and that all readers of `after` started from `at`.
    fn assert_handover(events: &[Event], before: &StreamSet, after: &StreamSet, at: i64) {
        let finished = positions(
            events,
            |event| matches!(event, Event::Finished { streams, .. } if before.1.contains(streams)),
        );
        let started = started_readers(events, &after.1);
        assert_eq!(finished.len(), before.1.len(), "{events:#?}");
        assert_eq!(started.len(), after.1.len(), "{events:#?}");
        for i in &finished {
            assert!(
                matches!(&events[*i], Event::Finished { at: reached, .. } if *reached == at),
                "a reader of {} stopped elsewhere than at {at}: {events:#?}",
                before.0
            );
        }
        for i in &started {
            assert!(
                matches!(&events[*i], Event::Started { from, .. } if *from == at),
                "a reader of {} started elsewhere than at {at}: {events:#?}",
                after.0
            );
        }
        assert!(
            finished.iter().max() < started.iter().min(),
            "a reader of {} started before the readers of {} reached {at}: {events:#?}",
            after.0,
            before.0
        );
    }

    /// Checks that the readers of `generation` were the first to start, from `from`.
    fn assert_started_first(events: &[Event], (_, groups): &StreamSet, from: i64) {
        let expected: Vec<Event> = groups
            .iter()
            .map(|streams| Event::Started {
                streams: streams.clone(),
                from,
            })
            .collect();
        assert_eq!(&events[..groups.len()], expected, "{events:#?}");
    }

    fn assert_epoch_stream_not_read(events: &[Event]) {
        assert!(
            started_readers(events, &tablet_stream_set(EPOCH).1).is_empty(),
            "{events:#?}"
        );
    }

    #[tokio::test]
    async fn reader_started_on_vnodes_hands_over_at_the_switch() {
        let h = run_worker(&[V1], &[], V1 + 500);
        h.wait_for_readers_of(&vnode_generation(V1)).await;
        assert_started_first(&h.events(), &vnode_generation(V1), V1 + 500);

        h.tablets.set(&[tablet_stream_set(EPOCH)]);
        let lookups = h.tablets.calls();
        h.wait_until("more lookups of the table", || {
            h.tablets.calls() >= lookups + 5
        })
        .await;
        assert_eq!(h.events().len(), 2, "{:#?}", h.events());

        h.tablets
            .set(&[tablet_stream_set(EPOCH), tablet_stream_set(SWITCH)]);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;

        let events = h.events();
        assert_handover(
            &events,
            &vnode_generation(V1),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert_epoch_stream_not_read(&events);
        assert_eq!(h.saved_generations(), [V1, SWITCH]);
    }

    #[tokio::test]
    async fn vnode_generation_before_the_switch_is_read_until_the_switch() {
        let h = run_worker(&[V1], &[EPOCH], V1 + 500);
        h.wait_for_readers_of(&vnode_generation(V1)).await;

        h.vnodes.add(vnode_generation(V2));
        h.wait_for_readers_of(&vnode_generation(V2)).await;
        h.tablets
            .set(&[tablet_stream_set(EPOCH), tablet_stream_set(SWITCH)]);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;

        let events = h.events();
        assert_handover(&events, &vnode_generation(V1), &vnode_generation(V2), V2);
        assert_handover(
            &events,
            &vnode_generation(V2),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert_epoch_stream_not_read(&events);
        assert_eq!(h.saved_generations(), [V1, V2, SWITCH]);
    }

    #[tokio::test]
    async fn switch_with_unlisted_streams_is_read_once_they_are_listed() {
        let h = run_worker(&[V1], &[EPOCH], V1 + 500);
        h.wait_for_readers_of(&vnode_generation(V1)).await;

        h.tablets.set(&[tablet_stream_set(EPOCH), (SWITCH, vec![])]);
        let lookups = h.tablets.calls();
        h.wait_until("more lookups of the table", || {
            h.tablets.calls() >= lookups + 5
        })
        .await;
        h.tablets
            .set(&[tablet_stream_set(EPOCH), tablet_stream_set(SWITCH)]);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;

        let events = h.events();
        assert_handover(
            &events,
            &vnode_generation(V1),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert_eq!(h.saved_generations(), [V1, SWITCH]);
    }

    #[tokio::test]
    async fn start_before_the_switch_reads_the_vnode_era_first() {
        let h = run_worker(&[V1, V3], &[EPOCH, SWITCH], V1 + 500);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;

        let events = h.events();
        assert_started_first(&events, &vnode_generation(V1), V1 + 500);
        assert_handover(
            &events,
            &vnode_generation(V1),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert!(started_readers(&events, &vnode_generation(V3).1).is_empty());
        assert_epoch_stream_not_read(&events);
    }

    #[tokio::test]
    async fn resume_before_the_switch_reads_the_rest_of_the_vnode_era() {
        let h = resume_worker(&[V1, V2], &[EPOCH, SWITCH], V2);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;

        let events = h.events();
        assert_started_first(&events, &vnode_generation(V2), V2);
        assert_handover(
            &events,
            &vnode_generation(V2),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert_epoch_stream_not_read(&events);
        assert_eq!(h.saved_generations(), [V2, SWITCH]);
    }

    #[tokio::test]
    async fn resume_before_the_switch_is_written_hands_over_at_the_switch() {
        let h = resume_worker(&[V1], &[EPOCH], V1);
        h.wait_for_readers_of(&vnode_generation(V1)).await;
        assert_started_first(&h.events(), &vnode_generation(V1), V1);

        h.tablets
            .set(&[tablet_stream_set(EPOCH), tablet_stream_set(SWITCH)]);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;
        assert_handover(
            &h.events(),
            &vnode_generation(V1),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert_eq!(h.saved_generations(), [V1, SWITCH]);
    }

    #[tokio::test]
    async fn start_after_the_switch_reads_tablet_streams_only() {
        let h = run_worker(&[V1, V3], &[EPOCH, SWITCH, RESIZE], SWITCH + 10);
        h.wait_for_readers_of(&tablet_stream_set(RESIZE)).await;
        let events = h.events();
        assert_started_first(&events, &tablet_stream_set(SWITCH), SWITCH + 10);
        assert_handover(
            &events,
            &tablet_stream_set(SWITCH),
            &tablet_stream_set(RESIZE),
            RESIZE,
        );
        assert_eq!(h.vnodes.calls(), 0);

        let h = run_worker(&[V1, V3], &[SWITCH, RESIZE], RESIZE + 10);
        h.wait_for_readers_of(&tablet_stream_set(RESIZE)).await;
        assert_eq!(h.events().len(), 3, "{:#?}", h.events());
        assert_eq!(h.vnodes.calls(), 0);
    }

    #[tokio::test]
    async fn resume_after_the_switch_reads_tablet_streams_only() {
        let h = resume_worker(&[V1, V3], &[EPOCH, SWITCH, RESIZE], RESIZE);
        h.wait_for_readers_of(&tablet_stream_set(RESIZE)).await;
        assert_started_first(&h.events(), &tablet_stream_set(RESIZE), RESIZE);
        assert_eq!(h.vnodes.calls(), 0);
    }

    // A node lagging behind the switch let V3, after the switch, through.
    #[tokio::test]
    async fn vnode_generation_after_an_unlisted_switch_hands_over_at_the_switch() {
        let h = run_worker(&[V1, V3], &[EPOCH], V1 + 500);
        h.wait_for_readers_of(&vnode_generation(V3)).await;

        h.tablets
            .set(&[tablet_stream_set(EPOCH), tablet_stream_set(SWITCH)]);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;

        let events = h.events();
        assert_handover(&events, &vnode_generation(V1), &vnode_generation(V3), V3);
        assert_handover(
            &events,
            &vnode_generation(V3),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert_epoch_stream_not_read(&events);
        assert_eq!(h.saved_generations(), [V1, V3, SWITCH]);
    }

    // The last run saved V3, which a node lagging behind the switch let through.
    #[tokio::test]
    async fn resume_from_a_vnode_generation_after_the_switch_reads_from_the_switch() {
        let h = resume_worker(&[V1, V3], &[EPOCH, SWITCH], V3);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;
        assert_started_first(&h.events(), &tablet_stream_set(SWITCH), SWITCH);

        let h = resume_worker(&[V1, V3], &[EPOCH], V3);
        h.wait_for_readers_of(&vnode_generation(V3)).await;
        h.tablets
            .set(&[tablet_stream_set(EPOCH), tablet_stream_set(SWITCH)]);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;
        assert_handover(
            &h.events(),
            &vnode_generation(V3),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
    }

    // The last run saved V4, which a node lagging behind the switch let through after the resize.
    #[tokio::test]
    async fn resume_from_a_vnode_generation_after_a_later_stream_set_reads_from_the_switch() {
        let h = resume_worker(&[V1, V4], &[EPOCH, SWITCH, RESIZE], V4);
        h.wait_for_readers_of(&tablet_stream_set(RESIZE)).await;

        let events = h.events();
        assert_started_first(&events, &tablet_stream_set(SWITCH), SWITCH);
        assert_handover(
            &events,
            &tablet_stream_set(SWITCH),
            &tablet_stream_set(RESIZE),
            RESIZE,
        );
        assert_eq!(h.saved_generations(), [SWITCH, RESIZE]);
    }

    // The node asked at the resume lists only the epoch, or the switch but not the resize.
    #[tokio::test]
    async fn resume_from_a_vnode_generation_after_a_later_stream_set_on_a_lagging_node() {
        let all = [
            tablet_stream_set(EPOCH),
            tablet_stream_set(SWITCH),
            tablet_stream_set(RESIZE),
        ];

        let h = resume_worker(&[V1, V4], &[EPOCH], V4);
        h.wait_for_readers_of(&vnode_generation(V4)).await;
        h.tablets.set(&all);
        h.wait_for_readers_of(&tablet_stream_set(RESIZE)).await;
        let events = h.events();
        assert_handover(
            &events,
            &vnode_generation(V4),
            &tablet_stream_set(SWITCH),
            SWITCH,
        );
        assert_handover(
            &events,
            &tablet_stream_set(SWITCH),
            &tablet_stream_set(RESIZE),
            RESIZE,
        );

        let h = resume_worker(&[V1, V4], &[EPOCH, SWITCH], V4);
        h.wait_for_readers_of(&tablet_stream_set(SWITCH)).await;
        h.tablets.set(&all);
        h.wait_for_readers_of(&tablet_stream_set(RESIZE)).await;
        let events = h.events();
        assert_started_first(&events, &tablet_stream_set(SWITCH), SWITCH);
        assert_handover(
            &events,
            &tablet_stream_set(SWITCH),
            &tablet_stream_set(RESIZE),
            RESIZE,
        );
    }

    #[tokio::test]
    async fn server_without_cdc_timestamps_reads_vnode_generations() {
        let h = run_worker(&[V1], &[], V1 + 500);
        h.tablets.fail_with(Some(unconfigured_table));
        h.wait_for_readers_of(&vnode_generation(V1)).await;

        h.vnodes.add(vnode_generation(V2));
        h.wait_for_readers_of(&vnode_generation(V2)).await;
        assert_handover(
            &h.events(),
            &vnode_generation(V1),
            &vnode_generation(V2),
            V2,
        );
        assert!(h.tablets.calls() > 0);
    }
}
