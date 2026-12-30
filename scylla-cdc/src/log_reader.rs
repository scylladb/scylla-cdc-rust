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
use crate::cdc_types::make_idempotent_statement;
use crate::checkpoints::CDCCheckpointSaver;
use crate::consumer::ConsumerFactory;
use crate::stream_generations::get_generation_fetcher;
use crate::stream_reader::CDCReaderConfig;
use crate::stream_reader::StreamReader;
use scylla::value::CqlTimestamp;

const SECOND_IN_MILLIS: i64 = 1_000;
const DEFAULT_SLEEP_INTERVAL: i64 = SECOND_IN_MILLIS * 10;
const DEFAULT_WINDOW_SIZE: i64 = SECOND_IN_MILLIS * 60;
const DEFAULT_SAFETY_INTERVAL: i64 = SECOND_IN_MILLIS * 30;
const DEFAULT_PAUSE: u64 = 10;

fn resolve_start_timestamp(
    configured_start: Option<Duration>,
    saved_generation: Option<Duration>,
) -> Option<Duration> {
    match (configured_start, saved_generation) {
        (Some(configured_start), Some(saved_generation)) => {
            Some(max(configured_start, saved_generation))
        }
        (configured_start, saved_generation) => configured_start.or(saved_generation),
    }
}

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

    /// Checks if the given keyspace uses tablets by querying system_schema.scylla_keyspaces.
    async fn uses_tablets(session: &Session, keyspace: &str) -> anyhow::Result<bool> {
        let statement = make_idempotent_statement(
            "SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = ?"
                .to_owned(),
        );

        // the query may fail on old scylla versions that don't have this table. in this case return
        // false because it doesn't support tablets.
        let result = match session.query_unpaged(statement, (keyspace,)).await {
            Ok(r) => r,
            Err(_) => return Ok(false),
        };
        let rows_result = result.into_rows_result()?;
        let value = rows_result.maybe_first_row::<(Option<i32>,)>()?;
        if let Some((tablets_val,)) = value
            && tablets_val.is_some()
        {
            return Ok(true);
        }
        Ok(false)
    }
}

struct CDCReaderWorker {
    session: Arc<Session>,
    keyspace: String,
    table_name: String,
    end_timestamp: CqlTimestamp,
    readers: Vec<Arc<StreamReader>>,
    end_timestamp_receiver: tokio::sync::watch::Receiver<CqlTimestamp>,
    consumer_factory: Arc<dyn ConsumerFactory>,
    config: CDCReaderConfig,
    uses_tablets: bool,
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
        let fetcher = get_generation_fetcher(
            &self.session,
            &self.keyspace,
            &self.table_name,
            self.uses_tablets,
        );
        let (mut generation_receiver, _future_handle) = fetcher
            .clone()
            .fetch_generations_continuously(
                CqlTimestamp::from_duration_since_epoch(self.config.lower_timestamp),
                self.config.sleep_interval,
            )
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
                    .map(|stream_ids| {
                        Arc::new(StreamReader::new(
                            &self.session,
                            stream_ids,
                            reader_config.clone(),
                        ))
                    })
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
    start_timestamp: Option<Duration>,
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
    /// * start_timestamp: current timestamp, unless saved progress is loaded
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
        let start_timestamp = None;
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
    ///
    /// When loading saved progress, an explicitly set timestamp acts as a lower bound:
    /// the reader starts from the later of this timestamp and the saved generation.
    pub fn start_timestamp(mut self, start_timestamp: Duration) -> Self {
        self.start_timestamp = Some(start_timestamp);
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

    /// Set how far behind the reader's clock a CDC query window must end before
    /// the reader consumes it and advances its progress. The query ends no later
    /// than `now - safety_interval`; the default is 30 seconds.
    ///
    /// Choose an interval longer than the effective write timeout for the
    /// original CDC-enabled table, including service-level and CQL `USING TIMEOUT`
    /// overrides. ScyllaDB's default `write_request_timeout_in_ms` is 2 seconds.
    /// Allow additional margin for clock skew between the reader and the host
    /// assigning write timestamps (the application or a ScyllaDB node), and for
    /// late replica writes. The write timeout alone is not a safety guarantee.
    /// Shortening the interval can reduce latency but risks missing late entries.
    /// [`Self::sleep_interval`] controls polling and [`Self::window_size`] limits
    /// the span of each query separately.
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
    ///
    /// If no start timestamp was explicitly set, a saved generation replaces the
    /// default start timestamp. If no saved generation exists, the default is used.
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

        let saved_generation = if self.should_load_progress {
            self.checkpoint_saver
                .as_ref()
                .ok_or_else(|| {
                    anyhow::anyhow!("checkpoint_saver is not set, while should_load is true")
                })?
                .load_last_generation()
                .await?
                .map(|generation| generation.timestamp.to_duration_since_epoch())
        } else {
            None
        };
        let start_timestamp = resolve_start_timestamp(self.start_timestamp, saved_generation)
            .unwrap_or_else(|| {
                SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .expect("system time is before Unix epoch")
            });

        let uses_tablets = CDCLogReader::uses_tablets(&session, &keyspace).await?;

        let config = CDCReaderConfig {
            lower_timestamp: start_timestamp,
            window_size: self.window_size,
            safety_interval: self.safety_interval,
            sleep_interval: self.sleep_interval,
            should_load_progress: self.should_load_progress,
            should_save_progress: self.should_save_progress,
            checkpoint_saver: self.checkpoint_saver.clone(),
            pause_between_saves: self.pause_between_saves,
        };

        let mut cdc_reader_worker = CDCReaderWorker {
            session,
            keyspace,
            table_name,
            end_timestamp: CqlTimestamp::from_duration_since_epoch(self.end_timestamp),
            readers,
            end_timestamp_receiver,
            consumer_factory,
            config,
            uses_tablets,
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
    use crate::log_reader::resolve_start_timestamp;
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

    #[test]
    fn test_resolve_start_timestamp() {
        let earlier = Duration::from_secs(10);
        let later = Duration::from_secs(20);

        assert_eq!(resolve_start_timestamp(None, Some(earlier)), Some(earlier));
        assert_eq!(
            resolve_start_timestamp(Some(earlier), Some(later)),
            Some(later)
        );
        assert_eq!(
            resolve_start_timestamp(Some(later), Some(earlier)),
            Some(later)
        );
        assert_eq!(resolve_start_timestamp(Some(later), None), Some(later));
        assert_eq!(resolve_start_timestamp(None, None), None);
    }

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
