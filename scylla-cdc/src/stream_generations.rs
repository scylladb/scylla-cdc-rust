use async_trait::async_trait;
use futures::FutureExt;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use futures::future::RemoteHandle;
use futures::stream::StreamExt;
use scylla::client::session::Session;
use scylla::errors::DbError;
use scylla::errors::ExecutionError;
use scylla::errors::RequestAttemptError;
use scylla::statement::Consistency;
use scylla::statement::unprepared::Statement;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tracing::debug;
use tracing::info;
use tracing::warn;

use crate::cdc_types::GenerationTimestamp;
use crate::cdc_types::StreamID;
use crate::cdc_types::make_idempotent_statement;
use scylla::value::CqlTimestamp;

/// Component responsible for managing stream generations.
#[async_trait]
pub(crate) trait GenerationFetcher: Send + Sync + 'static {
    /// In case of a success returns a vector containing all the generations in the database.
    /// Propagates all errors.
    async fn fetch_all_generations(&self) -> anyhow::Result<Vec<GenerationTimestamp>>;

    /// Given a timestamp of an operation fetch generation that was operating when this operation was performed.
    /// If no such generation exists, returns `None`.
    /// Propagates errors.
    async fn fetch_generation_by_timestamp(
        &self,
        time: &CqlTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>>;

    /// Given a generation returns the next generation.
    /// If given generation is currently operating, returns `None`.
    /// Propagates errors.
    async fn fetch_next_generation(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>>;

    /// Given a generation return grouped identifiers of all streams of this generation.
    async fn fetch_stream_ids(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Vec<Vec<StreamID>>>;

    /// Fetches all generations until at least one is found, then returns the latest one.
    async fn get_latest_generation(&self, sleep_interval: time::Duration) -> GenerationTimestamp {
        loop {
            match self.fetch_all_generations().await {
                Ok(vectors) => match vectors.into_iter().next_back() {
                    None => sleep(sleep_interval).await,
                    Some(generation) => break generation,
                },
                Err(err) => {
                    warn!("Failed to fetch all generations: {err}");
                    sleep(sleep_interval).await
                }
            }
        }
    }

    /// Continuously monitors and fetches new generations as they become available.
    /// Returns a receiver for new generations and a handle to the background task.
    async fn fetch_generations_continuously(
        self: Arc<Self>,
        start_timestamp: CqlTimestamp,
        sleep_interval: time::Duration,
    ) -> anyhow::Result<(mpsc::Receiver<GenerationTimestamp>, RemoteHandle<()>)> {
        let (generation_sender, generation_receiver) = mpsc::channel(1);

        let (future, future_handle) = async move {
            let mut generation = loop {
                match self.fetch_generation_by_timestamp(&start_timestamp).await {
                    Ok(Some(generation)) => break generation,
                    Ok(None) => {
                        break self.get_latest_generation(sleep_interval).await;
                    }
                    Err(err) => {
                        warn!("Failed to fetch generation by timestamp: {err}");
                        sleep(sleep_interval).await
                    }
                }
            };
            if generation_sender.send(generation.clone()).await.is_err() {
                return;
            }

            loop {
                generation = loop {
                    match self.fetch_next_generation(&generation).await {
                        Ok(Some(generation)) => break generation,
                        Ok(None) => sleep(sleep_interval).await,
                        Err(err) => {
                            warn!("Failed to fetch next generation: {err}");
                            sleep(sleep_interval).await
                        }
                    }
                };
                if generation_sender.send(generation.clone()).await.is_err() {
                    break;
                }
            }
        }
        .remote_handle();
        tokio::spawn(future);
        Ok((generation_receiver, future_handle))
    }
}

/// implementation of GenerationFetcher for vnodes-based keyspaces.
pub struct VnodeGenerationFetcher {
    generations_table_name: String,
    streams_table_name: String,
    session: Arc<Session>,
}

// Number taken from: https://www.scylladb.com/2017/11/17/7-rules-planning-queries-maximum-performance/.
const DEFAULT_PAGE_SIZE: i32 = 5000;

const VNODE_GENERATIONS_TABLE: &str = "system_distributed.cdc_generation_timestamps";
const VNODE_STREAMS_TABLE: &str = "system_distributed.cdc_streams_descriptions_v2";

impl VnodeGenerationFetcher {
    pub fn new(session: &Arc<Session>) -> VnodeGenerationFetcher {
        VnodeGenerationFetcher {
            generations_table_name: VNODE_GENERATIONS_TABLE.to_string(),
            streams_table_name: VNODE_STREAMS_TABLE.to_string(),
            session: Arc::clone(session),
        }
    }

    // Function instead of constant for testing purposes.
    fn get_all_stream_generations_query(&self) -> String {
        format!(
            "
        SELECT time
        FROM {}
        WHERE key = 'timestamps';",
            self.generations_table_name
        )
    }

    fn get_generation_by_timestamp_query(&self) -> String {
        format!(
            "
        SELECT time
        FROM {}
        WHERE key = 'timestamps'
        AND time <= ?
        ORDER BY time DESC
        LIMIT 1;",
            self.generations_table_name
        )
    }

    fn get_next_generation_query(&self) -> String {
        format!(
            "
        SELECT time
        FROM {}
        WHERE key = 'timestamps'
        AND time > ?
        ORDER BY time ASC
        LIMIT 1;",
            self.generations_table_name
        )
    }

    fn get_stream_ids_by_time_query(&self) -> String {
        format!(
            "
        SELECT streams
        FROM {}
        WHERE time = ?;",
            self.streams_table_name
        )
    }
}

#[async_trait]
impl GenerationFetcher for VnodeGenerationFetcher {
    async fn fetch_all_generations(&self) -> anyhow::Result<Vec<GenerationTimestamp>> {
        let mut generations = Vec::new();
        let mut query =
            new_distributed_system_query(self.get_all_stream_generations_query(), &self.session)
                .await?;
        query.set_page_size(DEFAULT_PAGE_SIZE);

        let mut rows = self
            .session
            .query_iter(query, &[])
            .await?
            .rows_stream::<(GenerationTimestamp,)>()?;

        while let Some(generation) = rows.next().await {
            generations.push(generation?.0)
        }

        Ok(generations)
    }

    async fn fetch_generation_by_timestamp(
        &self,
        time: &CqlTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>> {
        let query =
            new_distributed_system_query(self.get_generation_by_timestamp_query(), &self.session)
                .await?;

        let result = self
            .session
            .query_unpaged(query, (time,))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(GenerationTimestamp,)>()?
            .map(|(ts,)| ts);

        Ok(result)
    }

    async fn fetch_next_generation(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>> {
        let query =
            new_distributed_system_query(self.get_next_generation_query(), &self.session).await?;

        let result = self
            .session
            .query_unpaged(query, (generation,))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(GenerationTimestamp,)>()?
            .map(|(ts,)| ts);

        Ok(result)
    }

    // Streams are grouped by vnodes
    async fn fetch_stream_ids(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Vec<Vec<StreamID>>> {
        let mut result_vec = Vec::new();

        let mut query =
            new_distributed_system_query(self.get_stream_ids_by_time_query(), &self.session)
                .await?;
        query.set_page_size(DEFAULT_PAGE_SIZE);

        let mut rows = self
            .session
            .query_iter(query, (generation,))
            .await?
            .rows_stream::<(Vec<StreamID>,)>()?;

        while let Some(next_row) = rows.next().await {
            let (ids,) = next_row?;
            result_vec.push(ids);
        }

        Ok(result_vec)
    }
}

/// implementation of GenerationFetcher for tablets-based keyspaces.
pub struct TabletsGenerationFetcher {
    timestamps_table_name: String,
    streams_table_name: String,
    keyspace_name: String,
    table_name: String,
    session: Arc<Session>,
}

// follows stream_state in system.cdc_streams
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i8)]
enum StreamState {
    Current = 0,
    #[allow(dead_code)]
    Closed = 1,
    #[allow(dead_code)]
    Opened = 2,
}

const TABLETS_TIMESTAMPS_TABLE: &str = "system.cdc_timestamps";
const TABLETS_STREAMS_TABLE: &str = "system.cdc_streams";

impl TabletsGenerationFetcher {
    pub fn new(
        session: &Arc<Session>,
        keyspace_name: String,
        table_name: String,
    ) -> TabletsGenerationFetcher {
        TabletsGenerationFetcher {
            timestamps_table_name: TABLETS_TIMESTAMPS_TABLE.to_string(),
            streams_table_name: TABLETS_STREAMS_TABLE.to_string(),
            keyspace_name,
            table_name,
            session: Arc::clone(session),
        }
    }

    fn get_all_stream_generations_query(&self) -> Statement {
        make_idempotent_statement(format!(
            r#"
        SELECT timestamp
        FROM {}
        WHERE keyspace_name = ? AND table_name = ?;
        "#,
            self.timestamps_table_name
        ))
    }

    fn get_generation_by_timestamp_query(&self) -> Statement {
        make_idempotent_statement(format!(
            r#"
        SELECT timestamp
        FROM {}
        WHERE keyspace_name = ? AND table_name = ? AND timestamp <= ?
        ORDER BY timestamp DESC
        LIMIT 1;
        "#,
            self.timestamps_table_name
        ))
    }

    fn get_next_generation_query(&self) -> Statement {
        make_idempotent_statement(format!(
            r#"
        SELECT timestamp
        FROM {}
        WHERE keyspace_name = ? AND table_name = ? AND timestamp > ?
        ORDER BY timestamp ASC
        LIMIT 1;
        "#,
            self.timestamps_table_name
        ))
    }

    fn get_stream_ids_by_time_query(&self) -> Statement {
        make_idempotent_statement(format!(
            r#"
        SELECT stream_id
        FROM {}
        WHERE keyspace_name = ? AND table_name = ? AND timestamp = ? AND stream_state = ?;
        "#,
            self.streams_table_name
        ))
    }
}

#[async_trait]
impl GenerationFetcher for TabletsGenerationFetcher {
    async fn fetch_all_generations(&self) -> anyhow::Result<Vec<GenerationTimestamp>> {
        let query = self.get_all_stream_generations_query();

        let generations = self
            .session
            .query_unpaged(query, (&self.keyspace_name, &self.table_name))
            .await?
            .into_rows_result()?
            .rows::<(GenerationTimestamp,)>()?
            .map(|r| r.map(|(ts,)| ts))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(generations)
    }

    async fn fetch_generation_by_timestamp(
        &self,
        time: &CqlTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>> {
        let query = self.get_generation_by_timestamp_query();

        let result = self
            .session
            .query_unpaged(query, (&self.keyspace_name, &self.table_name, time))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(GenerationTimestamp,)>()?
            .map(|(ts,)| ts);

        Ok(result)
    }

    async fn fetch_next_generation(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>> {
        let query = self.get_next_generation_query();

        let result = self
            .session
            .query_unpaged(query, (&self.keyspace_name, &self.table_name, generation))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(GenerationTimestamp,)>()?
            .map(|(ts,)| ts);

        Ok(result)
    }

    async fn fetch_stream_ids(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Vec<Vec<StreamID>>> {
        let mut query = self.get_stream_ids_by_time_query();
        query.set_page_size(DEFAULT_PAGE_SIZE);

        let result = self
            .session
            .query_iter(
                query,
                (
                    &self.keyspace_name,
                    &self.table_name,
                    generation,
                    StreamState::Current as i8,
                ),
            )
            .await?
            .rows_stream::<(StreamID,)>()?
            .map(|r| r.map(|(id,)| vec![id]))
            .try_collect::<Vec<_>>()
            .await?;

        Ok(result)
    }
}

/// The timestamp that `system.cdc_timestamps` lists for a table migrated from vnodes,
/// standing for the vnode-based generations: changes from before the table's next
/// timestamp are in them. Its stream never contains data.
const VNODE_ERA: CqlTimestamp = CqlTimestamp(0);

/// Where the changes of a generation are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    /// The cluster-wide vnode-based generations.
    Vnodes,
    /// The table's own tablet stream sets.
    Tablets,
}

/// What `system.cdc_timestamps` lists for a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableStreams {
    /// Not looked up yet, or not listed by the node asked while the keyspace used tablets
    /// at the start.
    Unknown,
    /// No rows while the keyspace used vnodes at the start, or the lookup was rejected.
    Unlisted,
    /// Only the epoch: the keyspace was migrated to tablets, the switch isn't written yet.
    EpochOnly,
    /// The epoch, then the switch: changes from the switch on are in tablet stream sets.
    Switched(CqlTimestamp),
    /// The first timestamp isn't the epoch: all changes are in tablet stream sets.
    Native(CqlTimestamp),
}

impl TableStreams {
    /// Reads a lookup of the table's timestamps, sorted ascending.
    fn from_lookup(timestamps: &[GenerationTimestamp]) -> TableStreams {
        match timestamps {
            [] => TableStreams::Unlisted,
            [first] if first.timestamp == VNODE_ERA => TableStreams::EpochOnly,
            [first, switch, ..] if first.timestamp == VNODE_ERA => {
                TableStreams::Switched(switch.timestamp)
            }
            [first, ..] => TableStreams::Native(first.timestamp),
        }
    }

    /// Merges a newer lookup, which may come from a node lagging behind an earlier one:
    /// the state only moves forward.
    fn merge(self, seen: TableStreams) -> TableStreams {
        match (self, seen) {
            (TableStreams::Unknown, seen) => seen,
            (TableStreams::Switched(_) | TableStreams::Native(_), _) => self,
            // Read from the vnode-based generations so far, and the epoch was missed:
            // hand over at the first stream set.
            (TableStreams::Unlisted | TableStreams::EpochOnly, TableStreams::Native(first)) => {
                TableStreams::Switched(first)
            }
            (TableStreams::Unlisted, TableStreams::EpochOnly)
            | (TableStreams::Unlisted | TableStreams::EpochOnly, TableStreams::Switched(_)) => seen,
            (TableStreams::Unlisted | TableStreams::EpochOnly, _) => self,
        }
    }
}

/// The server's error, if it rejected the query as invalid (a server without the table)
/// or as unauthorized.
fn rejection(err: &anyhow::Error) -> Option<&DbError> {
    match err.downcast_ref::<ExecutionError>() {
        Some(ExecutionError::LastAttemptError(RequestAttemptError::DbError(
            error @ (DbError::Invalid | DbError::Unauthorized),
            _,
        ))) => Some(error),
        _ => None,
    }
}

/// Tells whether the keyspace of the table uses tablets.
pub(crate) type UsesTablets =
    Box<dyn Fn() -> BoxFuture<'static, anyhow::Result<bool>> + Send + Sync>;

/// Implementation of GenerationFetcher that follows one table across the migration of
/// its keyspace from vnodes to tablets: the vnode-based generations up to the table's
/// switch, then the table's tablet stream sets.
pub(crate) struct HybridGenerationFetcher {
    // `keyspace.table`, for logs.
    table_name: String,
    vnodes: Arc<dyn GenerationFetcher>,
    tablets: Arc<dyn GenerationFetcher>,
    uses_tablets: UsesTablets,
    state: Mutex<HybridState>,
}

struct HybridState {
    table: TableStreams,
    // The source each generation was handed out from.
    sources: HashMap<GenerationTimestamp, Source>,
    // The streams listed when a stream set of the table was handed out.
    streams: HashMap<GenerationTimestamp, Vec<Vec<StreamID>>>,
    // Whether the keyspace used tablets at the first lookup.
    keyspace_used_tablets: Option<bool>,
    warned_unauthorized: bool,
}

impl HybridGenerationFetcher {
    pub(crate) fn new(
        table_name: String,
        vnodes: Arc<dyn GenerationFetcher>,
        tablets: Arc<dyn GenerationFetcher>,
        uses_tablets: UsesTablets,
    ) -> HybridGenerationFetcher {
        HybridGenerationFetcher {
            table_name,
            vnodes,
            tablets,
            uses_tablets,
            state: Mutex::new(HybridState {
                table: TableStreams::Unknown,
                sources: HashMap::new(),
                streams: HashMap::new(),
                keyspace_used_tablets: None,
                warned_unauthorized: false,
            }),
        }
    }

    fn state(&self) -> MutexGuard<'_, HybridState> {
        self.state.lock().unwrap()
    }

    fn fetcher(&self, source: Source) -> &dyn GenerationFetcher {
        match source {
            Source::Vnodes => self.vnodes.as_ref(),
            Source::Tablets => self.tablets.as_ref(),
        }
    }

    async fn keyspace_used_tablets(&self) -> anyhow::Result<bool> {
        if let Some(used) = self.state().keyspace_used_tablets {
            return Ok(used);
        }
        let used = (self.uses_tablets)().await?;
        Ok(*self.state().keyspace_used_tablets.get_or_insert(used))
    }

    /// Looks the table up in `system.cdc_timestamps`. Returns its state and the
    /// timestamps listed, ascending.
    async fn look_up_table(&self) -> anyhow::Result<(TableStreams, Vec<GenerationTimestamp>)> {
        let used_tablets = self.keyspace_used_tablets().await?;
        let (seen, timestamps) = match self.tablets.fetch_all_generations().await {
            Ok(mut timestamps) => {
                timestamps.sort();
                let seen = match TableStreams::from_lookup(&timestamps) {
                    TableStreams::Unlisted if used_tablets => TableStreams::Unknown,
                    seen => seen,
                };
                (seen, timestamps)
            }
            Err(err) => match rejection(&err) {
                Some(DbError::Unauthorized) => {
                    if (self.uses_tablets)().await? {
                        return Err(err.context(format!(
                            "The keyspace of {} uses tablets: reading it needs SELECT on \
                            system.cdc_timestamps and system.cdc_streams",
                            self.table_name
                        )));
                    }
                    if !std::mem::replace(&mut self.state().warned_unauthorized, true) {
                        warn!(
                            "Reading {} from the vnode-based generations: {err}. If its keyspace \
                            is migrated to tablets, it's read no further than the switch to \
                            tablet streams until SELECT on system.cdc_timestamps and \
                            system.cdc_streams is granted.",
                            self.table_name
                        );
                    }
                    (TableStreams::Unlisted, Vec::new())
                }
                Some(_) => {
                    debug!(
                        "Reading {} from the vnode-based generations, the server rejected the lookup of its tablet streams: {err}",
                        self.table_name
                    );
                    (TableStreams::Unlisted, Vec::new())
                }
                None => return Err(err),
            },
        };

        let mut state = self.state();
        let table = state.table.merge(seen);
        if table != state.table {
            info!(
                "CDC streams of {} changed from {:?} to {:?}",
                self.table_name, state.table, table
            );
            state.table = table;
        }
        Ok((table, timestamps))
    }

    fn source_of(&self, generation: &GenerationTimestamp) -> Source {
        let state = self.state();
        if let Some(source) = state.sources.get(generation) {
            return *source;
        }
        match state.table {
            TableStreams::Native(_) => Source::Tablets,
            TableStreams::Switched(switch) if generation.timestamp >= switch => Source::Tablets,
            _ => Source::Vnodes,
        }
    }

    /// Hands a generation out, to be read from `source`. A stream set of the table is
    /// handed out with the streams listed now, and only once they are listed, unless the
    /// stream GC dropped it: returns `None` until then.
    async fn hand_out(
        &self,
        generation: GenerationTimestamp,
        source: Source,
    ) -> anyhow::Result<Option<GenerationTimestamp>> {
        let listed = self.state().streams.contains_key(&generation);
        let streams = match source {
            Source::Vnodes => None,
            Source::Tablets if listed => None,
            Source::Tablets => {
                let streams = self.tablets.fetch_stream_ids(&generation).await?;
                if !streams.is_empty() {
                    Some(streams)
                } else if self.dropped(&generation).await? {
                    warn!(
                        "The stream set of {} at {generation} was dropped by the stream GC, its changes are past the CDC TTL",
                        self.table_name
                    );
                    None
                } else {
                    debug!(
                        "The streams of {} at {generation} aren't listed yet",
                        self.table_name
                    );
                    return Ok(None);
                }
            }
        };

        let mut state = self.state();
        state.sources.insert(generation.clone(), source);
        if let Some(streams) = streams {
            state.streams.insert(generation.clone(), streams);
        }
        Ok(Some(generation))
    }

    /// Whether the stream GC dropped a stream set of the table: a later one is listed, but
    /// not this one.
    async fn dropped(&self, generation: &GenerationTimestamp) -> anyhow::Result<bool> {
        let (_, timestamps) = self.look_up_table().await?;
        Ok(!timestamps.contains(generation)
            && timestamps.last().is_some_and(|last| last > generation))
    }

    async fn fetch_next_from_tablets(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Option<(GenerationTimestamp, Source)>> {
        Ok(self
            .tablets
            .fetch_next_generation(generation)
            .await?
            .map(|next| (next, Source::Tablets)))
    }

    /// The generation after a vnode-based generation: the next vnode-based generation,
    /// unless the switch comes first.
    async fn fetch_next_from_vnodes(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Option<(GenerationTimestamp, Source)>> {
        let cached = self.state().table;
        let switch = match cached {
            TableStreams::Switched(switch) => switch,
            TableStreams::Native(_) => return self.fetch_next_from_tablets(generation).await,
            _ => {
                let next = self.vnodes.fetch_next_generation(generation).await?;
                match self.look_up_table().await?.0 {
                    TableStreams::Switched(switch) => switch,
                    TableStreams::Native(_) => {
                        return self.fetch_next_from_tablets(generation).await;
                    }
                    _ => return Ok(next.map(|next| (next, Source::Vnodes))),
                }
            }
        };

        let next = self.vnodes.fetch_next_generation(generation).await?;
        Ok(Some(match next {
            Some(next) if next.timestamp < switch => (next, Source::Vnodes),
            _ => {
                if generation.timestamp >= switch {
                    warn!(
                        "The vnode-based generation {generation} of {} doesn't start before the switch to tablet streams at {}; reading the tablet streams from the switch",
                        self.table_name, switch.0
                    );
                }
                (GenerationTimestamp { timestamp: switch }, Source::Tablets)
            }
        }))
    }
}

#[async_trait]
impl GenerationFetcher for HybridGenerationFetcher {
    // Newest first, like the tables.
    async fn fetch_all_generations(&self) -> anyhow::Result<Vec<GenerationTimestamp>> {
        let (table, table_timestamps) = self.look_up_table().await?;
        let mut generations: Vec<(GenerationTimestamp, Source)> = match table {
            TableStreams::Native(_) => table_timestamps
                .into_iter()
                .map(|generation| (generation, Source::Tablets))
                .collect(),
            TableStreams::Switched(switch) => self
                .vnodes
                .fetch_all_generations()
                .await?
                .into_iter()
                .filter(|generation| generation.timestamp < switch)
                .map(|generation| (generation, Source::Vnodes))
                .chain(
                    table_timestamps
                        .into_iter()
                        .filter(|generation| generation.timestamp >= switch)
                        .map(|generation| (generation, Source::Tablets)),
                )
                .collect(),
            TableStreams::Unknown => Vec::new(),
            TableStreams::Unlisted | TableStreams::EpochOnly => self
                .vnodes
                .fetch_all_generations()
                .await?
                .into_iter()
                .map(|generation| (generation, Source::Vnodes))
                .collect(),
        };
        generations.sort_by(|a, b| b.0.cmp(&a.0));

        let mut state = self.state();
        Ok(generations
            .into_iter()
            .map(|(generation, source)| {
                state.sources.entry(generation.clone()).or_insert(source);
                generation
            })
            .collect())
    }

    async fn get_latest_generation(&self, sleep_interval: time::Duration) -> GenerationTimestamp {
        loop {
            match self.fetch_all_generations().await {
                Ok(generations) => {
                    if let Some(generation) = generations.into_iter().next_back() {
                        let source = self.source_of(&generation);
                        match self.hand_out(generation, source).await {
                            Ok(Some(generation)) => break generation,
                            Ok(None) => {}
                            Err(err) => warn!("Failed to fetch the streams of a generation: {err}"),
                        }
                    }
                }
                Err(err) => warn!("Failed to fetch all generations: {err}"),
            }
            sleep(sleep_interval).await
        }
    }

    async fn fetch_generation_by_timestamp(
        &self,
        time: &CqlTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>> {
        let (table, _) = self.look_up_table().await?;
        let (generation, source) = match table {
            TableStreams::Unknown => {
                return Err(anyhow::anyhow!(
                    "{} isn't listed in system.cdc_timestamps yet",
                    self.table_name
                ));
            }
            TableStreams::Native(_) => (
                self.tablets.fetch_generation_by_timestamp(time).await?,
                Source::Tablets,
            ),
            TableStreams::Switched(switch) if *time >= switch => {
                let generation = self
                    .tablets
                    .fetch_generation_by_timestamp(time)
                    .await?
                    .filter(|generation| generation.timestamp >= switch)
                    .unwrap_or(GenerationTimestamp { timestamp: switch });
                (Some(generation), Source::Tablets)
            }
            _ => (
                self.vnodes.fetch_generation_by_timestamp(time).await?,
                Source::Vnodes,
            ),
        };

        let Some(generation) = generation else {
            return Ok(None);
        };
        match self.hand_out(generation.clone(), source).await? {
            Some(generation) => Ok(Some(generation)),
            None => Err(anyhow::anyhow!(
                "The streams of {} at {generation} aren't listed yet",
                self.table_name
            )),
        }
    }

    async fn fetch_next_generation(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Option<GenerationTimestamp>> {
        let next = match self.source_of(generation) {
            Source::Vnodes => self.fetch_next_from_vnodes(generation).await?,
            Source::Tablets => self.fetch_next_from_tablets(generation).await?,
        };

        match next {
            Some((next, source)) => self.hand_out(next, source).await,
            None => Ok(None),
        }
    }

    async fn fetch_stream_ids(
        &self,
        generation: &GenerationTimestamp,
    ) -> anyhow::Result<Vec<Vec<StreamID>>> {
        let source = self.source_of(generation);
        let listed = {
            let mut state = self.state();
            if source == Source::Tablets {
                state.streams.retain(|listed, _| listed >= generation);
            }
            state.streams.get(generation).cloned()
        };
        match listed {
            Some(streams) => Ok(streams),
            None => self.fetcher(source).fetch_stream_ids(generation).await,
        }
    }
}

/// Whether the keyspace uses tablets, by `system_schema.scylla_keyspaces`. A server
/// without that table doesn't support tablets.
async fn keyspace_uses_tablets(session: &Session, keyspace: &str) -> anyhow::Result<bool> {
    let statement = make_idempotent_statement(
        "SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = ?"
            .to_owned(),
    );

    let result = match session.query_unpaged(statement, (keyspace,)).await {
        Ok(result) => result,
        Err(err) => {
            let err = anyhow::Error::new(err);
            return match rejection(&err) {
                Some(DbError::Invalid) => Ok(false),
                _ => Err(err),
            };
        }
    };
    Ok(result
        .into_rows_result()?
        .maybe_first_row::<(Option<i32>,)>()?
        .is_some_and(|(initial_tablets,)| initial_tablets.is_some()))
}

// Returns current cluster size in case of a success.
async fn get_cluster_size(session: &Session) -> anyhow::Result<usize> {
    // We are using default consistency here since the system keyspace is special and
    // the coordinator which handles the query will only read local data
    // and will not contact other nodes, so the query will work with any cluster size larger than 0.
    let statement = make_idempotent_statement("SELECT COUNT(*) FROM system.peers".to_owned());

    let (peers_num,) = session
        .query_unpaged(statement, &[])
        .await?
        .into_rows_result()?
        .first_row::<(i64,)>()?;

    // Query returns a number of peers in a cluster, so we need to add 1 to count current node.
    Ok(peers_num as usize + 1)
}

// Choose appropriate consistency level depending on the cluster size.
async fn select_consistency(session: &Session, query: &mut Statement) -> anyhow::Result<()> {
    query.set_consistency(match get_cluster_size(session).await? {
        1 => Consistency::One,
        _ => Consistency::Quorum,
    });
    Ok(())
}

async fn new_distributed_system_query(
    stmt: String,
    session: &Session,
) -> anyhow::Result<Statement> {
    let mut query = Statement::new(stmt);
    select_consistency(session, &mut query).await?;

    Ok(query)
}

pub fn get_generation_fetcher(
    session: &Arc<scylla::client::session::Session>,
    keyspace: &str,
    table_name: &str,
) -> Arc<dyn GenerationFetcher> {
    let probe_session = Arc::clone(session);
    let probe_keyspace = keyspace.to_string();
    let uses_tablets: UsesTablets = Box::new(move || {
        let session = Arc::clone(&probe_session);
        let keyspace = probe_keyspace.clone();
        async move { keyspace_uses_tablets(&session, &keyspace).await }.boxed()
    });
    Arc::new(HybridGenerationFetcher::new(
        format!("{keyspace}.{table_name}"),
        Arc::new(VnodeGenerationFetcher::new(session)),
        Arc::new(TabletsGenerationFetcher::new(
            session,
            keyspace.to_string(),
            table_name.to_string(),
        )),
        uses_tablets,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time;

    use scylla::value::CqlTimestamp;

    use rstest::rstest;
    use scylla_cdc_test_utils::prepare_db;

    use super::*;

    const GENERATION_NEW_MILLISECONDS: i64 = 1635882326384;
    const GENERATION_OLD_MILLISECONDS: i64 = 1635882224341;
    const TEST_STREAM_1: &str = "0x7fb9f781956cea08c651295720000001";
    const TEST_STREAM_2: &str = "0x7fc0000000000000c298b9f168000001";

    mod vnode_tests {
        use super::*;
        use scylla::value;

        const TEST_STREAM_TABLE: &str = "cdc_streams_descriptions_v2";
        const TEST_GENERATION_TABLE: &str = "cdc_generation_timestamps";

        impl VnodeGenerationFetcher {
            // Constructor intended for testing purposes.
            fn test_new(session: &Arc<Session>) -> VnodeGenerationFetcher {
                VnodeGenerationFetcher {
                    streams_table_name: TEST_STREAM_TABLE.to_string(),
                    generations_table_name: TEST_GENERATION_TABLE.to_string(),
                    session: Arc::clone(session),
                }
            }
        }

        // Constructs mock table with the same schema as the original one's.
        fn construct_generation_table_query() -> String {
            format!(
                "
    CREATE TABLE IF NOT EXISTS {TEST_GENERATION_TABLE}(
    key text,
    time timestamp,
    expired timestamp,
    PRIMARY KEY (key, time)
) WITH CLUSTERING ORDER BY (time DESC);"
            )
        }

        // Constructs mock table with the same schema as the original one's.
        fn construct_stream_table_query() -> String {
            format!(
                "
    CREATE TABLE IF NOT EXISTS {TEST_STREAM_TABLE} (
    time timestamp,
    range_end bigint,
    streams frozen<set<blob>>,
    PRIMARY KEY (time, range_end)
) WITH CLUSTERING ORDER BY (range_end ASC);",
            )
        }

        pub(super) async fn insert_generation_timestamp(session: &Session, generation: i64) {
            let query = new_distributed_system_query(
            format!(
                "INSERT INTO {TEST_GENERATION_TABLE} (key, time, expired) VALUES ('timestamps', ?, NULL);",
            ),
            session,
        )
        .await
        .unwrap();

            session
                .query_unpaged(query, (value::CqlTimestamp(generation),))
                .await
                .unwrap();
        }

        // Populate test tables with given data.
        async fn populate_test_db(session: &Session) {
            let stream_generation = value::CqlTimestamp(GENERATION_NEW_MILLISECONDS);

            for generation in &[GENERATION_NEW_MILLISECONDS, GENERATION_OLD_MILLISECONDS] {
                insert_generation_timestamp(session, *generation).await;
            }

            let query = new_distributed_system_query(
            format!(
                "INSERT INTO {TEST_STREAM_TABLE}(time, range_end, streams) VALUES (?, -1, {{{TEST_STREAM_1}, {TEST_STREAM_2}}});"
            ),
            session,
            )
            .await
            .unwrap();

            session
                .query_unpaged(query, (stream_generation,))
                .await
                .unwrap();
        }

        // Create setup for tests.
        pub(super) async fn setup() -> anyhow::Result<VnodeGenerationFetcher> {
            let session = prepare_db(
                &[
                    construct_generation_table_query(),
                    construct_stream_table_query(),
                ],
                1,
                false,
            )
            .await?
            .0;
            populate_test_db(&session).await;

            let generation_fetcher = VnodeGenerationFetcher::test_new(&session);

            Ok(generation_fetcher)
        }
    }

    mod tablets_tests {
        use super::*;
        use scylla::value;

        const TEST_KEYSPACE: &str = "test_tablets_ks";
        const TEST_TABLE: &str = "test_tablets_table";

        impl TabletsGenerationFetcher {
            // Constructor intended for testing purposes.
            fn test_new(
                session: &Arc<Session>,
                keyspace: &str,
                table: &str,
            ) -> TabletsGenerationFetcher {
                TabletsGenerationFetcher {
                    timestamps_table_name: "cdc_timestamps".to_string(),
                    streams_table_name: "cdc_streams".to_string(),
                    keyspace_name: keyspace.to_string(),
                    table_name: table.to_string(),
                    session: Arc::clone(session),
                }
            }
        }

        pub(super) async fn insert_generation_timestamp(session: &Session, timestamp: i64) {
            let query = new_distributed_system_query(
                "INSERT INTO cdc_timestamps (keyspace_name, table_name, timestamp) VALUES (?, ?, ?);".to_string(), session)
                .await
                .unwrap();

            session
                .query_unpaged(
                    query,
                    (TEST_KEYSPACE, TEST_TABLE, value::CqlTimestamp(timestamp)),
                )
                .await
                .unwrap();
        }

        // TabletsGenerationFetcher tests
        pub(super) async fn setup() -> anyhow::Result<TabletsGenerationFetcher> {
            let session = Arc::new(prepare_db(&[], 1, false).await?.0);
            // Create CDC tables for tablets in the current keyspace
            session
                .query_unpaged(
                    "CREATE TABLE IF NOT EXISTS cdc_timestamps (
                keyspace_name text,
                table_name text,
                timestamp timestamp,
                PRIMARY KEY ((keyspace_name, table_name), timestamp)
            ) WITH CLUSTERING ORDER BY (timestamp DESC);",
                    &[],
                )
                .await?;
            session
                .query_unpaged(
                    "CREATE TABLE IF NOT EXISTS cdc_streams (
                keyspace_name text,
                table_name text,
                timestamp timestamp,
                stream_state tinyint,
                stream_id blob,
                PRIMARY KEY ((keyspace_name, table_name), timestamp, stream_state, stream_id)
            ) WITH CLUSTERING ORDER BY (timestamp ASC, stream_state ASC, stream_id ASC);",
                    &[],
                )
                .await?;

            // Insert generations
            for ts in &[GENERATION_NEW_MILLISECONDS, GENERATION_OLD_MILLISECONDS] {
                insert_generation_timestamp(&session, *ts).await;
            }

            // Insert streams
            for sid in &[TEST_STREAM_1, TEST_STREAM_2] {
                let stream_id = hex::decode(sid.strip_prefix("0x").unwrap()).unwrap();
                let query = new_distributed_system_query(
                    "INSERT INTO cdc_streams (keyspace_name, table_name, timestamp, stream_state, stream_id) VALUES (?, ?, ?, ?, ?);".to_string(),
                    &session,
                )
                .await
                .unwrap();

                for st in &[StreamState::Current, StreamState::Opened] {
                    session
                        .query_unpaged(
                            query.clone(),
                            (
                                TEST_KEYSPACE,
                                TEST_TABLE,
                                value::CqlTimestamp(GENERATION_NEW_MILLISECONDS),
                                *st as i8,
                                stream_id.clone(),
                            ),
                        )
                        .await
                        .unwrap();
                }
            }

            Ok(TabletsGenerationFetcher::test_new(
                &session,
                TEST_KEYSPACE,
                TEST_TABLE,
            ))
        }
    }

    // helper function to setup and get appropriate GenerationFetcher and Session for tests
    async fn setup(
        tablets_enabled: bool,
    ) -> anyhow::Result<(Arc<dyn GenerationFetcher>, Arc<Session>)> {
        if tablets_enabled {
            let fetcher = tablets_tests::setup().await?;
            let session = Arc::clone(&fetcher.session);
            let fetcher_arc: Arc<dyn GenerationFetcher> = Arc::new(fetcher);
            Ok((fetcher_arc, session))
        } else {
            let fetcher = vnode_tests::setup().await?;
            let session = Arc::clone(&fetcher.session);
            let fetcher_arc: Arc<dyn GenerationFetcher> = Arc::new(fetcher);
            Ok((fetcher_arc, session))
        }
    }

    // helper function to insert a new generation
    async fn insert_generation_timestamp(
        session: &Session,
        tablets_enabled: bool,
        generation: i64,
    ) {
        if tablets_enabled {
            tablets_tests::insert_generation_timestamp(session, generation).await;
        } else {
            vnode_tests::insert_generation_timestamp(session, generation).await;
        }
    }

    #[rstest]
    #[case::vnodes(false)]
    #[case::tablets(true)]
    #[tokio::test]
    async fn test_fetch_all_generations(#[case] tablets_enabled: bool) {
        let fetcher = setup(tablets_enabled).await.unwrap().0;

        let correct_generations = vec![
            GenerationTimestamp {
                timestamp: CqlTimestamp(GENERATION_NEW_MILLISECONDS),
            },
            GenerationTimestamp {
                timestamp: CqlTimestamp(GENERATION_OLD_MILLISECONDS),
            },
        ];

        let generations = fetcher.fetch_all_generations().await.unwrap();

        assert_eq!(generations, correct_generations);
    }

    #[rstest]
    #[case::vnodes(false)]
    #[case::tablets(true)]
    #[tokio::test]
    async fn test_get_generation_by_timestamp(#[case] tablets_enabled: bool) {
        let fetcher = setup(tablets_enabled).await.unwrap().0;

        // Input.
        let timestamps_ms = [
            GENERATION_OLD_MILLISECONDS - 1,
            GENERATION_OLD_MILLISECONDS,
            (GENERATION_NEW_MILLISECONDS + GENERATION_OLD_MILLISECONDS) / 2,
            GENERATION_NEW_MILLISECONDS,
            GENERATION_NEW_MILLISECONDS + 1,
        ];
        // Expected output.
        let correct_generations = [
            None,
            Some(GENERATION_OLD_MILLISECONDS),
            Some(GENERATION_OLD_MILLISECONDS),
            Some(GENERATION_NEW_MILLISECONDS),
            Some(GENERATION_NEW_MILLISECONDS),
        ];

        assert_eq!(
            timestamps_ms.len(),
            correct_generations.len(),
            "These two vectors should have the same length."
        );

        for i in 0..timestamps_ms.len() {
            let timestamp = CqlTimestamp(timestamps_ms[i]);

            let generations = fetcher
                .fetch_generation_by_timestamp(&timestamp)
                .await
                .unwrap();

            assert_eq!(
                generations,
                correct_generations[i].map(|gen_ms| GenerationTimestamp {
                    timestamp: CqlTimestamp(gen_ms)
                }),
            );
        }
    }

    #[rstest]
    #[case::vnodes(false)]
    #[case::tablets(true)]
    #[tokio::test]
    async fn test_get_next_generation(#[case] tablets_enabled: bool) {
        let fetcher = setup(tablets_enabled).await.unwrap().0;

        let generations = fetcher.fetch_all_generations().await.unwrap();

        let gen_new_next = fetcher
            .fetch_next_generation(&generations[0])
            .await
            .unwrap();
        assert!(gen_new_next.is_none());

        let gen_old_next = fetcher
            .fetch_next_generation(&generations[1])
            .await
            .unwrap();
        assert_eq!(
            gen_old_next.unwrap(),
            GenerationTimestamp {
                timestamp: CqlTimestamp(GENERATION_NEW_MILLISECONDS)
            }
        );
    }

    #[rstest]
    #[case::vnodes(false)]
    #[case::tablets(true)]
    #[tokio::test]
    async fn test_get_next_generation_correct_order(#[case] tablets_enabled: bool) {
        let fetcher = setup(tablets_enabled).await.unwrap().0;

        let gen_before_all_others = GenerationTimestamp {
            timestamp: CqlTimestamp(GENERATION_OLD_MILLISECONDS - 1),
        };
        let first_gen = GenerationTimestamp {
            timestamp: CqlTimestamp(GENERATION_OLD_MILLISECONDS),
        };
        let gen_before_others_next = fetcher
            .fetch_next_generation(&gen_before_all_others)
            .await
            .unwrap();
        assert_eq!(gen_before_others_next.unwrap(), first_gen);
    }

    #[rstest]
    #[case::vnodes(false)]
    #[case::tablets(true)]
    #[tokio::test]
    async fn test_do_get_stream_ids(#[case] tablets_enabled: bool) {
        let fetcher = setup(tablets_enabled).await.unwrap().0;

        let generation = GenerationTimestamp {
            timestamp: CqlTimestamp(GENERATION_NEW_MILLISECONDS),
        };

        let stream_ids = fetcher.fetch_stream_ids(&generation).await.unwrap();

        let stream1 =
            StreamID::new(hex::decode(TEST_STREAM_1.strip_prefix("0x").unwrap()).unwrap());
        let stream2 =
            StreamID::new(hex::decode(TEST_STREAM_2.strip_prefix("0x").unwrap()).unwrap());

        if tablets_enabled {
            assert_eq!(stream_ids, vec![[stream1], [stream2]]);
        } else {
            assert_eq!(stream_ids, vec![vec![stream1, stream2]]);
        }
    }

    #[rstest]
    #[case::vnodes(false)]
    #[case::tablets(true)]
    #[tokio::test]
    async fn test_get_generations_continuously(#[case] tablets_enabled: bool) {
        let (fetcher, session) = setup(tablets_enabled).await.unwrap();

        let (mut generation_receiver, _future) = fetcher
            .fetch_generations_continuously(
                CqlTimestamp(GENERATION_OLD_MILLISECONDS - 1),
                time::Duration::from_millis(100),
            )
            .await
            .unwrap();

        let first_gen = GenerationTimestamp {
            timestamp: CqlTimestamp(GENERATION_OLD_MILLISECONDS),
        };

        let next_gen = GenerationTimestamp {
            timestamp: CqlTimestamp(GENERATION_NEW_MILLISECONDS),
        };

        let generation = generation_receiver.recv().await.unwrap();
        assert_eq!(generation, first_gen);

        let generation = generation_receiver.recv().await.unwrap();
        assert_eq!(generation, next_gen);

        let new_gen = GenerationTimestamp {
            timestamp: CqlTimestamp(GENERATION_NEW_MILLISECONDS + 100),
        };

        insert_generation_timestamp(&session, tablets_enabled, GENERATION_NEW_MILLISECONDS + 100)
            .await;

        let generation = generation_receiver.recv().await.unwrap();
        assert_eq!(generation, new_gen);
    }
}
