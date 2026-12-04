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

    /// Whether a vnode-based generation starts at `time`. A rejected query counts as no.
    async fn starts_vnode_generation(&self, time: &CqlTimestamp) -> anyhow::Result<bool> {
        match self.vnodes.fetch_generation_by_timestamp(time).await {
            Ok(generation) => {
                Ok(generation.is_some_and(|generation| generation.timestamp == *time))
            }
            Err(err) if rejection(&err).is_some() => Ok(false),
            Err(err) => Err(err),
        }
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
                let in_force = self
                    .tablets
                    .fetch_generation_by_timestamp(time)
                    .await?
                    .filter(|generation| generation.timestamp >= switch)
                    .unwrap_or(GenerationTimestamp { timestamp: switch });
                let generation = if in_force.timestamp != switch
                    && in_force.timestamp != *time
                    && self.starts_vnode_generation(time).await?
                {
                    GenerationTimestamp { timestamp: switch }
                } else {
                    in_force
                };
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

/// In-memory generations, standing in for the vnode-based generations or for a table's
/// tablet stream sets in tests that run without a server.
#[cfg(test)]
pub(crate) mod fake {
    use std::collections::BTreeMap;
    use std::ops::Bound;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use async_trait::async_trait;
    use futures::FutureExt;
    use scylla::errors::DbError;
    use scylla::errors::ExecutionError;
    use scylla::errors::RequestAttemptError;
    use scylla::value::CqlTimestamp;

    use super::GenerationFetcher;
    use super::UsesTablets;
    use crate::cdc_types::GenerationTimestamp;
    use crate::cdc_types::StreamID;

    pub(crate) type StreamSet = (i64, Vec<Vec<StreamID>>);

    #[derive(Default)]
    pub(crate) struct FakeFetcher {
        generations: Mutex<BTreeMap<i64, Vec<Vec<StreamID>>>>,
        error: Mutex<Option<fn() -> anyhow::Error>>,
        on_call: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
        calls: AtomicUsize,
    }

    impl FakeFetcher {
        pub(crate) fn new(generations: &[StreamSet]) -> FakeFetcher {
            let fetcher = FakeFetcher::default();
            fetcher.set(generations);
            fetcher
        }

        /// Replaces all generations.
        pub(crate) fn set(&self, generations: &[StreamSet]) {
            *self.generations.lock().unwrap() = generations.iter().cloned().collect();
        }

        pub(crate) fn add(&self, (timestamp, streams): StreamSet) {
            self.generations.lock().unwrap().insert(timestamp, streams);
        }

        /// Makes every call fail with the given error, or succeed again.
        pub(crate) fn fail_with(&self, error: Option<fn() -> anyhow::Error>) {
            *self.error.lock().unwrap() = error;
        }

        /// Runs `hook` at every call, before answering it.
        pub(crate) fn on_call(&self, hook: impl Fn() + Send + Sync + 'static) {
            *self.on_call.lock().unwrap() = Some(Box::new(hook));
        }

        /// The number of calls so far.
        pub(crate) fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn answer<T>(
            &self,
            f: impl FnOnce(&BTreeMap<i64, Vec<Vec<StreamID>>>) -> T,
        ) -> anyhow::Result<T> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(hook) = &*self.on_call.lock().unwrap() {
                hook();
            }
            if let Some(error) = *self.error.lock().unwrap() {
                return Err(error());
            }
            Ok(f(&self.generations.lock().unwrap()))
        }
    }

    fn generation(timestamp: &i64) -> GenerationTimestamp {
        GenerationTimestamp {
            timestamp: CqlTimestamp(*timestamp),
        }
    }

    #[async_trait]
    impl GenerationFetcher for FakeFetcher {
        async fn fetch_all_generations(&self) -> anyhow::Result<Vec<GenerationTimestamp>> {
            self.answer(|generations| generations.keys().rev().map(generation).collect())
        }

        async fn fetch_generation_by_timestamp(
            &self,
            time: &CqlTimestamp,
        ) -> anyhow::Result<Option<GenerationTimestamp>> {
            self.answer(|generations| {
                generations
                    .range(..=time.0)
                    .next_back()
                    .map(|(t, _)| generation(t))
            })
        }

        async fn fetch_next_generation(
            &self,
            current: &GenerationTimestamp,
        ) -> anyhow::Result<Option<GenerationTimestamp>> {
            self.answer(|generations| {
                generations
                    .range((Bound::Excluded(current.timestamp.0), Bound::Unbounded))
                    .next()
                    .map(|(t, _)| generation(t))
            })
        }

        async fn fetch_stream_ids(
            &self,
            current: &GenerationTimestamp,
        ) -> anyhow::Result<Vec<Vec<StreamID>>> {
            self.answer(|generations| {
                generations
                    .get(&current.timestamp.0)
                    .cloned()
                    .unwrap_or_default()
            })
        }
    }

    /// Answers whether the keyspace uses tablets from `uses_tablets`.
    pub(crate) fn keyspace_uses(uses_tablets: &Arc<AtomicBool>) -> UsesTablets {
        let uses_tablets = Arc::clone(uses_tablets);
        Box::new(move || {
            let answer = uses_tablets.load(Ordering::SeqCst);
            async move { Ok(answer) }.boxed()
        })
    }

    /// What a server without `system.cdc_timestamps` answers.
    pub(crate) fn unconfigured_table() -> anyhow::Error {
        anyhow::Error::new(ExecutionError::LastAttemptError(
            RequestAttemptError::DbError(
                DbError::Invalid,
                "unconfigured table cdc_timestamps".to_string(),
            ),
        ))
    }

    /// What a role without SELECT on `system.cdc_timestamps` gets.
    pub(crate) fn unauthorized() -> anyhow::Error {
        anyhow::Error::new(ExecutionError::LastAttemptError(
            RequestAttemptError::DbError(
                DbError::Unauthorized,
                "User u has no SELECT permission on <table system.cdc_timestamps> or any of its parents".to_string(),
            ),
        ))
    }

    pub(crate) fn timeout() -> anyhow::Error {
        anyhow::Error::new(ExecutionError::RequestTimeout(Duration::from_secs(10)))
    }

    pub(crate) fn stream(id: u8) -> StreamID {
        StreamID::new(vec![id; 16])
    }

    /// The vnode streams set of a migrated table: listed at the epoch, never contains data.
    pub(crate) const EPOCH: i64 = 0;
    // A vnode-based generation in force before the migration.
    pub(crate) const V1: i64 = 1_000;
    // A vnode-based generation created after the finalization, before the switch.
    pub(crate) const V2: i64 = 3_000;
    pub(crate) const SWITCH: i64 = 5_000;
    // A vnode-based generation created after the switch, by another keyspace's topology change.
    pub(crate) const V3: i64 = 6_000;
    // The table's stream set after a tablet resize.
    pub(crate) const RESIZE: i64 = 7_000;
    // A vnode-based generation created after the resize.
    pub(crate) const V4: i64 = 8_000;

    /// A vnode-based generation; each group of streams is read by one reader.
    pub(crate) fn vnode_generation(timestamp: i64) -> StreamSet {
        let groups: &[&[u8]] = match timestamp {
            V1 => &[&[0x11, 0x12], &[0x13]],
            V2 => &[&[0x21], &[0x22, 0x23]],
            V3 => &[&[0x31, 0x32]],
            V4 => &[&[0x41]],
            _ => unreachable!("no vnode-based generation at {timestamp}"),
        };
        let groups = groups
            .iter()
            .map(|ids| ids.iter().copied().map(stream).collect())
            .collect();
        (timestamp, groups)
    }

    /// A stream set of the table; each stream is read by its own reader.
    pub(crate) fn tablet_stream_set(timestamp: i64) -> StreamSet {
        let ids: &[u8] = match timestamp {
            EPOCH => &[0xee],
            SWITCH => &[0x51, 0x52],
            RESIZE => &[0x71, 0x72, 0x73],
            _ => unreachable!("no stream set at {timestamp}"),
        };
        (timestamp, ids.iter().map(|id| vec![stream(*id)]).collect())
    }
}

#[cfg(test)]
mod hybrid_tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use scylla::value::CqlTimestamp;

    use super::fake::*;
    use super::*;

    fn at(timestamp: i64) -> GenerationTimestamp {
        GenerationTimestamp {
            timestamp: CqlTimestamp(timestamp),
        }
    }

    struct Fixture {
        vnodes: Arc<FakeFetcher>,
        tablets: Arc<FakeFetcher>,
        uses_tablets: Arc<AtomicBool>,
        // Times the keyspace's use of tablets was asked.
        asked: Arc<AtomicUsize>,
        hybrid: Arc<HybridGenerationFetcher>,
    }

    fn fixture(vnode_generations: &[i64], table_stream_sets: &[i64]) -> Fixture {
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
        let uses_tablets = Arc::new(AtomicBool::new(false));
        let asked = Arc::new(AtomicUsize::new(0));
        let answer = keyspace_uses(&uses_tablets);
        let counter = Arc::clone(&asked);
        let hybrid = Arc::new(HybridGenerationFetcher::new(
            "ks.t".to_string(),
            vnodes.clone(),
            tablets.clone(),
            Box::new(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                answer()
            }),
        ));
        Fixture {
            vnodes,
            tablets,
            uses_tablets,
            asked,
            hybrid,
        }
    }

    impl Fixture {
        fn list(&self, table_stream_sets: &[i64]) {
            self.tablets.set(
                &table_stream_sets
                    .iter()
                    .map(|t| tablet_stream_set(*t))
                    .collect::<Vec<_>>(),
            );
        }

        async fn by_timestamp(&self, timestamp: i64) -> Option<i64> {
            self.hybrid
                .fetch_generation_by_timestamp(&CqlTimestamp(timestamp))
                .await
                .unwrap()
                .map(|g| g.timestamp.0)
        }

        async fn next(&self, generation: i64) -> Option<i64> {
            self.hybrid
                .fetch_next_generation(&at(generation))
                .await
                .unwrap()
                .map(|g| g.timestamp.0)
        }

        async fn streams(&self, generation: i64) -> Vec<Vec<StreamID>> {
            self.hybrid.fetch_stream_ids(&at(generation)).await.unwrap()
        }
    }

    #[test]
    fn table_lookup_only_moves_forward() {
        use TableStreams::*;
        let (s, f) = (CqlTimestamp(SWITCH), CqlTimestamp(RESIZE));
        let cases = [
            (Unknown, Unlisted, Unlisted),
            (Unknown, EpochOnly, EpochOnly),
            (Unknown, Switched(s), Switched(s)),
            (Unknown, Native(f), Native(f)),
            (Unlisted, Unlisted, Unlisted),
            (Unlisted, EpochOnly, EpochOnly),
            (Unlisted, Switched(s), Switched(s)),
            (Unlisted, Native(f), Switched(f)),
            (EpochOnly, Unlisted, EpochOnly),
            (EpochOnly, EpochOnly, EpochOnly),
            (EpochOnly, Switched(s), Switched(s)),
            (EpochOnly, Native(f), Switched(f)),
            (Switched(s), Unlisted, Switched(s)),
            (Switched(s), EpochOnly, Switched(s)),
            (Switched(s), Native(f), Switched(s)),
            (Native(f), Unlisted, Native(f)),
            (Native(f), EpochOnly, Native(f)),
            (Unknown, Unknown, Unknown),
            (Unlisted, Unknown, Unlisted),
            (EpochOnly, Unknown, EpochOnly),
            (Switched(s), Unknown, Switched(s)),
            (Native(f), Unknown, Native(f)),
        ];
        for (before, seen, after) in cases {
            assert_eq!(before.merge(seen), after, "{before:?} + {seen:?}");
        }

        assert_eq!(TableStreams::from_lookup(&[]), Unlisted);
        assert_eq!(TableStreams::from_lookup(&[at(EPOCH)]), EpochOnly);
        assert_eq!(
            TableStreams::from_lookup(&[at(EPOCH), at(SWITCH), at(RESIZE)]),
            Switched(s)
        );
        assert_eq!(TableStreams::from_lookup(&[at(RESIZE)]), Native(f));
    }

    #[tokio::test]
    async fn unlisted_table_is_read_from_vnode_generations() {
        let f = fixture(&[V1, V2], &[]);

        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.streams(V1).await, vnode_generation(V1).1);
        assert_eq!(f.next(V1).await, Some(V2));
        assert_eq!(f.streams(V2).await, vnode_generation(V2).1);
        assert_eq!(f.next(V2).await, None);
    }

    // The node asked lags behind the creation of the table.
    #[tokio::test]
    async fn unlisted_table_of_a_tablets_keyspace_waits_to_be_listed() {
        let f = fixture(&[V1], &[]);
        f.uses_tablets.store(true, Ordering::SeqCst);

        let time = CqlTimestamp(RESIZE + 1);
        assert!(f.hybrid.fetch_generation_by_timestamp(&time).await.is_err());
        assert!(f.hybrid.fetch_all_generations().await.unwrap().is_empty());

        f.list(&[RESIZE]);
        assert_eq!(f.by_timestamp(RESIZE + 1).await, Some(RESIZE));
        assert_eq!(f.streams(RESIZE).await, tablet_stream_set(RESIZE).1);
        assert_eq!(f.vnodes.calls(), 0);
    }

    // The keyspace is migrated after the start, and the node asked lags behind the finalization.
    #[tokio::test]
    async fn unlisted_table_of_a_keyspace_on_vnodes_at_the_start_is_read_from_vnode_generations() {
        let f = fixture(&[V1, V2], &[]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));

        f.uses_tablets.store(true, Ordering::SeqCst);
        assert_eq!(f.next(V1).await, Some(V2));
        assert_eq!(f.next(V2).await, None);
        assert_eq!(f.streams(V2).await, vnode_generation(V2).1);
        assert_eq!(f.asked.load(Ordering::SeqCst), 1);
    }

    // A server that predates CDC on tablets, and a role without SELECT on system.cdc_timestamps.
    #[tokio::test]
    async fn rejected_lookup_of_a_vnodes_keyspace_is_read_from_vnode_generations() {
        for rejection in [unconfigured_table, unauthorized] {
            let f = fixture(&[V1, V2], &[]);
            f.tablets.fail_with(Some(rejection));

            assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
            assert_eq!(f.next(V1).await, Some(V2));
            assert_eq!(f.next(V2).await, None);
            assert_eq!(f.streams(V2).await, vnode_generation(V2).1);
            let all = f.hybrid.fetch_all_generations().await.unwrap();
            assert_eq!(all, [at(V2), at(V1)]);
        }
    }

    #[tokio::test]
    async fn unauthorized_lookup_of_a_tablets_keyspace_is_an_error() {
        let f = fixture(&[V1], &[EPOCH, SWITCH]);
        f.uses_tablets.store(true, Ordering::SeqCst);
        f.tablets.fail_with(Some(unauthorized));

        let time = CqlTimestamp(V1 + 1);
        assert!(f.hybrid.fetch_generation_by_timestamp(&time).await.is_err());
        assert!(f.hybrid.fetch_all_generations().await.is_err());
        assert_eq!(f.vnodes.calls(), 0);
    }

    // The keyspace is migrated while its reader's role can't read system.cdc_timestamps.
    #[tokio::test]
    async fn unauthorized_reader_waits_at_the_migration_for_the_grant() {
        let f = fixture(&[V1], &[EPOCH, SWITCH, RESIZE]);
        f.tablets.fail_with(Some(unauthorized));
        assert_eq!(f.by_timestamp(RESIZE + 1).await, Some(V1));

        f.uses_tablets.store(true, Ordering::SeqCst);
        assert!(f.hybrid.fetch_next_generation(&at(V1)).await.is_err());

        f.tablets.fail_with(None);
        assert_eq!(f.next(V1).await, Some(SWITCH));
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
    }

    #[tokio::test]
    async fn transient_lookup_failure_is_an_error() {
        let f = fixture(&[V1], &[EPOCH, SWITCH]);
        f.tablets.fail_with(Some(timeout));

        let result = f
            .hybrid
            .fetch_generation_by_timestamp(&CqlTimestamp(SWITCH + 1))
            .await;
        assert!(result.is_err());

        f.tablets.fail_with(None);
        assert_eq!(f.by_timestamp(SWITCH + 1).await, Some(SWITCH));
    }

    #[tokio::test]
    async fn epoch_alone_keeps_reading_vnode_generations() {
        let f = fixture(&[V1], &[EPOCH]);

        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.streams(V1).await, vnode_generation(V1).1);
        for _ in 0..3 {
            let lookups = f.tablets.calls();
            assert_eq!(f.next(V1).await, None);
            assert!(
                f.tablets.calls() > lookups,
                "each poll looks for the switch"
            );
        }

        f.vnodes.add(vnode_generation(V2));
        assert_eq!(f.next(V1).await, Some(V2));
        assert_eq!(f.next(V2).await, None);

        f.list(&[EPOCH, SWITCH]);
        assert_eq!(f.next(V2).await, Some(SWITCH));
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
    }

    #[tokio::test]
    async fn switch_ends_the_vnode_generation_in_force() {
        let f = fixture(&[V1, V3], &[EPOCH, SWITCH, RESIZE]);

        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.streams(V1).await, vnode_generation(V1).1);
        assert_eq!(f.next(V1).await, Some(SWITCH));
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));
        assert_eq!(f.streams(RESIZE).await, tablet_stream_set(RESIZE).1);
        assert_eq!(f.next(RESIZE).await, None);
        let listed: Vec<_> = f.hybrid.state().streams.keys().cloned().collect();
        assert_eq!(listed, [at(RESIZE)]);
    }

    #[tokio::test]
    async fn vnode_generation_before_the_switch_is_followed_until_it() {
        let f = fixture(&[V1, V2, V3], &[EPOCH, SWITCH]);

        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.next(V1).await, Some(V2));
        assert_eq!(f.streams(V2).await, vnode_generation(V2).1);
        assert_eq!(f.next(V2).await, Some(SWITCH));
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
        assert_eq!(f.next(SWITCH).await, None);
    }

    #[tokio::test]
    async fn start_from_the_switch_on_reads_tablet_streams_only() {
        let f = fixture(&[V1, V3], &[EPOCH, SWITCH, RESIZE]);

        assert_eq!(f.by_timestamp(SWITCH).await, Some(SWITCH));
        assert_eq!(f.by_timestamp(V3).await, Some(SWITCH));
        assert_eq!(f.by_timestamp(RESIZE + 1).await, Some(RESIZE));
        assert_eq!(f.streams(RESIZE).await, tablet_stream_set(RESIZE).1);
        assert_eq!(f.next(RESIZE).await, None);
        assert_eq!(
            f.vnodes.calls(),
            1,
            "whether a vnode-based generation starts at RESIZE + 1"
        );
    }

    // The stream GC dropped the epoch, or the table never used vnodes.
    #[tokio::test]
    async fn table_without_the_epoch_is_read_from_tablet_streams_only() {
        let f = fixture(&[V1, V3], &[SWITCH, RESIZE]);

        assert_eq!(f.by_timestamp(SWITCH + 1).await, Some(SWITCH));
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));
        assert_eq!(f.streams(RESIZE).await, tablet_stream_set(RESIZE).1);
        assert_eq!(f.by_timestamp(V1).await, None);
        let all = f.hybrid.fetch_all_generations().await.unwrap();
        assert_eq!(all, [at(RESIZE), at(SWITCH)]);
        assert_eq!(f.vnodes.calls(), 0);
    }

    #[tokio::test]
    async fn epoch_dropped_while_running_keeps_the_switch() {
        let f = fixture(&[V1, V3], &[EPOCH, SWITCH]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));

        f.list(&[SWITCH, RESIZE]);
        assert_eq!(f.next(V1).await, Some(SWITCH));
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.by_timestamp(V3).await, Some(SWITCH));
    }

    #[tokio::test]
    async fn resume_before_the_switch_reads_the_vnode_era() {
        let f = fixture(&[V1, V2], &[EPOCH, SWITCH]);
        let saved = V2;

        let tablets_only = f
            .tablets
            .fetch_generation_by_timestamp(&CqlTimestamp(saved))
            .await
            .unwrap();
        assert_eq!(tablets_only, Some(at(EPOCH)));

        assert_eq!(f.by_timestamp(saved).await, Some(V2));
        assert_eq!(f.streams(V2).await, vnode_generation(V2).1);
        assert_eq!(f.next(V2).await, Some(SWITCH));
    }

    // The last run saved V4, which a node lagging behind the switch let through.
    #[tokio::test]
    async fn resume_from_a_vnode_generation_after_a_later_stream_set_reads_from_the_switch() {
        let f = fixture(&[V1, V4], &[EPOCH, SWITCH, RESIZE]);

        assert_eq!(f.by_timestamp(V4).await, Some(SWITCH));
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));
        assert_eq!(f.by_timestamp(V4 + 1).await, Some(RESIZE));
        assert_eq!(f.by_timestamp(RESIZE).await, Some(RESIZE));
    }

    // The node asked at the resume lists only the epoch, the switch but not the resize, or nothing.
    #[tokio::test]
    async fn resume_from_a_vnode_generation_on_a_node_lagging_behind_the_switch() {
        let f = fixture(&[V1, V4], &[EPOCH]);
        assert_eq!(f.by_timestamp(V4).await, Some(V4));
        f.list(&[EPOCH, SWITCH, RESIZE]);
        assert_eq!(f.next(V4).await, Some(SWITCH));
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));

        let f = fixture(&[V1, V4], &[EPOCH, SWITCH]);
        assert_eq!(f.by_timestamp(V4).await, Some(SWITCH));
        f.list(&[EPOCH, SWITCH, RESIZE]);
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));

        let f = fixture(&[V1, V4], &[]);
        f.uses_tablets.store(true, Ordering::SeqCst);
        let time = CqlTimestamp(V4);
        assert!(f.hybrid.fetch_generation_by_timestamp(&time).await.is_err());
        f.list(&[EPOCH, SWITCH, RESIZE]);
        assert_eq!(f.by_timestamp(V4).await, Some(SWITCH));
    }

    // The reader's role may not read the vnode-based generations.
    #[tokio::test]
    async fn start_after_a_later_stream_set_without_access_to_vnode_generations() {
        let f = fixture(&[V1, V4], &[EPOCH, SWITCH, RESIZE]);
        f.vnodes.fail_with(Some(unauthorized));
        assert_eq!(f.by_timestamp(V4).await, Some(RESIZE));
    }

    #[tokio::test]
    async fn lookup_of_a_lagging_node_does_not_move_back() {
        let f = fixture(&[V1, V3], &[EPOCH, SWITCH]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.next(V1).await, Some(SWITCH));

        for lagging in [&[EPOCH][..], &[]] {
            f.list(lagging);
            assert_eq!(f.by_timestamp(V3).await, Some(SWITCH));
            assert_eq!(f.next(V1).await, Some(SWITCH));
            assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
        }
        assert_eq!(f.vnodes.calls(), 4, "V1 by timestamp, then its next thrice");
    }

    #[tokio::test]
    async fn switch_is_handed_out_once_its_streams_are_listed() {
        let f = fixture(&[V1], &[EPOCH]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));

        f.tablets.set(&[tablet_stream_set(EPOCH), (SWITCH, vec![])]);
        assert_eq!(f.next(V1).await, None);
        let time = CqlTimestamp(SWITCH + 1);
        assert!(f.hybrid.fetch_generation_by_timestamp(&time).await.is_err());

        f.list(&[EPOCH, SWITCH]);
        assert_eq!(f.next(V1).await, Some(SWITCH));
        f.list(&[EPOCH]);
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
    }

    #[tokio::test]
    async fn first_stream_set_is_handed_out_once_its_streams_are_listed() {
        let f = fixture(&[], &[]);
        f.tablets.set(&[(RESIZE, vec![])]);
        let hybrid = Arc::clone(&f.hybrid);
        let first =
            tokio::spawn(
                async move { hybrid.get_latest_generation(Duration::from_millis(1)).await },
            );

        let calls = f.tablets.calls();
        while f.tablets.calls() < calls + 10 && !first.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(!first.is_finished());
        f.list(&[RESIZE]);
        assert_eq!(first.await.unwrap(), at(RESIZE));
        assert_eq!(f.streams(RESIZE).await, tablet_stream_set(RESIZE).1);
    }

    // The reader lags behind by more than the CDC TTL.
    #[tokio::test]
    async fn stream_set_dropped_by_the_gc_is_handed_out_without_streams() {
        let f = fixture(&[V1, V3], &[EPOCH, SWITCH]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));

        f.list(&[RESIZE]);
        assert_eq!(f.next(V1).await, Some(SWITCH));
        assert!(f.streams(SWITCH).await.is_empty());
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));
    }

    // V2 is published after the poll fetches the vnode-based generations, before its lookup lists the switch.
    #[tokio::test]
    async fn vnode_generation_published_as_the_switch_is_listed_is_read_first() {
        let f = fixture(&[V1], &[EPOCH]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));

        f.list(&[EPOCH, SWITCH]);
        let vnodes = Arc::clone(&f.vnodes);
        f.tablets.on_call(move || vnodes.add(vnode_generation(V2)));
        assert_eq!(f.next(V1).await, Some(V2));
        assert_eq!(f.next(V2).await, Some(SWITCH));
    }

    // A node lagging behind the switch let V3, after the switch, through before the switch was listed.
    #[tokio::test]
    async fn vnode_generation_after_an_unlisted_switch_hands_over_at_the_switch() {
        let f = fixture(&[V1, V3], &[EPOCH]);

        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.next(V1).await, Some(V3));

        f.list(&[EPOCH, SWITCH, RESIZE]);
        assert_eq!(f.next(V3).await, Some(SWITCH));
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
        assert_eq!(f.streams(V3).await, vnode_generation(V3).1);
        assert_eq!(f.next(V3).await, Some(SWITCH));
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));
    }

    // The switch is handed out before the worker reads V3, and the node asked next doesn't list its streams.
    #[tokio::test]
    async fn switch_streams_are_kept_while_a_later_vnode_generation_is_read() {
        let f = fixture(&[V1, V3], &[EPOCH]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));
        assert_eq!(f.next(V1).await, Some(V3));

        f.list(&[EPOCH, SWITCH]);
        assert_eq!(f.next(V3).await, Some(SWITCH));
        assert_eq!(f.streams(V3).await, vnode_generation(V3).1);
        f.list(&[EPOCH]);
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
    }

    #[tokio::test]
    async fn missed_epoch_hands_over_at_the_first_stream_set() {
        let f = fixture(&[V1, V3], &[]);
        assert_eq!(f.by_timestamp(V1 + 1).await, Some(V1));

        f.list(&[SWITCH, RESIZE]);
        assert_eq!(f.next(V1).await, Some(SWITCH));
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
        assert_eq!(f.next(SWITCH).await, Some(RESIZE));
    }

    #[tokio::test]
    async fn all_generations_are_one_timeline() {
        let f = fixture(&[V1, V2, V3], &[EPOCH, SWITCH, RESIZE]);

        let all = f.hybrid.fetch_all_generations().await.unwrap();
        assert_eq!(all, [at(RESIZE), at(SWITCH), at(V2), at(V1)]);
        let first = f
            .hybrid
            .get_latest_generation(Duration::from_millis(1))
            .await;
        assert_eq!(first, at(V1));
        assert_eq!(f.streams(V1).await, vnode_generation(V1).1);
        assert_eq!(f.streams(SWITCH).await, tablet_stream_set(SWITCH).1);
    }

    #[tokio::test]
    async fn running_reader_sees_the_epoch_and_then_the_switch() {
        let f = fixture(&[V1], &[]);
        let (mut generations, _handle) = f
            .hybrid
            .clone()
            .fetch_generations_continuously(CqlTimestamp(V1 + 1), Duration::from_millis(1))
            .await
            .unwrap();
        let mut next = async || {
            tokio::time::timeout(Duration::from_millis(200), generations.recv())
                .await
                .ok()
                .flatten()
        };

        assert_eq!(next().await, Some(at(V1)));
        f.list(&[EPOCH]);
        assert_eq!(next().await, None);
        f.list(&[EPOCH, SWITCH]);
        assert_eq!(next().await, Some(at(SWITCH)));
        f.list(&[EPOCH, SWITCH, RESIZE]);
        assert_eq!(next().await, Some(at(RESIZE)));
    }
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
