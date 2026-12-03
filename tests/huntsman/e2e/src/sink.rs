//! The driver's connection to the external result database that the end-to-end tasks record their
//! events in.

use std::env::VarError;
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use e2e_tasks::ParentLink;
use e2e_tasks::RunTag;
use e2e_tasks::sink::EventKind;
use e2e_tasks::sink::SCHEMA_DDL;
use e2e_tasks::sink::SinkConfig;
use non_empty_string::NonEmptyString;
use spider_core::types::id::JobId;
use sqlx::MySqlPool;
use sqlx::QueryBuilder;
use sqlx::mysql::MySqlPoolOptions;

/// A connection pool to the result database, and the database's settings as the tasks see them.
pub struct Sink {
    pool: MySqlPool,
    task_sink_config: SinkConfig,
}

impl Sink {
    /// Factory function.
    ///
    /// Connects to the result database configured through the environment, and creates the events
    /// table if it doesn't exist.
    ///
    /// # Returns
    ///
    /// A newly created sink on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`anyhow::Error`] if creating the events table doesn't finish within its deadline.
    /// * Forwards [`read_env`]'s return values on failure.
    /// * Forwards [`read_non_empty_env`]'s return values on failure.
    /// * Forwards [`read_port_env`]'s return values on failure.
    /// * Forwards [`sqlx::pool::PoolOptions::connect_with`]'s return values on failure.
    /// * Forwards [`sqlx::query::Query::execute`]'s return values on failure.
    pub async fn connect_from_env() -> anyhow::Result<Self> {
        const HOST_ENV_VAR: &str = "SPIDER_E2E_DB_HOST";
        const PORT_ENV_VAR: &str = "SPIDER_E2E_DB_PORT";
        const TASK_HOST_ENV_VAR: &str = "SPIDER_E2E_DB_TASK_HOST";
        const TASK_PORT_ENV_VAR: &str = "SPIDER_E2E_DB_TASK_PORT";
        const NAME_ENV_VAR: &str = "SPIDER_E2E_DB_NAME";
        const USERNAME_ENV_VAR: &str = "SPIDER_E2E_DB_USERNAME";
        const PASSWORD_ENV_VAR: &str = "SPIDER_E2E_DB_PASSWORD";
        const MAX_CONNECTIONS: u32 = 8;
        const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);
        const SCHEMA_TIMEOUT: Duration = Duration::from_secs(30);

        let driver_sink_config = SinkConfig {
            host: read_non_empty_env(HOST_ENV_VAR)?,
            port: read_port_env(PORT_ENV_VAR)?,
            database: read_non_empty_env(NAME_ENV_VAR)?,
            username: read_non_empty_env(USERNAME_ENV_VAR)?,
            password: read_env(PASSWORD_ENV_VAR)?,
        };
        let driver_connect_options = driver_sink_config.connect_options();
        let task_sink_config = SinkConfig {
            host: read_non_empty_env(TASK_HOST_ENV_VAR)?,
            port: read_port_env(TASK_PORT_ENV_VAR)?,
            ..driver_sink_config
        };
        let pool = MySqlPoolOptions::new()
            .max_connections(MAX_CONNECTIONS)
            .acquire_timeout(ACQUIRE_TIMEOUT)
            .connect_with(driver_connect_options)
            .await
            .context("failed to connect to the result database")?;
        tokio::time::timeout(SCHEMA_TIMEOUT, sqlx::query(SCHEMA_DDL).execute(&pool))
            .await
            .with_context(|| {
                format!("creating the events table timed out after {SCHEMA_TIMEOUT:?}")
            })??;
        Ok(Self {
            pool,
            task_sink_config,
        })
    }

    #[must_use]
    pub const fn task_sink_config(&self) -> &SinkConfig {
        &self.task_sink_config
    }

    /// Reads the events of one job tree.
    ///
    /// # Returns
    ///
    /// The events tagged with `run_tag`, in the order they were first recorded, on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`sqlx::query::QueryAs::fetch_all`]'s return values on failure.
    /// * Forwards [`EventRow::try_from`]'s return values on failure.
    pub async fn events_for_run(&self, run_tag: RunTag) -> anyhow::Result<Vec<EventRow>> {
        const QUERY: &str = r"
SELECT `seq`, `job_id`, `kind`, `path`, `parent_job_id`, `anchor_job_id`, `own_value`,
  `children_seen`, `attempts`
FROM `job_events`
WHERE `run_tag` = ?
ORDER BY `seq`;";

        let raw_event_rows: Vec<RawEventRow> = sqlx::query_as(QUERY)
            .bind(run_tag)
            .fetch_all(&self.pool)
            .await?;
        raw_event_rows.into_iter().map(EventRow::try_from).collect()
    }

    /// Counts the events of the given job trees.
    ///
    /// # Returns
    ///
    /// The counts of the events tagged with any of `run_tags` on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`anyhow::Error`] if the query doesn't finish within its deadline.
    /// * Forwards [`sqlx::query::QueryAs::fetch_one`]'s return values on failure.
    /// * Forwards [`EventCounts::try_from`]'s return values on failure.
    pub async fn count_events_for_runs(&self, run_tags: &[RunTag]) -> anyhow::Result<EventCounts> {
        const COUNT_TIMEOUT: Duration = Duration::from_secs(30);

        let mut query_builder = QueryBuilder::new(
            "SELECT COUNT(*) AS `num_events`, COUNT(DISTINCT `job_id`) AS `num_distinct_job_ids` \
             FROM `job_events` WHERE `run_tag` IN (",
        );
        let mut separated = query_builder.separated(", ");
        for run_tag in run_tags {
            separated.push_bind(*run_tag);
        }
        query_builder.push(");");
        let row: EventCountsRow = tokio::time::timeout(
            COUNT_TIMEOUT,
            query_builder.build_query_as().fetch_one(&self.pool),
        )
        .await
        .with_context(|| format!("counting the events timed out after {COUNT_TIMEOUT:?}"))??;
        EventCounts::try_from(row)
    }
}

/// An event as stored in the result database.
#[derive(Debug)]
pub struct EventRow {
    /// The position of the event's first write among all writes.
    pub seq: u64,

    pub job_id: JobId,
    pub path: String,
    pub parent_link: Option<ParentLink>,

    /// The number of times the event was written.
    pub attempts: u32,

    pub detail: EventRowDetail,
}

impl TryFrom<RawEventRow> for EventRow {
    type Error = anyhow::Error;

    fn try_from(raw_event_row: RawEventRow) -> Result<Self, Self::Error> {
        let RawEventRow {
            seq,
            job_id,
            kind,
            path,
            parent_job_id,
            anchor_job_id,
            own_value,
            children_seen,
            attempts,
        } = raw_event_row;
        let parent_link = match (parent_job_id, anchor_job_id) {
            (Some(parent_job_id), anchor_job_id) => Some(ParentLink {
                parent_job_id,
                anchor_job_id,
            }),
            (None, None) => None,
            (None, Some(anchor_job_id)) => {
                bail!("{kind:?} event at {path} has anchor {anchor_job_id} but no parent")
            }
        };
        let own_value =
            own_value.with_context(|| format!("{kind:?} event at {path} has no own value"))?;
        let detail = match (kind, children_seen) {
            (EventKind::Task, None) => EventRowDetail::Task { own_value },
            (EventKind::Commit, Some(children_seen)) => EventRowDetail::Commit {
                own_value,
                children_seen,
            },
            (EventKind::Task, Some(children_seen)) => {
                bail!("task event at {path} has {children_seen} children seen")
            }
            (EventKind::Commit, None) => bail!("commit event at {path} has no children seen"),
        };
        Ok(Self {
            seq,
            job_id,
            path,
            parent_link,
            attempts,
            detail,
        })
    }
}

/// The kind-specific part of an [`EventRow`].
#[derive(Debug)]
pub enum EventRowDetail {
    /// Recorded by the job's output task.
    Task { own_value: i64 },

    /// Recorded by the job's commit task, after it counted the commits anchored at the job.
    Commit { own_value: i64, children_seen: u64 },
}

impl EventRowDetail {
    /// # Returns
    ///
    /// The kind of the event.
    #[must_use]
    pub const fn kind(&self) -> EventKind {
        match self {
            Self::Task { .. } => EventKind::Task,
            Self::Commit { .. } => EventKind::Commit,
        }
    }
}

/// The event counts of a set of job trees.
#[derive(Debug, PartialEq, Eq)]
pub struct EventCounts {
    pub num_events: u64,
    pub num_distinct_job_ids: u64,
}

impl TryFrom<EventCountsRow> for EventCounts {
    type Error = anyhow::Error;

    fn try_from(row: EventCountsRow) -> Result<Self, Self::Error> {
        Ok(Self {
            num_events: u64::try_from(row.num_events)
                .with_context(|| format!("negative event count {}", row.num_events))?,
            num_distinct_job_ids: u64::try_from(row.num_distinct_job_ids).with_context(|| {
                format!(
                    "negative distinct job ID count {}",
                    row.num_distinct_job_ids
                )
            })?,
        })
    }
}

#[derive(sqlx::FromRow)]
struct EventCountsRow {
    num_events: i64,
    num_distinct_job_ids: i64,
}

#[derive(sqlx::FromRow)]
struct RawEventRow {
    seq: u64,
    job_id: JobId,
    kind: EventKind,
    path: String,
    parent_job_id: Option<JobId>,
    anchor_job_id: Option<JobId>,
    own_value: Option<i64>,
    children_seen: Option<u64>,
    attempts: u32,
}

/// Reads a required environment variable.
///
/// # Returns
///
/// The variable's value on success.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`anyhow::Error`] if the variable is unset or isn't valid Unicode.
fn read_env(key: &'static str) -> anyhow::Result<String> {
    match std::env::var(key) {
        Ok(value) => Ok(value),
        Err(VarError::NotPresent) => anyhow::bail!("{key} is not set"),
        Err(error @ VarError::NotUnicode(_)) => {
            Err(error).with_context(|| format!("{key} is not valid unicode"))
        }
    }
}

/// Reads a required environment variable that must not be empty.
///
/// # Returns
///
/// The variable's value on success.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`anyhow::Error`] if the variable is empty.
/// * Forwards [`read_env`]'s return values on failure.
fn read_non_empty_env(key: &'static str) -> anyhow::Result<NonEmptyString> {
    NonEmptyString::new(read_env(key)?).map_err(|_| anyhow::anyhow!("{key} is empty"))
}

/// Reads a required environment variable that holds a port number.
///
/// # Returns
///
/// The port number on success.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`anyhow::Error`] if the value isn't a valid port number.
/// * Forwards [`read_env`]'s return values on failure.
fn read_port_env(key: &'static str) -> anyhow::Result<u16> {
    let value = read_env(key)?;
    value
        .parse()
        .with_context(|| format!("{key} must be a port number, got {value:?}"))
}
