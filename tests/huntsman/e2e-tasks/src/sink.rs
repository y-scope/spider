//! The external result database that the end-to-end tasks record their events in.

use std::fmt::Debug;
use std::time::Duration;

use anyhow::Context;
use const_format::formatcp;
use non_empty_string::NonEmptyString;
use serde::Deserialize;
use serde::Serialize;
use spider_core::types::id::JobId;
use spider_core::types::id::TaskInstanceId;
use spider_derive::MySqlEnum;
use sqlx::Connection;
use sqlx::MySqlConnection;
use sqlx::mysql::MySqlConnectOptions;

use crate::NodeSpec;

/// The DDL of the events table. It can run more than once.
pub const SCHEMA_DDL: &str = formatcp!(
    r"
CREATE TABLE IF NOT EXISTS `job_events` (
  `seq` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `job_id` BIGINT UNSIGNED NOT NULL,
  `kind` {kind_enum} NOT NULL,
  `run_tag` BIGINT UNSIGNED NULL DEFAULT NULL,
  `path` VARCHAR(64) NULL DEFAULT NULL,
  `parent_job_id` BIGINT UNSIGNED NULL DEFAULT NULL,
  `anchor_job_id` BIGINT UNSIGNED NULL DEFAULT NULL,
  `own_value` BIGINT NULL DEFAULT NULL,
  `children_seen` BIGINT UNSIGNED NULL DEFAULT NULL,
  `first_task_instance_id` BIGINT UNSIGNED NOT NULL,
  `last_task_instance_id` BIGINT UNSIGNED NOT NULL,
  `attempts` INT UNSIGNED NOT NULL DEFAULT 1,
  `created_at` TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  UNIQUE KEY `uk_event` (`job_id`, `kind`),
  KEY `k_run` (`run_tag`, `kind`),
  KEY `k_anchor` (`anchor_job_id`, `kind`)
) ENGINE=InnoDB;",
    kind_enum = EventKind::as_mysql_enum_decl(),
);

/// The connection settings of the result database, as seen from where they are used.
///
/// The settings travel to the tasks through job inputs and outputs, so the password is serialized
/// with them. That's acceptable only because the database is a throwaway one.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SinkConfig {
    pub host: NonEmptyString,
    pub port: u16,
    pub database: NonEmptyString,
    pub username: NonEmptyString,
    pub password: String,
}

impl SinkConfig {
    /// # Returns
    ///
    /// The options to connect to the result database with.
    #[must_use]
    pub fn connect_options(&self) -> MySqlConnectOptions {
        MySqlConnectOptions::new()
            .host(self.host.as_str())
            .port(self.port)
            .database(self.database.as_str())
            .username(self.username.as_str())
            .password(&self.password)
    }

    /// Records an event, blocking until the database has stored it.
    ///
    /// The first write of an event's job and kind wins. A later write only counts another attempt
    /// and stores its task instance ID.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`block_on`]'s return values on failure.
    /// * Forwards [`MySqlConnection::connect_with`]'s return values on failure.
    /// * Forwards [`sqlx::query::Query::execute`]'s return values on failure.
    /// * Forwards [`MySqlConnection::close`]'s return values on failure.
    pub(crate) fn upsert_event(&self, event: &Event<'_>) -> anyhow::Result<()> {
        const UPSERT_QUERY: &str = r"
INSERT INTO `job_events` (
  `job_id`,
  `kind`,
  `run_tag`,
  `path`,
  `parent_job_id`,
  `anchor_job_id`,
  `own_value`,
  `children_seen`,
  `first_task_instance_id`,
  `last_task_instance_id`
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
  `attempts` = `attempts` + 1,
  `last_task_instance_id` = VALUES(`last_task_instance_id`);";

        let (parent_job_id, anchor_job_id) = event
            .node
            .parent_link
            .as_ref()
            .map_or((None, None), |parent_link| {
                (Some(parent_link.parent_job_id), parent_link.anchor_job_id)
            });
        let (kind, own_value, children_seen) = match event.detail {
            EventDetail::Task { own_value } => (EventKind::Task, own_value, None),
            EventDetail::Commit {
                own_value,
                children_seen,
            } => (EventKind::Commit, own_value, Some(children_seen)),
        };
        block_on(async {
            let mut connection = MySqlConnection::connect_with(&self.connect_options()).await?;
            sqlx::query(UPSERT_QUERY)
                .bind(event.job_id)
                .bind(kind)
                .bind(event.node.run_tag)
                .bind(event.node.path.to_string())
                .bind(parent_job_id)
                .bind(anchor_job_id)
                .bind(own_value)
                .bind(children_seen)
                .bind(event.task_instance_id)
                .bind(event.task_instance_id)
                .execute(&mut connection)
                .await?;
            connection.close().await?;
            Ok(())
        })
        .with_context(|| {
            format!(
                "failed to record the {} event of job {} ({})",
                kind.as_str(),
                event.job_id,
                event.node.path
            )
        })
    }

    /// Counts the recorded commit events anchored at the given job, blocking until the database
    /// answers.
    ///
    /// # Returns
    ///
    /// The number of commit events on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`anyhow::Error`] if the database returns a negative count.
    /// * Forwards [`block_on`]'s return values on failure.
    /// * Forwards [`MySqlConnection::connect_with`]'s return values on failure.
    /// * Forwards [`sqlx::query::QueryScalar::fetch_one`]'s return values on failure.
    /// * Forwards [`MySqlConnection::close`]'s return values on failure.
    pub(crate) fn count_anchored_commits(&self, anchor_job_id: JobId) -> anyhow::Result<u64> {
        const COUNT_QUERY: &str =
            "SELECT COUNT(*) FROM `job_events` WHERE `kind` = ? AND `anchor_job_id` = ?;";

        let count: i64 = block_on(async {
            let mut connection = MySqlConnection::connect_with(&self.connect_options()).await?;
            let count = sqlx::query_scalar(COUNT_QUERY)
                .bind(EventKind::Commit)
                .bind(anchor_job_id)
                .fetch_one(&mut connection)
                .await?;
            connection.close().await?;
            Ok(count)
        })
        .with_context(|| format!("failed to count the commits anchored at job {anchor_job_id}"))?;
        u64::try_from(count).with_context(|| format!("negative commit count {count}"))
    }
}

impl Debug for SinkConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SinkConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

/// The kind of an event, which identifies the task that records it.
#[derive(Debug, Clone, Copy, MySqlEnum)]
pub enum EventKind {
    Task,
    Commit,
}

/// An event that a task records about its own job.
///
/// # Type Parameters
///
/// * `'node` - The lifetime of the job's node.
pub(crate) struct Event<'node> {
    pub(crate) job_id: JobId,
    pub(crate) task_instance_id: TaskInstanceId,
    pub(crate) node: &'node NodeSpec,
    pub(crate) detail: EventDetail,
}

/// The kind-specific part of an [`Event`].
pub(crate) enum EventDetail {
    /// Recorded by the job's output task.
    Task { own_value: i64 },

    /// Recorded by the job's commit task, after it counted the commits anchored at the job.
    Commit { own_value: i64, children_seen: u64 },
}

/// Runs a database operation to completion under a deadline.
///
/// The operation runs on a scoped thread with its own runtime, so that it never nests in the
/// runtime the task executor may call the task from.
///
/// # Type Parameters
///
/// * `OutputType` - The operation's output type.
///
/// # Returns
///
/// The operation's output on success.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`anyhow::Error`] if the operation doesn't finish within its deadline.
/// * Forwards [`tokio::runtime::Builder::build`]'s return values on failure.
/// * Forwards `operation`'s return values on failure.
///
/// # Panics
///
/// Panics if the operation panics.
fn block_on<OutputType: Send>(
    operation: impl Future<Output = anyhow::Result<OutputType>> + Send,
) -> anyhow::Result<OutputType> {
    const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .context("failed to build the database runtime")?;
                runtime.block_on(async {
                    tokio::time::timeout(OPERATION_TIMEOUT, operation)
                        .await
                        .with_context(|| {
                            format!("database operation timed out after {OPERATION_TIMEOUT:?}")
                        })?
                })
            })
            .join()
            .expect("the database operation panicked")
    })
}
