use async_trait::async_trait;
use const_format::formatcp;
use spider_core::job::JobState;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;
use spider_core::types::io::SerializedTaskOutputs;
use spider_core::types::io::TaskOutput;
use sqlx::MySql;
use sqlx::MySqlConnection;
use sqlx::QueryBuilder;
use sqlx::mysql::MySqlArguments;
use sqlx::query::Query;

use crate::db::ChildStateCount;
use crate::db::DbError;
use crate::db::ExternalJobOrchestration;
use crate::db::InternalJobOrchestration;
use crate::db::JobLineage;
use crate::db::RecoverableJobContext;
use crate::db::RecoverableJobState;
use crate::db::TreeTransition;
use crate::db::error::ExpectedStates;
use crate::db::mariadb::MariaDbStorageConnector;
use crate::db::mariadb::mysql_error::MYSQL_ER_BAD_NULL_ERROR;
use crate::db::mariadb::mysql_error::MYSQL_ER_FK_CONSTRAINT;
use crate::db::mariadb::mysql_error::has_mysql_error_number;
use crate::db::mariadb::schema::JOBS_TABLE_NAME;
use crate::db::mariadb::schema::STORAGE_FENCE_TABLE_NAME;
use crate::db::mariadb::tree_transition::IN_LIST_MAX_IDS;
use crate::job_submission::ValidatedCompressedJobSubmission;
use crate::job_submission::ValidatedJobSubmission;

impl MariaDbStorageConnector {
    /// Builds the `jobs` insert of a registration with the fence in the statement. A fenced insert
    /// fails with [`MYSQL_ER_BAD_NULL_ERROR`].
    ///
    /// # Type Parameters
    ///
    /// * `'submission_lifetime` - The lifetime of `compressed_job_submission`, which the returned
    ///   insert borrows.
    ///
    /// # Returns
    ///
    /// The insert, bound to register `compressed_job_submission` in `resource_group_id` while the
    /// fence row holds this connector's session.
    pub(super) fn fenced_register_query<'submission_lifetime>(
        &self,
        resource_group_id: ResourceGroupId,
        compressed_job_submission: &'submission_lifetime ValidatedCompressedJobSubmission,
    ) -> Query<'submission_lifetime, MySql, MySqlArguments> {
        const QUERY: &str = formatcp!(
            "INSERT INTO `{jobs_table}` (`resource_group_id`, `compressed_serialized_task_graph`, \
             `compressed_serialized_job_inputs`) VALUES ((SELECT ? FROM `{fence_table}` WHERE \
             `id` = ? AND `session_id` = ? LOCK IN SHARE MODE), ?, ?);",
            jobs_table = JOBS_TABLE_NAME,
            fence_table = STORAGE_FENCE_TABLE_NAME,
        );

        sqlx::query(QUERY)
            .bind(resource_group_id)
            .bind(self.fence_id)
            .bind(self.session_id)
            .bind(compressed_job_submission.compressed_serialized_task_graph())
            .bind(compressed_job_submission.compressed_serialized_job_inputs())
    }

    /// Registers `compressed_job_submission` in `resource_group_id` with the fence in the `jobs`
    /// insert.
    ///
    /// # Returns
    ///
    /// The ID of the inserted job on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::CorruptedDbState`] if the insert is fenced off while the fence still holds this
    ///   connector's session.
    /// * [`DbError::ResourceGroupNotFound`] if `resource_group_id` does not exist.
    /// * Forwards [`Self::probe_fence`]'s return values on failure.
    /// * Forwards [`sqlx::query::Query::execute`]'s return values on failure.
    async fn insert_job_with_fence(
        &self,
        connection: &mut MySqlConnection,
        resource_group_id: ResourceGroupId,
        compressed_job_submission: &ValidatedCompressedJobSubmission,
    ) -> Result<JobId, DbError> {
        match self
            .fenced_register_query(resource_group_id, compressed_job_submission)
            .execute(&mut *connection)
            .await
        {
            Ok(result) => Ok(JobId::from(result.last_insert_id())),
            Err(e) if has_mysql_error_number(&e, &[MYSQL_ER_BAD_NULL_ERROR]) => {
                self.probe_fence(connection).await?;
                Err(DbError::CorruptedDbState(
                    "fenced insert wrote no row while the fence holds this session".to_owned(),
                ))
            }
            Err(e) if has_mysql_error_number(&e, &[MYSQL_ER_FK_CONSTRAINT]) => {
                Err(DbError::ResourceGroupNotFound(resource_group_id))
            }
            Err(e) => Err(e.into()),
        }
    }
}

#[async_trait]
impl ExternalJobOrchestration for MariaDbStorageConnector {
    async fn register(
        &self,
        resource_group_id: ResourceGroupId,
        compressed_job_submission: &ValidatedCompressedJobSubmission,
    ) -> Result<JobId, DbError> {
        let mut connection = self.pool.acquire().await?;
        self.insert_job_with_fence(
            &mut connection,
            resource_group_id,
            compressed_job_submission,
        )
        .await
    }

    async fn get_state(&self, job_id: JobId) -> Result<JobState, DbError> {
        const QUERY: &str = formatcp!(
            "SELECT `state` FROM `{table}` WHERE `id` = ?;",
            table = JOBS_TABLE_NAME,
        );

        let row: Option<(JobState,)> = sqlx::query_as(QUERY)
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await?;

        let (state,) = row.ok_or(DbError::JobNotFound(job_id))?;
        Ok(state)
    }

    async fn get_state_and_parent(
        &self,
        job_id: JobId,
    ) -> Result<(JobState, Option<JobId>), DbError> {
        const QUERY: &str = formatcp!(
            "SELECT `state`, `parent_id` FROM `{table}` WHERE `id` = ?;",
            table = JOBS_TABLE_NAME,
        );

        sqlx::query_as::<_, (JobState, Option<JobId>)>(QUERY)
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or(DbError::JobNotFound(job_id))
    }

    async fn get_outputs(&self, job_id: JobId) -> Result<Vec<TaskOutput>, DbError> {
        const QUERY: &str = formatcp!(
            "SELECT `state`, `serialized_job_outputs` FROM `{table}` WHERE `id` = ?;",
            table = JOBS_TABLE_NAME,
        );

        let Some((state, serialized_outputs)) =
            sqlx::query_as::<_, (JobState, Option<Vec<u8>>)>(QUERY)
                .bind(job_id)
                .fetch_optional(&self.pool)
                .await?
        else {
            return Err(DbError::JobNotFound(job_id));
        };

        if state != JobState::Succeeded {
            return Err(DbError::UnexpectedJobState {
                current: state,
                expected: ExpectedStates(vec![JobState::Succeeded]),
            });
        }

        let outputs_bytes = serialized_outputs.ok_or_else(|| {
            DbError::CorruptedDbState(format!(
                "job `{job_id}` succeeded but has no serialized outputs"
            ))
        })?;
        let outputs = SerializedTaskOutputs::deserialize_from_raw(&outputs_bytes)
            .map_err(|e| DbError::ValueDeserializationFailure(Box::new(e)))?;
        Ok(outputs)
    }

    async fn get_error(&self, job_id: JobId) -> Result<String, DbError> {
        const QUERY: &str = formatcp!(
            "SELECT `state`, `error_message` FROM `{table}` WHERE `id` = ?;",
            table = JOBS_TABLE_NAME,
        );

        let Some((state, error_message)) = sqlx::query_as::<_, (JobState, Option<String>)>(QUERY)
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await?
        else {
            return Err(DbError::JobNotFound(job_id));
        };

        if state != JobState::Failed {
            return Err(DbError::UnexpectedJobState {
                current: state,
                expected: ExpectedStates(vec![JobState::Failed]),
            });
        }

        let message = error_message.ok_or_else(|| {
            DbError::CorruptedDbState(format!("job `{job_id}` failed but has no error message"))
        })?;
        Ok(message)
    }
}

#[async_trait]
impl InternalJobOrchestration for MariaDbStorageConnector {
    async fn apply_tree_transition(
        &self,
        transition: TreeTransition<'_>,
    ) -> Result<Vec<JobId>, DbError> {
        self.write_tree_transition(transition).await
    }

    fn max_statement_payload(&self) -> u64 {
        self.max_statement_payload
    }

    async fn delete_expired_terminated_jobs(
        &self,
        expire_after_sec: u64,
    ) -> Result<Vec<JobId>, DbError> {
        const DELETE_BATCH_SIZE: usize = 1000;

        const SELECT_CANDIDATES_QUERY: &str = formatcp!(
            "SELECT `id` FROM `{table}` WHERE `state` IN \
             ('{succeeded_state}','{failed_state}','{cancelled_state}') AND `ended_at` < NOW() - \
             INTERVAL ? SECOND LIMIT {DELETE_BATCH_SIZE};",
            table = JOBS_TABLE_NAME,
            succeeded_state = JobState::Succeeded.as_str(),
            failed_state = JobState::Failed.as_str(),
            cancelled_state = JobState::Cancelled.as_str(),
        );

        let mut deleted_job_ids: Vec<JobId> = Vec::new();
        let mut tx = self.pool.begin().await?;
        self.check_fence(&mut tx).await?;

        loop {
            let candidate_ids: Vec<JobId> = sqlx::query_scalar(SELECT_CANDIDATES_QUERY)
                .bind(expire_after_sec)
                .fetch_all(&mut *tx)
                .await?;

            if candidate_ids.is_empty() {
                break;
            }

            let candidate_count = candidate_ids.len();
            let placeholders = std::iter::repeat_n("?", candidate_count)
                .collect::<Vec<_>>()
                .join(",");
            let delete_stmt = format!(
                "DELETE FROM `{table}` WHERE `id` IN ({placeholders}) AND `state` IN \
                 ('{succeeded_state}','{failed_state}','{cancelled_state}');",
                table = JOBS_TABLE_NAME,
                succeeded_state = JobState::Succeeded.as_str(),
                failed_state = JobState::Failed.as_str(),
                cancelled_state = JobState::Cancelled.as_str(),
            );
            let mut delete_query = sqlx::query(&delete_stmt);
            for job_id in &candidate_ids {
                delete_query = delete_query.bind(job_id);
            }
            let rows_affected = delete_query.execute(&mut *tx).await?.rows_affected();

            if rows_affected != candidate_count as u64 {
                return Err(DbError::CorruptedDbState(format!(
                    "expected to delete {candidate_count} rows but only {rows_affected} rows \
                     deleted"
                )));
            }

            deleted_job_ids.extend(candidate_ids);

            if candidate_count < DELETE_BATCH_SIZE {
                break;
            }
        }

        tx.commit().await?;
        Ok(deleted_job_ids)
    }

    async fn get_recoverable_jobs(&self) -> Result<Vec<RecoverableJobContext>, DbError> {
        const SELECT_QUERY: &str = formatcp!(
            "SELECT `id`, `resource_group_id`, `state`, `compressed_serialized_task_graph`, \
             `compressed_serialized_job_inputs`, `serialized_job_outputs`, `parent_id`, `root_id` \
             FROM `{table}` WHERE `state` IN \
             ('{ready_state}','{running_state}','{commit_ready_state}','{cleanup_ready_state}');",
            table = JOBS_TABLE_NAME,
            ready_state = JobState::Ready.as_str(),
            running_state = JobState::Running.as_str(),
            commit_ready_state = JobState::CommitReady.as_str(),
            cleanup_ready_state = JobState::CleanupReady.as_str(),
        );

        sqlx::query_as::<_, RecoverableJobRowProjection>(SELECT_QUERY)
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(RecoverableJobContext::try_from)
            .collect()
    }

    async fn count_children_by_state(
        &self,
        parent_ids: &[JobId],
    ) -> Result<Vec<ChildStateCount>, DbError> {
        const QUERY_PREFIX: &str = formatcp!(
            "SELECT `parent_id`, `state`, COUNT(*) AS `num_children` FROM `{table}` WHERE \
             `parent_id` IN (",
            table = JOBS_TABLE_NAME,
        );

        let mut child_state_counts = Vec::new();
        for parent_id_chunk in parent_ids.chunks(IN_LIST_MAX_IDS) {
            let mut query_builder = QueryBuilder::<MySql>::new(QUERY_PREFIX);
            let mut separated_parent_ids = query_builder.separated(",");
            for parent_id in parent_id_chunk {
                separated_parent_ids.push_bind(parent_id);
            }
            query_builder.push(") GROUP BY `parent_id`, `state`;");
            // A prepared statement that the database first planned against a small table can run
            // the same query many times slower.
            child_state_counts.extend(
                query_builder
                    .build_query_as::<ChildStateCountRowProjection>()
                    .persistent(false)
                    .fetch_all(&self.pool)
                    .await?
                    .into_iter()
                    .map(ChildStateCount::try_from)
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        Ok(child_state_counts)
    }
}

/// A raw row of the number of child rows of one job in one state.
#[derive(sqlx::FromRow)]
struct ChildStateCountRowProjection {
    parent_id: JobId,
    state: JobState,
    num_children: i64,
}

impl TryFrom<ChildStateCountRowProjection> for ChildStateCount {
    type Error = DbError;

    fn try_from(row: ChildStateCountRowProjection) -> Result<Self, Self::Error> {
        let num_children = u64::try_from(row.num_children).map_err(|_| {
            DbError::CorruptedDbState(format!(
                "job `{}` has a negative number of child rows: {}",
                row.parent_id, row.num_children
            ))
        })?;
        Ok(Self {
            parent_id: row.parent_id,
            state: row.state,
            num_children,
        })
    }
}

/// A raw row selected from the job table representing a recoverable job.
#[derive(sqlx::FromRow)]
struct RecoverableJobRowProjection {
    id: JobId,
    resource_group_id: ResourceGroupId,
    state: JobState,
    compressed_serialized_task_graph: Vec<u8>,
    compressed_serialized_job_inputs: Vec<u8>,
    serialized_job_outputs: Option<Vec<u8>>,
    parent_id: Option<JobId>,
    root_id: Option<JobId>,
}

impl TryFrom<RecoverableJobRowProjection> for RecoverableJobContext {
    type Error = DbError;

    /// Converts a [`RecoverableJobRowProjection`] into [`RecoverableJobContext`].
    ///
    /// # Returns
    ///
    /// The context of the recoverable job on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::CorruptedDbState`] if:
    ///   * The row has only one of a parent and a root.
    ///   * The row is not in a recoverable state.
    ///   * The row is commit-ready without outputs.
    ///   * The row is commit-ready without a commit task, or cleanup-ready without a cleanup task.
    /// * Forwards [`SerializedTaskOutputs::deserialize_from_raw`]'s return values on failure.
    /// * Forwards [`ValidatedJobSubmission::create`]'s return values as
    ///   [`DbError::CorruptedDbState`] on failure.
    fn try_from(row: RecoverableJobRowProjection) -> Result<Self, Self::Error> {
        let job_id = row.id;
        let corrupted = |what: &str| DbError::CorruptedDbState(format!("job `{job_id}` {what}"));
        let lineage = match (row.parent_id, row.root_id) {
            (None, None) => None,
            (Some(parent_id), Some(root_id)) => Some(JobLineage { parent_id, root_id }),
            (Some(parent_id), None) => {
                return Err(corrupted(&format!(
                    "has the parent `{parent_id}` but no root"
                )));
            }
            (None, Some(root_id)) => {
                return Err(corrupted(&format!(
                    "has the root `{root_id}` but no parent"
                )));
            }
        };
        let submission = ValidatedJobSubmission::create(
            row.compressed_serialized_task_graph,
            row.compressed_serialized_job_inputs,
        )
        .map_err(|e| DbError::CorruptedDbState(e.to_string()))?;
        let outputs = row
            .serialized_job_outputs
            .map(|outputs| {
                SerializedTaskOutputs::deserialize_from_raw(&outputs)
                    .map_err(|e| DbError::ValueDeserializationFailure(Box::new(e)))
            })
            .transpose()?;
        let task_graph = submission.task_graph();
        let state = match row.state {
            JobState::Ready => RecoverableJobState::Ready,
            JobState::Running => RecoverableJobState::Running,
            JobState::CommitReady => RecoverableJobState::CommitReady {
                commit_task: task_graph
                    .get_commit_task_descriptor()
                    .cloned()
                    .ok_or_else(|| corrupted("is commit-ready without a commit task"))?,
                outputs: outputs.ok_or_else(|| corrupted("is commit-ready without outputs"))?,
            },
            JobState::CleanupReady => RecoverableJobState::CleanupReady {
                cleanup_task: task_graph
                    .get_cleanup_task_descriptor()
                    .cloned()
                    .ok_or_else(|| corrupted("is cleanup-ready without a cleanup task"))?,
            },
            state @ (JobState::BlockingOnChildren
            | JobState::Succeeded
            | JobState::Failed
            | JobState::Cancelled) => {
                return Err(corrupted(&format!("is loaded for recovery while {state}")));
            }
        };
        Ok(Self {
            id: job_id,
            resource_group_id: row.resource_group_id,
            state,
            submission,
            lineage,
        })
    }
}

#[cfg(test)]
mod tests {
    use spider_core::job::JobState;
    use spider_core::task::TdlContext;
    use spider_core::task::TerminationTaskDescriptor;
    use spider_core::types::id::JobId;
    use spider_core::types::id::ResourceGroupId;
    use spider_core::types::io::SerializedTaskOutputs;
    use spider_core::types::io::TaskOutput;

    use super::RecoverableJobRowProjection;
    use crate::db::DbError;
    use crate::db::JobLineage;
    use crate::db::RecoverableJobContext;
    use crate::db::RecoverableJobState;
    use crate::job_submission::compress_job_inputs;
    use crate::job_submission::compress_task_graph;
    use crate::state::test_utils::create_test_task_graph_input;
    use crate::state::test_utils::create_test_task_graph_with_termination_tasks;

    const JOB_ID: JobId = JobId::from(3);

    fn termination_task(task_func: &str) -> TerminationTaskDescriptor {
        TerminationTaskDescriptor {
            tdl_context: TdlContext {
                package: "test_pkg".to_owned(),
                task_func: task_func.to_owned(),
            },
            execution_policy: None,
        }
    }

    fn outputs() -> Vec<TaskOutput> {
        vec![vec![7u8; 4]]
    }

    /// # Returns
    ///
    /// The row of the job [`JOB_ID`] in `state` under the job 2 in the tree of the job 1, with
    /// [`outputs`], and with a commit task and a cleanup task.
    ///
    /// # Panics
    ///
    /// Panics if the outputs fail to serialize.
    fn row(state: JobState) -> RecoverableJobRowProjection {
        RecoverableJobRowProjection {
            id: JOB_ID,
            resource_group_id: ResourceGroupId::random(),
            state,
            compressed_serialized_task_graph: compress_task_graph(
                &create_test_task_graph_with_termination_tasks(
                    Some(termination_task("commit")),
                    Some(termination_task("cleanup")),
                ),
            ),
            compressed_serialized_job_inputs: compress_job_inputs(&create_test_task_graph_input()),
            serialized_job_outputs: Some(
                SerializedTaskOutputs::serialize_with_size_hint(&outputs())
                    .expect("the outputs should serialize")
                    .to_raw(),
            ),
            parent_id: Some(JobId::from(2)),
            root_id: Some(JobId::from(1)),
        }
    }

    /// # Returns
    ///
    /// [`row`] with neither a commit task nor a cleanup task.
    fn row_without_termination_tasks(state: JobState) -> RecoverableJobRowProjection {
        RecoverableJobRowProjection {
            compressed_serialized_task_graph: compress_task_graph(
                &create_test_task_graph_with_termination_tasks(None, None),
            ),
            ..row(state)
        }
    }

    #[test]
    fn a_row_is_parsed_into_its_lineage_and_the_data_that_its_state_needs() -> anyhow::Result<()> {
        for (description, row, expected_lineage, expected_state) in [
            (
                "a running root",
                RecoverableJobRowProjection {
                    parent_id: None,
                    root_id: None,
                    ..row(JobState::Running)
                },
                None,
                RecoverableJobState::Running,
            ),
            (
                "a ready root",
                RecoverableJobRowProjection {
                    parent_id: None,
                    root_id: None,
                    serialized_job_outputs: None,
                    ..row(JobState::Ready)
                },
                None,
                RecoverableJobState::Ready,
            ),
            (
                "a commit-ready child",
                row(JobState::CommitReady),
                Some(JobLineage {
                    parent_id: JobId::from(2),
                    root_id: JobId::from(1),
                }),
                RecoverableJobState::CommitReady {
                    commit_task: termination_task("commit"),
                    outputs: outputs(),
                },
            ),
            (
                "a cleanup-ready child",
                row(JobState::CleanupReady),
                Some(JobLineage {
                    parent_id: JobId::from(2),
                    root_id: JobId::from(1),
                }),
                RecoverableJobState::CleanupReady {
                    cleanup_task: termination_task("cleanup"),
                },
            ),
        ] {
            let context = RecoverableJobContext::try_from(row)?;
            assert_eq!(
                (context.id, context.lineage, context.state),
                (JOB_ID, expected_lineage, expected_state),
                "{description}"
            );
        }
        Ok(())
    }

    #[test]
    fn a_corrupted_row_is_rejected() {
        for (row, expected_message) in [
            (
                RecoverableJobRowProjection {
                    root_id: None,
                    ..row(JobState::Running)
                },
                "has the parent `2` but no root".to_owned(),
            ),
            (
                RecoverableJobRowProjection {
                    parent_id: None,
                    ..row(JobState::Running)
                },
                "has the root `1` but no parent".to_owned(),
            ),
            (
                RecoverableJobRowProjection {
                    serialized_job_outputs: None,
                    ..row(JobState::CommitReady)
                },
                "is commit-ready without outputs".to_owned(),
            ),
            (
                row_without_termination_tasks(JobState::CommitReady),
                "is commit-ready without a commit task".to_owned(),
            ),
            (
                row_without_termination_tasks(JobState::CleanupReady),
                "is cleanup-ready without a cleanup task".to_owned(),
            ),
            (
                row(JobState::Succeeded),
                format!("is loaded for recovery while {}", JobState::Succeeded),
            ),
        ] {
            let expected_message = format!("job `{JOB_ID}` {expected_message}");
            let error = RecoverableJobContext::try_from(row).err();
            assert!(
                matches!(
                    &error,
                    Some(DbError::CorruptedDbState(message)) if *message == expected_message
                ),
                "expected `{expected_message}`, got {error:?}"
            );
        }
    }
}
