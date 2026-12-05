//! The recovery of job trees at startup.

use spider_core::types::id::JobId;
use spider_utils::shutdown::ShutdownHandle;
use tokio::task::JoinError;
use tokio::task::JoinSet;

use crate::cache::error::CacheError;
use crate::cache::error::InternalError;
use crate::cache::job::SharedJobControlBlock;
use crate::cache::tree::EventReceivers;
use crate::cache::tree::LoadedTree;
use crate::cache::tree::TreeControlBlock;
use crate::cache::tree::TreeFailure;
use crate::cache::tree::TreeStructure;
use crate::db::DbError;
use crate::db::InternalJobOrchestration;
use crate::db::RecoverableJobContext;
use crate::db::TreeTransition;
use crate::inbound_queue::InboundQueueSender;
use crate::state::StorageServerError;
use crate::task_instance_pool::TaskInstancePoolConnector;
use crate::test_hooks::TestHooks;

/// A job tree recovered at startup, before its committer starts: its structure, which is not
/// quiescent, the control blocks of its non-terminal jobs, one per job of the structure, and the
/// receivers of the events of its tree control block. Only [`recover_trees`] builds one.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The inbound queue sender type.
/// * `TaskInstancePoolConnectorType` - The task instance pool connector type.
pub(super) struct RecoveredJobTree<
    InboundQueueSenderType: InboundQueueSender,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector,
> {
    structure: TreeStructure,
    jcbs: Vec<SharedJobControlBlock<InboundQueueSenderType, TaskInstancePoolConnectorType>>,
    receivers: EventReceivers,
}

impl<
    InboundQueueSenderType: InboundQueueSender,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector,
> RecoveredJobTree<InboundQueueSenderType, TaskInstancePoolConnectorType>
{
    /// # Returns
    ///
    /// The ID of the tree's root.
    #[must_use]
    pub(super) const fn root_id(&self) -> JobId {
        self.structure.root_id()
    }

    /// # Returns
    ///
    /// The control blocks of the tree's non-terminal jobs.
    #[must_use]
    pub(super) fn jcbs(
        &self,
    ) -> &[SharedJobControlBlock<InboundQueueSenderType, TaskInstancePoolConnectorType>] {
        &self.jcbs
    }

    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The tree's structure.
    /// * The control blocks of the tree's non-terminal jobs, one per job of the structure.
    /// * The receivers of the tree's events.
    #[must_use]
    pub(super) fn into_parts(
        self,
    ) -> (
        TreeStructure,
        Vec<SharedJobControlBlock<InboundQueueSenderType, TaskInstancePoolConnectorType>>,
        EventReceivers,
    ) {
        (self.structure, self.jcbs, self.receivers)
    }
}

/// Recovers every job tree that has a recoverable job from the database, with `hooks` as the test
/// hooks of their jobs:
///
/// 1. Loads every recoverable job, and counts the child rows of each by state.
/// 2. Groups the jobs into trees by their roots.
/// 3. Checks every tree, and rebuilds the structure of each healthy one (see
///    [`LoadedTree::check`]).
/// 4. Starts recovering each healthy tree as soon as it passes its check, each in its own task (see
///    [`recover_tree`]). The healthy trees recover in parallel, and may recover while the failures
///    of the broken trees are written.
/// 5. Fails every broken tree as a whole, all in one fenced transaction (see [`fail_trees`]).
/// 6. Waits for the recoveries of the healthy trees.
///
/// A broken tree doesn't fail the startup. Otherwise, the recovery is fail-fast:
///
/// * A corrupted row (see [`InternalJobOrchestration::get_recoverable_jobs`]) fails every startup
///   before any tree is checked, until an operator fixes or removes the row.
/// * A failed write of the broken trees' failures fails the startup and writes none of them, so
///   that the next startup checks them all again. The recoveries of the healthy trees, which have
///   no side effects, are aborted, and the trees that they recovered are discarded.
/// * An error or a panic of any healthy tree's recovery fails the whole recovery, and so the
///   startup, and aborts the recoveries of the other trees. It's only seen once the failures of the
///   broken trees are written, so that they stay committed.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The inbound queue sender type.
/// * `DbConnectorType` - The database connector type.
/// * `TaskInstancePoolConnectorType` - The task instance pool connector type.
///
/// # Returns
///
/// The recovered trees that are not broken, by ascending root ID, on success.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`InternalJobOrchestration::get_recoverable_jobs`]'s errors.
/// * [`InternalJobOrchestration::count_children_by_state`]'s errors.
/// * [`fail_trees`]'s errors.
/// * [`join_fail_fast`]'s errors, with [`recover_tree`]'s errors as the errors of the tasks.
pub(super) async fn recover_trees<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: InternalJobOrchestration,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
>(
    db: &DbConnectorType,
    shutdown_handle: &ShutdownHandle,
    inbound_queue_sender: &InboundQueueSenderType,
    task_instance_pool_connector: &TaskInstancePoolConnectorType,
    hooks: &TestHooks,
) -> Result<
    Vec<RecoveredJobTree<InboundQueueSenderType, TaskInstancePoolConnectorType>>,
    StorageServerError,
> {
    let contexts = db.get_recoverable_jobs().await?;
    let job_ids: Vec<JobId> = contexts.iter().map(RecoverableJobContext::id).collect();
    let child_state_counts = db.count_children_by_state(&job_ids).await?;
    let mut tree_recoveries = JoinSet::new();
    let mut failures = Vec::new();
    for tree in LoadedTree::group(contexts, child_state_counts) {
        match tree.check() {
            Ok(structure) => {
                tree_recoveries.spawn(recover_tree(
                    tree,
                    structure,
                    shutdown_handle.clone(),
                    inbound_queue_sender.clone(),
                    task_instance_pool_connector.clone(),
                    hooks.clone(),
                ));
            }
            Err(failure) => failures.push(failure),
        }
    }
    fail_trees(db, failures).await?;
    let mut recovered_trees = join_fail_fast(tree_recoveries).await?;
    recovered_trees.sort_unstable_by_key(|tree| tree.root_id().get());
    Ok(recovered_trees)
}

/// Recovers `tree`, a tree that keeps every tree invariant, with `structure` as its rebuilt
/// structure (see [`LoadedTree::check`]): recovers the control block of each loaded job, under the
/// job's parent at its loaded depth, with its job-level events going to a new control block of the
/// tree.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The inbound queue sender type.
/// * `TaskInstancePoolConnectorType` - The task instance pool connector type.
///
/// # Returns
///
/// The recovered tree, with the control blocks of its jobs, on success.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`SharedJobControlBlock::recover`]'s errors, as [`CacheError::Internal`], wrapped in
///   [`InternalError::JobRecoveryFailure`].
async fn recover_tree<
    InboundQueueSenderType: InboundQueueSender,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector,
>(
    tree: LoadedTree,
    structure: TreeStructure,
    shutdown_handle: ShutdownHandle,
    inbound_queue_sender: InboundQueueSenderType,
    task_instance_pool_connector: TaskInstancePoolConnectorType,
    hooks: TestHooks,
) -> Result<
    RecoveredJobTree<InboundQueueSenderType, TaskInstancePoolConnectorType>,
    StorageServerError,
> {
    let (root_id, contexts) = tree.into_parts();
    let (tree_control_block, receivers) = TreeControlBlock::new(shutdown_handle);
    let mut jcbs = Vec::with_capacity(contexts.len());
    for context in contexts {
        let (job_id, state, parent_id) = (
            context.id(),
            context.state().job_state(),
            context.lineage().map(|lineage| lineage.parent_id),
        );
        let jcb = SharedJobControlBlock::recover(
            context,
            inbound_queue_sender.clone(),
            task_instance_pool_connector.clone(),
            hooks.clone(),
            tree_control_block.clone(),
        )
        .await
        .map_err(|source| {
            CacheError::Internal(InternalError::JobRecoveryFailure {
                job_id,
                root_id,
                source: Box::new(source),
            })
        })?;
        tracing::info!(
            job_id = ? job_id,
            job_state = ? state,
            parent_id = ? parent_id,
            depth = jcb.depth(),
            "Job recovered.",
        );
        jcbs.push(jcb);
    }
    Ok(RecoveredJobTree {
        structure,
        jcbs,
        receivers,
    })
}

/// Fails each broken tree of `failures` as a whole: logs each failure, and writes the updates of
/// all of them in one fenced transaction. Writes nothing if `failures` is empty.
///
/// # Type Parameters
///
/// * `DbConnectorType` - The database connector type.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`InternalJobOrchestration::apply_tree_transition`]'s errors.
async fn fail_trees<DbConnectorType: InternalJobOrchestration>(
    db: &DbConnectorType,
    failures: Vec<TreeFailure>,
) -> Result<(), DbError> {
    if failures.is_empty() {
        return Ok(());
    }
    let mut updates = Vec::new();
    for failure in failures {
        let (root_id, violation, tree_updates) = failure.into_parts();
        let job_ids: Vec<JobId> = tree_updates.iter().map(|update| update.job_id).collect();
        tracing::error!(
            root_id = ? root_id,
            violation = % violation,
            job_ids = ? job_ids,
            updates = ? tree_updates,
            "Failing a job tree that breaks a tree invariant at startup."
        );
        updates.extend(tree_updates);
    }
    db.apply_tree_transition(TreeTransition {
        updates,
        child_insertions: Vec::new(),
    })
    .await?;
    Ok(())
}

/// Joins the tasks of `tasks` as they finish. On the first task that fails, returns its failure and
/// aborts the other tasks without waiting for them.
///
/// # Type Parameters
///
/// * `OutputType` - The output type of a task that succeeds.
///
/// # Returns
///
/// The outputs of the tasks, in the order that the tasks finish, on success.
///
/// # Errors
///
/// ## Returned directly
///
/// * [`CacheError::ServiceStopping`] if a task is cancelled.
/// * [`InternalError::TreeRecoveryPanicked`] if a task panics.
///
/// ## Forwarded from values
///
/// * The error of the first task that returns one.
async fn join_fail_fast<OutputType: 'static>(
    mut tasks: JoinSet<Result<OutputType, StorageServerError>>,
) -> Result<Vec<OutputType>, StorageServerError> {
    let mut outputs = Vec::with_capacity(tasks.len());
    while let Some(join_result) = tasks.join_next().await {
        // yscope-linter: allow(errors-doc-opaque): each task's result carries the task's error,
        // documented under `Forwarded from values`
        outputs.push(join_result.map_err(recovery_join_error_to_cache_error)??);
    }
    Ok(outputs)
}

/// # Returns
///
/// The cache error of `join_error`, the failure of the task that recovers a tree:
///
/// * [`CacheError::ServiceStopping`] if the task was cancelled.
/// * [`InternalError::TreeRecoveryPanicked`] if the task panicked.
fn recovery_join_error_to_cache_error(join_error: JoinError) -> CacheError {
    if join_error.is_cancelled() {
        CacheError::ServiceStopping
    } else {
        InternalError::TreeRecoveryPanicked(join_error).into()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use spider_core::job::JobState;
    use spider_core::types::id::ResourceGroupId;
    use tokio::sync::oneshot;

    use super::*;
    use crate::db::JobLineage;
    use crate::db::RecoverableJobContext;
    use crate::job_submission::create_validated_submission;
    use crate::state::test_utils::MockDbConnector;
    use crate::state::test_utils::MockInboundQueueSender;
    use crate::state::test_utils::MockTaskInstancePoolConnector;
    use crate::state::test_utils::create_test_task_graph;
    use crate::state::test_utils::create_test_task_graph_input;

    const JOIN_TIMEOUT: Duration = Duration::from_secs(10);

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovered_trees_are_returned_by_ascending_root_id() -> anyhow::Result<()> {
        const NUM_TREES: u64 = 64;

        let db = MockDbConnector::default();
        for root_id in (1..=NUM_TREES).rev() {
            let context = RecoverableJobContext::create(
                JobId::from(root_id),
                ResourceGroupId::random(),
                JobState::Ready,
                create_validated_submission(
                    create_test_task_graph(),
                    create_test_task_graph_input(),
                ),
                None,
                None,
                0,
            )?;
            db.recoverable_jobs
                .lock()
                .expect("the recoverable jobs' mutex should not be poisoned")
                .push(context);
        }

        let recovered_trees = recover_trees(
            &db,
            &ShutdownHandle::new(),
            &MockInboundQueueSender,
            &MockTaskInstancePoolConnector,
            &TestHooks::default(),
        )
        .await?;
        assert_eq!(
            recovered_trees
                .iter()
                .map(RecoveredJobTree::root_id)
                .collect::<Vec<_>>(),
            (1..=NUM_TREES).map(JobId::from).collect::<Vec<_>>()
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn broken_trees_fail_while_the_other_trees_are_recovered() -> anyhow::Result<()> {
        let db = MockDbConnector::default();
        load(&db, 1, JobState::Ready, None);
        load(&db, 2, JobState::BlockingOnChildren, None);
        db.states.insert(JobId::from(3), JobState::Succeeded);
        db.parents.insert(JobId::from(3), JobId::from(2));
        load(&db, 4, JobState::Ready, None);
        load(&db, 5, JobState::Running, Some(4));

        let recovered_trees = recover_trees(
            &db,
            &ShutdownHandle::new(),
            &MockInboundQueueSender,
            &MockTaskInstancePoolConnector,
            &TestHooks::default(),
        )
        .await?;
        assert_eq!(
            recovered_trees
                .iter()
                .map(RecoveredJobTree::root_id)
                .collect::<Vec<_>>(),
            [JobId::from(1)]
        );
        assert_eq!(
            states(&db, 5),
            [
                (1, JobState::Ready),
                (2, JobState::Failed),
                (3, JobState::Succeeded),
                (4, JobState::Cancelled),
                (5, JobState::Failed),
            ]
        );
        assert_eq!(
            errors(&db),
            [
                (
                    JobId::from(2),
                    "tree invariant violation: I2: the job 2 blocks on its children without an \
                     active child"
                        .to_owned()
                ),
                (
                    JobId::from(5),
                    "tree invariant violation: I1: the job 4 has child rows without having \
                     registered children"
                        .to_owned()
                ),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_write_of_the_broken_trees_fails_the_recovery_and_fails_no_tree()
    -> anyhow::Result<()> {
        let db = MockDbConnector::default();
        load(&db, 1, JobState::BlockingOnChildren, None);
        db.states.insert(JobId::from(2), JobState::Succeeded);
        db.parents.insert(JobId::from(2), JobId::from(1));
        load(&db, 3, JobState::Ready, None);
        load(&db, 4, JobState::Running, Some(3));
        db.states.insert(JobId::from(4), JobState::Succeeded);

        let result = recover_trees(
            &db,
            &ShutdownHandle::new(),
            &MockInboundQueueSender,
            &MockTaskInstancePoolConnector,
            &TestHooks::default(),
        )
        .await
        .map(|recovered_trees| {
            recovered_trees
                .iter()
                .map(RecoveredJobTree::root_id)
                .collect::<Vec<_>>()
        });
        let expected_message = format!(
            "expected job {:?} in state {}, found {:?}",
            JobId::from(4),
            JobState::Running,
            Some(JobState::Succeeded)
        );
        assert!(
            matches!(
                &result,
                Err(StorageServerError::Db(DbError::CorruptedDbState(message)))
                    if *message == expected_message
            ),
            "{result:?}"
        );
        assert_eq!(
            states(&db, 4),
            [
                (1, JobState::BlockingOnChildren),
                (2, JobState::Succeeded),
                (3, JobState::Ready),
                (4, JobState::Succeeded),
            ]
        );
        assert_eq!(errors(&db), []);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_task_fails_the_join_at_once_and_aborts_the_pending_tasks()
    -> anyhow::Result<()> {
        const FAILED_JOB_ID: JobId = JobId::from(7);

        let (dropped_sender, dropped_receiver) = oneshot::channel::<()>();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let _dropped_sender = dropped_sender;
            std::future::pending::<Result<(), StorageServerError>>().await
        });
        tasks.spawn(async { Err(StorageServerError::JobNotFound(FAILED_JOB_ID)) });

        let result = tokio::time::timeout(JOIN_TIMEOUT, join_fail_fast(tasks)).await?;
        assert!(
            matches!(
                result,
                Err(StorageServerError::JobNotFound(job_id)) if job_id == FAILED_JOB_ID
            ),
            "the join should fail with the failed task's error, got {result:?}"
        );
        assert!(
            tokio::time::timeout(JOIN_TIMEOUT, dropped_receiver)
                .await?
                .is_err(),
            "the pending task should be aborted"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_panicked_task_fails_the_join_as_a_panicked_tree_recovery() -> anyhow::Result<()> {
        let mut tasks: JoinSet<Result<(), StorageServerError>> = JoinSet::new();
        tasks.spawn(async { panic!("the tree recovery panics") });

        let result = tokio::time::timeout(JOIN_TIMEOUT, join_fail_fast(tasks)).await?;
        assert!(
            matches!(
                &result,
                Err(StorageServerError::Cache(CacheError::Internal(
                    InternalError::TreeRecoveryPanicked(join_error)
                ))) if join_error.is_panic()
            ),
            "the join should fail with a panicked tree recovery, got {result:?}"
        );
        Ok(())
    }

    /// Loads the job `id` as a recoverable job in `state`, as a child of `parent_id` if any, with
    /// its row in `db`.
    ///
    /// # Panics
    ///
    /// Panics if the job's context can't be created.
    fn load(db: &MockDbConnector, id: u64, state: JobState, parent_id: Option<u64>) {
        let job_id = JobId::from(id);
        let lineage = parent_id.map(|parent_id| JobLineage {
            parent_id: JobId::from(parent_id),
            root_id: JobId::from(parent_id),
        });
        let context = RecoverableJobContext::create(
            job_id,
            ResourceGroupId::random(),
            state,
            create_validated_submission(create_test_task_graph(), create_test_task_graph_input()),
            Some(Vec::new()),
            lineage,
            u32::from(lineage.is_some()),
        )
        .expect("the job's context should be created");
        db.recoverable_jobs
            .lock()
            .expect("the recoverable jobs' mutex should not be poisoned")
            .push(context);
        db.states.insert(job_id, state);
        if let Some(lineage) = lineage {
            db.parents.insert(job_id, lineage.parent_id);
        }
    }

    /// # Returns
    ///
    /// The states of the jobs `1..=max_id` in `db`, by ascending ID.
    ///
    /// # Panics
    ///
    /// Panics if a job has no state.
    fn states(db: &MockDbConnector, max_id: u64) -> Vec<(u64, JobState)> {
        (1..=max_id)
            .map(|id| {
                let state = *db
                    .states
                    .get(&JobId::from(id))
                    .expect("every job should have a state");
                (id, state)
            })
            .collect()
    }

    /// # Returns
    ///
    /// The error messages of the jobs in `db`, by ascending ID.
    fn errors(db: &MockDbConnector) -> Vec<(JobId, String)> {
        let mut errors: Vec<(JobId, String)> = db
            .errors
            .iter()
            .map(|entry| (*entry.key(), entry.value().clone()))
            .collect();
        errors.sort_unstable_by_key(|(job_id, _)| job_id.get());
        errors
    }
}
