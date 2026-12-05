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
use crate::test_hooks::HookContext;
use crate::test_hooks::HookPoint;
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
/// 3. Recovers the trees in parallel, each in its own task (see [`recover_tree`]).
///
/// A broken tree fails as a whole and doesn't fail the startup. Otherwise, the recovery is
/// fail-fast:
///
/// * An error or a panic of any tree's recovery fails the whole recovery, and so the startup, and
///   aborts the recoveries of the other trees.
/// * The failures already written for broken trees stay committed.
/// * A corrupted row (see [`InternalJobOrchestration::get_recoverable_jobs`]) fails every startup
///   before any tree is checked, until an operator fixes or removes the row.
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
/// * [`join_fail_fast`]'s errors, with [`recover_tree`]'s errors as the errors of the tasks.
pub(super) async fn recover_trees<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: InternalJobOrchestration + 'static,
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
    for tree in LoadedTree::group(contexts, child_state_counts) {
        tree_recoveries.spawn(recover_tree(
            tree,
            db.clone(),
            shutdown_handle.clone(),
            inbound_queue_sender.clone(),
            task_instance_pool_connector.clone(),
            hooks.clone(),
        ));
    }
    let mut recovered_trees: Vec<_> = join_fail_fast(tree_recoveries)
        .await?
        .into_iter()
        .flatten()
        .collect();
    recovered_trees.sort_unstable_by_key(|tree| tree.root_id().get());
    Ok(recovered_trees)
}

/// Recovers `tree` from the contexts of its loaded jobs:
///
/// 1. Checks the tree and rebuilds its structure (see [`LoadedTree::check`]).
/// 2. If the tree is broken, fails it as a whole (see [`fail_tree`]), and recovers nothing of it.
/// 3. Otherwise, recovers the control block of each loaded job, under the job's parent at its
///    loaded depth, with its job-level events going to a new control block of the tree.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The inbound queue sender type.
/// * `DbConnectorType` - The database connector type.
/// * `TaskInstancePoolConnectorType` - The task instance pool connector type.
///
/// # Returns
///
/// On success:
///
/// * [`None`] if the tree is broken, and so failed.
/// * Otherwise, the recovered tree, with the control blocks of its jobs.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`fail_tree`]'s errors.
/// * [`TestHooks::hit`]'s errors, as [`CacheError`].
/// * [`SharedJobControlBlock::recover`]'s errors, as [`CacheError::Internal`], wrapped in
///   [`InternalError::JobRecoveryFailure`].
async fn recover_tree<
    InboundQueueSenderType: InboundQueueSender,
    DbConnectorType: InternalJobOrchestration,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector,
>(
    tree: LoadedTree,
    db: DbConnectorType,
    shutdown_handle: ShutdownHandle,
    inbound_queue_sender: InboundQueueSenderType,
    task_instance_pool_connector: TaskInstancePoolConnectorType,
    hooks: TestHooks,
) -> Result<
    Option<RecoveredJobTree<InboundQueueSenderType, TaskInstancePoolConnectorType>>,
    StorageServerError,
> {
    let root_id = tree.root_id();
    hooks
        .hit(HookPoint::TreeRecoveryBeforeCheck, || -> HookContext {
            HookContext::tree(root_id, tree.job_ids())
        })
        .await
        .map_err(CacheError::from)?;
    let (structure, failed_job_ids) = match tree.check() {
        Ok(structure) => (Some(structure), Vec::new()),
        Err(failure) => (None, fail_tree(&db, root_id, failure).await?),
    };
    hooks
        .hit(HookPoint::TreeRecoveryAfterCheck, || -> HookContext {
            HookContext::tree(root_id, failed_job_ids)
        })
        .await
        .map_err(CacheError::from)?;
    let Some(structure) = structure else {
        return Ok(None);
    };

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
    Ok(Some(RecoveredJobTree {
        structure,
        jcbs,
        receivers,
    }))
}

/// Fails the broken tree rooted at `root_id` as a whole: logs `failure`, and writes its updates in
/// one fenced transaction.
///
/// # Type Parameters
///
/// * `DbConnectorType` - The database connector type.
///
/// # Returns
///
/// The IDs of the failed jobs, by ascending ID, on success.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`InternalJobOrchestration::apply_tree_transition`]'s errors.
async fn fail_tree<DbConnectorType: InternalJobOrchestration>(
    db: &DbConnectorType,
    root_id: JobId,
    failure: TreeFailure,
) -> Result<Vec<JobId>, DbError> {
    let (violation, updates) = failure.into_parts();
    let failed_job_ids: Vec<JobId> = updates.iter().map(|update| update.job_id).collect();
    tracing::error!(
        root_id = ? root_id,
        violation = % violation,
        job_ids = ? failed_job_ids,
        updates = ? updates,
        "Failing a job tree that breaks a tree invariant at startup."
    );
    db.apply_tree_transition(TreeTransition {
        updates,
        child_insertions: Vec::new(),
    })
    .await?;
    Ok(failed_job_ids)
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
    async fn a_broken_tree_fails_while_the_other_trees_are_recovered() -> anyhow::Result<()> {
        let db = MockDbConnector::default();
        let load = |id: u64, state: JobState, parent_id: Option<u64>| -> anyhow::Result<()> {
            let job_id = JobId::from(id);
            let lineage = parent_id.map(|parent_id| JobLineage {
                parent_id: JobId::from(parent_id),
                root_id: JobId::from(parent_id),
            });
            let context = RecoverableJobContext::create(
                job_id,
                ResourceGroupId::random(),
                state,
                create_validated_submission(
                    create_test_task_graph(),
                    create_test_task_graph_input(),
                ),
                Some(Vec::new()),
                lineage,
                u32::from(lineage.is_some()),
            )?;
            db.recoverable_jobs
                .lock()
                .expect("the recoverable jobs' mutex should not be poisoned")
                .push(context);
            db.states.insert(job_id, state);
            if let Some(lineage) = lineage {
                db.parents.insert(job_id, lineage.parent_id);
            }
            Ok(())
        };
        load(1, JobState::Ready, None)?;
        load(2, JobState::BlockingOnChildren, None)?;
        db.states.insert(JobId::from(3), JobState::Succeeded);
        db.parents.insert(JobId::from(3), JobId::from(2));
        load(4, JobState::Ready, None)?;
        load(5, JobState::Running, Some(4))?;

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
        let states: Vec<(u64, JobState)> = (1..=5)
            .map(|id| {
                let state = *db
                    .states
                    .get(&JobId::from(id))
                    .expect("every job should have a state");
                (id, state)
            })
            .collect();
        assert_eq!(
            states,
            [
                (1, JobState::Ready),
                (2, JobState::Failed),
                (3, JobState::Succeeded),
                (4, JobState::Cancelled),
                (5, JobState::Failed),
            ]
        );
        let mut errors: Vec<(JobId, String)> = db
            .errors
            .iter()
            .map(|entry| (*entry.key(), entry.value().clone()))
            .collect();
        errors.sort_unstable_by_key(|(job_id, _)| job_id.get());
        assert_eq!(
            errors,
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
    async fn a_failed_write_of_a_broken_tree_fails_the_recovery() -> anyhow::Result<()> {
        let db = MockDbConnector::default();
        let root_id = JobId::from(1);
        let child_id = JobId::from(2);
        let context = RecoverableJobContext::create(
            root_id,
            ResourceGroupId::random(),
            JobState::BlockingOnChildren,
            create_validated_submission(create_test_task_graph(), create_test_task_graph_input()),
            Some(Vec::new()),
            None,
            0,
        )?;
        db.recoverable_jobs
            .lock()
            .expect("the recoverable jobs' mutex should not be poisoned")
            .push(context);
        db.states.insert(root_id, JobState::BlockingOnChildren);
        db.states.insert(child_id, JobState::Succeeded);
        db.parents.insert(child_id, root_id);
        db.injected_transition_errors
            .lock()
            .expect("the injected transition errors' mutex should not be poisoned")
            .push_back(DbError::JobNotFound(root_id));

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
        assert!(
            matches!(
                result,
                Err(StorageServerError::Db(DbError::JobNotFound(id))) if id == root_id
            ),
            "{result:?}"
        );
        assert_eq!(
            db.states.get(&root_id).map(|state| *state),
            Some(JobState::BlockingOnChildren)
        );
        let errors: Vec<JobId> = db.errors.iter().map(|entry| *entry.key()).collect();
        assert_eq!(errors, []);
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
}
