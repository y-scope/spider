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
use crate::cache::tree::TreeStructure;
use crate::db::InternalJobOrchestration;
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
/// 1. Loads every recoverable job.
/// 2. Groups the jobs into trees by their roots.
/// 3. Recovers the trees in parallel, each in its own task (see [`recover_tree`]).
///
/// The recovery is fail-fast: an error or a panic of any tree's recovery fails the whole recovery,
/// and so the startup, and aborts the recoveries of the other trees.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The inbound queue sender type.
/// * `DbConnectorType` - The database connector type.
/// * `TaskInstancePoolConnectorType` - The task instance pool connector type.
///
/// # Returns
///
/// The recovered trees, by ascending root ID, on success.
///
/// # Errors
///
/// ## Returned directly
///
/// * [`CacheError::ServiceStopping`] if the task recovering a tree is cancelled.
/// * [`InternalError::TreeRecoveryPanicked`] if the task recovering a tree panics.
///
/// ## Forwarded from calls
///
/// * [`InternalJobOrchestration::get_recoverable_jobs`]'s errors.
///
/// ## Forwarded from values
///
/// * The errors of the tasks recovering the trees, which are [`recover_tree`]'s errors.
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
    let mut tree_recoveries = JoinSet::new();
    for tree in LoadedTree::group(contexts) {
        tree_recoveries.spawn(recover_tree(
            tree,
            shutdown_handle.clone(),
            inbound_queue_sender.clone(),
            task_instance_pool_connector.clone(),
            hooks.clone(),
        ));
    }
    let mut recovered_trees = Vec::with_capacity(tree_recoveries.len());
    while let Some(join_result) = tree_recoveries.join_next().await {
        // yscope-linter: allow(errors-doc-opaque): each task's result carries `recover_tree`'s
        // errors, documented under `Forwarded from values`
        recovered_trees.push(join_result.map_err(recovery_join_error_to_cache_error)??);
    }
    recovered_trees.sort_unstable_by_key(|tree| tree.root_id().get());
    Ok(recovered_trees)
}

/// Recovers `tree` from the contexts of its loaded jobs:
///
/// 1. Rebuilds the tree's structure (see [`LoadedTree::rebuild_structure`]).
/// 2. Recovers the control block of each loaded job, under the job's parent at its loaded depth,
///    with its job-level events going to a new control block of the tree.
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
    shutdown_handle: ShutdownHandle,
    inbound_queue_sender: InboundQueueSenderType,
    task_instance_pool_connector: TaskInstancePoolConnectorType,
    hooks: TestHooks,
) -> Result<
    RecoveredJobTree<InboundQueueSenderType, TaskInstancePoolConnectorType>,
    StorageServerError,
> {
    let structure = tree.rebuild_structure();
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
    use spider_core::job::JobState;
    use spider_core::types::id::ResourceGroupId;

    use super::*;
    use crate::db::RecoverableJobContext;
    use crate::job_submission::create_validated_submission;
    use crate::state::test_utils::MockDbConnector;
    use crate::state::test_utils::MockInboundQueueSender;
    use crate::state::test_utils::MockTaskInstancePoolConnector;
    use crate::state::test_utils::create_test_task_graph;
    use crate::state::test_utils::create_test_task_graph_input;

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
}
