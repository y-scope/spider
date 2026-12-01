//! The recovery of job trees at startup.

use spider_core::types::id::JobId;
use spider_utils::shutdown::ShutdownHandle;

use crate::cache::error::CacheError;
use crate::cache::error::InternalError;
use crate::cache::job::SharedJobControlBlock;
use crate::cache::tree::EventReceivers;
use crate::cache::tree::RecoveredRow;
use crate::cache::tree::RecoveredTree;
use crate::cache::tree::TreeControlBlock;
use crate::cache::tree::TreeStructure;
use crate::db::InternalJobOrchestration;
use crate::db::RecoverableJobContext;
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
/// 3. Recovers each tree (see [`recover_tree`]).
///
/// The recovery is fail-fast: an error of any tree fails the whole recovery, and so the startup.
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
/// Returns an error if:
///
/// * Forwards [`InternalJobOrchestration::get_recoverable_jobs`]'s return values on failure.
/// * Forwards [`recover_tree`]'s return values on failure.
pub(super) async fn recover_trees<
    InboundQueueSenderType: InboundQueueSender,
    DbConnectorType: InternalJobOrchestration,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector,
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
    let rows = db
        .get_recoverable_jobs()
        .await?
        .into_iter()
        .map(|context| (RecoveredRow::new(&context), context))
        .collect();
    let mut recovered_trees = Vec::new();
    for tree in RecoveredTree::group(rows) {
        recovered_trees.push(
            recover_tree(
                tree,
                shutdown_handle,
                inbound_queue_sender,
                task_instance_pool_connector,
                hooks,
            )
            .await?,
        );
    }
    Ok(recovered_trees)
}

/// Recovers `tree`, whose rows carry the contexts of their loaded jobs:
///
/// 1. Rebuilds the tree's structure from its rows (see [`RecoveredTree::rebuild_structure`]).
/// 2. Recovers the control block of each loaded job, under the job's parent at its depth in the
///    structure (see [`TreeStructure::depth`]), with its job-level events going to a new control
///    block of the tree.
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
/// Returns an error if:
///
/// * [`InternalError::JobNotFound`] if a loaded job is not in the tree's rebuilt structure.
/// * [`InternalError::JobRecoveryFailure`] if [`SharedJobControlBlock::recover`] fails to recover a
///   job's control block.
async fn recover_tree<
    InboundQueueSenderType: InboundQueueSender,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector,
>(
    tree: RecoveredTree<RecoverableJobContext>,
    shutdown_handle: &ShutdownHandle,
    inbound_queue_sender: &InboundQueueSenderType,
    task_instance_pool_connector: &TaskInstancePoolConnectorType,
    hooks: &TestHooks,
) -> Result<
    RecoveredJobTree<InboundQueueSenderType, TaskInstancePoolConnectorType>,
    StorageServerError,
> {
    let root_id = tree.root_id();
    let structure = tree.rebuild_structure();
    let (tree_control_block, receivers) = TreeControlBlock::new(shutdown_handle.clone());
    let contexts = tree.into_jobs();
    let mut jcbs = Vec::with_capacity(contexts.len());
    for context in contexts {
        let (job_id, state, parent_id) = (
            context.id(),
            context.state().job_state(),
            context.lineage().map(|lineage| lineage.parent_id),
        );
        let depth = structure
            .depth(job_id)
            .ok_or(CacheError::Internal(InternalError::JobNotFound(job_id)))?;
        let jcb = SharedJobControlBlock::recover(
            context,
            depth,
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
            depth = depth,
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
