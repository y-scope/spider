use std::net::IpAddr;

use async_trait::async_trait;
use spider_core::job::JobState;
use spider_core::task::TerminationTaskDescriptor;
use spider_core::types::id::ExecutionManagerId;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;
use spider_core::types::id::SchedulerId;
use spider_core::types::id::SessionId;
use spider_core::types::io::TaskOutput;
use spider_core::types::resource_group::ExternalResourceGroupCredentials;
use spider_core::types::scheduler::RegisteredScheduler;

use crate::db::error::DbError;
use crate::job_submission::ValidatedCompressedJobSubmission;
use crate::job_submission::ValidatedJobSubmission;

/// A job persisted in the database that should be rebuilt in the storage cache on startup. Jobs in
/// the following states are considered recoverable:
///
/// * [`JobState::Ready`]
/// * [`JobState::Running`]
/// * [`JobState::CommitReady`]
/// * [`JobState::CleanupReady`]
pub struct RecoverableJobContext {
    pub id: JobId,
    pub resource_group_id: ResourceGroupId,
    pub state: RecoverableJobState,
    pub submission: ValidatedJobSubmission,

    /// The job's parent and its tree's root, or [`None`] for a root.
    pub lineage: Option<JobLineage>,
}

/// The state of a recoverable job, with the data that the state needs.
#[derive(Debug, PartialEq, Eq)]
pub enum RecoverableJobState {
    Ready,
    Running,
    CommitReady {
        commit_task: TerminationTaskDescriptor,
        outputs: Vec<TaskOutput>,
    },
    CleanupReady {
        cleanup_task: TerminationTaskDescriptor,
    },
}

impl RecoverableJobState {
    /// # Returns
    ///
    /// The job state.
    #[must_use]
    pub const fn job_state(&self) -> JobState {
        match self {
            Self::Ready => JobState::Ready,
            Self::Running => JobState::Running,
            Self::CommitReady { .. } => JobState::CommitReady,
            Self::CleanupReady { .. } => JobState::CleanupReady,
        }
    }
}

/// The parent of a child job and the root of its tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobLineage {
    pub parent_id: JobId,
    pub root_id: JobId,
}

/// The number of child rows of one job in one state.
#[derive(Debug, PartialEq, Eq)]
pub struct ChildStateCount {
    pub parent_id: JobId,
    pub state: JobState,
    pub num_children: u64,
}

/// One guarded job state update of a tree transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobStateUpdate {
    pub job_id: JobId,

    /// The exact state the job's row must be in.
    pub from: JobState,

    pub to: JobState,

    /// The job outputs to persist, if any.
    pub outputs: Option<Vec<TaskOutput>>,

    /// The error message to persist, if any.
    pub error_message: Option<String>,
}

impl JobStateUpdate {
    /// Factory function.
    ///
    /// # Returns
    ///
    /// An update of `job_id` from `from` to `to` that writes no outputs and no error message.
    #[must_use]
    pub const fn new(job_id: JobId, from: JobState, to: JobState) -> Self {
        Self {
            job_id,
            from,
            to,
            outputs: None,
            error_message: None,
        }
    }
}

/// One child job row to insert in [`JobState::Running`] in a tree transition, under `parent_id` in
/// the tree of `root_id`. Its compressed job submission is stored verbatim.
///
/// # Type Parameters
///
/// * `'buffer_lifetime` - The lifetime of the compressed job submission that the insertion borrows.
#[derive(Clone, PartialEq, Eq)]
pub struct ChildJobInsertion<'buffer_lifetime> {
    pub parent_id: JobId,
    pub root_id: JobId,
    pub resource_group_id: ResourceGroupId,
    pub compressed_job_submission: &'buffer_lifetime ValidatedCompressedJobSubmission,
}

impl ChildJobInsertion<'_> {
    /// # Returns
    ///
    /// The total size of the child's compressed serialized task graph and job inputs.
    #[must_use]
    pub const fn payload_size(&self) -> u64 {
        self.compressed_job_submission.size()
    }
}

impl std::fmt::Debug for ChildJobInsertion<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChildJobInsertion")
            .field("parent_id", &self.parent_id)
            .field("root_id", &self.root_id)
            .field("resource_group_id", &self.resource_group_id)
            .field(
                "compressed_serialized_task_graph_size",
                &self
                    .compressed_job_submission
                    .compressed_serialized_task_graph()
                    .len(),
            )
            .field(
                "compressed_serialized_job_inputs_size",
                &self
                    .compressed_job_submission
                    .compressed_serialized_job_inputs()
                    .len(),
            )
            .finish()
    }
}

/// The database part of one tree state transaction: every job row it updates and every child row it
/// inserts.
///
/// # Type Parameters
///
/// * `'buffer_lifetime` - The lifetime of the compressed job submissions that its child insertions
///   borrow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeTransition<'buffer_lifetime> {
    /// At most one update per job.
    pub updates: Vec<JobStateUpdate>,

    pub child_insertions: Vec<ChildJobInsertion<'buffer_lifetime>>,
}

/// The database storage interface. A database storage must implement the following traits:
///
/// * [`ExternalJobOrchestration`]
/// * [`InternalJobOrchestration`]
/// * [`ResourceGroupManagement`]
/// * [`ExecutionManagerLivenessManagement`]
/// * [`SchedulerRegistrationManagement`]
/// * [`SessionManagement`]
#[async_trait]
pub trait DbStorage:
    ExternalJobOrchestration
    + InternalJobOrchestration
    + ResourceGroupManagement
    + ExecutionManagerLivenessManagement
    + SchedulerRegistrationManagement
    + SessionManagement {
}

/// Defines the user-facing storage interface for job storage in the database.
#[async_trait]
pub trait ExternalJobOrchestration {
    /// Registers a job in the database.
    ///
    /// # Parameters
    ///
    /// * `resource_group_id` - The owner of the created job.
    /// * `compressed_job_submission` - The compressed serializations of a validated job submission
    ///   to persist verbatim.
    ///
    /// # Returns
    ///
    /// The ID of the submitted job on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::ResourceGroupNotFound`] if the `resource_group_id` does not exist.
    /// * [`DbError::Fenced`] if a newer storage session has fenced this one off.
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn register(
        &self,
        resource_group_id: ResourceGroupId,
        compressed_job_submission: &ValidatedCompressedJobSubmission,
    ) -> Result<JobId, DbError>;

    /// Gets the state of a job.
    ///
    /// # Parameters
    ///
    /// * `job_id` - The ID of the job.
    ///
    /// # Returns
    ///
    /// The state of the job on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::JobNotFound`] if the `job_id` does not exist.
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn get_state(&self, job_id: JobId) -> Result<JobState, DbError>;

    /// Gets the state of a job and the ID of its parent.
    ///
    /// # Parameters
    ///
    /// * `job_id` - The ID of the job.
    ///
    /// # Returns
    ///
    /// A tuple on success, containing:
    ///
    /// * The state of the job.
    /// * The ID of the job's parent, or [`None`] if the job is a root.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::JobNotFound`] if the `job_id` does not exist.
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn get_state_and_parent(
        &self,
        job_id: JobId,
    ) -> Result<(JobState, Option<JobId>), DbError>;

    /// Gets the outputs of a job.
    ///
    /// # Parameters
    ///
    /// * `job_id` - The ID of the job.
    ///
    /// # Returns
    ///
    /// The outputs of the job on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::JobNotFound`] if the `job_id` does not exist.
    /// * [`DbError::UnexpectedJobState`] if the job is not in [`JobState::Succeeded`] state.
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::ValueDeserializationFailure`] if the job outputs deserialization fails.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn get_outputs(&self, job_id: JobId) -> Result<Vec<TaskOutput>, DbError>;

    /// Gets the error message of a job.
    ///
    /// # Parameters
    ///
    /// * `job_id` - The ID of the job.
    ///
    /// # Returns
    ///
    /// The error message of the job on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::JobNotFound`] if the `job_id` does not exist.
    /// * [`DbError::UnexpectedJobState`] if the job is not in [`JobState::Failed`] state.
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn get_error(&self, job_id: JobId) -> Result<String, DbError>;
}

/// Defines the internal storage interface for job storage in the database.
#[async_trait]
pub trait InternalJobOrchestration: Clone + Send + Sync {
    /// Writes one tree transition in a single fenced database transaction.
    ///
    /// Every update is guarded by its exact `from` state, and every child is inserted in
    /// [`JobState::Running`] after every update. Nothing is written unless every update matches its
    /// row and every child is inserted.
    ///
    /// # Parameters
    ///
    /// * `transition` - The updates and the child insertions to write.
    ///
    /// # Returns
    ///
    /// The IDs of the inserted child jobs, in the order of `transition.child_insertions`, on
    /// success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::Fenced`] if a newer storage session has fenced this one off.
    /// * [`DbError::OutputsTooLarge`] if an update's serialized outputs and error message together
    ///   are too large for one statement. Nothing is sent to the database then.
    /// * [`DbError::ErrorMessageTooLarge`] if an update's error message alone is too large for one
    ///   statement. Nothing is sent to the database then.
    /// * [`DbError::ChildTooLarge`] if a child insertion's payload is too large for one statement.
    ///   Nothing is sent to the database then.
    /// * [`DbError::PayloadRejected`] if the database rejects a child insertion's payload as too
    ///   large, including by breaking the connection while the payload is sent.
    /// * [`DbError::ValueSerializationFailure`] if an update's outputs fail to serialize.
    /// * [`DbError::CorruptedDbState`] if:
    ///   * An update's row is missing or not in its `from` state.
    ///   * The storage fence row does not exist.
    ///   * The database returns a different number of child IDs than it was asked to insert.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn apply_tree_transition(
        &self,
        transition: TreeTransition<'_>,
    ) -> Result<Vec<JobId>, DbError>;

    /// # Returns
    ///
    /// The maximum payload of one statement of [`Self::apply_tree_transition`], which also bounds
    /// the compressed serialized size of one child job.
    fn max_statement_payload(&self) -> u64;

    /// Deletes all expired terminated jobs.
    ///
    /// # Parameters
    ///
    /// * `expire_after_sec` - The duration after termination which a job is considered expired, in
    ///   seconds.
    ///
    /// # Returns
    ///
    /// The IDs of the deleted jobs on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::Fenced`] if a newer storage session has fenced this one off.
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn delete_expired_terminated_jobs(
        &self,
        expire_after_sec: u64,
    ) -> Result<Vec<JobId>, DbError>;

    /// Gets all jobs that should be recovered and cached in the storage service startup.
    ///
    /// # Returns
    ///
    /// All persisted jobs in [`JobState::Ready`], [`JobState::Running`], [`JobState::CommitReady`]
    /// or [`JobState::CleanupReady`], each with its parent and its tree's root, on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::CorruptedDbState`] if a persisted job's row is corrupted:
    ///   * Its submission is invalid.
    ///   * It has only one of a parent and a root.
    ///   * It is commit-ready without outputs.
    ///   * It is commit-ready without a commit task, or cleanup-ready without a cleanup task.
    /// * [`DbError::TaskGraphDeserializationFailure`] if a persisted task graph is invalid.
    /// * [`DbError::ValueDeserializationFailure`] if persisted inputs or outputs are invalid.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn get_recoverable_jobs(&self) -> Result<Vec<RecoverableJobContext>, DbError>;

    /// Counts the child rows of each job of `parent_ids` by state.
    ///
    /// This operation is not atomic: each batch of `parent_ids` is counted by its own statement, so
    /// the counts of different batches may come from different snapshots of the database.
    ///
    /// # Parameters
    ///
    /// * `parent_ids` - The IDs of the jobs whose child rows to count.
    ///
    /// # Returns
    ///
    /// The number of child rows of each job of `parent_ids` in each state in which it has at least
    /// one, on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn count_children_by_state(
        &self,
        parent_ids: &[JobId],
    ) -> Result<Vec<ChildStateCount>, DbError>;
}

/// Defines the storage interface for resource group management in the database.
#[async_trait]
pub trait ResourceGroupManagement {
    /// Adds a resource group to the database.
    ///
    /// # Parameters
    ///
    /// * `credentials` - The external ID and password of the resource group to add.
    ///
    /// # Returns
    ///
    /// The ID of the created resource group on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::ResourceGroupAlreadyExists`] if the external resource group ID already exists.
    /// * [`DbError::CorruptedDbState`] if the data in the DB is corrupted.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn add(
        &self,
        credentials: ExternalResourceGroupCredentials,
    ) -> Result<ResourceGroupId, DbError>;

    /// Adds a resource group or verifies the password of an existing resource group.
    ///
    /// Existing resource groups keep their ID and password.
    ///
    /// # Parameters
    ///
    /// * `credentials` - The external ID and password of the resource group.
    ///
    /// # Returns
    ///
    /// The ID of the created or authenticated resource group on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::InvalidPassword`] if the existing resource group's password is incorrect.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn add_or_verify(
        &self,
        credentials: ExternalResourceGroupCredentials,
    ) -> Result<ResourceGroupId, DbError>;

    /// Verifies the password of a resource group.
    ///
    /// # Parameters
    ///
    /// * `resource_group_id` - The ID of the resource group to verify.
    /// * `password` - The hashed password to verify.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::ResourceGroupNotFound`] if the `resource_group_id` does not exist.
    /// * [`DbError::InvalidPassword`] if the password is incorrect.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn verify(
        &self,
        resource_group_id: ResourceGroupId,
        password: &[u8],
    ) -> Result<(), DbError>;

    /// Deletes a resource group from the database.
    ///
    /// This function deletes all jobs belonging to the resource group before deleting the resource
    /// group.
    ///
    /// # Parameters
    ///
    /// * `resource_group_id` - The ID of the resource group to delete.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::ResourceGroupNotFound`] if the `resource_group_id` does not exist.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn delete(&self, resource_group_id: ResourceGroupId) -> Result<(), DbError>;
}

/// Defines the storage interface for execution manager liveness management in the database.
#[async_trait]
pub trait ExecutionManagerLivenessManagement: Clone + Send + Sync {
    /// Registers an execution manager in the database.
    ///
    /// # Parameters
    ///
    /// * `ip_address` - The execution manager IP address.
    /// * `resource_group_credentials` - The external ID and password of the resource group to bind
    ///   the execution manager to, or [`None`] for a general execution manager.
    ///
    /// # Returns
    ///
    /// A tuple on success, containing:
    ///
    /// * The ID of the registered execution manager.
    /// * The ID of the resource group to which the execution manager is dedicated, if any.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::ExternalResourceGroupNotFound`] if the external resource group ID does not
    ///   exist.
    /// * [`DbError::InvalidPassword`] if the resource group password is incorrect.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn register_execution_manager(
        &self,
        ip_address: IpAddr,
        resource_group_credentials: Option<ExternalResourceGroupCredentials>,
    ) -> Result<(ExecutionManagerId, Option<ResourceGroupId>), DbError>;

    /// Updates the heartbeat of an alive execution manager.
    ///
    /// # Parameters
    ///
    /// * `execution_manager_id` - The ID of the execution manager to update.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::IllegalExecutionManagerId`] if the execution manager ID is illegal.
    /// * [`DbError::ExecutionManagerAlreadyDead`] if the execution manager is dead.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn update_execution_manager_heartbeat(
        &self,
        execution_manager_id: ExecutionManagerId,
    ) -> Result<(), DbError>;

    /// Checks whether the execution manager with the given ID is alive.
    ///
    /// # Parameters
    ///
    /// * `execution_manager_id` - The execution manager ID to check.
    ///
    /// # Returns
    ///
    /// Whether the execution manager is alive on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::IllegalExecutionManagerId`] if the execution manager ID is illegal.
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn is_execution_manager_alive(
        &self,
        execution_manager_id: ExecutionManagerId,
    ) -> Result<bool, DbError>;

    /// Marks stale execution managers dead and returns their IDs.
    ///
    /// This operation is atomic: once an execution manager is marked dead and returned by a call of
    /// this method, it will not be returned again in subsequent calls.
    ///
    /// # Parameters
    ///
    /// * `stale_after_sec` - The seconds after the last heartbeat which makes an execution manager
    ///   stale.
    ///
    /// # Returns
    ///
    /// A vector of dead execution manager IDs on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn get_dead_execution_managers(
        &self,
        stale_after_sec: u64,
    ) -> Result<Vec<ExecutionManagerId>, DbError>;
}

/// Defines the storage interface for scheduler registration in the database.
#[async_trait]
pub trait SchedulerRegistrationManagement: Clone + Send + Sync {
    /// Registers the scheduler in the database.
    ///
    /// For now, only one scheduler can be registered at a time. Registering a new scheduler removes
    /// any previously registered scheduler before allocating the new scheduler ID.
    ///
    /// # Parameters
    ///
    /// * `host` - The scheduler host.
    /// * `port` - The scheduler port.
    ///
    /// # Returns
    ///
    /// The ID of the registered scheduler on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn register_scheduler(&self, host: &str, port: u16) -> Result<SchedulerId, DbError>;

    /// Gets registered schedulers.
    ///
    /// # Returns
    ///
    /// The registered schedulers on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn get_schedulers(&self) -> Result<Vec<RegisteredScheduler>, DbError>;

    /// Checks whether the scheduler with the given ID is registered.
    ///
    /// # Parameters
    ///
    /// * `scheduler_id` - The scheduler ID to check.
    ///
    /// # Returns
    ///
    /// Whether the scheduler is registered on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`DbError::Sql`] if a DB operation fails.
    async fn is_scheduler_registered(&self, scheduler_id: SchedulerId) -> Result<bool, DbError>;
}

/// Defines the storage interface for session management.
///
/// A session ID is a monotonically increasing value that bumps each time the storage layer
/// reconnects. Callers can use it to detect and reject stale requests from previous sessions.
pub trait SessionManagement {
    /// # Returns
    ///
    /// The current session ID.
    fn session_id(&self) -> SessionId;
}
