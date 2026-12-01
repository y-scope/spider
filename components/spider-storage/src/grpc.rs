//! gRPC service adapters for the storage service.

use async_trait::async_trait;
use spider_core::job::submission::TaskSuccessOutcome;
use spider_core::types::id::TaskId;
use spider_core::types::io::SerializedTaskOutputs;
use spider_proto_rust::common;
use spider_proto_rust::storage::ExecutionManagerLivenessService;
use spider_proto_rust::storage::InboundQueueService;
use spider_proto_rust::storage::JobOrchestrationService;
use spider_proto_rust::storage::ResourceGroupManagementService;
use spider_proto_rust::storage::SchedulerRegistration;
use spider_proto_rust::storage::SchedulerRegistrationService;
use spider_proto_rust::storage::SessionManagementService;
use spider_proto_rust::storage::TaskInstanceManagementService;
use spider_proto_rust::storage::{self};
use spider_proto_rust::unpack::RequestUnpack;
use spider_utils::shutdown::ShutdownHandle;
use tonic::Request;
use tonic::Response;
use tonic::Status;

use crate::cache::error::CacheError;
use crate::db::DbError;
use crate::db::DbStorage;
use crate::inbound_queue::InboundQueueEntry;
use crate::inbound_queue::InboundQueueSender;
use crate::state::ServiceState;
use crate::state::StorageServerError;
use crate::task_instance_pool::TaskInstancePoolConnector;

/// gRPC adapter over a storage [`ServiceState`].
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The inbound queue sender type.
/// * `DbConnectorType` - The database connector type.
/// * `TaskInstancePoolConnectorType` - The task instance pool connector type.
#[derive(Clone)]
pub struct GrpcServiceState<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> {
    inner: ServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>,
    shutdown_handle: ShutdownHandle,
}

impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    /// Factory function.
    ///
    /// # Returns
    ///
    /// A new [`GrpcServiceState`] wrapping [`ServiceState`].
    #[must_use]
    pub const fn new(
        inner: ServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>,
        shutdown_handle: ShutdownHandle,
    ) -> Self {
        Self {
            inner,
            shutdown_handle,
        }
    }

    /// Error handler for job orchestration service errors.
    ///
    /// This function maps the given [`StorageServerError`] to a [`Status`] that can be sent to the
    /// client. The errors are logged for observability.
    ///
    /// # Returns
    ///
    /// The [`Status`] to send to the client:
    ///
    /// * `UNAVAILABLE` if the service is shutting down.
    /// * `INTERNAL` for:
    ///   * A fatal error (the service will restart): a cache-internal error, a corrupted database,
    ///     or a storage session fenced off by a newer one.
    ///   * Any other (database or otherwise unexpected) error.
    /// * `UNAUTHENTICATED` for an unknown or unauthorized resource group.
    /// * `NOT_FOUND` for a missing job.
    /// * `FAILED_PRECONDITION` for operations on an invalid job state, or for a request issued
    ///   against a stale cache state.
    /// * `INVALID_ARGUMENT` for a malformed task graph, inputs, or request.
    pub fn job_orchestration_service_error_handler(
        &self,
        error: StorageServerError,
        tag: &'static str,
    ) -> Status {
        const SERVICE_NAME: &str = "JobOrchestration";
        match error {
            error @ StorageServerError::Db(
                DbError::ResourceGroupNotFound(_) | DbError::InvalidPassword(_),
            ) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Invalid resource group."
                );
                Status::unauthenticated("invalid resource group")
            }

            error @ StorageServerError::Db(DbError::JobNotFound(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Job not found."
                );
                Status::not_found("job not found")
            }

            error @ StorageServerError::Db(DbError::UnexpectedJobState { .. }) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Invalid job state."
                );
                Status::failed_precondition(error.to_string())
            }

            StorageServerError::Cache(CacheError::StaleState(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "The request was issued against a stale cache state."
                );
                Status::failed_precondition(error.to_string())
            }

            StorageServerError::JobNotFound(_) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Job not found."
                );
                Status::not_found("job not found")
            }

            error @ (StorageServerError::Tdl(_) | StorageServerError::BadRequest(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Invalid argument."
                );
                Status::invalid_argument(error.to_string())
            }

            _ => self.default_error_handler(SERVICE_NAME, tag, &error, false),
        }
    }

    /// Error handler for task instance management service errors.
    ///
    /// This function maps the given [`StorageServerError`] to a [`Status`] that can be sent to the
    /// client. The errors are logged for observability.
    ///
    /// # Returns
    ///
    /// The [`Status`] to send to the client:
    ///
    /// * `UNAVAILABLE` if the service is shutting down.
    /// * `INTERNAL` for:
    ///   * A fatal cache-internal error (the service will restart).
    ///   * Any other unexpected error (the service will restart).
    /// * `NOT_FOUND` for a request issued from a stale session.
    /// * `FAILED_PRECONDITION` for a request issued against a stale cache state.
    /// * `INVALID_ARGUMENT` for malformed inputs or a malformed request.
    pub fn task_instance_management_service_error_handler(
        &self,
        error: StorageServerError,
        tag: &'static str,
    ) -> Status {
        const SERVICE_NAME: &str = "TaskInstanceManagement";
        match error {
            StorageServerError::StaleSession(storage_session) => {
                tracing::warn!(
                    storage_session,
                    service = SERVICE_NAME,
                    tag,
                    "The request was issued from a stale session."
                );
                Status::not_found(format!(
                    "stale session; current storage session is {storage_session}"
                ))
            }

            StorageServerError::Cache(CacheError::StaleState(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "The request was issued from a stale cache state."
                );
                Status::failed_precondition(format!("cache stale: {error}"))
            }

            StorageServerError::JobNotFound(job_id) => {
                tracing::warn!(
                    job_id = job_id.get(),
                    service = SERVICE_NAME,
                    tag,
                    "The request attempts to access a job that does not exist in the cache."
                );
                // The absence of the job is considered a stale cache state.
                Status::failed_precondition(format!("cache stale: {error}"))
            }

            error @ (StorageServerError::Tdl(_) | StorageServerError::BadRequest(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Invalid argument."
                );
                Status::invalid_argument(error.to_string())
            }

            _ => self.default_error_handler(SERVICE_NAME, tag, &error, true),
        }
    }

    /// Error handler for inbound queue service errors.
    ///
    /// This function maps the given [`StorageServerError`] to a [`Status`] that can be sent to the
    /// client. The errors are logged for observability.
    ///
    /// # Returns
    ///
    /// The [`Status`] to send to the client:
    ///
    /// * `UNAVAILABLE` if the service is shutting down.
    /// * `INTERNAL` for any failure happened on the server side. This method should never fail
    ///   under the service's assumption.
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub fn inbound_queue_service_error_handler(
        &self,
        error: StorageServerError,
        tag: &'static str,
    ) -> Status {
        const SERVICE_NAME: &str = "InboundQueue";
        self.default_error_handler(SERVICE_NAME, tag, &error, false)
    }

    /// Error handler for resource group management service errors.
    ///
    /// This function maps the given [`StorageServerError`] to a [`Status`] that can be sent to the
    /// client. The errors are logged for observability.
    ///
    /// # Returns
    ///
    /// The [`Status`] to send to the client:
    ///
    /// * `UNAVAILABLE` if the service is shutting down.
    /// * `UNAUTHENTICATED` for an unknown or unauthorized resource group.
    /// * `ALREADY_EXISTS` for a duplicate external resource group ID.
    /// * `INTERNAL` for:
    ///   * A fatal error (the service will restart): a cache-internal error, a corrupted database,
    ///     or a storage session fenced off by a newer one.
    ///   * Any other unexpected failure.
    pub fn resource_group_management_service_error_handler(
        &self,
        error: StorageServerError,
        tag: &'static str,
    ) -> Status {
        const SERVICE_NAME: &str = "ResourceGroupManagement";
        match error {
            error @ StorageServerError::Db(
                DbError::ResourceGroupNotFound(_) | DbError::InvalidPassword(_),
            ) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Invalid resource group."
                );
                Status::unauthenticated("invalid resource group")
            }

            error @ StorageServerError::Db(DbError::ResourceGroupAlreadyExists(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Resource group already exists."
                );
                Status::already_exists(error.to_string())
            }

            error => self.default_error_handler(SERVICE_NAME, tag, &error, false),
        }
    }

    /// Error handler for execution manager liveness service errors.
    ///
    /// This function maps the given [`StorageServerError`] to a [`Status`] that can be sent to the
    /// client. The errors are logged for observability.
    ///
    /// # Returns
    ///
    /// The [`Status`] to send to the client:
    ///
    /// * `UNAVAILABLE` if the service is shutting down.
    /// * `UNAUTHENTICATED` for an unknown resource group or an invalid password.
    /// * `FAILED_PRECONDITION` when the execution manager has already been reaped.
    /// * `INVALID_ARGUMENT` for an illegal execution manager ID.
    /// * `INTERNAL` for:
    ///   * A fatal error (the service will restart): a cache-internal error, a corrupted database,
    ///     or a storage session fenced off by a newer one.
    ///   * Any other unexpected failure.
    pub fn execution_manager_liveness_service_error_handler(
        &self,
        error: StorageServerError,
        tag: &'static str,
    ) -> Status {
        const SERVICE_NAME: &str = "ExecutionManagerLiveness";
        match error {
            error @ StorageServerError::Db(
                DbError::ExternalResourceGroupNotFound(_) | DbError::InvalidPassword(_),
            ) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Invalid resource group."
                );
                Status::unauthenticated("invalid resource group")
            }

            error @ StorageServerError::Db(DbError::ExecutionManagerAlreadyDead(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Execution manager already marked dead."
                );
                Status::failed_precondition(error.to_string())
            }

            error @ StorageServerError::Db(DbError::IllegalExecutionManagerId(_)) => {
                tracing::warn!(
                    error = % error,
                    service = SERVICE_NAME,
                    tag,
                    "Illegal execution manager ID."
                );
                Status::invalid_argument(error.to_string())
            }

            error => self.default_error_handler(SERVICE_NAME, tag, &error, false),
        }
    }

    /// Error handler for scheduler registration service errors.
    ///
    /// This function maps the given [`StorageServerError`] to a [`Status`] that can be sent to the
    /// client. The errors are logged for observability.
    ///
    /// # Returns
    ///
    /// The [`Status`] to send to the client:
    ///
    /// * `UNAVAILABLE` if the service is shutting down.
    /// * `INTERNAL` for any failure happened on the server side.
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    fn scheduler_registration_service_error_handler(
        &self,
        error: StorageServerError,
        tag: &'static str,
    ) -> Status {
        const SERVICE_NAME: &str = "SchedulerRegistration";
        self.default_error_handler(SERVICE_NAME, tag, &error, false)
    }

    /// Handles generic storage server errors.
    ///
    /// This handler maps [`StorageServerError::Stopping`] to an `UNAVAILABLE` [`Status`], and every
    /// other [`StorageServerError`] to an `INTERNAL` [`Status`] with a generic error message.
    /// Errors are treated as fatal, and the storage service is shut down fatally in any of the
    /// following cases:
    ///
    /// * The error is [`CacheError::Internal`].
    /// * The error is [`DbError::CorruptedDbState`].
    /// * The error is [`DbError::Fenced`].
    /// * `strict_mode` is enabled and the error is not [`StorageServerError::Stopping`].
    ///
    /// Non-fatal errors are logged as warnings. Fatal errors are logged as errors before the
    /// shutdown.
    ///
    /// # Returns
    ///
    /// The [`Status`] to send to the client:
    ///
    /// * `UNAVAILABLE` if the service is shutting down.
    /// * `INTERNAL` with a generic storage service error message, otherwise.
    #[must_use]
    fn default_error_handler(
        &self,
        service: &'static str,
        tag: &'static str,
        error: &StorageServerError,
        strict_mode: bool,
    ) -> Status {
        match error {
            StorageServerError::Stopping(e) => {
                tracing::warn!(
                    error = % e,
                    service,
                    tag,
                    "The service is shutting down."
                );
                return Status::unavailable("storage service is shutting down");
            }

            StorageServerError::Cache(CacheError::Internal(e)) => {
                tracing::error!(
                    error = % e,
                    service,
                    tag,
                    "Internal error in the cache layer. Cancelling service."
                );
                self.shutdown_handle.shut_down_fatally();
            }

            StorageServerError::Db(DbError::CorruptedDbState(e)) => {
                tracing::error!(
                    error = % e,
                    service,
                    tag,
                    "Internal error in the database layer. Cancelling service."
                );
                self.shutdown_handle.shut_down_fatally();
            }

            StorageServerError::Db(e @ DbError::Fenced { .. }) => {
                tracing::error!(
                    error = % e,
                    service,
                    tag,
                    "The storage session is fenced off by a newer session. Cancelling service."
                );
                self.shutdown_handle.shut_down_fatally();
            }

            e => {
                if strict_mode {
                    tracing::error!(
                        error = % e,
                        service,
                        tag,
                        "Unexpected internal error. Cancelling service."
                    );
                    self.shutdown_handle.shut_down_fatally();
                } else {
                    tracing::warn!(
                        error = % e,
                        service,
                        tag,
                        "Unexpected internal error."
                    );
                }
            }
        }

        Status::internal("storage service internal error")
    }

    /// Builds a [`storage::ReadyTasks`] message from a batch of inbound-queue entries.
    ///
    /// # Type Parameters
    ///
    /// * `TaskKindType` - The kind of inbound-queue task carried by each entry:
    ///   * [`spider_core::task::TaskIndex`] for the regular lane.
    ///   * [`crate::inbound_queue::CommitTaskMarker`] for the commit lane.
    ///   * [`crate::inbound_queue::CleanupTaskMarker`] for the cleanup lane.
    ///
    /// # Returns
    ///
    /// A [`storage::ReadyTasks`] carrying the storage session and the flattened ready tasks.
    fn build_ready_tasks<TaskKindType>(
        &self,
        entries: Vec<InboundQueueEntry<TaskKindType>>,
        to_task_id: impl Fn(TaskKindType) -> common::TaskId,
    ) -> storage::ReadyTasks {
        let tasks = entries
            .into_iter()
            .map(|entry| {
                let resource_group_id = entry.resource_group_id.get();
                let job_id = entry.job_id.get();
                let task_id = to_task_id(entry.task_kind);
                storage::ReadyTask {
                    resource_group_id,
                    job_id,
                    task_id: Some(task_id),
                }
            })
            .collect();
        storage::ReadyTasks {
            session_id: self.inner.session_id(),
            tasks,
        }
    }
}

/// Implementation of [`JobOrchestrationService`].
///
/// All possible errors that can occur during job orchestration can be found in
/// [`GrpcServiceState::job_orchestration_service_error_handler`].
#[async_trait]
impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> JobOrchestrationService
    for GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    async fn register_job(
        &self,
        request: Request<storage::RegisterJobRequest>,
    ) -> Result<Response<storage::RegisterJobResponse>, Status> {
        let (rg_id, serialized_task_graph, serialized_task_graph_input) =
            request.into_inner().unpack()?;
        tracing::info!(rg_id = rg_id.get(), "Job submission request received.");

        match self
            .inner
            .register_job(rg_id, serialized_task_graph, serialized_task_graph_input)
            .await
        {
            Ok(job_id) => Ok(Response::new(storage::RegisterJobResponse {
                job_id: job_id.get(),
            })),
            Err(error) => Err(self.job_orchestration_service_error_handler(error, "register_job")),
        }
    }

    async fn start_job(
        &self,
        request: Request<storage::JobIdRequest>,
    ) -> Result<Response<storage::JobStateResponse>, Status> {
        let job_id = request.into_inner().unpack()?;
        tracing::info!(job_id = job_id.get(), "Job start request received.");

        match self.inner.start_job(job_id).await {
            Ok(()) => Ok(make_job_state_response(spider_core::job::JobState::Running)),
            Err(error) => Err(self.job_orchestration_service_error_handler(error, "start_job")),
        }
    }

    async fn cancel_job(
        &self,
        request: Request<storage::JobIdRequest>,
    ) -> Result<Response<storage::JobStateResponse>, Status> {
        let job_id = request.into_inner().unpack()?;
        tracing::info!(job_id = job_id.get(), "Job cancellation request received.");

        match self.inner.cancel_job(job_id).await {
            Ok(state) => Ok(make_job_state_response(state)),
            Err(error) => Err(self.job_orchestration_service_error_handler(error, "cancel_job")),
        }
    }

    async fn get_job_state(
        &self,
        request: Request<storage::JobIdRequest>,
    ) -> Result<Response<storage::JobStateResponse>, Status> {
        let job_id = request.into_inner().unpack()?;
        tracing::info!(job_id = job_id.get(), "Job state request received.");

        match self.inner.get_job_state(job_id).await {
            Ok(state) => Ok(make_job_state_response(state)),
            Err(error) => Err(self.job_orchestration_service_error_handler(error, "get_job_state")),
        }
    }

    async fn get_job_outputs(
        &self,
        request: Request<storage::JobIdRequest>,
    ) -> Result<Response<storage::JobOutputsResponse>, Status> {
        const TAG: &str = "get_job_outputs";

        let job_id = request.into_inner().unpack()?;
        tracing::info!(job_id = job_id.get(), "Job outputs request received.");

        let job_outputs = self
            .inner
            .get_job_outputs(job_id)
            .await
            .map_err(|error| self.job_orchestration_service_error_handler(error, TAG))?;

        let serialized_job_outputs = SerializedTaskOutputs::serialize_with_size_hint(&job_outputs)
            .map_err(|error| {
                let storage_error = StorageServerError::Serde(Box::new(error));
                self.job_orchestration_service_error_handler(storage_error, TAG)
            })?;

        Ok(Response::new(storage::JobOutputsResponse {
            serialized_outputs: serialized_job_outputs.to_raw(),
        }))
    }

    async fn get_job_error(
        &self,
        request: Request<storage::JobIdRequest>,
    ) -> Result<Response<storage::JobErrorResponse>, Status> {
        let job_id = request.into_inner().unpack()?;
        tracing::info!(job_id = job_id.get(), "Job error request received.");

        match self.inner.get_job_error(job_id).await {
            Ok(error_message) => Ok(Response::new(storage::JobErrorResponse { error_message })),
            Err(error) => Err(self.job_orchestration_service_error_handler(error, "get_job_error")),
        }
    }
}

#[async_trait]
impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> TaskInstanceManagementService
    for GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    async fn register_task_instance(
        &self,
        request: Request<storage::RegisterTaskInstanceRequest>,
    ) -> Result<Response<storage::RegisterTaskInstanceResponse>, Status> {
        let (session_id, job_id, task_id, em_id) = request.into_inner().unpack()?;
        tracing::info!(
            session_id = session_id,
            job_id = job_id.get(),
            task_id = % task_id,
            em_id = em_id.get(),
            "Task instance registration request received."
        );

        let execution_context = self
            .inner
            .create_task_instance(session_id, job_id, task_id, em_id)
            .await
            .map_err(|error| {
                self.task_instance_management_service_error_handler(error, "register_task_instance")
            })?;

        Ok(Response::new(storage::RegisterTaskInstanceResponse {
            execution_context: Some(storage::ExecutionContext {
                task_instance_id: execution_context.task_instance_id,
                tdl_context: Some(storage::TdlContext {
                    package: execution_context.tdl_context.package,
                    task_func: execution_context.tdl_context.task_func,
                }),
                timeout_policy: Some(storage::TimeoutPolicy {
                    soft_timeout_ms: execution_context.timeout_policy.soft_timeout_ms,
                    hard_timeout_ms: execution_context.timeout_policy.hard_timeout_ms,
                }),
                serialized_task_io: execution_context.serialized_task_io,
            }),
        }))
    }

    /// Reports the success of a task instance.
    ///
    /// A regular task's report may be rejected:
    ///
    /// * Child job submission isn't enabled for this RPC, so a report with children is rejected
    ///   with an invalid-argument error.
    /// * A report without children is rejected by the service if its outputs are over the limit or
    ///   if its number of outputs doesn't match its task's.
    /// * A report that the service rejects fails its task instance (see
    ///   [`ServiceState::succeed_task_instance`]).
    /// * The RPC still succeeds then, without telling the caller that the report was rejected.
    async fn report_task_success(
        &self,
        request: Request<storage::ReportTaskSuccessRequest>,
    ) -> Result<Response<common::Void>, Status> {
        let (session_id, job_id, task_id, task_instance_id, outcome) =
            request.into_inner().unpack()?;
        tracing::info!(
            session_id = session_id,
            job_id = job_id.get(),
            task_id = % task_id,
            task_instance_id,
            "Task instance completion request (success) received."
        );

        let _job_state = match (task_id, outcome) {
            (
                TaskId::Index(task_index),
                TaskSuccessOutcome::Regular {
                    serialized_outputs,
                    children,
                },
            ) => {
                if !children.is_empty() {
                    return Err(Status::invalid_argument(
                        "child job submission is not enabled",
                    ));
                }
                self.inner
                    .succeed_task_instance(
                        session_id,
                        job_id,
                        task_instance_id,
                        task_index,
                        serialized_outputs,
                        children,
                    )
                    .await
            }
            (TaskId::Commit, TaskSuccessOutcome::Finalizing) => {
                self.inner
                    .succeed_commit_task_instance(session_id, job_id, task_instance_id)
                    .await
            }
            (TaskId::Cleanup, TaskSuccessOutcome::Finalizing) => {
                self.inner
                    .succeed_cleanup_task_instance(session_id, job_id, task_instance_id)
                    .await
            }
            _ => unreachable!("unpacked success outcome matches its task kind"),
        }
        .map_err(|error| {
            self.task_instance_management_service_error_handler(error, "report_task_success")
        })?;

        Ok(Response::new(common::Void {}))
    }

    async fn report_task_failure(
        &self,
        request: Request<storage::ReportTaskFailureRequest>,
    ) -> Result<Response<common::Void>, Status> {
        let (session_id, job_id, task_id, task_instance_id, error_message) =
            request.into_inner().unpack()?;
        tracing::info!(
            session_id = session_id,
            job_id = job_id.get(),
            task_id = % task_id,
            task_instance_id,
            "Task instance completion request (failure) received."
        );

        let _job_state = self
            .inner
            .fail_task_instance(session_id, job_id, task_instance_id, task_id, error_message)
            .await
            .map_err(|error| {
                self.task_instance_management_service_error_handler(error, "report_task_failure")
            })?;
        Ok(Response::new(common::Void {}))
    }
}

#[async_trait]
impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> InboundQueueService
    for GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    async fn poll_ready_tasks(
        &self,
        request: Request<storage::PollReadyTasksRequest>,
    ) -> Result<Response<storage::PollReadyTasksResponse>, Status> {
        let (max_items, wait) = request.into_inner().unpack()?;
        tracing::debug!(max_items, "Poll ready tasks request received.");
        let entries = self
            .inner
            .poll_ready_tasks(max_items, wait)
            .await
            .map_err(|error| self.inbound_queue_service_error_handler(error, "poll_ready_tasks"))?;
        Ok(Response::new(storage::PollReadyTasksResponse {
            tasks: Some(self.build_ready_tasks(entries, |task_index| {
                common::TaskId::from(TaskId::Index(task_index))
            })),
        }))
    }

    async fn poll_ready_commit_tasks(
        &self,
        request: Request<storage::PollReadyTasksRequest>,
    ) -> Result<Response<storage::PollReadyTasksResponse>, Status> {
        let (max_items, wait) = request.into_inner().unpack()?;
        tracing::debug!(max_items, "Poll ready commit tasks request received.");
        let entries = self
            .inner
            .poll_commit_ready_tasks(max_items, wait)
            .await
            .map_err(|error| {
                self.inbound_queue_service_error_handler(error, "poll_ready_commit_tasks")
            })?;
        Ok(Response::new(storage::PollReadyTasksResponse {
            tasks: Some(self.build_ready_tasks(entries, |_| common::TaskId::from(TaskId::Commit))),
        }))
    }

    async fn poll_ready_cleanup_tasks(
        &self,
        request: Request<storage::PollReadyTasksRequest>,
    ) -> Result<Response<storage::PollReadyTasksResponse>, Status> {
        let (max_items, wait) = request.into_inner().unpack()?;
        tracing::debug!(max_items, "Poll ready cleanup tasks request received.");
        let entries = self
            .inner
            .poll_cleanup_ready_tasks(max_items, wait)
            .await
            .map_err(|error| {
                self.inbound_queue_service_error_handler(error, "poll_ready_cleanup_tasks")
            })?;
        Ok(Response::new(storage::PollReadyTasksResponse {
            tasks: Some(self.build_ready_tasks(entries, |_| common::TaskId::from(TaskId::Cleanup))),
        }))
    }
}

#[async_trait]
impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> ResourceGroupManagementService
    for GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    async fn add_resource_group(
        &self,
        request: Request<storage::AddResourceGroupRequest>,
    ) -> Result<Response<storage::ResourceGroupIdResponse>, Status> {
        let credentials = request.into_inner().unpack()?;
        tracing::info!(
            external_id = % credentials.get_external_resource_group_id(),
            "Add resource group request received."
        );
        let rg_id = self
            .inner
            .add_resource_group(credentials)
            .await
            .map_err(|error| {
                self.resource_group_management_service_error_handler(error, "add_resource_group")
            })?;
        Ok(Response::new(storage::ResourceGroupIdResponse {
            resource_group_id: rg_id.get(),
        }))
    }

    async fn add_or_verify_resource_group(
        &self,
        request: Request<storage::AddResourceGroupRequest>,
    ) -> Result<Response<storage::ResourceGroupIdResponse>, Status> {
        let credentials = request.into_inner().unpack()?;
        tracing::info!(
            external_id = % credentials.get_external_resource_group_id(),
            "Add or verify resource group request received."
        );
        let rg_id = self
            .inner
            .add_or_verify_resource_group(credentials)
            .await
            .map_err(|error| {
                self.resource_group_management_service_error_handler(
                    error,
                    "add_or_verify_resource_group",
                )
            })?;
        Ok(Response::new(storage::ResourceGroupIdResponse {
            resource_group_id: rg_id.get(),
        }))
    }

    async fn verify_resource_group(
        &self,
        request: Request<storage::VerifyResourceGroupRequest>,
    ) -> Result<Response<common::Void>, Status> {
        let (rg_id, password) = request.into_inner().unpack()?;
        tracing::info!(
            rg_id = rg_id.get(),
            "Verify resource group request received."
        );
        self.inner
            .verify_resource_group(rg_id, &password)
            .await
            .map_err(|error| {
                self.resource_group_management_service_error_handler(error, "verify_resource_group")
            })?;
        Ok(Response::new(common::Void {}))
    }
}

#[async_trait]
impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> ExecutionManagerLivenessService
    for GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    async fn register_execution_manager(
        &self,
        request: Request<storage::RegisterExecutionManagerRequest>,
    ) -> Result<Response<storage::RegisterExecutionManagerResponse>, Status> {
        let (ip_address, resource_group_credentials) = request.into_inner().unpack()?;
        tracing::info!(% ip_address, "Execution manager registration request received.");
        let (em_id, resource_group_id) = self
            .inner
            .register_execution_manager(ip_address, resource_group_credentials)
            .await
            .map_err(|error| {
                self.execution_manager_liveness_service_error_handler(
                    error,
                    "register_execution_manager",
                )
            })?;
        Ok(Response::new(storage::RegisterExecutionManagerResponse {
            registration: Some(storage::ExecutionManagerRegistration {
                execution_manager_id: em_id.get(),
                session_id: self.inner.session_id(),
                resource_group_id: resource_group_id
                    .map(|resource_group_id| resource_group_id.get()),
            }),
        }))
    }

    async fn update_execution_manager_heartbeat(
        &self,
        request: Request<storage::ExecutionManagerIdRequest>,
    ) -> Result<Response<storage::UpdateExecutionManagerHeartbeatResponse>, Status> {
        let em_id = request.into_inner().unpack()?;
        tracing::info!(
            em_id = em_id.get(),
            "Execution manager heartbeat request received."
        );
        self.inner
            .update_execution_manager_heartbeat(em_id)
            .await
            .map_err(|error| {
                self.execution_manager_liveness_service_error_handler(
                    error,
                    "update_execution_manager_heartbeat",
                )
            })?;
        Ok(Response::new(
            storage::UpdateExecutionManagerHeartbeatResponse {
                session_id: self.inner.session_id(),
            },
        ))
    }
}

#[async_trait]
impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> SchedulerRegistrationService
    for GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    async fn register_scheduler(
        &self,
        request: Request<storage::RegisterSchedulerRequest>,
    ) -> Result<Response<storage::RegisterSchedulerResponse>, Status> {
        let (host, port) = request.into_inner().unpack()?;
        tracing::info!(host = % host, port, "Scheduler registration request received.");
        let scheduler_id = self
            .inner
            .register_scheduler(host, port)
            .await
            .map_err(|error| {
                self.scheduler_registration_service_error_handler(error, "register_scheduler")
            })?;
        Ok(Response::new(storage::RegisterSchedulerResponse {
            registration: Some(SchedulerRegistration {
                scheduler_id: scheduler_id.get(),
                session_id: self.inner.session_id(),
            }),
        }))
    }

    async fn get_schedulers(
        &self,
        _request: Request<common::Void>,
    ) -> Result<Response<storage::GetSchedulersResponse>, Status> {
        Err(Status::unimplemented("not implemented"))
    }
}

#[async_trait]
impl<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: DbStorage + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
> SessionManagementService
    for GrpcServiceState<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>
{
    async fn get_session(
        &self,
        _request: Request<common::Void>,
    ) -> Result<Response<storage::GetSessionResponse>, Status> {
        let session_id = self.inner.session_id();
        tracing::info!(session_id, "Get session request received.");
        Ok(Response::new(storage::GetSessionResponse { session_id }))
    }
}

/// # Returns
///
/// A [`storage::JobStateResponse`] carrying the given job state.
fn make_job_state_response(
    state: spider_core::job::JobState,
) -> Response<storage::JobStateResponse> {
    Response::new(storage::JobStateResponse {
        state: storage::JobState::from(state).into(),
    })
}

#[cfg(test)]
mod tests {
    use spider_core::job::JobState;
    use spider_core::task::ExecutionPolicy;
    use spider_core::task::TdlContext;
    use spider_core::task::TerminationTaskDescriptor;
    use spider_core::types::id::ExecutionManagerId;
    use spider_core::types::id::ResourceGroupId;
    use spider_core::types::id::TaskId;
    use spider_core::types::io::TaskOutputsSerializer;
    use spider_proto_rust::common;
    use spider_proto_rust::storage;
    use spider_proto_rust::storage::TaskInstanceManagementService;
    use spider_utils::shutdown::ShutdownHandle;
    use tonic::Code;
    use tonic::Request;
    use tonic::Status;

    use super::GrpcServiceState;
    use crate::db::DbError;
    use crate::inbound_queue::create_inbound_queue;
    use crate::job_submission::compress_job_inputs;
    use crate::job_submission::compress_task_graph;
    use crate::state::JobCache;
    use crate::state::JobCacheGcHandle;
    use crate::state::ServiceState;
    use crate::state::ServiceStateParams;
    use crate::state::StorageServerError;
    use crate::state::test_utils::MockDbConnector;
    use crate::state::test_utils::MockInboundQueueSender;
    use crate::state::test_utils::MockTaskInstancePoolConnector;
    use crate::state::test_utils::create_test_task_graph_input;
    use crate::state::test_utils::create_test_task_graph_with_termination_tasks;
    use crate::test_hooks::TestHooks;

    type TestGrpcServiceState =
        GrpcServiceState<MockInboundQueueSender, MockDbConnector, MockTaskInstancePoolConnector>;

    type ErrorHandler = fn(&TestGrpcServiceState, StorageServerError, &'static str) -> Status;

    #[tokio::test]
    async fn invalid_success_reports_do_not_complete_any_task_kind() -> anyhow::Result<()> {
        for task_id in [TaskId::Index(0), TaskId::Commit, TaskId::Cleanup] {
            let grpc = create_test_grpc_service(ShutdownHandle::new());
            let termination_task = TerminationTaskDescriptor {
                tdl_context: TdlContext {
                    package: "test_pkg".to_owned(),
                    task_func: "termination_fn".to_owned(),
                },
                execution_policy: Some(ExecutionPolicy::default()),
            };
            let graph = create_test_task_graph_with_termination_tasks(
                (task_id == TaskId::Commit).then_some(termination_task.clone()),
                (task_id == TaskId::Cleanup).then_some(termination_task),
            );
            let job_id = grpc
                .inner
                .register_job(
                    ResourceGroupId::random(),
                    compress_task_graph(&graph),
                    compress_job_inputs(&create_test_task_graph_input()),
                )
                .await?;
            grpc.inner.start_job(job_id).await?;
            let em_id = ExecutionManagerId::random();
            let outputs = TaskOutputsSerializer::from_tuple(&(1,))?;
            let expected_state = match task_id {
                TaskId::Commit => {
                    let instance = grpc
                        .inner
                        .create_task_instance(0, job_id, TaskId::Index(0), em_id)
                        .await?;
                    grpc.inner
                        .succeed_task_instance(
                            0,
                            job_id,
                            instance.task_instance_id,
                            0,
                            outputs.clone(),
                            Vec::new(),
                        )
                        .await?;
                    JobState::CommitReady
                }
                TaskId::Cleanup => {
                    grpc.inner.cancel_job(job_id).await?;
                    JobState::CleanupReady
                }
                TaskId::Index(_) => JobState::Running,
            };
            let instance = grpc
                .inner
                .create_task_instance(0, job_id, task_id, em_id)
                .await?;
            let mut request = storage::ReportTaskSuccessRequest {
                job_id: job_id.get(),
                task_id: Some(common::TaskId::from(task_id)),
                task_instance_id: instance.task_instance_id,
                execution_manager_id: em_id.get(),
                session_id: 0,
                serialized_outputs: outputs,
                children: vec![storage::CompressedJobSubmission {
                    compressed_serialized_task_graph: compress_task_graph(&graph),
                    compressed_serialized_task_graph_input: compress_job_inputs(
                        &create_test_task_graph_input(),
                    ),
                }],
            };
            if !matches!(task_id, TaskId::Index(_)) {
                let mut outputs_only = request.clone();
                outputs_only.children.clear();
                let status = grpc
                    .report_task_success(Request::new(outputs_only))
                    .await
                    .expect_err("termination task outputs must be rejected");
                assert_eq!(status.code(), Code::InvalidArgument);
                assert_eq!(grpc.inner.get_job_state(job_id).await?, expected_state);
                request.serialized_outputs.clear();
            }
            let status = grpc
                .report_task_success(Request::new(request.clone()))
                .await
                .expect_err("child submissions must be rejected");
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(grpc.inner.get_job_state(job_id).await?, expected_state);

            request.children.clear();
            grpc.report_task_success(Request::new(request)).await?;
            assert_eq!(
                grpc.inner.get_job_state(job_id).await?,
                if task_id == TaskId::Cleanup {
                    JobState::Cancelled
                } else {
                    JobState::Succeeded
                },
            );
        }
        Ok(())
    }

    #[test]
    fn fenced_is_fatal_in_every_error_handler() {
        for (name, handler) in error_handlers() {
            let shutdown_handle = ShutdownHandle::new();
            let grpc_service = create_test_grpc_service(shutdown_handle.clone());

            let status = handler(
                &grpc_service,
                StorageServerError::Db(DbError::Fenced {
                    current: 1,
                    newer: 2,
                }),
                "test",
            );

            assert_eq!(status.code(), Code::Internal, "{name}");
            assert!(shutdown_handle.is_fatal(), "{name}");
        }
    }

    #[test]
    fn a_stopping_service_is_unavailable_and_not_fatal_in_every_error_handler() {
        for (name, handler) in error_handlers() {
            let shutdown_handle = ShutdownHandle::new();
            let grpc_service = create_test_grpc_service(shutdown_handle.clone());

            let status = handler(
                &grpc_service,
                StorageServerError::Stopping("test".to_owned()),
                "test",
            );

            assert_eq!(status.code(), Code::Unavailable, "{name}");
            assert!(!shutdown_handle.is_cancelled(), "{name}");
        }
    }

    /// # Returns
    ///
    /// Every error handler of [`TestGrpcServiceState`], with its service's name.
    fn error_handlers() -> [(&'static str, ErrorHandler); 6] {
        [
            (
                "job orchestration",
                TestGrpcServiceState::job_orchestration_service_error_handler,
            ),
            (
                "task instance management",
                TestGrpcServiceState::task_instance_management_service_error_handler,
            ),
            (
                "inbound queue",
                TestGrpcServiceState::inbound_queue_service_error_handler,
            ),
            (
                "resource group management",
                TestGrpcServiceState::resource_group_management_service_error_handler,
            ),
            (
                "execution manager liveness",
                TestGrpcServiceState::execution_manager_liveness_service_error_handler,
            ),
            (
                "scheduler registration",
                TestGrpcServiceState::scheduler_registration_service_error_handler,
            ),
        ]
    }

    /// # Returns
    ///
    /// A [`TestGrpcServiceState`] over mocks that shuts down through `shutdown_handle`.
    fn create_test_grpc_service(shutdown_handle: ShutdownHandle) -> TestGrpcServiceState {
        let (_inbound_queue_sender_handle, inbound_queue_receiver_handle) = create_inbound_queue();
        let service_state = ServiceState::new(ServiceStateParams {
            db: MockDbConnector::default(),
            session_id: 0,
            job_cache: JobCache::new(),
            inbound_queue_sender: MockInboundQueueSender,
            inbound_queue_receiver: inbound_queue_receiver_handle,
            task_instance_pool_connector: MockTaskInstancePoolConnector,
            job_cache_gc_handle: JobCacheGcHandle::new(tokio::sync::mpsc::unbounded_channel().0),
            shutdown_handle: shutdown_handle.clone(),
            hooks: TestHooks::default(),
        });
        GrpcServiceState::new(service_state, shutdown_handle)
    }
}
