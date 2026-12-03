//! The abstract core of a Spider scheduler.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use async_trait::async_trait;
use spider_core::types::id::TaskAssignmentId;

use crate::dispatch_queue::SharedDispatchQueueHandle;
use crate::error::SchedulerError;
use crate::storage_client::SchedulerStorageClient;
use crate::types::TaskAssignment;

/// Single-source ID issuer for creating globally unique IDs for task assignments.
pub struct TaskAssignmentIdIssuer {
    id: Arc<AtomicU64>,
}

impl TaskAssignmentIdIssuer {
    #[must_use]
    pub fn new() -> Self {
        Self {
            id: Arc::new(AtomicU64::new(0)),
        }
    }

    #[must_use]
    pub fn next(&self) -> TaskAssignmentId {
        TaskAssignmentId::from(self.id.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

impl Default for TaskAssignmentIdIssuer {
    fn default() -> Self {
        Self::new()
    }
}

/// An abstracted core for a scheduling algorithm.
///
/// A core owns its decision loop: it polls the inbound queue through a [`SchedulerStorageClient`],
/// applies its algorithm (reading storage as needed for placement), and writes assignments into the
/// dispatch structure it owns and constructs. Modeling the algorithm as a trait lets different
/// scheduling strategies share the same runtime entry point while each picks the dispatch structure
/// its algorithm needs.
#[async_trait]
pub trait SchedulerCore: Send {
    /// The storage client used by the core to poll and read for placement decisions.
    type StorageClient: SchedulerStorageClient;

    /// # Returns
    ///
    /// A handle over the core's dispatch structure, for the execution-manager-facing service to
    /// drain.
    fn get_dispatch_queue_handle(&self) -> SharedDispatchQueueHandle;

    /// Runs the scheduling loop until `cancellation_token` is triggered.
    ///
    /// The core polls the inbound queue through `storage_client`, applies its scheduling algorithm,
    /// and writes assignments into its dispatch structure, repeating until `cancellation_token` is
    /// fired, at which point it returns.
    ///
    /// The implementation does not need to fire the cancellation token when exiting on error: this
    /// cancellation is handled by the runtime.
    ///
    /// # Parameters
    ///
    /// * `storage_client` - The storage client used to poll the inbound queue and read state for
    ///   placement.
    /// * `reschedule_queue_reader` - The reader side of the re-schedule queue, delivering task
    ///   assignments returned for re-placement when an execution manager is lost.
    /// * `id_issuer` - The single-source ID issuer for creating globally unique IDs for task
    ///   assignments.
    /// * `cancellation_token` - The token to signal the scheduling loop to stop.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`SchedulerError`] if an irrecoverable error occurs.
    async fn run(
        self: Box<Self>,
        storage_client: Self::StorageClient,
        reschedule_queue_reader: tokio::sync::mpsc::UnboundedReceiver<TaskAssignment>,
        id_issuer: TaskAssignmentIdIssuer,
        cancellation_token: tokio_util::sync::CancellationToken,
    ) -> Result<(), SchedulerError>;
}
