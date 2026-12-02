//! The committer of a job tree.
//!
//! Each tree has one committer, a coroutine that is the only writer of its jobs' states. It owns:
//!
//! * The tree's event receivers.
//! * The tree's structure.
//! * The control blocks of the tree's non-terminal jobs.
//!
//! The committer takes its received events in rounds of at most
//! [`MAX_EVENTS_PER_ROUND`](crate::limits::MAX_EVENTS_PER_ROUND) events, every cancel first, then
//! the terminal failures, then the other events, and runs each *round* in the following steps:
//!
//! 1. Plans the events against the tree's structure.
//! 2. Writes the plan, with the children that it registers, to the database in one transaction.
//! 3. Applies the plan to the cached jobs and the structure, adds the registered children to the
//!    tree and the job cache, and enqueues newly terminal jobs for cache GC.
//! 4. Replies to the planned events. The events that the plan defers go back to the front of the
//!    pending queue for the next round.
//! 5. Publishes the ready work.
//!
//! The committer exits once its tree is quiescent or the service shuts down. Any other exit, from
//! an error or a panic, shuts the service down fatally.

mod planned_round;
mod round;
mod run;
#[cfg(test)]
mod test_utils;
#[cfg(test)]
mod tests;

pub use run::spawn_committer;
pub(super) use run::spawn_recovered_committer;
use spider_utils::shutdown::ShutdownHandle;

use crate::db::InternalJobOrchestration;
use crate::inbound_queue::InboundQueueSender;
use crate::state::JobCache;
use crate::state::JobCacheGcHandle;
use crate::task_instance_pool::TaskInstancePoolConnector;
use crate::test_hooks::TestHooks;

/// Everything a tree's committer uses besides its tree.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The type of the inbound queue sender.
/// * `DbConnectorType` - The type of the DB-layer connector.
/// * `TaskInstancePoolConnectorType` - The type of the task instance pool connector.
pub struct CommitterEnv<
    InboundQueueSenderType: InboundQueueSender,
    DbConnectorType: InternalJobOrchestration,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector,
> {
    pub db: DbConnectorType,
    pub job_cache: JobCache<InboundQueueSenderType, TaskInstancePoolConnectorType>,
    pub job_cache_gc_handle: JobCacheGcHandle,
    pub inbound_queue_sender: InboundQueueSenderType,
    pub shutdown_handle: ShutdownHandle,
    pub hooks: TestHooks,
}
