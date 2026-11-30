//! Limits that the storage service enforces.
//!
//! Each layer enforces the child job limits as follows:
//!
//! * [`ServiceState::succeed_task_instance`] checks every child job limit before it stores a
//!   report's children. A report that breaks one fails its task instance. It checks:
//!   * Each child's size against the database's statement payload.
//!   * Each child's decompressed task graph and job inputs against
//!     [`MAX_DECOMPRESSED_TASK_GRAPH_SIZE`] and [`MAX_DECOMPRESSED_JOB_INPUTS_SIZE`].
//!   * The report's children against [`MAX_REPORT_CHILDREN_SIZE`].
//!   * The children's depth against [`MAX_DEPTH`].
//!   * The children of the job's succeeded tasks, with the report's, against
//!     [`MAX_CHILDREN_PER_JOB`] and [`MAX_JOB_CHILDREN_SIZE`]. A job's reports with children are
//!     checked and stored one at a time, so the check is exact.
//! * A task's [`TaskContext`](spider_tdl::TaskContext) checks its own children early. The service
//!   doesn't rely on it.
//! * The tree planner treats a job's children over the per-job limits as a broken invariant
//!   ([`InternalError::ChildrenOverJobLimits`]).
//! * The database layer rejects a child too large for one row
//!   ([`DbError::ChildTooLarge`](crate::db::DbError::ChildTooLarge)) as a backstop.
//!
//! [`ServiceState::succeed_task_instance`]: crate::state::ServiceState::succeed_task_instance
//! [`InternalError::ChildrenOverJobLimits`]:
//!     crate::cache::error::InternalError::ChildrenOverJobLimits

pub use spider_core::job::submission::MAX_CHILDREN_PER_JOB;
pub use spider_core::job::submission::MAX_TASK_CHILDREN_SIZE as MAX_REPORT_CHILDREN_SIZE;
use spider_proto_rust::storage::MAX_TASK_INSTANCE_MESSAGE_SIZE;

/// The maximum number of bytes of the outputs of one success report.
pub const MAX_REPORT_OUTPUTS_SIZE: u64 = 4 * 1024 * 1024;

/// The maximum number of events that one round of a tree's committer plans.
pub const MAX_EVENTS_PER_ROUND: usize = 256;

/// The maximum number of bytes of job outputs and child payloads that one round of a tree's
/// committer writes. The round's first event that writes any is admitted even if it alone exceeds
/// this.
pub const MAX_ROUND_PAYLOAD: u64 = 16 * 1024 * 1024;

/// The maximum number of characters of a terminal failure's message that the failed job stores. A
/// longer message is cut to this many characters.
pub const MAX_ERROR_MESSAGE_CHARS: usize = 64 * 1024;

/// The maximum number of compressed bytes of the child jobs of one job.
pub const MAX_JOB_CHILDREN_SIZE: u64 = 16 * 1024 * 1024;

/// The maximum number of bytes that a job submission's task graph decompresses to.
pub const MAX_DECOMPRESSED_TASK_GRAPH_SIZE: u64 = 256 * 1024 * 1024;

/// The maximum number of bytes that a job submission's job inputs decompress to.
pub const MAX_DECOMPRESSED_JOB_INPUTS_SIZE: u64 = 256 * 1024 * 1024;

/// The maximum depth of a job in its tree. A root is at depth 0.
pub const MAX_DEPTH: u32 = 8;

/// The maximum number of characters of the failure message stored for each ancestor that a failure
/// fails, which names the failed job and repeats its message. A longer message is cut to this many
/// characters.
pub(crate) const MAX_PROPAGATED_MESSAGE_CHARS: usize = 1024;

/// Space reserved for a success report's framing and metadata.
const TASK_INSTANCE_MESSAGE_MARGIN: u64 = 1024 * 1024;

const _: () = assert!(
    MAX_REPORT_OUTPUTS_SIZE + MAX_REPORT_CHILDREN_SIZE + TASK_INSTANCE_MESSAGE_MARGIN
        <= MAX_TASK_INSTANCE_MESSAGE_SIZE as u64
);

const _: () = assert!(
    MAX_PROPAGATED_MESSAGE_CHARS <= MAX_ERROR_MESSAGE_CHARS,
    "a propagated failure message should fit in a stored failure message without being cut again"
);
