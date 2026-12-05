//! The fixtures shared by the job-tree tests.

use spider_core::job::JobState;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;

use crate::cache::task::PreparedChild;
use crate::cache::tree::Lane;
use crate::cache::tree::TreeEvent;
use crate::cache::tree::TreeEventKind;
use crate::cache::tree::recovery::RecoveredRow;
use crate::db::JobLineage;
use crate::db::RecoverableJobContext;
use crate::job_submission::create_validated_submission;
use crate::state::test_utils::create_test_task_graph;
use crate::state::test_utils::create_test_task_graph_input;

pub(super) const ROOT_ID: JobId = JobId::from(1);

/// The loaded row of a root, of the ID [`ROOT_ID`], that blocks on its children.
pub(super) const ROOT_ROW: RecoveredRow = RecoveredRow {
    id: ROOT_ID,
    lineage: None,
    state: JobState::BlockingOnChildren,
    has_commit: false,
    has_cleanup: false,
};

/// The only output of a job whose regular tasks are done in [`registration`].
pub(super) const REGISTRATION_OUTPUT: &[u8] = &[1];

pub(super) const fn root_event(kind: TreeEventKind) -> TreeEvent {
    TreeEvent {
        job_id: ROOT_ID,
        kind,
    }
}

pub(super) const fn start() -> TreeEventKind {
    TreeEventKind::Start {
        ready_task_indices: Vec::new(),
    }
}

pub(super) fn failure(lane: Lane, message: &str) -> TreeEventKind {
    TreeEventKind::TerminalFailure {
        lane,
        message: message.to_owned(),
    }
}

/// # Returns
///
/// The regular tasks of a job being done with one output and `children`.
pub(super) fn registration(children: Vec<PreparedChild>) -> TreeEventKind {
    TreeEventKind::RegularTasksDone {
        outputs: vec![REGISTRATION_OUTPUT.to_vec()],
        children,
    }
}

/// # Returns
///
/// The loaded row of the job `id` in `state` under `parent_id`, in the tree of [`ROOT_ROW`].
pub(super) const fn row(id: u64, parent_id: u64, state: JobState) -> RecoveredRow {
    RecoveredRow {
        id: JobId::from(id),
        lineage: Some(lineage(parent_id, ROOT_ID.get())),
        state,
        ..ROOT_ROW
    }
}

/// # Returns
///
/// The lineage of a child job under `parent_id` in the tree of `root_id`.
pub(super) const fn lineage(parent_id: u64, root_id: u64) -> JobLineage {
    JobLineage {
        parent_id: JobId::from(parent_id),
        root_id: JobId::from(root_id),
    }
}

/// # Returns
///
/// The context of the loaded job `id` in `state` at depth 0, under the parent of `lineage` if it is
/// a child, with empty outputs and a submission without a commit task or a cleanup task.
///
/// # Panics
///
/// Panics if the context can't be created, e.g., if `state` is commit-ready or cleanup-ready.
pub(super) fn context(
    id: u64,
    lineage: Option<JobLineage>,
    state: JobState,
) -> RecoverableJobContext {
    RecoverableJobContext::create(
        JobId::from(id),
        ResourceGroupId::random(),
        state,
        create_validated_submission(create_test_task_graph(), create_test_task_graph_input()),
        Some(Vec::new()),
        lineage,
        0,
    )
    .expect("the job's context should be valid")
}
