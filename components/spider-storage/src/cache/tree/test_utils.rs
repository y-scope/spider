//! The fixtures shared by the job-tree tests.

use std::collections::HashMap;

use spider_core::job::JobState;
use spider_core::task::TdlContext;
use spider_core::task::TerminationTaskDescriptor;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;

use crate::cache::task::PreparedChild;
use crate::cache::tree::Lane;
use crate::cache::tree::LoadedTree;
use crate::cache::tree::RecoveredRow;
use crate::cache::tree::TreeEvent;
use crate::cache::tree::TreeEventKind;
use crate::db::ChildStateCount;
use crate::db::JobLineage;
use crate::db::RecoverableJobContext;
use crate::job_submission::create_validated_submission;
use crate::state::test_utils::create_test_task_graph_input;
use crate::state::test_utils::create_test_task_graph_with_termination_tasks;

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
/// The trees of the loaded jobs of `rows`, each row with the states of its child rows (see
/// [`LoadedTree::group`]).
///
/// # Panics
///
/// Panics if a row can't be loaded (see [`context`]).
pub(super) fn load(rows: Vec<(RecoveredRow, Vec<JobState>)>) -> Vec<LoadedTree> {
    let mut child_state_counts: HashMap<JobId, Vec<ChildStateCount>> = HashMap::new();
    let contexts = rows
        .into_iter()
        .map(|(row, child_states)| {
            for state in child_states {
                let counts = child_state_counts.entry(row.id).or_default();
                match counts.iter_mut().find(|count| count.state == state) {
                    Some(count) => count.num_children += 1,
                    None => counts.push(ChildStateCount {
                        state,
                        num_children: 1,
                    }),
                }
            }
            context(&row)
        })
        .collect();
    LoadedTree::group(contexts, child_state_counts)
}

/// # Returns
///
/// The context of the loaded job of `row` at depth 0, with empty outputs and a submission with a
/// commit task if the row has one and a cleanup task if the row has one.
///
/// # Panics
///
/// Panics if the context can't be created, e.g., if the row is commit-ready without a commit task.
pub(super) fn context(row: &RecoveredRow) -> RecoverableJobContext {
    let termination_task = |task_func: &str| TerminationTaskDescriptor {
        tdl_context: TdlContext {
            package: "test_pkg".to_owned(),
            task_func: task_func.to_owned(),
        },
        execution_policy: None,
    };
    RecoverableJobContext::create(
        row.id,
        ResourceGroupId::random(),
        row.state,
        create_validated_submission(
            create_test_task_graph_with_termination_tasks(
                row.has_commit.then(|| termination_task("commit")),
                row.has_cleanup.then(|| termination_task("cleanup")),
            ),
            create_test_task_graph_input(),
        ),
        Some(Vec::new()),
        row.lineage,
        0,
    )
    .expect("the job's context should be valid")
}
