//! The fixtures shared by the job-tree tests.

use spider_core::job::JobState;
use spider_core::task::TdlContext;
use spider_core::task::TerminationTaskDescriptor;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;

use crate::cache::task::PreparedChild;
use crate::cache::tree::Lane;
use crate::cache::tree::LoadedTree;
use crate::cache::tree::TreeEvent;
use crate::cache::tree::TreeEventKind;
use crate::cache::tree::recovery::RecoveredRow;
use crate::db::JobLineage;
use crate::db::RecoverableJobContext;
use crate::job_submission::create_validated_submission;
use crate::state::test_utils::MockDbConnector;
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
/// The trees of the loaded jobs of `rows`, each row with the states of its child rows, as
/// [`LoadedTree::load_from_db`] loads them from a database that holds the rows and a child row of a
/// fresh ID for each state.
///
/// # Panics
///
/// Panics if the runtime that loads the trees can't be built, or if the trees can't be loaded.
pub(super) fn load(rows: Vec<(RecoveredRow, Vec<JobState>)>) -> Vec<LoadedTree> {
    let db = MockDbConnector::default();
    let mut next_child_id = rows
        .iter()
        .map(|(row, _)| row.id.get())
        .max()
        .unwrap_or_default();
    for (row, child_states) in rows {
        for state in child_states {
            next_child_id += 1;
            let child_id = JobId::from(next_child_id);
            db.parents.insert(child_id, row.id);
            db.states.insert(child_id, state);
        }
        db.recoverable_jobs
            .lock()
            .expect("the recoverable jobs' mutex should not be poisoned")
            .push(row.context());
    }
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("the runtime should be built")
        .block_on(LoadedTree::load_from_db(&db))
        .expect("the trees should be loaded")
}

impl RecoveredRow {
    /// # Returns
    ///
    /// The context of the loaded job of the row at depth 0, with empty outputs and a submission
    /// with a commit task if the row has one and a cleanup task if the row has one.
    ///
    /// # Panics
    ///
    /// Panics if the context can't be created, e.g., if the row is commit-ready without a commit
    /// task.
    fn context(&self) -> RecoverableJobContext {
        let termination_task = |task_func: &str| TerminationTaskDescriptor {
            tdl_context: TdlContext {
                package: "test_pkg".to_owned(),
                task_func: task_func.to_owned(),
            },
            execution_policy: None,
        };
        RecoverableJobContext::create(
            self.id,
            ResourceGroupId::random(),
            self.state,
            create_validated_submission(
                create_test_task_graph_with_termination_tasks(
                    self.has_commit.then(|| termination_task("commit")),
                    self.has_cleanup.then(|| termination_task("cleanup")),
                ),
                create_test_task_graph_input(),
            ),
            Some(Vec::new()),
            self.lineage,
            0,
        )
        .expect("the job's context should be valid")
    }
}
