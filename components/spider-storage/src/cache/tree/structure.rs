//! The structure of a job tree and the planning of its rounds of events.

use std::collections::HashMap;
use std::collections::HashSet;

use spider_core::job::JobState;
use spider_core::types::id::JobId;

use crate::cache::error::InternalError;
use crate::cache::tree::Plan;
use crate::cache::tree::TreeEvent;
use crate::cache::tree::planner::Admission;
use crate::cache::tree::planner::RoundPlanner;
use crate::cache::tree::recovery::RecoveredRow;

/// The structure of a tree: its root's ID, and its non-terminal jobs and their states.
#[derive(Debug)]
pub struct TreeStructure {
    root_id: JobId,
    nodes: HashMap<JobId, TreeNode>,
}

impl TreeStructure {
    /// Factory function.
    ///
    /// # Returns
    ///
    /// The structure of a tree that holds only its root.
    #[must_use]
    pub fn new_root(root_id: JobId, root: TreeNode) -> Self {
        Self {
            root_id,
            nodes: HashMap::from([(root_id, root)]),
        }
    }

    /// # Returns
    ///
    /// The ID of the tree's root.
    #[must_use]
    pub const fn root_id(&self) -> JobId {
        self.root_id
    }

    /// Plans a round of `events` against the tree's structure, in their order, each against the
    /// result of the round's earlier events. An event is deferred to a later round if its outputs
    /// and children would push the round's payload over
    /// [`MAX_ROUND_PAYLOAD`](crate::limits::MAX_ROUND_PAYLOAD) after the payload of the round's
    /// earlier events.
    ///
    /// # Type Parameters
    ///
    /// * `'event_lifetime` - The lifetime of the borrowed events of the round.
    ///
    /// # Returns
    ///
    /// The plan of the round, with one outcome per event of `events`, in order, on success.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`InternalError::JobChangedTwiceInRound`] if an event would change a job that an earlier
    ///   event of the round changes.
    ///
    /// ## Forwarded from calls
    ///
    /// * [`RoundPlanner::plan_event`]'s errors.
    pub fn plan_events<'event_lifetime>(
        &self,
        events: impl IntoIterator<Item = &'event_lifetime TreeEvent>,
    ) -> Result<Plan, InternalError> {
        let mut round_planner = RoundPlanner::new(self);
        for event in events {
            if let Admission::JobConflict(job_id) = round_planner.plan_event(event)? {
                return Err(InternalError::JobChangedTwiceInRound(job_id));
            }
        }
        Ok(round_planner.finish())
    }

    /// # Returns
    ///
    /// The node of the tree's job `job_id`, or [`None`] if the job is not in the tree.
    #[must_use]
    pub fn node(&self, job_id: JobId) -> Option<&TreeNode> {
        self.nodes.get(&job_id)
    }

    /// Inserts `children`, the registered children of the tree's job `parent_id`, into the tree,
    /// and sets the parent's number of active children to the number of `children`.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`InternalError::JobNotFound`] if `parent_id` is not in the tree.
    /// * [`InternalError::JobAlreadyExists`] if a child is in the tree or is given twice.
    pub fn insert_children(
        &mut self,
        parent_id: JobId,
        children: Vec<(JobId, TreeNode)>,
    ) -> Result<(), InternalError> {
        let mut child_ids = HashSet::with_capacity(children.len());
        for (child_id, _) in &children {
            if self.nodes.contains_key(child_id) || !child_ids.insert(*child_id) {
                return Err(InternalError::JobAlreadyExists(*child_id));
            }
        }
        let parent = self
            .nodes
            .get_mut(&parent_id)
            .ok_or(InternalError::JobNotFound(parent_id))?;
        parent.num_active_children = children.len();
        self.nodes.extend(children);
        Ok(())
    }

    /// Sets the number of active children of the tree's job `job_id` to `num_active_children`.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`InternalError::JobNotFound`] if `job_id` is not in the tree.
    pub fn apply_num_active_children(
        &mut self,
        job_id: JobId,
        num_active_children: usize,
    ) -> Result<(), InternalError> {
        self.nodes
            .get_mut(&job_id)
            .ok_or(InternalError::JobNotFound(job_id))?
            .num_active_children = num_active_children;
        Ok(())
    }

    /// Sets the state of the tree's job `job_id` to `state`. A terminal state drops the job from
    /// the structure.
    ///
    /// # Panics
    ///
    /// Panics if `job_id` is not in the tree.
    pub fn apply_state(&mut self, job_id: JobId, state: JobState) {
        if state.is_terminal() {
            self.nodes
                .remove(&job_id)
                .expect("a job whose state is applied should be in the tree");
        } else {
            self.nodes
                .get_mut(&job_id)
                .expect("a job whose state is applied should be in the tree")
                .state = state;
        }
    }

    /// # Returns
    ///
    /// Whether the tree has no job left.
    #[must_use]
    pub fn is_quiescent(&self) -> bool {
        self.nodes.is_empty()
    }

    /// # Returns
    ///
    /// An iterator over the tree's jobs and their nodes, in ascending ID order, which it collects
    /// and sorts on every call.
    pub(crate) fn nodes(&self) -> impl Iterator<Item = (JobId, &TreeNode)> {
        let mut nodes: Vec<(JobId, &TreeNode)> = self
            .nodes
            .iter()
            .map(|(job_id, node)| (*job_id, node))
            .collect();
        nodes.sort_unstable_by_key(|(job_id, _)| job_id.get());
        nodes.into_iter()
    }

    /// Checks the tree invariants in unit tests, debug builds and builds with `test-hooks` (see
    /// [`Self::check_invariants`]).
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`TreeStructure::check_invariants`]'s errors.
    #[cfg(any(test, debug_assertions, feature = "test-hooks"))]
    pub(crate) fn debug_check_invariants(&self) -> Result<(), Violation> {
        self.check_invariants()
    }

    /// Checks the tree invariants that the structure can break, job by job, then the numbers of
    /// active children. It visits the jobs in no particular order, so it reports one of the
    /// violations of a tree that breaks several.
    ///
    /// It visits every job of the tree twice, so it costs linear time in the number of jobs. It's
    /// meant only for the startup check of loaded trees (see
    /// [`LoadedTree::check`](super::LoadedTree::check)) and for per-round assertions (see
    /// [`Self::debug_check_invariants`]).
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`Violation::TerminalJobInTree`] if the structure holds a terminal job.
    /// * [`Violation::RootWithParent`] if the root has a parent.
    /// * [`Violation::NonRootWithoutParent`] if a job other than the root has no parent.
    /// * [`Violation::ReadyNonRoot`] if a job other than the root is [`JobState::Ready`].
    /// * [`Violation::ChildIdNotAboveParent`] if a job's ID is not above its parent's.
    /// * [`Violation::AbortableJobOfInactiveRoot`] if the root is [`JobState::CleanupReady`] or
    ///   terminal and a job is abortable (see [`TreeNode::is_abortable`]).
    /// * [`Violation::ActiveJobWithoutBlockingParent`] if a job other than the root is
    ///   [`JobState::Running`], [`JobState::BlockingOnChildren`] or [`JobState::CommitReady`], and
    ///   its parent is not in the tree as [`JobState::BlockingOnChildren`].
    /// * [`Violation::InactiveChildOfBlockingJob`] if a job is [`JobState::CleanupReady`] and its
    ///   parent blocks on its children.
    /// * [`Violation::CleanupReadyJobOfActiveRoot`] if the root is in the tree and not
    ///   [`JobState::CleanupReady`], and a job is [`JobState::CleanupReady`].
    /// * [`Violation::BlockingJobWithoutActiveChild`] if a job blocks on its children without an
    ///   active child.
    /// * [`Violation::ActiveChildCountMismatch`] if a job that blocks on its children counts a
    ///   number of active children other than the number of its children in the tree that are not
    ///   [`JobState::CleanupReady`].
    pub(super) fn check_invariants(&self) -> Result<(), Violation> {
        let is_root_inactive = self
            .nodes
            .get(&self.root_id)
            .is_none_or(|root| root.state == JobState::CleanupReady);
        let mut num_active_children: HashMap<JobId, usize> = HashMap::new();
        for (&job_id, node) in &self.nodes {
            if node.state.is_terminal() {
                return Err(Violation::TerminalJobInTree {
                    job_id,
                    state: node.state,
                });
            }
            match (job_id == self.root_id, node.parent) {
                (true, Some(_)) => return Err(Violation::RootWithParent(job_id)),
                (false, None) => return Err(Violation::NonRootWithoutParent(job_id)),
                (false, Some(_)) if node.state == JobState::Ready => {
                    return Err(Violation::ReadyNonRoot(job_id));
                }
                (false, Some(parent_id)) if parent_id.get() >= job_id.get() => {
                    return Err(Violation::ChildIdNotAboveParent { job_id, parent_id });
                }
                _ => {}
            }
            if is_root_inactive && node.is_abortable() {
                return Err(Violation::AbortableJobOfInactiveRoot(job_id));
            }
            if let Some(parent_id) = node.parent {
                let is_parent_blocking = self
                    .nodes
                    .get(&parent_id)
                    .is_some_and(|parent| parent.state == JobState::BlockingOnChildren);
                if node.state == JobState::CleanupReady {
                    if is_parent_blocking {
                        return Err(Violation::InactiveChildOfBlockingJob(job_id));
                    }
                } else if is_parent_blocking {
                    *num_active_children.entry(parent_id).or_default() += 1;
                } else {
                    return Err(Violation::ActiveJobWithoutBlockingParent { job_id, parent_id });
                }
            }
            if !is_root_inactive && node.state == JobState::CleanupReady {
                return Err(Violation::CleanupReadyJobOfActiveRoot(job_id));
            }
            if node.state == JobState::BlockingOnChildren && node.num_active_children == 0 {
                return Err(Violation::BlockingJobWithoutActiveChild(job_id));
            }
        }
        for (&job_id, node) in &self.nodes {
            let num_counted_children = num_active_children.get(&job_id).copied().unwrap_or(0);
            if node.state == JobState::BlockingOnChildren
                && node.num_active_children != num_counted_children
            {
                return Err(Violation::ActiveChildCountMismatch {
                    job_id,
                    num_active_children: node.num_active_children,
                    num_counted_children,
                });
            }
        }
        Ok(())
    }

    /// Factory function.
    ///
    /// Rebuilds the structure of the tree rooted at `root_id` from `rows`, the rows of its jobs:
    ///
    /// * Each row becomes a node, with the row's state, parent, and commit and cleanup flags.
    /// * Each node counts its children among the rows that are not [`JobState::CleanupReady`] as
    ///   its active children.
    ///
    /// # Returns
    ///
    /// The rebuilt structure.
    #[must_use]
    pub(super) fn from_rows(
        root_id: JobId,
        rows: impl Iterator<Item = RecoveredRow> + Clone,
    ) -> Self {
        let mut nodes: HashMap<JobId, TreeNode> = rows
            .clone()
            .map(|row| {
                (
                    row.id,
                    TreeNode {
                        state: row.state,
                        parent: row.lineage.map(|lineage| lineage.parent_id),
                        has_commit: row.has_commit,
                        has_cleanup: row.has_cleanup,
                        num_active_children: 0,
                    },
                )
            })
            .collect();
        for row in rows {
            if row.state == JobState::CleanupReady {
                continue;
            }
            if let Some(parent) = row
                .lineage
                .and_then(|lineage| nodes.get_mut(&lineage.parent_id))
            {
                parent.num_active_children += 1;
            }
        }
        Self { root_id, nodes }
    }
}

/// A non-terminal job of a tree, as the planner sees it.
#[derive(Debug, PartialEq, Eq)]
pub struct TreeNode {
    pub state: JobState,
    pub parent: Option<JobId>,
    pub has_commit: bool,
    pub has_cleanup: bool,
    pub num_active_children: usize,
}

impl TreeNode {
    /// # Returns
    ///
    /// The state that the job moves to once its regular tasks and its children are done:
    /// [`JobState::CommitReady`] if the job has a commit task, otherwise [`JobState::Succeeded`].
    pub(super) const fn completion_target(&self) -> JobState {
        if self.has_commit {
            JobState::CommitReady
        } else {
            JobState::Succeeded
        }
    }

    /// # Returns
    ///
    /// Whether an abort of the tree deactivates the job in its walk over the jobs that it has not
    /// already planned to change (see `EventPlan::deactivate_rest`): whether it is
    /// [`JobState::Running`], [`JobState::BlockingOnChildren`] or [`JobState::CommitReady`].
    pub(super) const fn is_abortable(&self) -> bool {
        match self.state {
            JobState::Running | JobState::BlockingOnChildren | JobState::CommitReady => true,
            JobState::Ready
            | JobState::CleanupReady
            | JobState::Succeeded
            | JobState::Failed
            | JobState::Cancelled => false,
        }
    }

    /// # Returns
    ///
    /// The state that an abort moves the job to: [`JobState::Cancelled`] if the job is
    /// [`JobState::Ready`] or has no cleanup task, otherwise [`JobState::CleanupReady`]. A
    /// [`JobState::Ready`] job never moves to [`JobState::CleanupReady`]: none of its tasks ran,
    /// and the edge is not a valid job state transition.
    pub(super) const fn abort_target(&self) -> JobState {
        if matches!(self.state, JobState::Ready) || !self.has_cleanup {
            JobState::Cancelled
        } else {
            JobState::CleanupReady
        }
    }
}

/// A tree invariant that a tree breaks.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Violation {
    /// The structure holds a terminal job.
    #[error("I5: the terminal job {job_id} is in its tree's structure as {state}")]
    TerminalJobInTree { job_id: JobId, state: JobState },

    /// The root has a parent.
    #[error("I1: the root {0} has a parent")]
    RootWithParent(JobId),

    /// A job other than the root has no parent.
    #[error("I1: the non-root job {0} has no parent")]
    NonRootWithoutParent(JobId),

    /// A job other than the root is [`JobState::Ready`].
    #[error("I1: the non-root job {0} is ready")]
    ReadyNonRoot(JobId),

    /// A job's ID is not above its parent's.
    #[error("I1: the job {job_id} has an ID not above its parent {parent_id}'s")]
    ChildIdNotAboveParent { job_id: JobId, parent_id: JobId },

    /// A job's root disagrees with its parent's, or with its root's row.
    #[error("I1: the root of the job {0} disagrees with its parent chain")]
    RootDisagreesWithParentChain(JobId),

    /// A job that has not registered children has child rows.
    #[error("I1: the job {0} has child rows without having registered children")]
    ChildRowsOfUnregisteredJob(JobId),

    /// A job other than the root is [`JobState::Running`], [`JobState::BlockingOnChildren`] or
    /// [`JobState::CommitReady`], and its parent does not block on its children.
    #[error(
        "I3: the active job {job_id} has a parent {parent_id} that does not block on its children"
    )]
    ActiveJobWithoutBlockingParent { job_id: JobId, parent_id: JobId },

    /// A job is [`JobState::CleanupReady`] while its parent blocks on its children.
    #[error("I2: the job {0} is cleanup-ready while its parent blocks on its children")]
    InactiveChildOfBlockingJob(JobId),

    /// A job blocks on its children and counts no active child.
    #[error("I2: the job {0} blocks on its children without an active child")]
    BlockingJobWithoutActiveChild(JobId),

    /// A job blocks on its children and has a [`JobState::Failed`] or [`JobState::Cancelled`]
    /// child.
    #[error("I2: the job {0} blocks on its children with a failed or cancelled child")]
    BlockingJobWithFailedChild(JobId),

    /// A job is [`JobState::CommitReady`] while a child of it has not succeeded.
    #[error("I2: the commit-ready job {0} has a child that has not succeeded")]
    CommitReadyJobWithUnsucceededChild(JobId),

    /// A job that blocks on its children counts a number of active children other than the number
    /// of its active children in the tree.
    #[error(
        "I2: the job {job_id} counts {num_active_children} active children, but has \
         {num_counted_children}"
    )]
    ActiveChildCountMismatch {
        job_id: JobId,
        num_active_children: usize,
        num_counted_children: usize,
    },

    /// A job is abortable while the root is [`JobState::CleanupReady`] or terminal.
    #[error("I4: the job {0} is abortable while its root is cleanup-ready or terminal")]
    AbortableJobOfInactiveRoot(JobId),

    /// A job is [`JobState::CleanupReady`] while the root is in the tree and not
    /// [`JobState::CleanupReady`].
    #[error(
        "I4: the job {0} is cleanup-ready while its root is neither cleanup-ready nor terminal"
    )]
    CleanupReadyJobOfActiveRoot(JobId),
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::HashMap;

    use spider_core::job::JobState;
    use spider_core::types::id::JobId;

    use crate::cache::error::InternalError;
    use crate::cache::error::StaleStateError;
    use crate::cache::tree::ChildJobUsage;
    use crate::cache::tree::Lane;
    use crate::cache::tree::Plan;
    use crate::cache::tree::Publication;
    use crate::cache::tree::RoundOutcome;
    use crate::cache::tree::TreeEvent;
    use crate::cache::tree::TreeEventKind;
    use crate::cache::tree::TreeEventOutcome;
    use crate::cache::tree::TreeNode;
    use crate::cache::tree::TreeStructure;
    use crate::cache::tree::Violation;
    use crate::cache::tree::recovery::RecoveredRow;
    use crate::cache::tree::test_utils::REGISTRATION_OUTPUT;
    use crate::cache::tree::test_utils::ROOT_ID;
    use crate::cache::tree::test_utils::ROOT_ROW;
    use crate::cache::tree::test_utils::failure;
    use crate::cache::tree::test_utils::registration;
    use crate::cache::tree::test_utils::root_event;
    use crate::cache::tree::test_utils::row;
    use crate::db::JobStateUpdate;
    use crate::limits::MAX_CHILDREN_PER_JOB;
    use crate::limits::MAX_ERROR_MESSAGE_CHARS;
    use crate::limits::MAX_EVENTS_PER_ROUND;
    use crate::limits::MAX_PROPAGATED_MESSAGE_CHARS;
    use crate::limits::MAX_ROUND_PAYLOAD;
    use crate::state::test_utils::create_test_prepared_child;
    use crate::state::test_utils::create_test_prepared_children;

    const PLAIN_NODE: TreeNode = TreeNode {
        state: JobState::Ready,
        parent: None,
        has_commit: false,
        has_cleanup: false,
        num_active_children: 0,
    };

    const CHILD_NODE: TreeNode = TreeNode {
        state: JobState::Running,
        parent: Some(ROOT_ID),
        ..PLAIN_NODE
    };

    const BLOCKING_ROOT: TreeNode = TreeNode {
        state: JobState::BlockingOnChildren,
        ..PLAIN_NODE
    };

    const GRANDCHILD: TreeNode = TreeNode {
        parent: Some(JobId::from(2)),
        ..CHILD_NODE
    };

    /// # Returns
    ///
    /// The structure of a tree whose root, which has a cleanup task, blocks on its children of the
    /// IDs `child_ids`, each a [`CHILD_NODE`].
    ///
    /// # Panics
    ///
    /// Panics if `child_ids` holds the root's ID or an ID twice.
    fn tree_with_children(child_ids: impl IntoIterator<Item = u64>) -> TreeStructure {
        let mut structure = TreeStructure::new_root(
            ROOT_ID,
            TreeNode {
                has_cleanup: true,
                ..BLOCKING_ROOT
            },
        );
        structure
            .insert_children(
                ROOT_ID,
                child_ids
                    .into_iter()
                    .map(|child_id| (JobId::from(child_id), CHILD_NODE))
                    .collect(),
            )
            .expect("the root's children should be inserted");
        structure
    }

    /// # Returns
    ///
    /// The structure of a tree whose root is `root` and whose other jobs are `jobs`, each under the
    /// parent of its node. Each parent counts its children of `jobs` as active.
    ///
    /// # Panics
    ///
    /// Panics if:
    ///
    /// * A job of `jobs` has no parent.
    /// * A job's parent is not in the tree.
    /// * A job is given twice.
    fn tree(root: TreeNode, jobs: impl IntoIterator<Item = (u64, TreeNode)>) -> TreeStructure {
        let mut children_by_parent: BTreeMap<u64, Vec<(JobId, TreeNode)>> = BTreeMap::new();
        for (job_id, node) in jobs {
            let parent_id = node.parent.expect("a non-root job should have a parent");
            children_by_parent
                .entry(parent_id.get())
                .or_default()
                .push((JobId::from(job_id), node));
        }
        let mut structure = TreeStructure::new_root(ROOT_ID, root);
        for (parent_id, children) in children_by_parent {
            structure
                .insert_children(JobId::from(parent_id), children)
                .expect("the children should be inserted under their parent");
        }
        structure
    }

    /// # Returns
    ///
    /// An event of `kind` of the job `job_id`.
    const fn event(job_id: u64, kind: TreeEventKind) -> TreeEvent {
        TreeEvent {
            job_id: JobId::from(job_id),
            kind,
        }
    }

    /// Plans a round of events of `kinds` of the root of a tree that holds only `node` as its root.
    ///
    /// # Returns
    ///
    /// The round's plan.
    ///
    /// # Panics
    ///
    /// Panics if the round would change the root twice.
    fn plan_root_events(node: TreeNode, kinds: impl IntoIterator<Item = TreeEventKind>) -> Plan {
        let events: Vec<TreeEvent> = kinds.into_iter().map(root_event).collect();
        TreeStructure::new_root(ROOT_ID, node)
            .plan_events(&events)
            .expect("the round should change each job at most once")
    }

    /// Plans a round of one event of `kind` of the root of a tree that holds only `node` as its
    /// root.
    ///
    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The round's plan, without its outcomes.
    /// * The outcome of the event.
    ///
    /// # Panics
    ///
    /// Panics if the round does not plan its event.
    fn plan_root_event(node: TreeNode, kind: TreeEventKind) -> (Plan, TreeEventOutcome) {
        let mut plan = plan_root_events(node, [kind]);
        let outcomes = std::mem::take(&mut plan.outcomes);
        let [RoundOutcome::Planned { outcome, .. }] =
            <[_; 1]>::try_from(outcomes).expect("a round of one event should have one outcome")
        else {
            panic!("a round of one event should plan the event");
        };
        (plan, outcome)
    }

    #[test]
    fn from_rows_rebuilds_the_nodes_and_counts_only_active_children() {
        let structure = TreeStructure::from_rows(
            ROOT_ROW.id,
            [
                RecoveredRow {
                    has_commit: true,
                    ..ROOT_ROW
                },
                RecoveredRow {
                    has_cleanup: true,
                    ..row(2, 1, JobState::BlockingOnChildren)
                },
                row(3, 2, JobState::Running),
                RecoveredRow {
                    has_commit: true,
                    ..row(4, 2, JobState::CommitReady)
                },
                row(5, 1, JobState::CleanupReady),
                row(7, 6, JobState::CleanupReady),
            ]
            .into_iter(),
        );
        let node = |state, parent: Option<u64>, num_active_children| TreeNode {
            state,
            parent: parent.map(JobId::from),
            has_commit: false,
            has_cleanup: false,
            num_active_children,
        };
        let nodes: Vec<(JobId, &TreeNode)> = structure.nodes().collect();
        assert_eq!(
            nodes,
            [
                (
                    JobId::from(1),
                    &TreeNode {
                        has_commit: true,
                        ..node(JobState::BlockingOnChildren, None, 1)
                    }
                ),
                (
                    JobId::from(2),
                    &TreeNode {
                        has_cleanup: true,
                        ..node(JobState::BlockingOnChildren, Some(1), 2)
                    }
                ),
                (JobId::from(3), &node(JobState::Running, Some(2), 0)),
                (
                    JobId::from(4),
                    &TreeNode {
                        has_commit: true,
                        ..node(JobState::CommitReady, Some(2), 0)
                    }
                ),
                (JobId::from(5), &node(JobState::CleanupReady, Some(1), 0)),
                (JobId::from(7), &node(JobState::CleanupReady, Some(6), 0)),
            ]
        );
        assert_eq!(structure.root_id(), ROOT_ROW.id);
    }

    #[test]
    fn an_event_of_a_job_not_in_the_tree_is_untracked() {
        let plan = TreeStructure::new_root(ROOT_ID, PLAIN_NODE)
            .plan_events(&[TreeEvent {
                job_id: JobId::from(2),
                kind: TreeEventKind::CommitDone,
            }])
            .expect("the round should change each job at most once");
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [RoundOutcome::Planned {
                    outcome: TreeEventOutcome::Untracked,
                    ..
                }]
            ),
            "an event of a job not in the tree gave {:?}",
            plan.outcomes
        );
        assert_eq!(plan.updates, []);
    }

    #[test]
    fn an_event_that_its_jobs_state_does_not_accept_plans_nothing() {
        let (plan, outcome) = plan_root_event(
            TreeNode {
                state: JobState::CleanupReady,
                has_cleanup: true,
                ..PLAIN_NODE
            },
            TreeEventKind::CancelRoot,
        );
        assert!(
            matches!(
                outcome,
                TreeEventOutcome::Stale(StaleStateError::JobCancellationAlreadyRequested)
            ),
            "a cancel of a cleanup-ready root gave {outcome:?}"
        );
        assert_eq!(plan.updates, []);
        assert_eq!(plan.publications, []);
    }

    #[test]
    fn start_moves_a_ready_root_to_running_and_publishes_its_ready_tasks() {
        let (plan, outcome) = plan_root_event(
            PLAIN_NODE,
            TreeEventKind::Start {
                ready_task_indices: vec![0, 2],
            },
        );
        assert!(
            matches!(outcome, TreeEventOutcome::Applied(JobState::Running)),
            "a start gave {outcome:?}"
        );
        assert_eq!(
            plan.updates,
            [JobStateUpdate::new(
                ROOT_ID,
                JobState::Ready,
                JobState::Running
            )]
        );
        assert_eq!(
            plan.publications,
            [Publication::Ready {
                job_id: ROOT_ID,
                task_indices: vec![0, 2],
            }]
        );
    }

    #[test]
    fn regular_tasks_done_stores_the_outputs_and_commits_only_a_job_with_a_commit_task() {
        let outputs = vec![vec![1u8, 2, 3]];
        for (has_commit, to, expected_publications) in [
            (
                true,
                JobState::CommitReady,
                vec![Publication::Commit(ROOT_ID)],
            ),
            (false, JobState::Succeeded, Vec::new()),
        ] {
            let (plan, outcome) = plan_root_event(
                TreeNode {
                    state: JobState::Running,
                    has_commit,
                    ..PLAIN_NODE
                },
                TreeEventKind::RegularTasksDone {
                    outputs: outputs.clone(),
                    children: Vec::new(),
                },
            );
            assert!(
                matches!(outcome, TreeEventOutcome::Applied(state) if state == to),
                "the regular tasks being done with has_commit {has_commit} gave {outcome:?}"
            );
            assert_eq!(
                plan.updates,
                [JobStateUpdate {
                    outputs: Some(outputs.clone()),
                    ..JobStateUpdate::new(ROOT_ID, JobState::Running, to)
                }]
            );
            assert_eq!(plan.publications, expected_publications);
        }
    }

    #[tokio::test]
    async fn regular_tasks_done_with_children_blocks_the_job_and_registers_them() {
        let children = create_test_prepared_children(2).await;
        let plan = plan_root_events(
            TreeNode {
                state: JobState::Running,
                has_commit: true,
                ..PLAIN_NODE
            },
            [registration(children)],
        );
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [RoundOutcome::Planned {
                    outcome: TreeEventOutcome::Applied(JobState::BlockingOnChildren),
                    has_child_registration: true,
                }]
            ),
            "a registration gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates,
            [JobStateUpdate {
                outputs: Some(vec![vec![1]]),
                ..JobStateUpdate::new(ROOT_ID, JobState::Running, JobState::BlockingOnChildren)
            }]
        );
        assert_eq!(plan.publications, []);
    }

    #[tokio::test]
    async fn a_child_set_over_the_job_limits_is_an_internal_error() {
        let mut children = Vec::with_capacity(MAX_CHILDREN_PER_JOB + 1);
        for _ in 0..=MAX_CHILDREN_PER_JOB {
            children.push(create_test_prepared_child(0).await);
        }
        let usage = ChildJobUsage::of(&children);
        let result = TreeStructure::new_root(
            ROOT_ID,
            TreeNode {
                state: JobState::Running,
                ..PLAIN_NODE
            },
        )
        .plan_events(&[root_event(registration(children))]);
        assert!(
            matches!(
                result,
                Err(InternalError::ChildrenOverJobLimits { job_id, count, size })
                    if job_id == ROOT_ID && count == usage.count && size == usage.size
            ),
            "a child set over the job limits gave {result:?}"
        );
    }

    #[tokio::test]
    async fn a_stale_registration_is_answered_at_once_and_registers_nothing() {
        let events = vec![
            root_event(registration(create_test_prepared_children(1).await)),
            root_event(registration(create_test_prepared_children(1).await)),
            event(2, registration(create_test_prepared_children(1).await)),
        ];
        let plan = TreeStructure::new_root(
            ROOT_ID,
            TreeNode {
                state: JobState::CommitReady,
                has_commit: true,
                ..PLAIN_NODE
            },
        )
        .plan_events(&events)
        .expect("the round should change each job at most once");
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerRunning),
                        has_child_registration: false,
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerRunning),
                        has_child_registration: false,
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Untracked,
                        has_child_registration: false,
                    },
                ]
            ),
            "stale and untracked registrations gave {:?}",
            plan.outcomes
        );
        assert_eq!(plan.updates, []);
    }

    #[tokio::test]
    async fn a_round_registers_every_applicable_child_set_and_defers_one_over_the_payload_budget() {
        let first_children = create_test_prepared_children(2).await;
        let second_children = create_test_prepared_children(1).await;
        let round_payload =
            usize::try_from(MAX_ROUND_PAYLOAD).expect("the round payload should fit a usize");
        let events = vec![
            event(2, TreeEventKind::CommitDone),
            event(3, registration(first_children)),
            event(
                4,
                TreeEventKind::RegularTasksDone {
                    outputs: vec![vec![0; round_payload]],
                    children: create_test_prepared_children(1).await,
                },
            ),
            event(5, registration(second_children)),
            event(6, registration(Vec::new())),
        ];
        let plan = tree_with_children(2..=6)
            .plan_events(&events)
            .expect("the round should change each job at most once");
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerCommitReady),
                        has_child_registration: false,
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::BlockingOnChildren),
                        has_child_registration: true,
                    },
                    RoundOutcome::Deferred,
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::BlockingOnChildren),
                        has_child_registration: true,
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::Succeeded),
                        has_child_registration: false,
                    },
                ]
            ),
            "a round with several child sets gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates
                .iter()
                .map(|update| (update.job_id.get(), update.to))
                .collect::<Vec<_>>(),
            [
                (3, JobState::BlockingOnChildren),
                (5, JobState::BlockingOnChildren),
                (6, JobState::Succeeded),
            ]
        );

        let children = create_test_prepared_children(1).await;
        let events = vec![
            event(2, registration(create_test_prepared_children(1).await)),
            event(3, registration(children)),
        ];
        let plan = tree(
            BLOCKING_ROOT,
            [
                (
                    2,
                    TreeNode {
                        state: JobState::CommitReady,
                        has_commit: true,
                        ..CHILD_NODE
                    },
                ),
                (3, CHILD_NODE),
            ],
        )
        .plan_events(&events)
        .expect("the round should change each job at most once");
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerRunning),
                        has_child_registration: false,
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::BlockingOnChildren),
                        has_child_registration: true,
                    },
                ]
            ),
            "a stale child set ahead of an applicable one gave {:?}",
            plan.outcomes
        );
    }

    #[test]
    fn commit_done_succeeds_a_commit_ready_job_without_storing_outputs() {
        let (plan, _) = plan_root_event(
            TreeNode {
                state: JobState::CommitReady,
                has_commit: true,
                ..PLAIN_NODE
            },
            TreeEventKind::CommitDone,
        );
        assert_eq!(
            plan.updates,
            [JobStateUpdate::new(
                ROOT_ID,
                JobState::CommitReady,
                JobState::Succeeded
            )]
        );
        assert_eq!(plan.publications, []);
    }

    #[test]
    fn cleanup_done_cancels_a_cleanup_ready_job() {
        let (plan, _) = plan_root_event(
            TreeNode {
                state: JobState::CleanupReady,
                has_cleanup: true,
                ..PLAIN_NODE
            },
            TreeEventKind::CleanupDone,
        );
        assert_eq!(
            plan.updates,
            [JobStateUpdate::new(
                ROOT_ID,
                JobState::CleanupReady,
                JobState::Cancelled
            )]
        );
        assert_eq!(plan.publications, []);
    }

    #[test]
    fn a_terminal_failure_fails_the_job_from_its_lanes_state_with_its_message() {
        for (lane, state) in [
            (Lane::Regular, JobState::Running),
            (Lane::Commit, JobState::CommitReady),
            (Lane::Cleanup, JobState::CleanupReady),
        ] {
            let (plan, _) = plan_root_event(
                TreeNode {
                    state,
                    has_commit: true,
                    has_cleanup: true,
                    ..PLAIN_NODE
                },
                failure(lane, "boom"),
            );
            assert_eq!(
                plan.updates,
                [JobStateUpdate {
                    error_message: Some("boom".to_owned()),
                    ..JobStateUpdate::new(ROOT_ID, state, JobState::Failed)
                }]
            );
            assert_eq!(plan.publications, []);
        }
    }

    #[test]
    fn a_failure_message_is_cut_to_the_maximum_number_of_characters() {
        for (message_chars, stored_chars) in [
            (MAX_ERROR_MESSAGE_CHARS + 1, MAX_ERROR_MESSAGE_CHARS),
            (MAX_ERROR_MESSAGE_CHARS, MAX_ERROR_MESSAGE_CHARS),
        ] {
            let (plan, _) = plan_root_event(
                TreeNode {
                    state: JobState::Running,
                    ..PLAIN_NODE
                },
                failure(Lane::Regular, &"é".repeat(message_chars)),
            );
            let stored_message = plan
                .updates
                .first()
                .and_then(|update| update.error_message.as_deref());
            assert_eq!(
                stored_message.map(|message| message.chars().count()),
                Some(stored_chars),
                "a message of {message_chars} characters"
            );
        }
    }

    #[test]
    fn cancel_moves_the_root_to_its_abort_target_and_publishes_a_cleanup() {
        for has_cleanup in [false, true] {
            for state in [JobState::Ready, JobState::Running, JobState::CommitReady] {
                let (to, expected_publications) = if has_cleanup && state != JobState::Ready {
                    (JobState::CleanupReady, vec![Publication::Cleanup(ROOT_ID)])
                } else {
                    (JobState::Cancelled, Vec::new())
                };
                let (plan, _) = plan_root_event(
                    TreeNode {
                        state,
                        has_cleanup,
                        ..PLAIN_NODE
                    },
                    TreeEventKind::CancelRoot,
                );
                assert_eq!(
                    plan.updates,
                    [JobStateUpdate::new(ROOT_ID, state, to)],
                    "a cancel in {state} with has_cleanup {has_cleanup}"
                );
                assert_eq!(
                    plan.publications, expected_publications,
                    "a cancel in {state} with has_cleanup {has_cleanup}"
                );
            }
        }
    }

    #[test]
    fn a_cancel_moves_every_abortable_job_of_the_tree_to_its_abort_target() -> anyhow::Result<()> {
        let structure = tree(
            TreeNode {
                has_cleanup: true,
                ..BLOCKING_ROOT
            },
            [
                (
                    2,
                    TreeNode {
                        state: JobState::BlockingOnChildren,
                        has_cleanup: true,
                        ..CHILD_NODE
                    },
                ),
                (
                    3,
                    TreeNode {
                        state: JobState::CommitReady,
                        has_commit: true,
                        has_cleanup: true,
                        ..CHILD_NODE
                    },
                ),
                (
                    4,
                    TreeNode {
                        has_cleanup: true,
                        ..GRANDCHILD
                    },
                ),
                (5, GRANDCHILD),
            ],
        );
        let plan = structure.plan_events(&[root_event(TreeEventKind::CancelRoot)])?;
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [RoundOutcome::Planned {
                    outcome: TreeEventOutcome::Applied(JobState::CleanupReady),
                    has_child_registration: false,
                }]
            ),
            "a cancel of a tree gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates,
            [
                JobStateUpdate::new(
                    ROOT_ID,
                    JobState::BlockingOnChildren,
                    JobState::CleanupReady
                ),
                JobStateUpdate::new(
                    JobId::from(2),
                    JobState::BlockingOnChildren,
                    JobState::CleanupReady
                ),
                JobStateUpdate::new(
                    JobId::from(3),
                    JobState::CommitReady,
                    JobState::CleanupReady
                ),
                JobStateUpdate::new(JobId::from(4), JobState::Running, JobState::CleanupReady),
                JobStateUpdate::new(JobId::from(5), JobState::Running, JobState::Cancelled),
            ]
        );
        assert_eq!(
            plan.publications,
            [
                Publication::Cleanup(ROOT_ID),
                Publication::Cleanup(JobId::from(2)),
                Publication::Cleanup(JobId::from(3)),
                Publication::Cleanup(JobId::from(4)),
            ]
        );
        assert_eq!(plan.num_active_children, HashMap::new());
        Ok(())
    }

    #[test]
    fn a_cancel_aborts_a_commit_ready_non_root_job_whose_later_commit_is_stale()
    -> anyhow::Result<()> {
        let structure = tree(
            BLOCKING_ROOT,
            [
                (
                    2,
                    TreeNode {
                        state: JobState::CommitReady,
                        has_commit: true,
                        has_cleanup: true,
                        ..CHILD_NODE
                    },
                ),
                (3, CHILD_NODE),
            ],
        );
        let plan = structure.plan_events(&[
            root_event(TreeEventKind::CancelRoot),
            event(2, TreeEventKind::CommitDone),
        ])?;
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::Cancelled),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerCommitReady),
                        ..
                    },
                ]
            ),
            "a cancel and a commit of an aborted job gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates,
            [
                JobStateUpdate::new(ROOT_ID, JobState::BlockingOnChildren, JobState::Cancelled),
                JobStateUpdate::new(
                    JobId::from(2),
                    JobState::CommitReady,
                    JobState::CleanupReady
                ),
                JobStateUpdate::new(JobId::from(3), JobState::Running, JobState::Cancelled),
            ]
        );
        assert_eq!(plan.num_active_children, HashMap::new());
        assert_eq!(plan.publications, [Publication::Cleanup(JobId::from(2))]);
        Ok(())
    }

    #[test]
    fn a_cancel_of_a_job_other_than_the_root_is_an_internal_error() {
        let cleanup_ready_child_tree = tree(
            BLOCKING_ROOT,
            [(
                2,
                TreeNode {
                    state: JobState::CleanupReady,
                    has_cleanup: true,
                    ..CHILD_NODE
                },
            )],
        );
        for (description, structure, events) in [
            (
                "a running child",
                tree_with_children([2]),
                vec![event(2, TreeEventKind::CancelRoot)],
            ),
            (
                "a cleanup-ready child",
                cleanup_ready_child_tree,
                vec![event(2, TreeEventKind::CancelRoot)],
            ),
            (
                "a child that an earlier event of the round fails",
                tree_with_children([2]),
                vec![
                    event(2, failure(Lane::Regular, "boom")),
                    event(2, TreeEventKind::CancelRoot),
                ],
            ),
        ] {
            let result = structure.plan_events(&events);
            assert!(
                matches!(
                    result,
                    Err(InternalError::NonRootCancelled(job_id)) if job_id == JobId::from(2)
                ),
                "a cancel of {description} gave {result:?}"
            );
        }
    }

    #[test]
    fn a_failure_under_a_blocking_parent_fails_every_ancestor_and_aborts_the_rest_of_the_tree()
    -> anyhow::Result<()> {
        const CHILD_WITH_CLEANUP: TreeNode = TreeNode {
            has_cleanup: true,
            ..CHILD_NODE
        };
        let structure = tree(
            TreeNode {
                has_cleanup: true,
                ..BLOCKING_ROOT
            },
            [
                (
                    2,
                    TreeNode {
                        state: JobState::BlockingOnChildren,
                        ..CHILD_WITH_CLEANUP
                    },
                ),
                (
                    3,
                    TreeNode {
                        state: JobState::CommitReady,
                        has_commit: true,
                        ..CHILD_WITH_CLEANUP
                    },
                ),
                (4, CHILD_NODE),
                (
                    5,
                    TreeNode {
                        parent: Some(JobId::from(2)),
                        ..CHILD_WITH_CLEANUP
                    },
                ),
                (
                    6,
                    TreeNode {
                        parent: Some(JobId::from(2)),
                        ..CHILD_WITH_CLEANUP
                    },
                ),
            ],
        );
        let plan = structure.plan_events(&[
            event(6, failure(Lane::Regular, "boom")),
            event(3, TreeEventKind::CommitDone),
        ])?;
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::Failed),
                        has_child_registration: false,
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerCommitReady),
                        has_child_registration: false,
                    },
                ]
            ),
            "a failure of a grandchild and a commit of an aborted job gave {:?}",
            plan.outcomes
        );
        let propagated_failure = |job_id: JobId| JobStateUpdate {
            error_message: Some("descendant job 6 failed: boom".to_owned()),
            ..JobStateUpdate::new(job_id, JobState::BlockingOnChildren, JobState::Failed)
        };
        assert_eq!(
            plan.updates,
            [
                JobStateUpdate {
                    error_message: Some("boom".to_owned()),
                    ..JobStateUpdate::new(JobId::from(6), JobState::Running, JobState::Failed)
                },
                propagated_failure(JobId::from(2)),
                propagated_failure(ROOT_ID),
                JobStateUpdate::new(
                    JobId::from(3),
                    JobState::CommitReady,
                    JobState::CleanupReady
                ),
                JobStateUpdate::new(JobId::from(4), JobState::Running, JobState::Cancelled),
                JobStateUpdate::new(JobId::from(5), JobState::Running, JobState::CleanupReady),
            ]
        );
        assert_eq!(
            plan.publications,
            [
                Publication::Cleanup(JobId::from(3)),
                Publication::Cleanup(JobId::from(5)),
            ]
        );
        assert_eq!(plan.num_active_children, HashMap::new());
        Ok(())
    }

    #[test]
    fn a_commit_failure_under_a_blocking_parent_fails_its_ancestors() -> anyhow::Result<()> {
        let plan = tree(
            BLOCKING_ROOT,
            [(
                2,
                TreeNode {
                    state: JobState::CommitReady,
                    has_commit: true,
                    ..CHILD_NODE
                },
            )],
        )
        .plan_events(&[event(2, failure(Lane::Commit, "boom"))])?;
        assert_eq!(
            plan.updates,
            [
                JobStateUpdate {
                    error_message: Some("boom".to_owned()),
                    ..JobStateUpdate::new(JobId::from(2), JobState::CommitReady, JobState::Failed)
                },
                JobStateUpdate {
                    error_message: Some("descendant job 2 failed: boom".to_owned()),
                    ..JobStateUpdate::new(ROOT_ID, JobState::BlockingOnChildren, JobState::Failed)
                },
            ]
        );
        assert_eq!(plan.publications, []);
        Ok(())
    }

    #[test]
    fn a_propagated_failure_message_is_cut_to_the_maximum_number_of_characters()
    -> anyhow::Result<()> {
        const PREFIX: &str = "descendant job 2 failed: ";
        let max_cause_chars = MAX_PROPAGATED_MESSAGE_CHARS - PREFIX.len();
        let expected_propagated_message = format!("{PREFIX}{}", "é".repeat(max_cause_chars));
        for message_chars in [
            MAX_PROPAGATED_MESSAGE_CHARS + 1,
            max_cause_chars + 1,
            max_cause_chars,
        ] {
            let message = "é".repeat(message_chars);
            let plan = tree_with_children([2])
                .plan_events(&[event(2, failure(Lane::Regular, &message))])?;
            let messages: Vec<Option<&str>> = plan
                .updates
                .iter()
                .map(|update| update.error_message.as_deref())
                .collect();
            assert_eq!(
                messages,
                [
                    Some(message.as_str()),
                    Some(expected_propagated_message.as_str())
                ],
                "a message of {message_chars} characters"
            );
        }
        Ok(())
    }

    #[test]
    fn a_cleanup_failure_fails_only_its_job() -> anyhow::Result<()> {
        const CHILD_WITH_CLEANUP: TreeNode = TreeNode {
            has_cleanup: true,
            ..CHILD_NODE
        };
        let mut structure = tree(
            TreeNode {
                has_cleanup: true,
                ..BLOCKING_ROOT
            },
            [(2, CHILD_WITH_CLEANUP), (3, CHILD_WITH_CLEANUP)],
        );
        let cancel_plan = structure.plan_events(&[root_event(TreeEventKind::CancelRoot)])?;
        for update in cancel_plan.updates {
            structure.apply_state(update.job_id, update.to);
        }
        structure.check_invariants()?;
        assert_eq!(
            structure
                .nodes()
                .map(|(job_id, node)| (job_id, node.state))
                .collect::<Vec<_>>(),
            [
                (ROOT_ID, JobState::CleanupReady),
                (JobId::from(2), JobState::CleanupReady),
                (JobId::from(3), JobState::CleanupReady),
            ]
        );
        let plan = structure.plan_events(&[event(2, failure(Lane::Cleanup, "boom"))])?;
        assert_eq!(
            plan.updates,
            [JobStateUpdate {
                error_message: Some("boom".to_owned()),
                ..JobStateUpdate::new(JobId::from(2), JobState::CleanupReady, JobState::Failed)
            }]
        );
        assert_eq!(plan.publications, []);
        Ok(())
    }

    #[test]
    fn a_failure_under_a_deactivated_parent_fails_only_its_job() -> anyhow::Result<()> {
        const COMMIT_READY_CHILD: TreeNode = TreeNode {
            state: JobState::CommitReady,
            has_commit: true,
            ..CHILD_NODE
        };
        let mut cancelled_root_tree = tree(BLOCKING_ROOT, [(2, COMMIT_READY_CHILD)]);
        cancelled_root_tree.apply_state(ROOT_ID, JobState::Cancelled);
        for (description, structure) in [
            (
                "a cleanup-ready parent",
                tree(
                    TreeNode {
                        state: JobState::CleanupReady,
                        has_cleanup: true,
                        ..PLAIN_NODE
                    },
                    [(2, COMMIT_READY_CHILD)],
                ),
            ),
            ("a cancelled parent", cancelled_root_tree),
        ] {
            let plan = structure.plan_events(&[event(2, failure(Lane::Commit, "boom"))])?;
            assert_eq!(
                plan.updates,
                [JobStateUpdate {
                    error_message: Some("boom".to_owned()),
                    ..JobStateUpdate::new(JobId::from(2), JobState::CommitReady, JobState::Failed)
                }],
                "{description}"
            );
        }
        Ok(())
    }

    #[test]
    fn two_failures_in_one_round_fail_the_tree_once() -> anyhow::Result<()> {
        let plan = tree_with_children([2, 3]).plan_events(&[
            event(2, failure(Lane::Regular, "first")),
            event(3, failure(Lane::Regular, "second")),
        ])?;
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::Failed),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobAlreadyTerminated(
                            JobState::Cancelled
                        )),
                        ..
                    },
                ]
            ),
            "two failures in one round gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates
                .iter()
                .map(|update| (update.job_id.get(), update.to))
                .collect::<Vec<_>>(),
            [
                (2, JobState::Failed),
                (ROOT_ID.get(), JobState::Failed),
                (3, JobState::Cancelled),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_failure_after_a_siblings_success_in_one_round_fails_the_tree_without_a_conflict()
    -> anyhow::Result<()> {
        let plan = tree_with_children([2, 3]).plan_events(&[
            event(2, registration(Vec::new())),
            event(3, failure(Lane::Regular, "boom")),
        ])?;
        assert_eq!(
            plan.updates
                .iter()
                .map(|update| (update.job_id.get(), update.to))
                .collect::<Vec<_>>(),
            [
                (2, JobState::Succeeded),
                (3, JobState::Failed),
                (ROOT_ID.get(), JobState::Failed),
            ]
        );
        assert_eq!(plan.num_active_children, HashMap::from([(ROOT_ID, 1)]));
        Ok(())
    }

    #[test]
    fn a_cancel_and_a_failure_in_one_round_apply_whichever_is_planned_first() -> anyhow::Result<()>
    {
        let plan = tree_with_children([2, 3]).plan_events(&[
            root_event(TreeEventKind::CancelRoot),
            event(2, failure(Lane::Regular, "boom")),
        ])?;
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::CleanupReady),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobAlreadyTerminated(
                            JobState::Cancelled
                        )),
                        ..
                    },
                ]
            ),
            "a cancel before a failure gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates
                .iter()
                .map(|update| (update.job_id.get(), update.to))
                .collect::<Vec<_>>(),
            [
                (ROOT_ID.get(), JobState::CleanupReady),
                (2, JobState::Cancelled),
                (3, JobState::Cancelled),
            ]
        );

        let plan = tree_with_children([2, 3]).plan_events(&[
            event(2, failure(Lane::Regular, "boom")),
            root_event(TreeEventKind::CancelRoot),
        ])?;
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::Failed),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobAlreadyTerminated(
                            JobState::Failed
                        )),
                        ..
                    },
                ]
            ),
            "a failure before a cancel gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates
                .iter()
                .map(|update| (update.job_id.get(), update.to))
                .collect::<Vec<_>>(),
            [
                (2, JobState::Failed),
                (ROOT_ID.get(), JobState::Failed),
                (3, JobState::Cancelled),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_failure_under_an_ancestor_that_breaks_the_tree_invariants_is_an_internal_error() {
        const BLOCKING_CHILD: TreeNode = TreeNode {
            state: JobState::BlockingOnChildren,
            ..CHILD_NODE
        };
        let running_root_tree = tree(
            TreeNode {
                state: JobState::Running,
                ..PLAIN_NODE
            },
            [(2, BLOCKING_CHILD), (3, GRANDCHILD)],
        );
        let result = running_root_tree.plan_events(&[event(3, failure(Lane::Regular, "boom"))]);
        assert!(
            matches!(
                result,
                Err(InternalError::UnexpectedParentState {
                    job_id,
                    parent_id,
                    state: JobState::Running,
                }) if job_id == JobId::from(2) && parent_id == ROOT_ID
            ),
            "a failure under a blocking parent of a running root gave {result:?}"
        );

        let mut missing_root_tree = tree(BLOCKING_ROOT, [(2, BLOCKING_CHILD), (3, GRANDCHILD)]);
        missing_root_tree.apply_state(ROOT_ID, JobState::Failed);
        let result = missing_root_tree.plan_events(&[event(3, failure(Lane::Regular, "boom"))]);
        assert!(
            matches!(
                result,
                Err(InternalError::JobNotFound(job_id)) if job_id == ROOT_ID
            ),
            "a failure under a blocking parent of a root missing from the tree gave {result:?}"
        );
    }

    #[test]
    fn two_failures_of_one_job_in_one_round_fail_it_once() {
        let plan = plan_root_events(
            TreeNode {
                state: JobState::Running,
                ..PLAIN_NODE
            },
            [
                failure(Lane::Regular, "first"),
                failure(Lane::Regular, "second"),
            ],
        );
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::Failed),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobAlreadyTerminated(
                            JobState::Failed
                        )),
                        ..
                    },
                ]
            ),
            "two failures in one round gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates,
            [JobStateUpdate {
                error_message: Some("first".to_owned()),
                ..JobStateUpdate::new(ROOT_ID, JobState::Running, JobState::Failed)
            }]
        );
    }

    #[test]
    fn a_cancel_and_a_failure_in_one_round_cancel_the_root_and_make_the_failure_stale() {
        let plan = plan_root_events(
            TreeNode {
                state: JobState::Running,
                has_cleanup: true,
                ..PLAIN_NODE
            },
            [TreeEventKind::CancelRoot, failure(Lane::Regular, "boom")],
        );
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::CleanupReady),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerRunning),
                        ..
                    },
                ]
            ),
            "a cancel and a failure in one round gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates,
            [JobStateUpdate::new(
                ROOT_ID,
                JobState::Running,
                JobState::CleanupReady
            )]
        );
        assert_eq!(plan.publications, [Publication::Cleanup(ROOT_ID)]);
    }

    #[test]
    fn a_round_is_planned_in_the_given_order_however_many_events_it_has() {
        let stale_commits =
            std::iter::repeat_with(|| TreeEventKind::CommitDone).take(MAX_EVENTS_PER_ROUND);
        let plan = plan_root_events(
            TreeNode {
                state: JobState::Running,
                has_cleanup: true,
                ..PLAIN_NODE
            },
            [failure(Lane::Regular, "boom"), TreeEventKind::CancelRoot]
                .into_iter()
                .chain(stale_commits),
        );
        let (planned, stale) = plan.outcomes.split_at(2);
        assert!(
            matches!(
                planned,
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Applied(JobState::Failed),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobAlreadyTerminated(
                            JobState::Failed
                        )),
                        ..
                    },
                ]
            ),
            "a failure given before a cancel gave {planned:?}"
        );
        assert_eq!(stale.len(), MAX_EVENTS_PER_ROUND);
        assert!(
            stale.iter().all(|outcome| matches!(
                outcome,
                RoundOutcome::Planned {
                    outcome: TreeEventOutcome::Stale(StaleStateError::JobAlreadyTerminated(
                        JobState::Failed
                    )),
                    ..
                }
            )),
            "every event after the round's first two should be planned stale"
        );
    }

    #[test]
    fn a_round_of_stale_events_writes_nothing() {
        let plan = plan_root_events(
            TreeNode {
                state: JobState::CleanupReady,
                has_cleanup: true,
                ..PLAIN_NODE
            },
            [
                TreeEventKind::CancelRoot,
                failure(Lane::Regular, "boom"),
                TreeEventKind::CommitDone,
            ],
        );
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(
                            StaleStateError::JobCancellationAlreadyRequested
                        ),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerRunning),
                        ..
                    },
                    RoundOutcome::Planned {
                        outcome: TreeEventOutcome::Stale(StaleStateError::JobNoLongerCommitReady),
                        ..
                    },
                ]
            ),
            "a round of stale events gave {:?}",
            plan.outcomes
        );
        assert_eq!(plan.updates, []);
        assert_eq!(plan.publications, []);
    }

    #[test]
    fn an_event_that_would_change_a_job_twice_in_one_round_is_an_internal_error() {
        let events: Vec<TreeEvent> = [TreeEventKind::CancelRoot, TreeEventKind::CleanupDone]
            .into_iter()
            .map(root_event)
            .collect();
        let result = TreeStructure::new_root(
            ROOT_ID,
            TreeNode {
                state: JobState::Running,
                has_cleanup: true,
                ..PLAIN_NODE
            },
        )
        .plan_events(&events);
        assert!(
            matches!(
                result,
                Err(InternalError::JobChangedTwiceInRound(job_id)) if job_id == ROOT_ID
            ),
            "a cleanup after a cancel in one round gave {result:?}"
        );
    }

    #[test]
    fn a_success_climbs_through_every_ancestor_whose_last_active_child_succeeds()
    -> anyhow::Result<()> {
        const BLOCKING_CHILD: TreeNode = TreeNode {
            state: JobState::BlockingOnChildren,
            ..CHILD_NODE
        };
        let events = [event(3, registration(Vec::new()))];
        let completion = JobStateUpdate {
            outputs: Some(vec![REGISTRATION_OUTPUT.to_vec()]),
            ..JobStateUpdate::new(JobId::from(3), JobState::Running, JobState::Succeeded)
        };

        let plan =
            tree(BLOCKING_ROOT, [(2, BLOCKING_CHILD), (3, GRANDCHILD)]).plan_events(&events)?;
        assert!(
            matches!(
                plan.outcomes.as_slice(),
                [RoundOutcome::Planned {
                    outcome: TreeEventOutcome::Applied(JobState::Succeeded),
                    has_child_registration: false,
                }]
            ),
            "the success of an only grandchild gave {:?}",
            plan.outcomes
        );
        assert_eq!(
            plan.updates,
            [
                completion.clone(),
                JobStateUpdate::new(
                    JobId::from(2),
                    JobState::BlockingOnChildren,
                    JobState::Succeeded
                ),
                JobStateUpdate::new(ROOT_ID, JobState::BlockingOnChildren, JobState::Succeeded),
            ]
        );
        assert_eq!(
            plan.num_active_children,
            HashMap::from([(JobId::from(2), 0), (ROOT_ID, 0)])
        );
        assert_eq!(plan.publications, []);

        let plan = tree(
            BLOCKING_ROOT,
            [(2, BLOCKING_CHILD), (3, GRANDCHILD), (4, CHILD_NODE)],
        )
        .plan_events(&events)?;
        assert_eq!(
            plan.updates,
            [
                completion,
                JobStateUpdate::new(
                    JobId::from(2),
                    JobState::BlockingOnChildren,
                    JobState::Succeeded
                ),
            ],
            "the climb should stop at a parent with an active child left"
        );
        assert_eq!(
            plan.num_active_children,
            HashMap::from([(JobId::from(2), 0), (ROOT_ID, 1)])
        );
        Ok(())
    }

    #[test]
    fn a_parent_with_a_commit_task_commits_then_climbs() -> anyhow::Result<()> {
        let plan = tree(
            BLOCKING_ROOT,
            [
                (
                    2,
                    TreeNode {
                        state: JobState::BlockingOnChildren,
                        has_commit: true,
                        ..CHILD_NODE
                    },
                ),
                (3, GRANDCHILD),
            ],
        )
        .plan_events(&[event(3, registration(Vec::new()))])?;
        assert_eq!(
            plan.updates,
            [
                JobStateUpdate {
                    outputs: Some(vec![REGISTRATION_OUTPUT.to_vec()]),
                    ..JobStateUpdate::new(JobId::from(3), JobState::Running, JobState::Succeeded)
                },
                JobStateUpdate::new(
                    JobId::from(2),
                    JobState::BlockingOnChildren,
                    JobState::CommitReady
                ),
            ]
        );
        assert_eq!(plan.publications, [Publication::Commit(JobId::from(2))]);
        assert_eq!(
            plan.num_active_children,
            HashMap::from([(JobId::from(2), 0)])
        );

        let plan = tree(
            BLOCKING_ROOT,
            [(
                2,
                TreeNode {
                    state: JobState::CommitReady,
                    has_commit: true,
                    ..CHILD_NODE
                },
            )],
        )
        .plan_events(&[event(2, TreeEventKind::CommitDone)])?;
        assert_eq!(
            plan.updates,
            [
                JobStateUpdate::new(JobId::from(2), JobState::CommitReady, JobState::Succeeded),
                JobStateUpdate::new(ROOT_ID, JobState::BlockingOnChildren, JobState::Succeeded),
            ]
        );
        assert_eq!(plan.num_active_children, HashMap::from([(ROOT_ID, 0)]));
        assert_eq!(plan.publications, []);
        Ok(())
    }

    #[test]
    fn two_siblings_succeeding_in_one_round_unblock_their_parent_once() -> anyhow::Result<()> {
        let plan = tree_with_children([2, 3]).plan_events(&[
            event(2, registration(Vec::new())),
            event(3, registration(Vec::new())),
        ])?;
        assert_eq!(
            plan.updates,
            [
                JobStateUpdate {
                    outputs: Some(vec![REGISTRATION_OUTPUT.to_vec()]),
                    ..JobStateUpdate::new(JobId::from(2), JobState::Running, JobState::Succeeded)
                },
                JobStateUpdate {
                    outputs: Some(vec![REGISTRATION_OUTPUT.to_vec()]),
                    ..JobStateUpdate::new(JobId::from(3), JobState::Running, JobState::Succeeded)
                },
                JobStateUpdate::new(ROOT_ID, JobState::BlockingOnChildren, JobState::Succeeded),
            ]
        );
        assert_eq!(plan.num_active_children, HashMap::from([(ROOT_ID, 0)]));
        Ok(())
    }

    #[test]
    fn a_success_under_a_deactivated_parent_stops_the_climb() -> anyhow::Result<()> {
        const COMMIT_READY_CHILD: TreeNode = TreeNode {
            state: JobState::CommitReady,
            has_commit: true,
            ..CHILD_NODE
        };
        const CLEANUP_READY_ROOT: TreeNode = TreeNode {
            state: JobState::CleanupReady,
            has_cleanup: true,
            ..PLAIN_NODE
        };
        let mut cancelled_root_tree = tree(BLOCKING_ROOT, [(2, COMMIT_READY_CHILD)]);
        cancelled_root_tree.apply_state(ROOT_ID, JobState::Cancelled);
        for (description, structure) in [
            (
                "a cleanup-ready parent",
                tree(CLEANUP_READY_ROOT, [(2, COMMIT_READY_CHILD)]),
            ),
            ("a cancelled parent", cancelled_root_tree),
        ] {
            let plan = structure.plan_events(&[event(2, TreeEventKind::CommitDone)])?;
            assert_eq!(
                plan.updates,
                [JobStateUpdate::new(
                    JobId::from(2),
                    JobState::CommitReady,
                    JobState::Succeeded
                )],
                "{description}"
            );
            assert_eq!(plan.num_active_children, HashMap::new(), "{description}");
        }
        Ok(())
    }

    #[test]
    fn a_success_under_a_parent_that_breaks_the_tree_invariants_is_an_internal_error()
    -> anyhow::Result<()> {
        let mut uncounted_child_tree = tree_with_children([2]);
        uncounted_child_tree.apply_num_active_children(ROOT_ID, 0)?;
        let result = uncounted_child_tree.plan_events(&[event(2, registration(Vec::new()))]);
        assert!(
            matches!(
                result,
                Err(InternalError::BlockingJobWithoutActiveChild(job_id)) if job_id == ROOT_ID
            ),
            "a success under a blocking parent without an active child gave {result:?}"
        );

        let running_parent_tree = tree(
            TreeNode {
                state: JobState::Running,
                ..PLAIN_NODE
            },
            [(2, CHILD_NODE)],
        );
        let result = running_parent_tree.plan_events(&[event(2, registration(Vec::new()))]);
        assert!(
            matches!(
                result,
                Err(InternalError::UnexpectedParentState {
                    job_id,
                    parent_id,
                    state: JobState::Running,
                }) if job_id == JobId::from(2) && parent_id == ROOT_ID
            ),
            "a success under a running parent gave {result:?}"
        );
        Ok(())
    }

    #[test]
    fn applying_a_state_sets_the_node_state_and_a_terminal_state_drops_the_node() {
        let mut structure = TreeStructure::new_root(ROOT_ID, PLAIN_NODE);

        structure.apply_state(ROOT_ID, JobState::Running);
        assert_eq!(
            structure.node(ROOT_ID).map(|node| node.state),
            Some(JobState::Running)
        );
        assert!(!structure.is_quiescent());

        structure.apply_state(ROOT_ID, JobState::Succeeded);
        assert!(structure.is_quiescent());
    }

    #[test]
    fn inserting_children_sets_the_parents_counter_and_refuses_a_missing_parent_or_a_known_child() {
        let mut structure = tree_with_children([2, 3]);
        assert_eq!(
            structure.node(ROOT_ID).map(|node| node.num_active_children),
            Some(2)
        );
        assert_eq!(
            structure.node(JobId::from(3)).map(|node| node.parent),
            Some(Some(ROOT_ID))
        );

        for (parent_id, children, expected_error) in [
            (9, vec![10], InternalError::JobNotFound(JobId::from(9))),
            (
                2,
                vec![4, 3],
                InternalError::JobAlreadyExists(JobId::from(3)),
            ),
            (
                2,
                vec![5, 5],
                InternalError::JobAlreadyExists(JobId::from(5)),
            ),
        ] {
            let result = structure.insert_children(
                JobId::from(parent_id),
                children
                    .iter()
                    .map(|child_id| (JobId::from(*child_id), GRANDCHILD))
                    .collect(),
            );
            assert_eq!(
                result.map_err(|error| error.to_string()),
                Err(expected_error.to_string()),
                "inserting {children:?} under {parent_id}"
            );
        }
        assert_eq!(
            structure
                .nodes()
                .map(|(job_id, _)| job_id)
                .collect::<Vec<_>>(),
            [ROOT_ID, JobId::from(2), JobId::from(3)]
        );
        assert_eq!(
            structure
                .node(JobId::from(2))
                .map(|node| node.num_active_children),
            Some(0)
        );
    }

    #[test]
    fn check_invariants_reports_each_broken_invariant() {
        let tree_with_child = |child_id: u64, child: TreeNode| {
            let mut structure = TreeStructure::new_root(ROOT_ID, BLOCKING_ROOT);
            structure
                .insert_children(ROOT_ID, vec![(JobId::from(child_id), child)])
                .expect("the root's child should be inserted");
            structure
        };
        for (description, structure, expected) in [
            (
                "a running root",
                TreeStructure::new_root(
                    ROOT_ID,
                    TreeNode {
                        state: JobState::Running,
                        ..PLAIN_NODE
                    },
                ),
                Ok(()),
            ),
            ("a tree with children", tree_with_children(2..=3), Ok(())),
            (
                "a failed root",
                TreeStructure::new_root(
                    ROOT_ID,
                    TreeNode {
                        state: JobState::Failed,
                        ..PLAIN_NODE
                    },
                ),
                Err(Violation::TerminalJobInTree {
                    job_id: ROOT_ID,
                    state: JobState::Failed,
                }),
            ),
            (
                "a root with a parent",
                TreeStructure::new_root(ROOT_ID, CHILD_NODE),
                Err(Violation::RootWithParent(ROOT_ID)),
            ),
            (
                "a child without a parent",
                tree_with_child(
                    2,
                    TreeNode {
                        parent: None,
                        ..CHILD_NODE
                    },
                ),
                Err(Violation::NonRootWithoutParent(JobId::from(2))),
            ),
            (
                "a ready child",
                tree_with_child(
                    2,
                    TreeNode {
                        state: JobState::Ready,
                        ..CHILD_NODE
                    },
                ),
                Err(Violation::ReadyNonRoot(JobId::from(2))),
            ),
            (
                "a child with an ID below its parent's",
                tree_with_child(0, CHILD_NODE),
                Err(Violation::ChildIdNotAboveParent {
                    job_id: JobId::from(0),
                    parent_id: ROOT_ID,
                }),
            ),
            (
                "a root blocking without a child",
                TreeStructure::new_root(ROOT_ID, BLOCKING_ROOT),
                Err(Violation::BlockingJobWithoutActiveChild(ROOT_ID)),
            ),
        ] {
            assert_eq!(structure.check_invariants(), expected, "{description}");
        }
    }

    #[test]
    fn check_invariants_reports_a_broken_active_chain_and_a_wrong_number_of_active_children() {
        for (description, structure, expected) in [
            (
                "a running child of a running root",
                tree(
                    TreeNode {
                        state: JobState::Running,
                        ..PLAIN_NODE
                    },
                    [(2, CHILD_NODE)],
                ),
                Err(Violation::ActiveJobWithoutBlockingParent {
                    job_id: JobId::from(2),
                    parent_id: ROOT_ID,
                }),
            ),
            (
                "a commit-ready child of a parent that is not in the tree",
                {
                    let mut structure = tree(
                        BLOCKING_ROOT,
                        [
                            (
                                2,
                                TreeNode {
                                    state: JobState::BlockingOnChildren,
                                    ..CHILD_NODE
                                },
                            ),
                            (
                                3,
                                TreeNode {
                                    state: JobState::CommitReady,
                                    ..GRANDCHILD
                                },
                            ),
                        ],
                    );
                    structure.apply_state(JobId::from(2), JobState::Succeeded);
                    structure
                },
                Err(Violation::ActiveJobWithoutBlockingParent {
                    job_id: JobId::from(3),
                    parent_id: JobId::from(2),
                }),
            ),
            (
                "a cleanup-ready child of a blocking root",
                tree(
                    BLOCKING_ROOT,
                    [
                        (2, CHILD_NODE),
                        (
                            3,
                            TreeNode {
                                state: JobState::CleanupReady,
                                ..CHILD_NODE
                            },
                        ),
                    ],
                ),
                Err(Violation::InactiveChildOfBlockingJob(JobId::from(3))),
            ),
            (
                "a blocking root that counts a child too many",
                {
                    let mut structure = tree_with_children(2..=3);
                    structure
                        .apply_num_active_children(ROOT_ID, 3)
                        .expect("the root should be in the tree");
                    structure
                },
                Err(Violation::ActiveChildCountMismatch {
                    job_id: ROOT_ID,
                    num_active_children: 3,
                    num_counted_children: 2,
                }),
            ),
        ] {
            assert_eq!(structure.check_invariants(), expected, "{description}");
        }
    }

    #[test]
    fn check_invariants_reports_a_job_state_that_the_root_state_rules_out() {
        const CLEANUP_READY_ROOT: TreeNode = TreeNode {
            state: JobState::CleanupReady,
            ..PLAIN_NODE
        };
        let mut cancelled_root_tree = tree(
            BLOCKING_ROOT,
            [
                (
                    2,
                    TreeNode {
                        state: JobState::BlockingOnChildren,
                        ..CHILD_NODE
                    },
                ),
                (3, GRANDCHILD),
            ],
        );
        cancelled_root_tree.apply_state(JobId::from(3), JobState::Succeeded);
        cancelled_root_tree.apply_state(ROOT_ID, JobState::Cancelled);
        for (description, structure, expected) in [
            (
                "a cleanup-ready root with a cleanup-ready child",
                tree(
                    CLEANUP_READY_ROOT,
                    [(
                        2,
                        TreeNode {
                            state: JobState::CleanupReady,
                            has_cleanup: true,
                            ..CHILD_NODE
                        },
                    )],
                ),
                Ok(()),
            ),
            (
                "a cleanup-ready root with a commit-ready child",
                tree(
                    CLEANUP_READY_ROOT,
                    [(
                        2,
                        TreeNode {
                            state: JobState::CommitReady,
                            has_commit: true,
                            ..CHILD_NODE
                        },
                    )],
                ),
                Err(Violation::AbortableJobOfInactiveRoot(JobId::from(2))),
            ),
            (
                "a cleanup-ready root with a running child",
                tree(CLEANUP_READY_ROOT, [(2, CHILD_NODE)]),
                Err(Violation::AbortableJobOfInactiveRoot(JobId::from(2))),
            ),
            (
                "a cancelled root with a blocking child",
                cancelled_root_tree,
                Err(Violation::AbortableJobOfInactiveRoot(JobId::from(2))),
            ),
            (
                "a commit-ready root with a cleanup-ready grandchild under a succeeded child",
                {
                    let mut structure = tree(
                        TreeNode {
                            state: JobState::CommitReady,
                            has_commit: true,
                            ..PLAIN_NODE
                        },
                        [
                            (2, CHILD_NODE),
                            (
                                3,
                                TreeNode {
                                    state: JobState::CleanupReady,
                                    has_cleanup: true,
                                    ..GRANDCHILD
                                },
                            ),
                        ],
                    );
                    structure.apply_state(JobId::from(2), JobState::Succeeded);
                    structure
                },
                Err(Violation::CleanupReadyJobOfActiveRoot(JobId::from(3))),
            ),
        ] {
            assert_eq!(structure.check_invariants(), expected, "{description}");
        }
    }
}
