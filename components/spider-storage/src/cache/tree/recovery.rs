//! The jobs of job trees loaded at startup, the check of each tree, and the rebuild of its
//! structure.

use std::collections::BTreeMap;
use std::collections::HashMap;

use spider_core::job::JobState;
use spider_core::types::id::JobId;

use crate::cache::tree::TreeStructure;
use crate::cache::tree::Violation;
use crate::db::ChildStateCount;
use crate::db::DbError;
use crate::db::InternalJobOrchestration;
use crate::db::JobLineage;
use crate::db::JobStateUpdate;
use crate::db::RecoverableJobContext;

/// The failure of a tree that breaks a tree invariant.
#[derive(Debug)]
pub struct TreeFailure {
    /// The ID of the tree's root.
    root_id: JobId,

    /// The first violation that the tree's check finds.
    violation: Violation,

    /// The updates that fail the whole tree, one per loaded job of the tree, by ascending job ID:
    ///
    /// * A [`JobState::Ready`] job moves to [`JobState::Cancelled`].
    /// * Every other job moves to [`JobState::Failed`] with the tree's error message.
    ///
    /// The tree's error message is `tree invariant violation: {violation}`.
    updates: Vec<JobStateUpdate>,
}

impl TreeFailure {
    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The ID of the tree's root.
    /// * The first violation that the tree's check finds.
    /// * The updates that fail the whole tree, one per loaded job of the tree, by ascending job ID.
    #[must_use]
    pub(crate) fn into_parts(self) -> (JobId, Violation, Vec<JobStateUpdate>) {
        (self.root_id, self.violation, self.updates)
    }
}

/// The loaded jobs of one job tree.
pub struct LoadedTree {
    root_id: JobId,
    jobs: Vec<LoadedJob>,

    /// The ID of the first job, of this tree or another, whose parent or root is loaded in the
    /// other tree, if any.
    misplaced_job_id: Option<JobId>,
}

impl LoadedTree {
    /// Loads every recoverable job from `db`, counts the child rows of exactly those jobs by state,
    /// and groups the jobs into trees by their roots, each job with its child rows.
    ///
    /// This is the only way to build loaded trees, so that the child row counts always belong to
    /// the loaded jobs.
    ///
    /// # Type Parameters
    ///
    /// * `DbConnectorType` - The database connector type.
    ///
    /// # Returns
    ///
    /// The trees, by ascending root ID, each with its jobs by ascending ID, on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`InternalJobOrchestration::get_recoverable_jobs`]'s errors.
    /// * [`InternalJobOrchestration::count_children_by_state`]'s errors.
    pub(crate) async fn load_from_db<DbConnectorType: InternalJobOrchestration>(
        db: &DbConnectorType,
    ) -> Result<Vec<Self>, DbError> {
        let contexts = db.get_recoverable_jobs().await?;
        let job_ids: Vec<JobId> = contexts.iter().map(RecoverableJobContext::id).collect();
        let child_state_counts = db.count_children_by_state(&job_ids).await?;
        Ok(Self::group(contexts, child_state_counts))
    }

    /// # Returns
    ///
    /// The ID of the tree's root.
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn root_id(&self) -> JobId {
        self.root_id
    }

    /// # Returns
    ///
    /// The IDs of the tree's jobs, in ascending order.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn job_ids(&self) -> Vec<JobId> {
        self.jobs.iter().map(|job| job.context.id()).collect()
    }

    /// Checks whether the tree keeps every tree invariant, and rebuilds its structure from the rows
    /// of its jobs (see [`TreeStructure::from_rows`]).
    ///
    /// The tree breaks an invariant if:
    ///
    /// * A job breaks it with its child rows or its place in the tree (see [`Self::check_jobs`]).
    /// * The rebuilt structure breaks it (see [`TreeStructure::check_invariants`]).
    ///
    /// This is the startup check of a loaded tree, run before the tree is recovered.
    ///
    /// # Returns
    ///
    /// The rebuilt structure on success.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`TreeFailure`] if the tree breaks a tree invariant.
    pub(crate) fn check(&self) -> Result<TreeStructure, TreeFailure> {
        let violation = if let Err(violation) = self.check_jobs() {
            violation
        } else {
            let structure = TreeStructure::from_rows(
                self.root_id,
                self.jobs.iter().map(|job| RecoveredRow::from(&job.context)),
            );
            let Err(violation) = structure.check_invariants() else {
                return Ok(structure);
            };
            violation
        };
        let error_message = format!("tree invariant violation: {violation}");
        let updates = self
            .jobs
            .iter()
            .map(|job| {
                let (job_id, state) = (job.context.id(), job.context.state().job_state());
                if state == JobState::Ready {
                    JobStateUpdate::new(job_id, JobState::Ready, JobState::Cancelled)
                } else {
                    JobStateUpdate {
                        error_message: Some(error_message.clone()),
                        ..JobStateUpdate::new(job_id, state, JobState::Failed)
                    }
                }
            })
            .collect();
        Err(TreeFailure {
            root_id: self.root_id,
            violation,
            updates,
        })
    }

    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The ID of the tree's root.
    /// * The contexts of the tree's jobs, by ascending ID.
    #[must_use]
    pub(crate) fn into_parts(self) -> (JobId, Vec<RecoverableJobContext>) {
        (
            self.root_id,
            self.jobs.into_iter().map(|job| job.context).collect(),
        )
    }

    /// Checks the tree invariants that the tree's jobs break before its structure is rebuilt: the
    /// child rows of each job, in ascending ID order, then whether a job is misplaced.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`Violation::ChildRowsOfUnregisteredJob`] if a [`JobState::Ready`] or
    ///   [`JobState::Running`] job has child rows.
    /// * [`Violation::BlockingJobWithFailedChild`] if a [`JobState::BlockingOnChildren`] job has a
    ///   [`JobState::Failed`] or [`JobState::Cancelled`] child row.
    /// * [`Violation::CommitReadyJobWithUnsucceededChild`] if a [`JobState::CommitReady`] job has a
    ///   child row that is not [`JobState::Succeeded`].
    /// * [`Violation::RootDisagreesWithParentChain`] if a job is misplaced (see [`Self::group`]).
    fn check_jobs(&self) -> Result<(), Violation> {
        for job in &self.jobs {
            let job_id = job.context.id();
            match (job.context.state().job_state(), job.child_rows) {
                (
                    JobState::Ready | JobState::Running,
                    ChildRows::AllSucceeded
                    | ChildRows::WithUnfinishedChild
                    | ChildRows::WithFailedChild,
                ) => {
                    return Err(Violation::ChildRowsOfUnregisteredJob(job_id));
                }
                (JobState::BlockingOnChildren, ChildRows::WithFailedChild) => {
                    return Err(Violation::BlockingJobWithFailedChild(job_id));
                }
                (
                    JobState::CommitReady,
                    ChildRows::WithUnfinishedChild | ChildRows::WithFailedChild,
                ) => {
                    return Err(Violation::CommitReadyJobWithUnsucceededChild(job_id));
                }
                (JobState::Ready | JobState::Running, ChildRows::Empty)
                | (
                    JobState::BlockingOnChildren,
                    ChildRows::Empty | ChildRows::AllSucceeded | ChildRows::WithUnfinishedChild,
                )
                | (JobState::CommitReady, ChildRows::Empty | ChildRows::AllSucceeded)
                | (
                    JobState::CleanupReady
                    | JobState::Succeeded
                    | JobState::Failed
                    | JobState::Cancelled,
                    ChildRows::Empty
                    | ChildRows::AllSucceeded
                    | ChildRows::WithUnfinishedChild
                    | ChildRows::WithFailedChild,
                ) => {}
            }
        }
        if let Some(job_id) = self.misplaced_job_id {
            return Err(Violation::RootDisagreesWithParentChain(job_id));
        }
        Ok(())
    }

    /// Groups `contexts` by the root of each job's tree (see [`RecoverableJobContext::root_id`]),
    /// each job with its child rows, which `child_state_counts` counts by state. A tree's root job
    /// is absent if the root is terminal.
    ///
    /// A job is misplaced if its parent's job or its root's job is loaded in another tree. Both
    /// trees then record the misplaced job, since it splits a tree between them.
    ///
    /// # Returns
    ///
    /// The trees, by ascending root ID, each with its jobs by ascending ID.
    #[must_use]
    fn group(
        mut contexts: Vec<RecoverableJobContext>,
        mut child_state_counts: HashMap<JobId, Vec<ChildStateCount>>,
    ) -> Vec<Self> {
        contexts.sort_unstable_by_key(|context| context.id().get());
        let root_ids: HashMap<JobId, JobId> = contexts
            .iter()
            .map(|context| (context.id(), context.root_id()))
            .collect();
        let mut misplaced_job_ids: HashMap<JobId, JobId> = HashMap::new();
        for context in &contexts {
            let (job_id, root_id) = (context.id(), context.root_id());
            for other_root_id in context
                .lineage()
                .into_iter()
                .flat_map(|lineage| [lineage.parent_id, lineage.root_id])
                .filter_map(|linked_id| root_ids.get(&linked_id).copied())
                .filter(|other_root_id| *other_root_id != root_id)
            {
                misplaced_job_ids.entry(root_id).or_insert(job_id);
                misplaced_job_ids.entry(other_root_id).or_insert(job_id);
            }
        }
        let mut jobs_by_root: BTreeMap<u64, Vec<LoadedJob>> = BTreeMap::new();
        for context in contexts {
            let child_rows = child_state_counts
                .remove(&context.id())
                .into_iter()
                .flatten()
                .filter(|count| count.num_children > 0)
                .map(|count| count.state)
                .collect();
            jobs_by_root
                .entry(context.root_id().get())
                .or_default()
                .push(LoadedJob {
                    context,
                    child_rows,
                });
        }
        jobs_by_root
            .into_iter()
            .map(|(root_id, jobs)| {
                let root_id = JobId::from(root_id);
                Self {
                    root_id,
                    jobs,
                    misplaced_job_id: misplaced_job_ids.get(&root_id).copied(),
                }
            })
            .collect()
    }
}

/// A job row loaded at startup, as a tree's rebuild sees it.
#[derive(Clone)]
pub(super) struct RecoveredRow {
    pub(super) id: JobId,
    pub(super) lineage: Option<JobLineage>,
    pub(super) state: JobState,
    pub(super) has_commit: bool,
    pub(super) has_cleanup: bool,
}

impl From<&RecoverableJobContext> for RecoveredRow {
    fn from(context: &RecoverableJobContext) -> Self {
        let task_graph = context.submission().task_graph();
        Self {
            id: context.id(),
            lineage: context.lineage(),
            state: context.state().job_state(),
            has_commit: task_graph.get_commit_task_descriptor().is_some(),
            has_cleanup: task_graph.get_cleanup_task_descriptor().is_some(),
        }
    }
}

/// A loaded job of a tree, with its child rows.
struct LoadedJob {
    context: RecoverableJobContext,
    child_rows: ChildRows,
}

/// The child rows of a loaded job, as the count of its child rows by state finds them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildRows {
    /// The job has no child row.
    Empty,

    /// Every child row of the job is [`JobState::Succeeded`].
    AllSucceeded,

    /// A child row of the job is not terminal, and none is [`JobState::Failed`] or
    /// [`JobState::Cancelled`].
    WithUnfinishedChild,

    /// A child row of the job is [`JobState::Failed`] or [`JobState::Cancelled`].
    WithFailedChild,
}

impl FromIterator<JobState> for ChildRows {
    /// Collects the states of a job's child rows into what they hold.
    fn from_iter<StatesType: IntoIterator<Item = JobState>>(states: StatesType) -> Self {
        let mut child_rows = Self::Empty;
        for state in states {
            match state {
                JobState::Failed | JobState::Cancelled => return Self::WithFailedChild,
                JobState::Succeeded => {
                    if child_rows == Self::Empty {
                        child_rows = Self::AllSucceeded;
                    }
                }
                JobState::Ready
                | JobState::Running
                | JobState::BlockingOnChildren
                | JobState::CommitReady
                | JobState::CleanupReady => child_rows = Self::WithUnfinishedChild,
            }
        }
        child_rows
    }
}

#[cfg(test)]
mod tests {
    use spider_core::job::JobState;
    use spider_core::types::id::JobId;

    use super::ChildRows;
    use super::RecoveredRow;
    use crate::cache::tree::LoadedTree;
    use crate::cache::tree::test_utils::ROOT_ROW;
    use crate::cache::tree::test_utils::lineage;
    use crate::cache::tree::test_utils::load;
    use crate::cache::tree::test_utils::row;
    use crate::db::JobStateUpdate;
    use crate::db::RecoverableJobContext;

    /// The rows of the loaded jobs of a test, each with the states of its child rows.
    type LoadedRows = Vec<(RecoveredRow, Vec<JobState>)>;

    #[test]
    fn child_rows_report_a_failed_child_over_an_unfinished_one_over_succeeded_ones() {
        for (states, expected) in [
            (Vec::new(), ChildRows::Empty),
            (
                vec![JobState::Succeeded, JobState::Succeeded],
                ChildRows::AllSucceeded,
            ),
            (
                vec![
                    JobState::Running,
                    JobState::Succeeded,
                    JobState::CleanupReady,
                ],
                ChildRows::WithUnfinishedChild,
            ),
            (
                vec![JobState::Succeeded, JobState::CommitReady],
                ChildRows::WithUnfinishedChild,
            ),
            (
                vec![JobState::Succeeded, JobState::Ready],
                ChildRows::WithUnfinishedChild,
            ),
            (
                vec![JobState::BlockingOnChildren, JobState::Succeeded],
                ChildRows::WithUnfinishedChild,
            ),
            (
                vec![JobState::Succeeded, JobState::Failed, JobState::Running],
                ChildRows::WithFailedChild,
            ),
            (vec![JobState::Cancelled], ChildRows::WithFailedChild),
        ] {
            assert_eq!(
                states.iter().copied().collect::<ChildRows>(),
                expected,
                "{states:?}"
            );
        }
    }

    #[test]
    fn jobs_are_grouped_by_the_root_of_their_tree_in_ascending_id_order() {
        let trees = load(vec![
            (row(3, 2, JobState::Running), Vec::new()),
            (
                RecoveredRow {
                    lineage: Some(lineage(6, 5)),
                    ..row(7, 6, JobState::Running)
                },
                Vec::new(),
            ),
            (
                RecoveredRow {
                    id: JobId::from(4),
                    state: JobState::Running,
                    ..ROOT_ROW
                },
                Vec::new(),
            ),
            (
                row(2, 1, JobState::BlockingOnChildren),
                vec![JobState::Running],
            ),
            (ROOT_ROW, vec![JobState::BlockingOnChildren]),
        ]);
        let groups: Vec<(JobId, Vec<JobId>)> = trees
            .into_iter()
            .map(|tree| {
                let (root_id, contexts) = tree.into_parts();
                (
                    root_id,
                    contexts.iter().map(RecoverableJobContext::id).collect(),
                )
            })
            .collect();
        let job_ids =
            |ids: &[u64]| -> Vec<JobId> { ids.iter().copied().map(JobId::from).collect() };
        assert_eq!(
            groups,
            [
                (JobId::from(1), job_ids(&[1, 2, 3])),
                (JobId::from(4), job_ids(&[4])),
                (JobId::from(5), job_ids(&[7])),
            ]
        );
    }

    #[test]
    fn a_consistent_tree_passes_the_check() {
        let absent_root_child = |id, parent_id| RecoveredRow {
            has_cleanup: true,
            ..row(id, parent_id, JobState::CleanupReady)
        };
        for (description, rows) in [
            (
                "a ready root",
                vec![(
                    RecoveredRow {
                        state: JobState::Ready,
                        ..ROOT_ROW
                    },
                    Vec::new(),
                )],
            ),
            (
                "a cleanup-ready root with failed and cancelled children",
                vec![(
                    RecoveredRow {
                        state: JobState::CleanupReady,
                        has_cleanup: true,
                        ..ROOT_ROW
                    },
                    vec![JobState::Failed, JobState::Cancelled],
                )],
            ),
            (
                "a blocking tree",
                vec![
                    (
                        ROOT_ROW,
                        vec![JobState::BlockingOnChildren, JobState::Running],
                    ),
                    (
                        row(2, 1, JobState::BlockingOnChildren),
                        vec![
                            JobState::Running,
                            JobState::CommitReady,
                            JobState::Succeeded,
                        ],
                    ),
                    (row(3, 2, JobState::Running), Vec::new()),
                    (
                        RecoveredRow {
                            has_commit: true,
                            ..row(4, 2, JobState::CommitReady)
                        },
                        vec![JobState::Succeeded],
                    ),
                    (row(5, 1, JobState::Running), Vec::new()),
                ],
            ),
            (
                "cleanup-ready jobs of a terminal root",
                vec![
                    (absent_root_child(3, 2), vec![JobState::CleanupReady]),
                    (absent_root_child(4, 3), vec![JobState::Failed]),
                    (absent_root_child(6, 5), Vec::new()),
                ],
            ),
        ] {
            assert_eq!(failure_updates_of_one_tree(rows), None, "{description}");
        }
    }

    #[test]
    fn a_tree_with_an_orphan_fails_as_a_whole() {
        assert_tree_failures([
            (
                "a running orphan of a terminal parent",
                vec![
                    (ROOT_ROW, vec![JobState::Succeeded, JobState::Running]),
                    (row(3, 2, JobState::Running), Vec::new()),
                    (row(4, 1, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I3: the active job 3 has a parent 2 that does not block on its children",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (3, JobState::Running),
                        (4, JobState::Running),
                    ],
                ),
            ),
            (
                "a commit-ready orphan of a terminal parent",
                vec![
                    (ROOT_ROW, vec![JobState::Succeeded, JobState::Running]),
                    (
                        RecoveredRow {
                            has_commit: true,
                            ..row(3, 2, JobState::CommitReady)
                        },
                        Vec::new(),
                    ),
                    (row(4, 1, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I3: the active job 3 has a parent 2 that does not block on its children",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (3, JobState::CommitReady),
                        (4, JobState::Running),
                    ],
                ),
            ),
            (
                "a blocking orphan of a terminal root",
                vec![
                    (
                        row(2, 1, JobState::BlockingOnChildren),
                        vec![JobState::Running],
                    ),
                    (row(3, 2, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I4: the job 2 is abortable while its root is cleanup-ready or terminal",
                    &[(2, JobState::BlockingOnChildren), (3, JobState::Running)],
                ),
            ),
        ]);
    }

    #[test]
    fn a_tree_with_a_blocking_job_without_an_active_child_fails_as_a_whole() {
        assert_tree_failures([
            (
                "a blocking child whose children have all succeeded",
                vec![
                    (
                        ROOT_ROW,
                        vec![JobState::BlockingOnChildren, JobState::Running],
                    ),
                    (
                        row(2, 1, JobState::BlockingOnChildren),
                        vec![JobState::Succeeded],
                    ),
                    (row(3, 1, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I2: the job 2 blocks on its children without an active child",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (2, JobState::BlockingOnChildren),
                        (3, JobState::Running),
                    ],
                ),
            ),
            (
                "a blocking root whose children have all succeeded",
                vec![(ROOT_ROW, vec![JobState::Succeeded])],
                tree_failure(
                    "I2: the job 1 blocks on its children without an active child",
                    &[(1, JobState::BlockingOnChildren)],
                ),
            ),
        ]);
    }

    #[test]
    fn a_tree_with_a_blocking_job_with_a_failed_child_fails_as_a_whole() {
        assert_tree_failures([
            (
                "a blocking child with a failed child row",
                vec![
                    (
                        ROOT_ROW,
                        vec![JobState::BlockingOnChildren, JobState::Ready],
                    ),
                    (
                        row(2, 1, JobState::BlockingOnChildren),
                        vec![JobState::Running, JobState::Failed],
                    ),
                    (row(3, 2, JobState::Running), Vec::new()),
                    (row(4, 1, JobState::Ready), Vec::new()),
                ],
                tree_failure(
                    "I2: the job 2 blocks on its children with a failed or cancelled child",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (2, JobState::BlockingOnChildren),
                        (3, JobState::Running),
                        (4, JobState::Ready),
                    ],
                ),
            ),
            (
                "a blocking root with a cancelled child row",
                vec![
                    (ROOT_ROW, vec![JobState::Cancelled, JobState::Running]),
                    (row(2, 1, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I2: the job 1 blocks on its children with a failed or cancelled child",
                    &[(1, JobState::BlockingOnChildren), (2, JobState::Running)],
                ),
            ),
            (
                "a blocking root with a cleanup-ready child",
                vec![
                    (ROOT_ROW, vec![JobState::CleanupReady, JobState::Running]),
                    (
                        RecoveredRow {
                            has_cleanup: true,
                            ..row(2, 1, JobState::CleanupReady)
                        },
                        Vec::new(),
                    ),
                    (row(3, 1, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I2: the job 2 is cleanup-ready while its parent blocks on its children",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (2, JobState::CleanupReady),
                        (3, JobState::Running),
                    ],
                ),
            ),
        ]);
    }

    #[test]
    fn a_tree_with_a_bad_parent_link_fails_as_a_whole() {
        assert_tree_failures([
            (
                "a child whose ID is below its parent's",
                vec![
                    (ROOT_ROW, vec![JobState::BlockingOnChildren]),
                    (row(3, 4, JobState::Running), Vec::new()),
                    (
                        row(4, 1, JobState::BlockingOnChildren),
                        vec![JobState::Running],
                    ),
                ],
                tree_failure(
                    "I1: the job 3 has an ID not above its parent 4's",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (3, JobState::Running),
                        (4, JobState::BlockingOnChildren),
                    ],
                ),
            ),
            (
                "a root with a parent",
                vec![(
                    RecoveredRow {
                        lineage: Some(lineage(9, 1)),
                        ..ROOT_ROW
                    },
                    vec![JobState::Running],
                )],
                tree_failure(
                    "I1: the root 1 has a parent",
                    &[(1, JobState::BlockingOnChildren)],
                ),
            ),
            (
                "a ready child",
                vec![
                    (ROOT_ROW, vec![JobState::Ready, JobState::Running]),
                    (row(2, 1, JobState::Ready), Vec::new()),
                    (row(3, 1, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I1: the non-root job 2 is ready",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (2, JobState::Ready),
                        (3, JobState::Running),
                    ],
                ),
            ),
        ]);
    }

    #[test]
    fn a_tree_with_a_ready_or_running_job_with_child_rows_fails_as_a_whole() {
        assert_tree_failures([
            (
                "a running root with child rows",
                vec![(
                    RecoveredRow {
                        state: JobState::Running,
                        ..ROOT_ROW
                    },
                    vec![JobState::Succeeded],
                )],
                tree_failure(
                    "I1: the job 1 has child rows without having registered children",
                    &[(1, JobState::Running)],
                ),
            ),
            (
                "a ready root with child rows",
                vec![(
                    RecoveredRow {
                        state: JobState::Ready,
                        ..ROOT_ROW
                    },
                    vec![JobState::Running],
                )],
                tree_failure(
                    "I1: the job 1 has child rows without having registered children",
                    &[(1, JobState::Ready)],
                ),
            ),
        ]);
    }

    #[test]
    fn a_tree_with_a_commit_ready_job_with_a_child_that_has_not_succeeded_fails_as_a_whole() {
        assert_tree_failures([
            (
                "a commit-ready job with a running child",
                vec![
                    (ROOT_ROW, vec![JobState::CommitReady]),
                    (
                        RecoveredRow {
                            has_commit: true,
                            ..row(2, 1, JobState::CommitReady)
                        },
                        vec![JobState::Running],
                    ),
                    (row(3, 2, JobState::Running), Vec::new()),
                ],
                tree_failure(
                    "I2: the commit-ready job 2 has a child that has not succeeded",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (2, JobState::CommitReady),
                        (3, JobState::Running),
                    ],
                ),
            ),
            (
                "a commit-ready job with a failed child",
                vec![
                    (ROOT_ROW, vec![JobState::CommitReady]),
                    (
                        RecoveredRow {
                            has_commit: true,
                            ..row(2, 1, JobState::CommitReady)
                        },
                        vec![JobState::Succeeded, JobState::Failed],
                    ),
                ],
                tree_failure(
                    "I2: the commit-ready job 2 has a child that has not succeeded",
                    &[
                        (1, JobState::BlockingOnChildren),
                        (2, JobState::CommitReady),
                    ],
                ),
            ),
            (
                "a commit-ready root with a cleanup-ready child",
                vec![
                    (
                        RecoveredRow {
                            state: JobState::CommitReady,
                            has_commit: true,
                            ..ROOT_ROW
                        },
                        vec![JobState::CleanupReady],
                    ),
                    (
                        RecoveredRow {
                            has_cleanup: true,
                            ..row(2, 1, JobState::CleanupReady)
                        },
                        Vec::new(),
                    ),
                ],
                tree_failure(
                    "I2: the commit-ready job 1 has a child that has not succeeded",
                    &[(1, JobState::CommitReady), (2, JobState::CleanupReady)],
                ),
            ),
        ]);
    }

    #[test]
    fn a_misplaced_job_fails_both_of_the_trees_that_it_splits() {
        let trees = load(vec![
            (ROOT_ROW, vec![JobState::BlockingOnChildren]),
            (
                row(2, 1, JobState::BlockingOnChildren),
                vec![JobState::Running],
            ),
            (
                RecoveredRow {
                    lineage: Some(lineage(2, 5)),
                    ..row(3, 2, JobState::Running)
                },
                Vec::new(),
            ),
        ]);
        let violation = "I1: the root of the job 3 disagrees with its parent chain";
        let failures: Vec<(JobId, Option<Vec<JobStateUpdate>>)> = trees
            .iter()
            .map(|tree| (tree.root_id(), failure_updates(tree)))
            .collect();
        assert_eq!(
            failures,
            [
                (
                    JobId::from(1),
                    Some(tree_failure(
                        violation,
                        &[
                            (1, JobState::BlockingOnChildren),
                            (2, JobState::BlockingOnChildren),
                        ]
                    ))
                ),
                (
                    JobId::from(5),
                    Some(tree_failure(violation, &[(3, JobState::Running)]))
                ),
            ]
        );
    }

    #[test]
    fn a_job_whose_root_is_loaded_in_another_tree_fails_both_trees() {
        let trees = load(vec![
            (ROOT_ROW, vec![JobState::BlockingOnChildren]),
            (
                row(2, 1, JobState::BlockingOnChildren),
                vec![JobState::Running],
            ),
            (row(3, 2, JobState::Running), Vec::new()),
            (
                RecoveredRow {
                    lineage: Some(lineage(4, 2)),
                    has_cleanup: true,
                    ..row(5, 4, JobState::CleanupReady)
                },
                Vec::new(),
            ),
        ]);
        let violation = "I1: the root of the job 5 disagrees with its parent chain";
        let failures: Vec<(JobId, Option<Vec<JobStateUpdate>>)> = trees
            .iter()
            .map(|tree| (tree.root_id(), failure_updates(tree)))
            .collect();
        assert_eq!(
            failures,
            [
                (
                    JobId::from(1),
                    Some(tree_failure(
                        violation,
                        &[
                            (1, JobState::BlockingOnChildren),
                            (2, JobState::BlockingOnChildren),
                            (3, JobState::Running),
                        ]
                    ))
                ),
                (
                    JobId::from(2),
                    Some(tree_failure(violation, &[(5, JobState::CleanupReady)]))
                ),
            ]
        );
    }

    /// # Returns
    ///
    /// The updates of the failure of `tree`, or [`None`] if `tree` keeps every invariant (see
    /// [`LoadedTree::check`]).
    ///
    /// # Panics
    ///
    /// Panics if an update's error message doesn't name the failure's violation.
    fn failure_updates(tree: &LoadedTree) -> Option<Vec<JobStateUpdate>> {
        let (_, violation, updates) = tree.check().err()?.into_parts();
        let error_message = format!("tree invariant violation: {violation}");
        for update in &updates {
            assert!(
                update
                    .error_message
                    .as_ref()
                    .is_none_or(|message| *message == error_message),
                "the update {update:?} should name the violation of the failure: {error_message}"
            );
        }
        Some(updates)
    }

    /// # Returns
    ///
    /// The updates of the failure of the only tree of `rows` (see [`failure_updates`]).
    ///
    /// # Panics
    ///
    /// Panics if `rows` are not the rows of exactly one tree.
    fn failure_updates_of_one_tree(rows: LoadedRows) -> Option<Vec<JobStateUpdate>> {
        let Ok([tree]) = <[LoadedTree; 1]>::try_from(load(rows)) else {
            panic!("the rows should be the rows of one tree");
        };
        failure_updates(&tree)
    }

    /// # Returns
    ///
    /// The updates that fail a whole tree because of `violation`, one per job of `jobs` from its
    /// state: [`JobState::Ready`] to [`JobState::Cancelled`], and any other to
    /// [`JobState::Failed`].
    fn tree_failure(violation: &str, jobs: &[(u64, JobState)]) -> Vec<JobStateUpdate> {
        let error_message = format!("tree invariant violation: {violation}");
        jobs.iter()
            .map(|(job_id, from)| {
                if *from == JobState::Ready {
                    JobStateUpdate::new(JobId::from(*job_id), JobState::Ready, JobState::Cancelled)
                } else {
                    JobStateUpdate {
                        error_message: Some(error_message.clone()),
                        ..JobStateUpdate::new(JobId::from(*job_id), *from, JobState::Failed)
                    }
                }
            })
            .collect()
    }

    /// Asserts that the only tree of each case's rows fails as a whole with the case's updates.
    ///
    /// # Type Parameters
    ///
    /// * `NUM_CASES` - The number of cases.
    ///
    /// # Panics
    ///
    /// Panics if the assertion fails.
    fn assert_tree_failures<const NUM_CASES: usize>(
        cases: [(&str, LoadedRows, Vec<JobStateUpdate>); NUM_CASES],
    ) {
        for (description, rows, expected) in cases {
            assert_eq!(
                failure_updates_of_one_tree(rows),
                Some(expected),
                "{description}"
            );
        }
    }
}
