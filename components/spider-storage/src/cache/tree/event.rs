//! The job-level events of a job tree and their outcomes.

use std::fmt;
use std::ops::Add;
use std::ops::Sub;

use spider_core::job::JobState;
use spider_core::task::TaskIndex;
use spider_core::types::id::JobId;
use spider_core::types::io::TaskOutput;

use crate::cache::error::CacheError;
use crate::cache::error::StaleStateError;
use crate::cache::task::PreparedChild;
use crate::limits::MAX_CHILDREN_PER_JOB;
use crate::limits::MAX_JOB_CHILDREN_SIZE;

/// A job-level event of one job of a tree.
#[derive(Debug)]
pub struct TreeEvent {
    pub job_id: JobId,
    pub kind: TreeEventKind,
}

/// The kind of a job-level event.
///
/// A variant may carry the inputs that planning the event needs, e.g., the outputs of a job whose
/// regular tasks are done.
#[derive(strum::IntoStaticStr)]
pub enum TreeEventKind {
    /// The root is started. Carries the root's ready task indices.
    Start { ready_task_indices: Vec<TaskIndex> },

    /// The job's last regular task succeeded. Carries the job's outputs and the children that its
    /// tasks prepared, in task order.
    RegularTasksDone {
        outputs: Vec<TaskOutput>,
        children: Vec<PreparedChild>,
    },

    /// The job's commit task succeeded.
    CommitDone,

    /// The job's cleanup task succeeded.
    CleanupDone,

    /// A task of the job in the [`Lane`] `lane` failed with no retry left.
    TerminalFailure { lane: Lane, message: String },

    /// The root is cancelled.
    CancelRoot,
}

impl TreeEventKind {
    /// # Returns
    ///
    /// Whether an event of this kind travels on its tree's fast-forward channel: a
    /// [`Self::CancelRoot`] or a [`Self::TerminalFailure`].
    #[must_use]
    pub const fn is_fast_forward(&self) -> bool {
        matches!(self, Self::CancelRoot | Self::TerminalFailure { .. })
    }

    /// # Returns
    ///
    /// The job state that an event of this kind requires.
    #[must_use]
    pub const fn state_requirement(&self) -> StateRequirement {
        match self {
            Self::Start { .. } => StateRequirement::Ready,
            Self::RegularTasksDone { .. } => StateRequirement::Lane(Lane::Regular),
            Self::CommitDone => StateRequirement::Lane(Lane::Commit),
            Self::CleanupDone => StateRequirement::Lane(Lane::Cleanup),
            Self::TerminalFailure { lane, .. } => StateRequirement::Lane(*lane),
            Self::CancelRoot => StateRequirement::Cancellable,
        }
    }

    /// Checks that a job in `state` accepts an event of this kind.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`StateRequirement::ensure_met`]'s return values on failure.
    pub const fn ensure_accepts(&self, state: JobState) -> Result<(), StaleStateError> {
        self.state_requirement().ensure_met(state)
    }

    /// # Returns
    ///
    /// The rank of an event of this kind in the order of a round.
    #[must_use]
    pub(crate) const fn round_rank(&self) -> RoundRank {
        match self {
            Self::CancelRoot => RoundRank::Cancel,
            Self::TerminalFailure { .. } => RoundRank::Failure,
            Self::Start { .. }
            | Self::RegularTasksDone { .. }
            | Self::CommitDone
            | Self::CleanupDone => RoundRank::Regular,
        }
    }
}

impl fmt::Debug for TreeEventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name: &'static str = self.into();
        match self {
            Self::Start { ready_task_indices } => f
                .debug_struct(name)
                .field("num_ready_tasks", &ready_task_indices.len())
                .finish(),
            Self::RegularTasksDone { outputs, children } => f
                .debug_struct(name)
                .field("num_outputs", &outputs.len())
                .field("num_children", &children.len())
                .finish(),
            Self::TerminalFailure { lane, .. } => f
                .debug_struct(name)
                .field("lane", lane)
                .finish_non_exhaustive(),
            Self::CommitDone | Self::CleanupDone | Self::CancelRoot => f.write_str(name),
        }
    }
}

/// The rank of an event in the order of a round: every [`TreeEventKind::CancelRoot`] first, then
/// every [`TreeEventKind::TerminalFailure`], then the other events.
///
/// The ranks compare in the order of their discriminants, which is the order of a round.
#[repr(u8)]
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub enum RoundRank {
    Cancel = 0,
    Failure = 1,
    Regular = 2,
}

/// The lane of a task: whether it is a regular, commit or cleanup task of its job.
///
/// A job runs the tasks of one lane per state: its regular tasks while [`JobState::Running`], its
/// commit task while [`JobState::CommitReady`] and its cleanup task while
/// [`JobState::CleanupReady`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane {
    Regular,
    Commit,
    Cleanup,
}

impl Lane {
    /// Checks that a job in `state` runs the tasks of this lane.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`StaleStateError::JobAlreadyTerminated`] if `state` is terminal.
    /// * [`StaleStateError::JobNoLongerRunning`], [`StaleStateError::JobNoLongerCommitReady`] or
    ///   [`StaleStateError::JobNoLongerCleanupReady`], by lane, if `state` is any other state that
    ///   does not run this lane.
    pub const fn ensure_accepts(self, state: JobState) -> Result<(), StaleStateError> {
        match (self, state) {
            (Self::Regular, JobState::Running)
            | (Self::Commit, JobState::CommitReady)
            | (Self::Cleanup, JobState::CleanupReady) => Ok(()),
            _ if state.is_terminal() => Err(StaleStateError::JobAlreadyTerminated(state)),
            (Self::Regular, _) => Err(StaleStateError::JobNoLongerRunning),
            (Self::Commit, _) => Err(StaleStateError::JobNoLongerCommitReady),
            (Self::Cleanup, _) => Err(StaleStateError::JobNoLongerCleanupReady),
        }
    }
}

/// The job state that an event requires.
#[derive(Debug, Clone, Copy)]
pub enum StateRequirement {
    /// The job is [`JobState::Ready`]: a start.
    Ready,

    /// The job is in the state that runs the tasks of the lane.
    Lane(Lane),

    /// The job is in any state that a cancel can leave, i.e., neither [`JobState::CleanupReady`]
    /// nor terminal.
    Cancellable,
}

impl StateRequirement {
    /// Checks that a job in `state` meets this requirement.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`StaleStateError::JobAlreadyStarted`] if [`Self::Ready`] finds the job not
    ///   [`JobState::Ready`].
    /// * [`StaleStateError::JobAlreadyTerminated`] if [`Self::Cancellable`] finds the job
    ///   [`JobState::Succeeded`] or [`JobState::Failed`].
    /// * [`StaleStateError::JobCancellationAlreadyRequested`] if [`Self::Cancellable`] finds the
    ///   job [`JobState::CleanupReady`].
    /// * [`StaleStateError::JobAlreadyCancelled`] if [`Self::Cancellable`] finds the job
    ///   [`JobState::Cancelled`].
    /// * Forwards [`Lane::ensure_accepts`]'s return values on failure.
    pub const fn ensure_met(self, state: JobState) -> Result<(), StaleStateError> {
        match self {
            Self::Ready => match state {
                JobState::Ready => Ok(()),
                _ => Err(StaleStateError::JobAlreadyStarted),
            },
            Self::Lane(lane) => lane.ensure_accepts(state),
            Self::Cancellable => match state {
                JobState::CleanupReady => Err(StaleStateError::JobCancellationAlreadyRequested),
                JobState::Cancelled => Err(StaleStateError::JobAlreadyCancelled),
                state if state.is_terminal() => Err(StaleStateError::JobAlreadyTerminated(state)),
                _ => Ok(()),
            },
        }
    }
}

/// The outcome of an event.
#[derive(Debug)]
pub enum TreeEventOutcome {
    /// The event was applied. Carries the job's new state.
    Applied(JobState),

    /// The job's state does not accept the event, so nothing was written for it.
    Stale(StaleStateError),

    /// The event's job is not in the tree, or the tree's committer no longer takes events.
    Untracked,
}

/// The reply to an event.
pub type TreeEventReply = Result<TreeEventOutcome, CacheError>;

/// The number of child jobs and the total size of their compressed submission.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChildJobUsage {
    pub count: usize,
    pub size: u64,
}

impl ChildJobUsage {
    /// # Returns
    ///
    /// The usage of `children`.
    #[must_use]
    pub fn of(children: &[PreparedChild]) -> Self {
        Self {
            count: children.len(),
            size: children.iter().fold(0, |size, child| {
                size.saturating_add(child.submission().size())
            }),
        }
    }

    /// # Returns
    ///
    /// Whether the children fit within the limits of one job: at most [`MAX_CHILDREN_PER_JOB`]
    /// children of at most [`MAX_JOB_CHILDREN_SIZE`] bytes.
    #[must_use]
    pub const fn is_within_job_limits(self) -> bool {
        self.count <= MAX_CHILDREN_PER_JOB && self.size <= MAX_JOB_CHILDREN_SIZE
    }
}

impl Add for ChildJobUsage {
    type Output = Self;

    /// # Returns
    ///
    /// The usage of the union of the children of `self` and `other`, saturating at the numeric
    /// bounds.
    fn add(self, other: Self) -> Self {
        Self {
            count: self.count.saturating_add(other.count),
            size: self.size.saturating_add(other.size),
        }
    }
}

impl Sub for ChildJobUsage {
    type Output = Self;

    /// # Returns
    ///
    /// The usage of the children of `self` without those of `other`, saturating at zero.
    fn sub(self, other: Self) -> Self {
        Self {
            count: self.count.saturating_sub(other.count),
            size: self.size.saturating_sub(other.size),
        }
    }
}

#[cfg(test)]
mod tests {
    use spider_core::job::JobState;
    use strum::IntoEnumIterator;

    use super::ChildJobUsage;
    use super::RoundRank;
    use crate::cache::error::StaleStateError;
    use crate::cache::task::PreparedChild;
    use crate::cache::tree::Lane;
    use crate::cache::tree::TreeEventKind;
    use crate::cache::tree::test_utils::failure;
    use crate::cache::tree::test_utils::start;
    use crate::state::test_utils::create_test_child_submission_with_independent_tasks;
    use crate::state::test_utils::create_test_prepared_child;

    #[test]
    fn start_is_accepted_only_by_a_ready_job() {
        for state in JobState::iter() {
            let result = start().ensure_accepts(state);
            let is_expected = if state == JobState::Ready {
                matches!(result, Ok(()))
            } else {
                matches!(result, Err(StaleStateError::JobAlreadyStarted))
            };
            assert!(is_expected, "a start in {state} gave {result:?}");
        }
    }

    #[test]
    fn a_task_event_is_accepted_only_in_its_lanes_state() {
        use std::mem::discriminant;

        for (kind, lane_state, no_longer_error) in [
            (
                TreeEventKind::RegularTasksDone {
                    outputs: Vec::new(),
                    children: Vec::new(),
                },
                JobState::Running,
                StaleStateError::JobNoLongerRunning,
            ),
            (
                TreeEventKind::CommitDone,
                JobState::CommitReady,
                StaleStateError::JobNoLongerCommitReady,
            ),
            (
                TreeEventKind::CleanupDone,
                JobState::CleanupReady,
                StaleStateError::JobNoLongerCleanupReady,
            ),
            (
                failure(Lane::Regular, "boom"),
                JobState::Running,
                StaleStateError::JobNoLongerRunning,
            ),
            (
                failure(Lane::Commit, "boom"),
                JobState::CommitReady,
                StaleStateError::JobNoLongerCommitReady,
            ),
            (
                failure(Lane::Cleanup, "boom"),
                JobState::CleanupReady,
                StaleStateError::JobNoLongerCleanupReady,
            ),
        ] {
            for state in JobState::iter() {
                let result = kind.ensure_accepts(state);
                let is_expected = if state == lane_state {
                    matches!(result, Ok(()))
                } else if state.is_terminal() {
                    matches!(
                        result,
                        Err(StaleStateError::JobAlreadyTerminated(terminal_state))
                            if terminal_state == state
                    )
                } else {
                    result
                        .as_ref()
                        .is_err_and(|error| discriminant(error) == discriminant(&no_longer_error))
                };
                assert!(is_expected, "{kind:?} in {state} gave {result:?}");
            }
        }
    }

    #[test]
    fn round_rank_ranks_a_cancel_first_then_a_failure_then_the_rest() {
        for (kind, expected_rank) in [
            (TreeEventKind::CancelRoot, RoundRank::Cancel),
            (failure(Lane::Regular, "boom"), RoundRank::Failure),
            (start(), RoundRank::Regular),
            (
                TreeEventKind::RegularTasksDone {
                    outputs: Vec::new(),
                    children: Vec::new(),
                },
                RoundRank::Regular,
            ),
            (TreeEventKind::CommitDone, RoundRank::Regular),
            (TreeEventKind::CleanupDone, RoundRank::Regular),
        ] {
            assert!(
                kind.round_rank() == expected_rank,
                "{kind:?} has the wrong round rank"
            );
        }
    }

    #[test]
    fn cancel_root_is_accepted_until_the_root_is_cleanup_ready_or_terminal() {
        for state in [
            JobState::Ready,
            JobState::Running,
            JobState::BlockingOnChildren,
            JobState::CommitReady,
        ] {
            let result = TreeEventKind::CancelRoot.ensure_accepts(state);
            assert!(
                matches!(result, Ok(())),
                "a cancel in {state} gave {result:?}"
            );
        }

        let result = TreeEventKind::CancelRoot.ensure_accepts(JobState::CleanupReady);
        assert!(
            matches!(
                result,
                Err(StaleStateError::JobCancellationAlreadyRequested)
            ),
            "a cancel in CleanupReady gave {result:?}"
        );

        let result = TreeEventKind::CancelRoot.ensure_accepts(JobState::Cancelled);
        assert!(
            matches!(result, Err(StaleStateError::JobAlreadyCancelled)),
            "a cancel in Cancelled gave {result:?}"
        );

        for state in [JobState::Succeeded, JobState::Failed] {
            let result = TreeEventKind::CancelRoot.ensure_accepts(state);
            assert!(
                matches!(
                    result,
                    Err(StaleStateError::JobAlreadyTerminated(terminal_state))
                        if terminal_state == state
                ),
                "a cancel in {state} gave {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn child_job_usage_of_children_counts_them_and_sums_their_submission_sizes()
    -> anyhow::Result<()> {
        let children = [
            create_test_prepared_child(0).await,
            PreparedChild::create(create_test_child_submission_with_independent_tasks(2)).await?,
        ];
        let usage = ChildJobUsage::of(&children);
        assert_eq!(
            usage,
            ChildJobUsage {
                count: 2,
                size: children[0].submission().size() + children[1].submission().size(),
            }
        );
        Ok(())
    }

    #[test]
    fn child_job_usage_addition_saturates_at_the_numeric_bounds() {
        let usage = ChildJobUsage {
            count: usize::MAX,
            size: u64::MAX,
        } + ChildJobUsage { count: 1, size: 1 };
        assert_eq!(
            usage,
            ChildJobUsage {
                count: usize::MAX,
                size: u64::MAX,
            }
        );
    }

    #[tokio::test]
    async fn debug_shows_the_number_of_outputs_and_children_but_not_their_content() {
        let kind = TreeEventKind::RegularTasksDone {
            outputs: vec![b"recognizable output".to_vec(); 2],
            children: vec![create_test_prepared_child(0).await],
        };
        assert_eq!(
            format!("{kind:?}"),
            "RegularTasksDone { num_outputs: 2, num_children: 1 }"
        );
    }
}
