//! Success reports of a job's tasks, and the child job quota that their children count against.

use spider_core::types::io::TaskOutput;
use tokio::sync::Mutex;
use tokio::sync::MutexGuard;
use tokio::task::JoinError;

use crate::cache::error::CacheError;
use crate::cache::error::InternalError;
use crate::cache::error::ReportRejection;
use crate::cache::task::PreparedChild;
use crate::cache::tree::ChildJobUsage;
use crate::job_submission::CompressedJobSubmission;
use crate::job_submission::JobSubmissionError;
use crate::job_submission::ValidatedJobSubmission;
use crate::limits::MAX_CHILDREN_PER_JOB;
use crate::limits::MAX_JOB_CHILDREN_DECOMPRESSED_SIZE;
use crate::limits::MAX_JOB_CHILDREN_SIZE;
use crate::limits::MAX_REPORT_OUTPUTS_SIZE;
use crate::limits::MAX_TASK_CHILDREN_SIZE;

/// A success report of a task instance that is within the limits of one report.
pub struct CheckedSuccessReport {
    task_outputs: Vec<TaskOutput>,
    checked_children: CheckedChildren,
}

impl CheckedSuccessReport {
    /// Factory function.
    ///
    /// Checks a success report of a task instance against the limits of one report that don't
    /// depend on the report's job.
    ///
    /// # Returns
    ///
    /// The checked report on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`ReportRejection::OutputsTooLarge`] if the outputs exceed [`MAX_REPORT_OUTPUTS_SIZE`].
    /// * [`ReportRejection::ChildTooLarge`] if a child exceeds `max_child_size`.
    /// * [`ReportRejection::ChildrenTooLarge`] if the children exceed [`MAX_TASK_CHILDREN_SIZE`].
    ///
    /// # Panics
    ///
    /// Panics if an output's length doesn't fit in `u64`.
    pub fn create(
        task_outputs: Vec<TaskOutput>,
        children: Vec<CompressedJobSubmission>,
        max_child_size: u64,
    ) -> Result<Self, ReportRejection> {
        let outputs_size: u64 = task_outputs
            .iter()
            .map(|output| u64::try_from(output.len()).expect("`usize` should fit in `u64`"))
            .sum();
        if outputs_size > MAX_REPORT_OUTPUTS_SIZE {
            return Err(ReportRejection::OutputsTooLarge {
                size: outputs_size,
                limit: MAX_REPORT_OUTPUTS_SIZE,
            });
        }
        if let Some((index, child)) = children
            .iter()
            .enumerate()
            .find(|(_, child)| child.size() > max_child_size)
        {
            return Err(ReportRejection::ChildTooLarge {
                index,
                size: child.size(),
                limit: max_child_size,
            });
        }
        let children_size: u64 = children.iter().map(CompressedJobSubmission::size).sum();
        if children_size > MAX_TASK_CHILDREN_SIZE {
            return Err(ReportRejection::ChildrenTooLarge {
                size: children_size,
                limit: MAX_TASK_CHILDREN_SIZE,
            });
        }
        Ok(Self {
            task_outputs,
            checked_children: CheckedChildren {
                usage: ChildJobUsage {
                    count: children.len(),
                    size: children_size,
                },
                children,
            },
        })
    }

    /// Consumes the report and returns its outputs and its children.
    ///
    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The report's task outputs.
    /// * The report's checked children.
    pub(super) fn into_parts(self) -> (Vec<TaskOutput>, CheckedChildren) {
        (self.task_outputs, self.checked_children)
    }
}

/// The children of a [`CheckedSuccessReport`], with their usage.
pub(super) struct CheckedChildren {
    children: Vec<CompressedJobSubmission>,
    usage: ChildJobUsage,
}

impl CheckedChildren {
    /// # Returns
    ///
    /// Whether the report has no children.
    pub(super) const fn is_empty(&self) -> bool {
        self.children.is_empty()
    }

    /// Decodes and validates the children in report order, stopping at the first invalid child.
    ///
    /// The children decoded so far count with the children of the job's succeeded tasks, which
    /// decompress to `committed_decompressed_size` bytes, against
    /// [`MAX_JOB_CHILDREN_DECOMPRESSED_SIZE`].
    ///
    /// # Returns
    ///
    /// The validated submissions of the children, in report order, on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`ReportRejection::JobChildrenDecompressedTooLarge`] if the children with the committed
    ///   ones decompress to more than [`MAX_JOB_CHILDREN_DECOMPRESSED_SIZE`] bytes.
    /// * [`ReportRejection::InvalidChild`] if [`ValidatedJobSubmission::create_bounded`] fails
    ///   otherwise for a child.
    fn validate(
        self,
        committed_decompressed_size: u64,
    ) -> Result<Vec<ValidatedJobSubmission>, ReportRejection> {
        let mut decompressed_size = committed_decompressed_size;
        let mut validated_submissions = Vec::with_capacity(self.children.len());
        for (index, child) in self.children.into_iter().enumerate() {
            let CompressedJobSubmission {
                compressed_serialized_task_graph,
                compressed_serialized_job_inputs,
            } = child;
            let validated_submission = ValidatedJobSubmission::create_bounded(
                compressed_serialized_task_graph,
                compressed_serialized_job_inputs,
                MAX_JOB_CHILDREN_DECOMPRESSED_SIZE.saturating_sub(decompressed_size),
            )
            .map_err(|source| match source {
                JobSubmissionError::DecompressedTooLarge { .. } => {
                    ReportRejection::JobChildrenDecompressedTooLarge {
                        limit: MAX_JOB_CHILDREN_DECOMPRESSED_SIZE,
                    }
                }
                source => ReportRejection::InvalidChild { index, source },
            })?;
            decompressed_size =
                decompressed_size.saturating_add(validated_submission.decompressed_size());
            validated_submissions.push(validated_submission);
        }
        Ok(validated_submissions)
    }
}

/// The child job quota of one job, which counts the children of the job's succeeded tasks against
/// the job's per-job child limits and [`MAX_JOB_CHILDREN_DECOMPRESSED_SIZE`].
///
/// A success report with children holds the quota's lock from before its admission until its task
/// instance succeeds, or until the report ends otherwise:
///
/// * No other report with children of the job is in flight, so the report is checked against the
///   exact usage of the job's children.
/// * Only one report's children of the job are decoded and built at a time.
/// * Waiting reports proceed in arrival order.
///
/// A report without children never takes the lock.
#[derive(Default)]
pub(super) struct ChildJobQuota {
    committed_children: Mutex<CommittedChildren>,
}

impl ChildJobQuota {
    /// Waits for the job's other reports with children that arrived earlier to end.
    ///
    /// # Returns
    ///
    /// The guard of the quota's lock.
    pub(super) async fn lock(&self) -> ChildJobQuotaGuard<'_> {
        ChildJobQuotaGuard {
            committed_children: self.committed_children.lock().await,
        }
    }
}

#[cfg(test)]
impl ChildJobQuota {
    /// # Returns
    ///
    /// The usage of the children of the job's succeeded tasks.
    ///
    /// # Panics
    ///
    /// Panics if the quota is locked.
    pub(super) fn committed_usage(&self) -> ChildJobUsage {
        self.committed_children
            .try_lock()
            .expect("the quota should be unlocked once its reports have ended")
            .usage
    }

    /// Prepares `children` under the quota's lock, with no limit on the size of a child.
    ///
    /// # Returns
    ///
    /// The prepared children, which keep the quota locked, or `None` if there are no children.
    ///
    /// # Panics
    ///
    /// Panics if the children are over a child limit, or if a child is invalid.
    pub(super) async fn prepare_test_children(
        &self,
        children: Vec<CompressedJobSubmission>,
    ) -> Option<PreparedChildren<'_>> {
        if children.is_empty() {
            return None;
        }
        let (_, checked_children) = CheckedSuccessReport::create(Vec::new(), children, u64::MAX)
            .expect("the report should be within the limits of one report")
            .into_parts();
        Some(
            self.lock()
                .await
                .prepare_children(checked_children)
                .await
                .expect("the children should be prepared"),
        )
    }
}

/// The lock of a job's [`ChildJobQuota`], held by a success report with children.
///
/// Dropping the guard unlocks the quota with nothing counted.
///
/// # Type Parameters
///
/// * `'quota` - The lifetime of the locked quota.
#[must_use = "dropping the guard unlocks the quota"]
pub(super) struct ChildJobQuotaGuard<'quota> {
    committed_children: MutexGuard<'quota, CommittedChildren>,
}

impl<'quota> ChildJobQuotaGuard<'quota> {
    /// Checks `checked_children` against the job's per-job child limits, then decodes, validates
    /// and builds every child.
    ///
    /// # Returns
    ///
    /// The prepared children, which keep the quota locked, on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`ReportRejection::JobChildrenTooLarge`] if the children of the job's succeeded tasks
    ///   leave no room for `checked_children`.
    /// * [`CacheError::ServiceStopping`] if the runtime shuts down before the children are
    ///   validated.
    /// * [`InternalError::ChildValidationPanicked`] if validating the children panics.
    /// * Forwards [`CheckedChildren::validate`]'s return values on failure.
    /// * Forwards [`PreparedChild::create`]'s return values on failure.
    pub(super) async fn prepare_children(
        self,
        checked_children: CheckedChildren,
    ) -> Result<PreparedChildren<'quota>, CacheError> {
        let usage = self.committed_children.usage + checked_children.usage;
        if !usage.is_within_job_limits() {
            return Err(ReportRejection::JobChildrenTooLarge {
                count: usage.count,
                size: usage.size,
                count_limit: MAX_CHILDREN_PER_JOB,
                size_limit: MAX_JOB_CHILDREN_SIZE,
            }
            .into());
        }
        let committed_decompressed_size = self.committed_children.decompressed_size;
        let validated_submissions = tokio::task::spawn_blocking(move || {
            checked_children.validate(committed_decompressed_size)
        })
        .await
        .map_err(validation_join_error_to_cache_error)??;
        let mut children = Vec::with_capacity(validated_submissions.len());
        for validated_submission in validated_submissions {
            // Building a child is CPU-bound and its awaits complete immediately, so without this
            // yield, a report of many children would hold its runtime worker until all are built.
            tokio::task::yield_now().await;
            let prepared_child_future = Box::pin(PreparedChild::create(validated_submission));
            children.push(prepared_child_future.await?);
        }
        Ok(PreparedChildren {
            quota_guard: self,
            children,
        })
    }
}

/// The children that a success report prepared within its job's per-job child limits, with the lock
/// of the job's [`ChildJobQuota`].
///
/// Dropping the prepared children unlocks the quota with nothing counted.
///
/// # Type Parameters
///
/// * `'quota` - The lifetime of the locked quota.
#[must_use = "dropping the prepared children unlocks the quota"]
pub(super) struct PreparedChildren<'quota> {
    quota_guard: ChildJobQuotaGuard<'quota>,
    children: Vec<PreparedChild>,
}

impl PreparedChildren<'_> {
    /// Counts the children of a report whose task instance has succeeded against the job's limits
    /// for as long as the job lives, and unlocks the quota.
    ///
    /// # Returns
    ///
    /// The prepared children, in report order, for the task to store.
    pub(super) fn commit(mut self) -> Vec<PreparedChild> {
        let committed_children = &mut *self.quota_guard.committed_children;
        committed_children.usage = committed_children.usage + ChildJobUsage::of(&self.children);
        committed_children.decompressed_size = self
            .children
            .iter()
            .fold(committed_children.decompressed_size, |size, child| {
                size.saturating_add(child.decompressed_size())
            });
        self.children
    }
}

/// The children of a job's succeeded tasks.
#[derive(Default)]
struct CommittedChildren {
    usage: ChildJobUsage,
    decompressed_size: u64,
}

/// # Returns
///
/// The cache error of `join_error`, the failure of the blocking task that validates a report's
/// children:
///
/// * [`CacheError::ServiceStopping`] if the task was cancelled.
/// * [`InternalError::ChildValidationPanicked`] if the task panicked.
fn validation_join_error_to_cache_error(join_error: JoinError) -> CacheError {
    if join_error.is_cancelled() {
        CacheError::ServiceStopping
    } else {
        InternalError::ChildValidationPanicked(join_error).into()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::state::test_utils::create_test_child_submission;
    use crate::state::test_utils::create_test_child_submissions;
    use crate::state::test_utils::create_test_prepared_child;

    /// # Returns
    ///
    /// A report of task outputs of `output_sizes` and children of `child_sizes`, checked against a
    /// limit of `max_child_size` per child.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`CheckedSuccessReport::create`]'s return values on failure.
    ///
    /// # Panics
    ///
    /// Panics if a size doesn't fit in `usize`.
    fn checked_report(
        output_sizes: &[u64],
        child_sizes: &[u64],
        max_child_size: u64,
    ) -> Result<CheckedSuccessReport, ReportRejection> {
        let bytes = |size: u64| {
            vec![0u8; usize::try_from(size).expect("a test size should fit in `usize`")]
        };
        CheckedSuccessReport::create(
            output_sizes.iter().copied().map(bytes).collect(),
            child_sizes
                .iter()
                .map(|size| CompressedJobSubmission {
                    compressed_serialized_task_graph: bytes(*size),
                    compressed_serialized_job_inputs: Vec::new(),
                })
                .collect(),
            max_child_size,
        )
    }

    #[test]
    fn a_report_within_the_limits_of_one_report_is_checked_with_its_children_in_order()
    -> anyhow::Result<()> {
        const MAX_CHILD_SIZE: u64 = 64;

        for (output_sizes, child_sizes, max_child_size) in [
            (
                vec![MAX_REPORT_OUTPUTS_SIZE - 1, 1],
                Vec::new(),
                MAX_CHILD_SIZE,
            ),
            (Vec::new(), vec![1, MAX_CHILD_SIZE], MAX_CHILD_SIZE),
            (Vec::new(), vec![MAX_TASK_CHILDREN_SIZE - 1, 1], u64::MAX),
        ] {
            let (task_outputs, checked_children) =
                checked_report(&output_sizes, &child_sizes, max_child_size)?.into_parts();
            assert_eq!(
                task_outputs
                    .iter()
                    .map(|output| u64::try_from(output.len()))
                    .collect::<Result<Vec<_>, _>>()?,
                output_sizes
            );
            assert_eq!(
                checked_children.usage,
                ChildJobUsage {
                    count: child_sizes.len(),
                    size: child_sizes.iter().sum(),
                }
            );
            assert_eq!(
                checked_children
                    .children
                    .iter()
                    .map(CompressedJobSubmission::size)
                    .collect::<Vec<_>>(),
                child_sizes
            );
        }
        Ok(())
    }

    #[test]
    fn a_report_one_byte_over_a_limit_of_one_report_is_rejected() {
        const MAX_CHILD_SIZE: u64 = 64;

        let result = checked_report(&[MAX_REPORT_OUTPUTS_SIZE, 1], &[], MAX_CHILD_SIZE);
        assert!(
            matches!(
                result,
                Err(ReportRejection::OutputsTooLarge { size, limit: MAX_REPORT_OUTPUTS_SIZE })
                    if size == MAX_REPORT_OUTPUTS_SIZE + 1
            ),
            "outputs one byte over the limit gave {:?}",
            result.err()
        );

        let result = checked_report(&[], &[1, MAX_CHILD_SIZE + 1], MAX_CHILD_SIZE);
        assert!(
            matches!(
                result,
                Err(ReportRejection::ChildTooLarge { index: 1, size, limit: MAX_CHILD_SIZE })
                    if size == MAX_CHILD_SIZE + 1
            ),
            "a child one byte over the limit gave {:?}",
            result.err()
        );

        let result = checked_report(&[], &[MAX_TASK_CHILDREN_SIZE, 1], u64::MAX);
        assert!(
            matches!(
                result,
                Err(ReportRejection::ChildrenTooLarge { size, limit: MAX_TASK_CHILDREN_SIZE })
                    if size == MAX_TASK_CHILDREN_SIZE + 1
            ),
            "children one byte over the limit gave {:?}",
            result.err()
        );
    }

    /// # Returns
    ///
    /// The checked children of a report with `children`.
    ///
    /// # Panics
    ///
    /// Panics if the report is over a limit of one report.
    fn checked_children(children: Vec<CompressedJobSubmission>) -> CheckedChildren {
        let (_, checked_children) = CheckedSuccessReport::create(Vec::new(), children, u64::MAX)
            .expect("the report should be within the limits of one report")
            .into_parts();
        checked_children
    }

    #[tokio::test]
    async fn a_failed_validation_task_maps_to_the_cache_error_of_its_failure() -> anyhow::Result<()>
    {
        const JOIN_TIMEOUT: Duration = Duration::from_secs(10);

        type IsExpected = fn(&CacheError) -> bool;

        let mut cancelled_task = tokio::spawn(std::future::pending::<()>());
        cancelled_task.abort();
        let mut panicked_task = tokio::spawn(async { panic!("validation panicked") });
        let cases: [(_, IsExpected); 2] = [
            (&mut cancelled_task, |cache_error| {
                matches!(cache_error, CacheError::ServiceStopping)
            }),
            (&mut panicked_task, |cache_error| {
                matches!(
                    cache_error,
                    CacheError::Internal(InternalError::ChildValidationPanicked(join_error))
                        if join_error.is_panic()
                )
            }),
        ];
        for (task, is_expected) in cases {
            let join_error = tokio::time::timeout(JOIN_TIMEOUT, task)
                .await?
                .expect_err("the task should fail");
            let cache_error = validation_join_error_to_cache_error(join_error);
            assert!(
                is_expected(&cache_error),
                "the task's failure gave {cache_error:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_committed_children_count_against_the_job_limits() -> anyhow::Result<()> {
        let child_size = create_test_child_submission(0).size();
        let quota = ChildJobQuota::default();

        drop(
            quota
                .lock()
                .await
                .prepare_children(checked_children(create_test_child_submissions(2)))
                .await?,
        );
        let result = quota
            .lock()
            .await
            .prepare_children(checked_children(vec![
                create_test_child_submission(0),
                CompressedJobSubmission {
                    compressed_serialized_task_graph: vec![0],
                    compressed_serialized_job_inputs: Vec::new(),
                },
            ]))
            .await
            .map(drop);
        assert!(
            matches!(
                result,
                Err(CacheError::ReportRejected(ReportRejection::InvalidChild {
                    index: 1,
                    source: JobSubmissionError::TaskGraphDeserialization(_),
                }))
            ),
            "an invalid child gave {:?}",
            result.err()
        );
        assert_eq!(quota.committed_usage(), ChildJobUsage::default());

        let committed_children = quota
            .lock()
            .await
            .prepare_children(checked_children(create_test_child_submissions(2)))
            .await?
            .commit();
        assert_eq!(committed_children.len(), 2);
        assert_eq!(
            quota.committed_usage(),
            ChildJobUsage {
                count: 2,
                size: 2 * child_size,
            }
        );
        assert_eq!(
            quota.committed_children.try_lock()?.decompressed_size,
            committed_children
                .iter()
                .map(PreparedChild::decompressed_size)
                .sum::<u64>()
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_prepared_children_keep_the_quota_locked_until_they_are_dropped()
    -> anyhow::Result<()> {
        let quota = ChildJobQuota::default();

        let prepared_children = quota
            .lock()
            .await
            .prepare_children(checked_children(create_test_child_submissions(2)))
            .await?;
        assert!(
            quota.committed_children.try_lock().is_err(),
            "the prepared children should keep the quota locked"
        );

        drop(prepared_children);
        assert_eq!(quota.committed_usage(), ChildJobUsage::default());
        Ok(())
    }

    #[tokio::test]
    async fn children_over_a_job_limit_with_the_committed_ones_are_rejected() -> anyhow::Result<()>
    {
        let child_size = create_test_child_submission(0).size();
        for committed_usage in [
            ChildJobUsage {
                count: MAX_CHILDREN_PER_JOB - 1,
                size: 0,
            },
            ChildJobUsage {
                count: 0,
                size: MAX_JOB_CHILDREN_SIZE - child_size,
            },
        ] {
            let quota = ChildJobQuota {
                committed_children: Mutex::new(CommittedChildren {
                    usage: committed_usage,
                    decompressed_size: 0,
                }),
            };
            let result = quota
                .lock()
                .await
                .prepare_children(checked_children(create_test_child_submissions(2)))
                .await
                .map(drop);
            let over_limits = committed_usage
                + ChildJobUsage {
                    count: 2,
                    size: 2 * child_size,
                };
            assert!(
                matches!(
                    result,
                    Err(CacheError::ReportRejected(ReportRejection::JobChildrenTooLarge {
                        count,
                        size,
                        count_limit: MAX_CHILDREN_PER_JOB,
                        size_limit: MAX_JOB_CHILDREN_SIZE,
                    })) if count == over_limits.count && size == over_limits.size
                ),
                "children over a limit gave {:?}",
                result.err()
            );
            assert_eq!(quota.committed_usage(), committed_usage);

            drop(
                quota
                    .lock()
                    .await
                    .prepare_children(checked_children(create_test_child_submissions(1)))
                    .await?
                    .commit(),
            );
            assert_eq!(
                quota.committed_usage(),
                committed_usage
                    + ChildJobUsage {
                        count: 1,
                        size: child_size,
                    }
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn children_decompressing_over_the_job_limit_with_the_committed_ones_are_rejected()
    -> anyhow::Result<()> {
        let child_decompressed_size = create_test_prepared_child(0).await.decompressed_size();
        let quota_with_decompressed_size = |decompressed_size: u64| ChildJobQuota {
            committed_children: Mutex::new(CommittedChildren {
                usage: ChildJobUsage::default(),
                decompressed_size,
            }),
        };
        let prepare_and_commit = async |quota: &ChildJobQuota, num_children: u8| {
            quota
                .lock()
                .await
                .prepare_children(checked_children(create_test_child_submissions(
                    num_children,
                )))
                .await
                .map(PreparedChildren::commit)
        };

        let assert_over_limit = async |quota: &ChildJobQuota, num_children: u8| {
            let committed_decompressed_size = quota
                .committed_children
                .try_lock()
                .expect("the quota should be unlocked")
                .decompressed_size;
            let result = prepare_and_commit(quota, num_children).await.map(drop);
            assert!(
                matches!(
                    result,
                    Err(CacheError::ReportRejected(
                        ReportRejection::JobChildrenDecompressedTooLarge {
                            limit: MAX_JOB_CHILDREN_DECOMPRESSED_SIZE
                        }
                    ))
                ),
                "{num_children} children decompressing one byte over the limit gave {:?}",
                result.err()
            );
            assert_eq!(
                quota
                    .committed_children
                    .try_lock()
                    .expect("the quota should be unlocked")
                    .decompressed_size,
                committed_decompressed_size
            );
        };

        let quota = quota_with_decompressed_size(
            MAX_JOB_CHILDREN_DECOMPRESSED_SIZE - 2 * child_decompressed_size + 1,
        );
        assert_over_limit(&quota, 2).await;
        prepare_and_commit(&quota, 1).await?;
        assert_over_limit(&quota, 1).await;

        let quota = quota_with_decompressed_size(
            MAX_JOB_CHILDREN_DECOMPRESSED_SIZE - 2 * child_decompressed_size,
        );
        assert_eq!(prepare_and_commit(&quota, 2).await?.len(), 2);
        assert_eq!(
            quota.committed_children.try_lock()?.decompressed_size,
            MAX_JOB_CHILDREN_DECOMPRESSED_SIZE
        );
        Ok(())
    }
}
