//! Success reports of a job's tasks, and the child job quota that their children reserve room in.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use spider_core::types::id::TaskInstanceId;
use spider_core::types::io::TaskOutput;
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

use crate::cache::error::InternalError;
use crate::cache::error::ReportRejection;
use crate::cache::tree::ChildJobUsage;
use crate::job_submission::CompressedJobSubmission;
use crate::limits::MAX_REPORT_CHILDREN_SIZE;
use crate::limits::MAX_REPORT_OUTPUTS_SIZE;

/// A success report of a task instance that is within the limits of one report.
pub struct CheckedReport {
    task_outputs: Vec<TaskOutput>,
    checked_children: CheckedChildren,
}

impl CheckedReport {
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
    /// * [`ReportRejection::ChildrenTooLarge`] if the children exceed [`MAX_REPORT_CHILDREN_SIZE`].
    ///
    /// # Panics
    ///
    /// Panics if the length of a task output doesn't fit in `u64`.
    pub fn create(
        task_outputs: Vec<TaskOutput>,
        children: Vec<CompressedJobSubmission>,
        max_child_size: u64,
    ) -> Result<Self, ReportRejection> {
        let outputs_size: u64 = task_outputs
            .iter()
            .map(|output| u64::try_from(output.len()).expect("`usize` always fits in `u64`"))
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
        if children_size > MAX_REPORT_CHILDREN_SIZE {
            return Err(ReportRejection::ChildrenTooLarge {
                size: children_size,
                limit: MAX_REPORT_CHILDREN_SIZE,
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

/// The children of a [`CheckedReport`], with their usage.
pub(super) struct CheckedChildren {
    children: Vec<CompressedJobSubmission>,
    usage: ChildJobUsage,
}

impl CheckedChildren {
    /// # Returns
    ///
    /// The usage of the children.
    pub(super) const fn usage(&self) -> ChildJobUsage {
        self.usage
    }

    /// # Returns
    ///
    /// Whether the report has no children.
    pub(super) const fn is_empty(&self) -> bool {
        self.children.is_empty()
    }

    /// # Returns
    ///
    /// The children, in report order.
    pub(super) fn into_children(self) -> Vec<CompressedJobSubmission> {
        self.children
    }
}

/// The child job quota of one job, which counts the job's children against its per-job child
/// limits: the children of its succeeded tasks, and the children of its success reports in flight.
///
/// A success report with children reserves room for them before it builds them, and commits the
/// reservation once its task instance succeeds:
///
/// * Only the children of succeeded tasks can make a report fail its task instance.
/// * A report that only the reports in flight leave no room for waits until one of them ends.
/// * A copy of a report in flight is turned away.
///
/// The quota isn't fair: a report that arrives later may take the room that a waiting report waits
/// for. A waiting report is delayed by the reports in flight, never failed by them.
#[derive(Default)]
pub(super) struct ChildJobQuota {
    state: Mutex<QuotaState>,
    released: Arc<Notify>,
}

impl ChildJobQuota {
    /// Reserves room for `children_usage`, the children of a success report of the task instance
    /// `task_instance_id`.
    ///
    /// # Returns
    ///
    /// * [`Reservation::InFlight`] if a copy of the report holds a reservation.
    /// * [`Reservation::OverLimits`] if the children of the job's succeeded tasks leave no room for
    ///   the report's.
    /// * [`Reservation::Wait`] if only the reports in flight leave no room for the report's
    ///   children.
    /// * [`Reservation::Reserved`] otherwise.
    pub(super) fn reserve(
        self: &Arc<Self>,
        task_instance_id: TaskInstanceId,
        children_usage: ChildJobUsage,
    ) -> Reservation {
        let mut state = self.lock();
        if state.in_flight.contains_key(&task_instance_id) {
            return Reservation::InFlight;
        }
        let committed_usage = state.committed + children_usage;
        if !committed_usage.is_within_job_limits() {
            return Reservation::OverLimits(committed_usage);
        }
        if !(committed_usage + state.in_flight_total).is_within_job_limits() {
            let mut notified = Box::pin(Arc::clone(&self.released).notified_owned());
            notified.as_mut().enable();
            drop(state);
            return Reservation::Wait(RoomWait { notified });
        }
        let reservation_id = state.next_reservation_id;
        state.next_reservation_id = ReservationId {
            value: reservation_id.value.wrapping_add(1),
        };
        state.in_flight.insert(
            task_instance_id,
            InFlightReport {
                reservation_id,
                children_usage,
            },
        );
        state.in_flight_total = state.in_flight_total + children_usage;
        state.debug_assert_invariant();
        drop(state);
        Reservation::Reserved(ChildJobReservation {
            child_job_quota: Some(Arc::clone(self)),
            task_instance_id,
            reservation_id,
            children_usage,
        })
    }

    /// Releases the reservation of the report of the task instance `task_instance_id`, if any,
    /// whose instance has left its task's instance pool.
    pub(super) fn release(&self, task_instance_id: TaskInstanceId) {
        let mut state = self.lock();
        if state.release(task_instance_id) {
            self.released.notify_waiters();
        }
        drop(state);
    }

    /// Releases the reservation `reservation_id` of the report of the task instance
    /// `task_instance_id`, if the quota still holds it.
    fn release_reservation(&self, task_instance_id: TaskInstanceId, reservation_id: ReservationId) {
        let mut state = self.lock();
        if state.release_reservation(task_instance_id, reservation_id) {
            self.released.notify_waiters();
        }
        drop(state);
    }

    fn lock(&self) -> MutexGuard<'_, QuotaState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
impl ChildJobQuota {
    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The usage of the children of the job's succeeded tasks.
    /// * The usage of the children of the job's reports in flight.
    pub(super) fn usage(&self) -> (ChildJobUsage, ChildJobUsage) {
        let state = self.lock();
        (state.committed, state.in_flight_total)
    }
}

/// The outcome of [`ChildJobQuota::reserve`].
pub(super) enum Reservation {
    /// The report holds room for its children.
    Reserved(ChildJobReservation),

    /// A copy of the report holds a reservation, so the report is stale.
    InFlight,

    /// The children of the job's succeeded tasks leave no room for the report's, which would bring
    /// the job's children to this usage.
    OverLimits(ChildJobUsage),

    /// Only the reports in flight leave no room for the report's children, so the report waits for
    /// one of them to end, then tries again.
    Wait(RoomWait),
}

/// The room that a success report's reservation holds for its children in its job's child job
/// quota.
///
/// Dropping the reservation releases the room.
#[must_use = "dropping the reservation releases the room for the report's children"]
pub(super) struct ChildJobReservation {
    child_job_quota: Option<Arc<ChildJobQuota>>,
    task_instance_id: TaskInstanceId,
    reservation_id: ReservationId,
    children_usage: ChildJobUsage,
}

impl ChildJobReservation {
    /// # Returns
    ///
    /// The ID of the task instance whose report holds the reservation.
    pub(super) const fn task_instance_id(&self) -> TaskInstanceId {
        self.task_instance_id
    }

    /// Commits the reservation of a report whose task instance has succeeded, so that its children
    /// count against the job's limits for as long as the job lives.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`InternalError::ChildJobReservationLost`] if the quota no longer holds the reservation.
    ///
    /// # Panics
    ///
    /// Panics if the reservation no longer refers to its quota.
    pub(super) fn commit(mut self) -> Result<(), InternalError> {
        let child_job_quota = self
            .child_job_quota
            .take()
            .expect("a reservation should hold its quota until it is committed or dropped");
        let mut state = child_job_quota.lock();
        if !state.release_reservation(self.task_instance_id, self.reservation_id) {
            return Err(InternalError::ChildJobReservationLost(
                self.task_instance_id,
            ));
        }
        state.committed = state.committed + self.children_usage;
        state.debug_assert_invariant();
        child_job_quota.released.notify_waiters();
        drop(state);
        Ok(())
    }
}

impl Drop for ChildJobReservation {
    fn drop(&mut self) {
        if let Some(child_job_quota) = self.child_job_quota.take() {
            child_job_quota.release_reservation(self.task_instance_id, self.reservation_id);
        }
    }
}

/// A wait of a success report for the reports in flight in its job's child job quota to end.
#[must_use = "a report that doesn't wait for room should not try to reserve again"]
pub(super) struct RoomWait {
    notified: Pin<Box<OwnedNotified>>,
}

impl RoomWait {
    /// Waits until a report in flight in the quota ends, by releasing or committing its
    /// reservation, after the reservation attempt that returned this wait.
    pub(super) async fn wait(self) {
        self.notified.await;
    }
}

/// The identity of one reservation in a job's child job quota, which no other reservation of the
/// quota shares while it is in flight.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ReservationId {
    value: u64,
}

/// A success report in flight in a job's child job quota.
struct InFlightReport {
    reservation_id: ReservationId,
    children_usage: ChildJobUsage,
}

#[derive(Default)]
struct QuotaState {
    committed: ChildJobUsage,
    in_flight: HashMap<TaskInstanceId, InFlightReport>,
    in_flight_total: ChildJobUsage,
    next_reservation_id: ReservationId,
}

impl QuotaState {
    /// Removes the reservation of the report of the task instance `task_instance_id`, if any, from
    /// the reports in flight.
    ///
    /// # Returns
    ///
    /// Whether the quota held a reservation of the report.
    fn release(&mut self, task_instance_id: TaskInstanceId) -> bool {
        let Some(in_flight_report) = self.in_flight.remove(&task_instance_id) else {
            return false;
        };
        self.in_flight_total = self.in_flight_total - in_flight_report.children_usage;
        self.debug_assert_invariant();
        true
    }

    /// Removes the reservation `reservation_id` of the report of the task instance
    /// `task_instance_id` from the reports in flight, if the quota still holds it.
    ///
    /// # Returns
    ///
    /// Whether the quota held the reservation.
    fn release_reservation(
        &mut self,
        task_instance_id: TaskInstanceId,
        reservation_id: ReservationId,
    ) -> bool {
        let is_held = self
            .in_flight
            .get(&task_instance_id)
            .is_some_and(|in_flight_report| in_flight_report.reservation_id == reservation_id);
        is_held && self.release(task_instance_id)
    }

    /// Asserts, in debug builds, that the job's committed and in-flight children stay within the
    /// limits of one job, and that the in-flight total is the sum of the reports in flight.
    ///
    /// # Panics
    ///
    /// Panics in debug builds if either assertion fails.
    fn debug_assert_invariant(&self) {
        debug_assert!(
            (self.committed + self.in_flight_total).is_within_job_limits(),
            "the job's committed and in-flight children should stay within the limits of one job"
        );
        debug_assert_eq!(
            self.in_flight_total,
            self.in_flight
                .values()
                .fold(ChildJobUsage::default(), |total, in_flight_report| {
                    total + in_flight_report.children_usage
                }),
            "the in-flight total should be the sum of the reports in flight"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::task::Poll;

    use super::*;
    use crate::limits::MAX_CHILDREN_PER_JOB;
    use crate::limits::MAX_JOB_CHILDREN_SIZE;

    const ONE: ChildJobUsage = ChildJobUsage { count: 1, size: 1 };
    const AT_LIMITS: ChildJobUsage = ChildJobUsage {
        count: MAX_CHILDREN_PER_JOB,
        size: MAX_JOB_CHILDREN_SIZE,
    };

    /// # Returns
    ///
    /// A report of task outputs of `output_sizes` and children of `child_sizes`, checked against a
    /// limit of `max_child_size` per child.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`CheckedReport::create`]'s return values on failure.
    ///
    /// # Panics
    ///
    /// Panics if a size doesn't fit in `usize`.
    fn checked_report(
        output_sizes: &[u64],
        child_sizes: &[u64],
        max_child_size: u64,
    ) -> Result<CheckedReport, ReportRejection> {
        let bytes = |size: u64| {
            vec![0u8; usize::try_from(size).expect("a test size should fit in `usize`")]
        };
        CheckedReport::create(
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
            (Vec::new(), vec![MAX_REPORT_CHILDREN_SIZE - 1, 1], u64::MAX),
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
                checked_children.usage(),
                ChildJobUsage {
                    count: child_sizes.len(),
                    size: child_sizes.iter().sum(),
                }
            );
            assert_eq!(
                checked_children
                    .into_children()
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

        let result = checked_report(&[], &[MAX_REPORT_CHILDREN_SIZE, 1], u64::MAX);
        assert!(
            matches!(
                result,
                Err(ReportRejection::ChildrenTooLarge { size, limit: MAX_REPORT_CHILDREN_SIZE })
                    if size == MAX_REPORT_CHILDREN_SIZE + 1
            ),
            "children one byte over the limit gave {:?}",
            result.err()
        );
    }

    /// # Returns
    ///
    /// The reservation of the report of the task instance `task_instance_id` with children of
    /// `children_usage` in `quota`.
    ///
    /// # Panics
    ///
    /// Panics if the report doesn't reserve room for its children.
    fn reserved(
        quota: &Arc<ChildJobQuota>,
        task_instance_id: TaskInstanceId,
        children_usage: ChildJobUsage,
    ) -> ChildJobReservation {
        let Reservation::Reserved(reservation) = quota.reserve(task_instance_id, children_usage)
        else {
            panic!("the report of task instance {task_instance_id} should reserve room");
        };
        reservation
    }

    /// # Returns
    ///
    /// The wait of the report of the task instance `task_instance_id` with children of
    /// `children_usage` in `quota`.
    ///
    /// # Panics
    ///
    /// Panics if the report doesn't wait for room.
    fn waiting(
        quota: &Arc<ChildJobQuota>,
        task_instance_id: TaskInstanceId,
        children_usage: ChildJobUsage,
    ) -> RoomWait {
        let Reservation::Wait(room_wait) = quota.reserve(task_instance_id, children_usage) else {
            panic!("the report of task instance {task_instance_id} should wait for room");
        };
        room_wait
    }

    /// Asserts that the report of the task instance `task_instance_id` with children of
    /// `children_usage` in `quota` is over the job's limits, which its children would bring to
    /// `expected`.
    ///
    /// # Panics
    ///
    /// Panics if the assertion fails.
    fn assert_over_limits(
        quota: &Arc<ChildJobQuota>,
        task_instance_id: TaskInstanceId,
        children_usage: ChildJobUsage,
        expected: ChildJobUsage,
    ) {
        let Reservation::OverLimits(usage) = quota.reserve(task_instance_id, children_usage) else {
            panic!("the report of task instance {task_instance_id} should be over the limits");
        };
        assert_eq!(usage, expected);
    }

    /// # Returns
    ///
    /// Whether `room_wait` has ended, polled once.
    async fn has_ended(room_wait: &mut RoomWait) -> bool {
        poll_fn(|context| Poll::Ready(room_wait.notified.as_mut().poll(context).is_ready())).await
    }

    #[test]
    fn reports_reserve_up_to_the_job_limits_and_commit_into_them() -> anyhow::Result<()> {
        let quota = Arc::new(ChildJobQuota::default());
        let first = reserved(&quota, 1, AT_LIMITS - ONE);
        let second = reserved(&quota, 2, ONE);
        assert_eq!(quota.usage(), (ChildJobUsage::default(), AT_LIMITS));

        first.commit()?;
        assert_eq!(quota.usage(), (AT_LIMITS - ONE, ONE));
        second.commit()?;
        assert_eq!(quota.usage(), (AT_LIMITS, ChildJobUsage::default()));
        Ok(())
    }

    #[test]
    fn only_the_children_of_succeeded_tasks_put_a_report_over_the_limits() -> anyhow::Result<()> {
        let quota = Arc::new(ChildJobQuota::default());
        reserved(&quota, 1, AT_LIMITS - ONE).commit()?;
        for over_limits in [
            ChildJobUsage { count: 2, size: 0 },
            ChildJobUsage { count: 0, size: 2 },
        ] {
            assert_over_limits(&quota, 2, over_limits, AT_LIMITS - ONE + over_limits);
        }
        assert_eq!(quota.usage(), (AT_LIMITS - ONE, ChildJobUsage::default()));

        let in_flight = reserved(&quota, 2, ONE);
        let _room_wait = waiting(&quota, 3, ONE);
        assert_over_limits(&quota, 3, ONE + ONE, AT_LIMITS + ONE);
        drop(in_flight);
        assert_eq!(quota.usage(), (AT_LIMITS - ONE, ChildJobUsage::default()));
        Ok(())
    }

    #[tokio::test]
    async fn a_dropped_reservation_ends_the_wait_and_leaves_its_room() {
        let quota = Arc::new(ChildJobQuota::default());
        let in_flight = reserved(&quota, 1, AT_LIMITS);
        let mut room_wait = waiting(&quota, 2, ONE);
        assert!(!has_ended(&mut room_wait).await);

        drop(in_flight);
        assert!(has_ended(&mut room_wait).await);
        assert_eq!(
            quota.usage(),
            (ChildJobUsage::default(), ChildJobUsage::default())
        );
        let _reservation = reserved(&quota, 2, ONE);
    }

    #[tokio::test]
    async fn a_committed_reservation_ends_the_wait_and_keeps_its_room() -> anyhow::Result<()> {
        let quota = Arc::new(ChildJobQuota::default());
        let in_flight = reserved(&quota, 1, AT_LIMITS - ONE);
        let mut room_wait = waiting(&quota, 2, ONE + ONE);
        in_flight.commit()?;
        assert!(has_ended(&mut room_wait).await);
        assert_over_limits(&quota, 2, ONE + ONE, AT_LIMITS + ONE);

        let quota = Arc::new(ChildJobQuota::default());
        let in_flight = reserved(&quota, 1, ONE);
        let other_in_flight = reserved(&quota, 3, ONE);
        let mut room_wait = waiting(&quota, 2, AT_LIMITS - ONE);
        in_flight.commit()?;
        assert!(has_ended(&mut room_wait).await);
        let mut room_wait = waiting(&quota, 2, AT_LIMITS - ONE);
        drop(other_in_flight);
        assert!(has_ended(&mut room_wait).await);
        let _reservation = reserved(&quota, 2, AT_LIMITS - ONE);
        assert_eq!(quota.usage(), (ONE, AT_LIMITS - ONE));
        Ok(())
    }

    #[test]
    fn a_copy_of_a_report_in_flight_is_turned_away() -> anyhow::Result<()> {
        let quota = Arc::new(ChildJobQuota::default());
        let in_flight = reserved(&quota, 1, ONE);
        for children_usage in [ChildJobUsage::default(), ONE, AT_LIMITS] {
            assert!(
                matches!(quota.reserve(1, children_usage), Reservation::InFlight),
                "a copy with children of {children_usage:?} should be turned away"
            );
        }
        assert_eq!(quota.usage(), (ChildJobUsage::default(), ONE));

        in_flight.commit()?;
        let _reservation = reserved(&quota, 1, ONE);
        Ok(())
    }

    #[tokio::test]
    async fn a_released_reservation_ends_the_wait_and_releases_no_later_reservation()
    -> anyhow::Result<()> {
        let quota = Arc::new(ChildJobQuota::default());
        let released = reserved(&quota, 1, AT_LIMITS);
        let mut room_wait = waiting(&quota, 2, ONE);

        quota.release(1);
        assert!(has_ended(&mut room_wait).await);
        assert_eq!(
            quota.usage(),
            (ChildJobUsage::default(), ChildJobUsage::default())
        );
        let later = reserved(&quota, 1, ONE);

        let mut room_wait = waiting(&quota, 3, AT_LIMITS);
        drop(released);
        assert!(!has_ended(&mut room_wait).await);
        assert_eq!(quota.usage(), (ChildJobUsage::default(), ONE));
        later.commit()?;
        assert_eq!(quota.usage(), (ONE, ChildJobUsage::default()));

        let lost = reserved(&quota, 2, ONE);
        quota.release(2);
        assert!(
            matches!(
                lost.commit(),
                Err(InternalError::ChildJobReservationLost(2))
            ),
            "a released reservation should not commit"
        );
        assert_eq!(quota.usage(), (ONE, ChildJobUsage::default()));
        Ok(())
    }
}
