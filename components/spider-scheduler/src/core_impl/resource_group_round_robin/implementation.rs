//! The implementation of the resource-group-aware round-robin scheduler core. See the parent
//! module's documentation for the scheduling policy and configuration.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::time::Duration;
use std::time::Instant;

use spider_core::session::SessionTracker;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;
use spider_core::types::id::SessionId;
use spider_core::types::id::TaskId;
use tokio::select;
use tokio_util::sync::CancellationToken;

use super::ResourceGroupRoundRobinConfig;
use super::dispatch_queue::DispatchQueueRegistry;
use super::inbound_queue_reader::FinalizingJob;
use super::inbound_queue_reader::ReadyBatch;
use super::inbound_queue_reader::RgInboundPollState;
use super::inbound_queue_reader::RgInboundQueueReader;
use super::inbound_queue_reader::format_finalizing_jobs;
use super::inbound_queue_reader::format_ready_job_batches;
use super::job_registry::JobKey;
use super::job_registry::JobRegistry;
use super::job_registry::UpsertOutcome;
use super::scheduling_state::FinalizeKind;
use super::scheduling_state::MakeAssignmentError;
use super::scheduling_state::RgSchedulingState;
use crate::core::TaskAssignmentIdIssuer;
use crate::error::SchedulerError;
use crate::storage_client::SchedulerStorageClient;
use crate::types::InboundEntry;
use crate::types::TaskAssignment;

/// The resource-group-aware round-robin scheduler core created from a
/// [`ResourceGroupRoundRobinConfig`].
///
/// # Type Parameters
///
/// * `SchedulerStorageClientType` - The storage client used to poll the inbound queue.
///
/// # Note
///
/// All member variables are marked `pub(super)` to allow the test module to inspect the internal
/// states.
pub(super) struct RgRoundRobin<SchedulerStorageClientType: SchedulerStorageClient + 'static> {
    pub(super) global_task_set: GlobalTaskSet,
    pub(super) finalizing_jobs: HashSet<JobId>,

    /// The insertion time of every job in [`Self::finalizing_jobs`], in insertion order.
    pub(super) finalizing_job_queue: VecDeque<(JobId, Instant)>,

    pub(super) job_registry: JobRegistry,

    /// The scheduling states of every resource group the core has seen this session.
    ///
    /// Append-only within a session: a group is never removed individually, so a position in this
    /// vector is stable until [`Self::apply_session_bump`] flushes the whole of it.
    pub(super) rg_states: Vec<RgSchedulingState>,

    pub(super) rg_id_to_idx_map: HashMap<ResourceGroupId, usize>,
    pub(super) active_rg_list: Vec<usize>,
    pub(super) last_served_rg: Option<ResourceGroupId>,

    pub(super) config: ResourceGroupRoundRobinConfig,
    pub(super) dispatch_queue_registry: DispatchQueueRegistry,
    pub(super) session_tracker: SessionTracker,
    pub(super) id_issuer: TaskAssignmentIdIssuer,
    pub(super) inbound_queue_reader: RgInboundQueueReader<SchedulerStorageClientType>,
    pub(super) reschedule_queue_reader: tokio::sync::mpsc::UnboundedReceiver<TaskAssignment>,
    pub(super) cancellation_token: CancellationToken,
}

impl<SchedulerStorageClientType: SchedulerStorageClient + 'static>
    RgRoundRobin<SchedulerStorageClientType>
{
    /// Factory function.
    ///
    /// Creates a core publishing into `dispatch_queue_registry` and tracking its session through
    /// the session tracker that stamps every group the registry creates.
    ///
    /// # Returns
    ///
    /// A newly created core with no buffered task and no in-flight inbound poll.
    pub(super) fn new(
        storage_client: SchedulerStorageClientType,
        dispatch_queue_registry: DispatchQueueRegistry,
        reschedule_queue_reader: tokio::sync::mpsc::UnboundedReceiver<TaskAssignment>,
        id_issuer: TaskAssignmentIdIssuer,
        cancellation_token: CancellationToken,
        config: ResourceGroupRoundRobinConfig,
    ) -> Self {
        let session_tracker = dispatch_queue_registry.session_tracker();
        Self {
            global_task_set: GlobalTaskSet::new(),
            finalizing_jobs: HashSet::new(),
            finalizing_job_queue: VecDeque::new(),
            job_registry: JobRegistry::new(),
            rg_states: Vec::new(),
            rg_id_to_idx_map: HashMap::new(),
            active_rg_list: Vec::new(),
            last_served_rg: None,
            config,
            dispatch_queue_registry,
            session_tracker,
            id_issuer,
            inbound_queue_reader: RgInboundQueueReader::new(storage_client),
            reschedule_queue_reader,
            cancellation_token,
        }
    }

    /// Runs the scheduling loop until the cancellation token is triggered.
    ///
    /// Each iteration executes one [`Self::tick`] and then sleeps for the remainder of the
    /// configured tick interval.
    ///
    /// # Errors
    ///
    /// ## Forwarded from values
    ///
    /// * [`Self::tick`]'s errors, received as the result of the tick's `select!` arm.
    pub(super) async fn run(mut self) -> Result<(), SchedulerError> {
        tracing::info!(
            config = ? self.config,
            init_session_id = self.session_tracker.current(),
            "Resource-group-aware round-robin scheduler started."
        );
        let tick_interval = Duration::from_millis(self.config.tick_interval_ms.get());
        loop {
            let now = tokio::time::Instant::now();
            let cancellation_token = self.cancellation_token.clone();
            // yscope-linter: allow(errors-doc-opaque): the tick arm's `result` is the result of
            // `Self::tick`, whose errors are documented
            select! {
                () = cancellation_token.cancelled() => {
                    tracing::info!(
                        "Resource-group-aware round-robin scheduler cancelled. Shutting down."
                    );
                    return Ok(());
                }
                result = self.tick() => {
                    result.inspect_err(|err| tracing::error!(
                        err = % err,
                        "Resource-group-aware round-robin scheduler exits on error."
                    ))?;
                }
            }
            let sleep_time = tick_interval.saturating_sub(now.elapsed());
            if sleep_time.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(sleep_time).await;
            }
        }
    }

    /// Executes one tick of the scheduling loop.
    ///
    /// Processing the polling results is skipped while a storage poll is still in flight, but the
    /// dispatch queues are refilled from already-buffered tasks on every tick regardless.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`RgInboundQueueReader::try_collect_result`]'s errors.
    /// * [`Self::apply_session_bump`]'s errors.
    /// * [`Self::start_inbound_poll`]'s errors.
    /// * [`Self::publish_task_assignments_into_dispatch_queues`]'s errors.
    /// * [`Self::retire_jobs`]'s errors.
    pub(super) async fn tick(&mut self) -> Result<(), SchedulerError> {
        match self
            .inbound_queue_reader
            .try_collect_result(self.session_tracker.current())
            .await?
        {
            RgInboundPollState::Ready {
                session_id,
                ready_result,
                commit_ready_result,
                cleanup_ready_result,
            } => {
                tracing::info!(session_id, "Inbound poll completed.");
                if session_id != self.session_tracker.current() {
                    self.apply_session_bump(session_id)?;
                }
                let rescheduled_entries = self.drain_reschedule_queue(session_id);

                let rg_updates = self.process_polling_results(
                    commit_ready_result,
                    cleanup_ready_result,
                    ready_result,
                    rescheduled_entries,
                );

                self.apply_rg_updates(rg_updates);
                self.start_inbound_poll()?;
            }
            RgInboundPollState::NotStarted => self.start_inbound_poll()?,
            RgInboundPollState::Pending => (),
        }

        let jobs_to_retire = self.publish_task_assignments_into_dispatch_queues()?;
        self.retire_jobs(jobs_to_retire)?;
        self.retire_expired_finalizing_jobs();
        Ok(())
    }

    /// Discards every piece of state published in a session older than `new_session_id`.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`SchedulerError::InvalidSessionId`] if `new_session_id` is no newer than the tracked
    ///   session. Storage only ever moves its session forward, so a session that does not advance
    ///   the tracker is unreachable in a healthy deployment.
    fn apply_session_bump(&mut self, new_session_id: SessionId) -> Result<(), SchedulerError> {
        let previous_session_id = self.session_tracker.current();
        if !self.session_tracker.try_advance(new_session_id) {
            tracing::error!(
                from = previous_session_id,
                to = new_session_id,
                "Storage reported a session no newer than the tracked one."
            );
            return Err(SchedulerError::InvalidSessionId(new_session_id));
        }
        tracing::info!(
            from = previous_session_id,
            to = new_session_id,
            num_resource_groups = self.dispatch_queue_registry.len(),
            num_jobs = self.job_registry.len(),
            "Storage session bumped. Flushing the core."
        );

        self.rg_states.clear();
        self.rg_id_to_idx_map.clear();
        self.active_rg_list.clear();
        self.last_served_rg = None;
        self.job_registry.clear();
        self.global_task_set.clear();
        self.finalizing_jobs.clear();
        self.finalizing_job_queue.clear();
        self.dispatch_queue_registry.clear();

        Ok(())
    }

    /// Drains the reschedule queue, dropping assignments published in a session other than
    /// `session_id`.
    ///
    /// # Returns
    ///
    /// The rescheduled assignments, in the same form as the entries drained from the inbound queue.
    fn drain_reschedule_queue(&mut self, session_id: SessionId) -> Vec<InboundEntry> {
        let mut entries = Vec::new();
        while let Ok(assignment) = self.reschedule_queue_reader.try_recv() {
            if assignment.session_id != session_id {
                tracing::debug!(
                    assignment = ? assignment,
                    current_session_id = session_id,
                    "Stale-session assignment discarded from reschedule queue."
                );
                continue;
            }
            entries.push(InboundEntry {
                resource_group_id: assignment.resource_group_id,
                job_id: assignment.job_id,
                task_id: assignment.task_id,
            });
        }
        entries
    }

    /// Processes the inbound polling results along with the assignments to reschedule.
    ///
    /// # Returns
    ///
    /// The per-resource-group updates the tick produced.
    fn process_polling_results(
        &mut self,
        commit_ready_jobs: Vec<FinalizingJob>,
        cleanup_ready_jobs: Vec<FinalizingJob>,
        ready_batches: Vec<ReadyBatch>,
        rescheduled_entries: Vec<InboundEntry>,
    ) -> HashMap<ResourceGroupId, RgUpdate> {
        let mut rescheduled_commit_entries = Vec::new();
        let mut rescheduled_cleanup_entries = Vec::new();
        let mut rescheduled_regular_entries = Vec::new();
        for entry in rescheduled_entries {
            match entry.task_id {
                TaskId::Commit => rescheduled_commit_entries.push(entry),
                TaskId::Cleanup => rescheduled_cleanup_entries.push(entry),
                TaskId::Index(_) => rescheduled_regular_entries.push(entry),
            }
        }

        let mut commit_ready = commit_ready_jobs;
        commit_ready.extend(format_finalizing_jobs(rescheduled_commit_entries));
        let mut cleanup_ready = cleanup_ready_jobs;
        cleanup_ready.extend(format_finalizing_jobs(rescheduled_cleanup_entries));
        let mut batches = ready_batches;
        batches.extend(format_ready_job_batches(rescheduled_regular_entries));

        let mut rg_updates: HashMap<ResourceGroupId, RgUpdate> = HashMap::new();
        for (finalizing_jobs, kind) in [
            (commit_ready, FinalizeKind::Commit),
            (cleanup_ready, FinalizeKind::Cleanup),
        ] {
            for finalizing_job in finalizing_jobs {
                // A job reaches at most one of each finalization, so the dedup key is the
                // finalization rather than the job: a cleanup that follows a commit is a distinct
                // task and must still be scheduled.
                if !self
                    .global_task_set
                    .insert(finalizing_job.job_id, TaskId::from(kind))
                {
                    tracing::debug!(
                        resource_group_id = ? finalizing_job.resource_group_id,
                        job_id = ? finalizing_job.job_id,
                        task_id = ? TaskId::from(kind),
                        "Duplicate task dropped."
                    );
                    continue;
                }
                tracing::info!(
                    resource_group_id = ? finalizing_job.resource_group_id,
                    job_id = ? finalizing_job.job_id,
                    task_id = ? TaskId::from(kind),
                    "Finalization task received. Finalizing job."
                );
                // Only the first finalization has a registry entry to drop: the job's
                // still-buffered regular tasks will never be published, so they must leave the
                // dedup set with it or nothing would ever remove them.
                if self.mark_job_finalizing(finalizing_job.job_id)
                    && let Some(mut job_entry) =
                        self.job_registry.remove_by_job_id(finalizing_job.job_id)
                {
                    for task_index in job_entry.take_ready_tasks() {
                        self.global_task_set
                            .remove(finalizing_job.job_id, TaskId::Index(task_index));
                    }
                }
                rg_updates
                    .entry(finalizing_job.resource_group_id)
                    .or_default()
                    .finalizations
                    .push((finalizing_job.job_id, kind));
            }
        }

        for batch in batches {
            let ReadyBatch {
                resource_group_id,
                job_id,
                mut task_indices,
            } = batch;
            if self.finalizing_jobs.contains(&job_id) {
                tracing::debug!(
                    resource_group_id = ? resource_group_id,
                    job_id = ? job_id,
                    num_tasks = task_indices.len(),
                    "Ready tasks received for a finalizing job. Ignored."
                );
                continue;
            }
            let global_task_set = &mut self.global_task_set;
            task_indices.retain(|task_index| {
                let task_id = TaskId::Index(*task_index);
                let inserted = global_task_set.insert(job_id, task_id);
                tracing::debug!(
                    resource_group_id = ? resource_group_id,
                    job_id = ? job_id,
                    task_id = ? task_id,
                    message = if inserted {
                        "Inbound task received."
                    } else {
                        "Duplicate task dropped."
                    }
                );
                inserted
            });
            if task_indices.is_empty() {
                continue;
            }
            if let UpsertOutcome::New(job_key) = self.job_registry.upsert(job_id, task_indices) {
                rg_updates
                    .entry(resource_group_id)
                    .or_default()
                    .new_jobs
                    .push(job_key);
            }
        }

        rg_updates
    }

    /// Applies the tick's per-resource-group updates to the scheduling states, activating every
    /// group the updates touch.
    fn apply_rg_updates(&mut self, rg_updates: HashMap<ResourceGroupId, RgUpdate>) {
        for (rg_id, update) in rg_updates {
            let state_idx = self.get_or_create_state(rg_id);
            let rg_state = &mut self.rg_states[state_idx];
            for (job_id, kind) in update.finalizations {
                rg_state.push_finalization(job_id, kind);
            }
            for job_key in update.new_jobs {
                tracing::info!(
                    resource_group_id = ? rg_id,
                    job_id = ? self.job_registry.get_mut(job_key).map(|entry| entry.job_id()),
                    active = rg_state.active_jobs.len()
                        < self.config.active_job_list_capacity.get(),
                    "New job received. Placing in job queue."
                );
                rg_state.place_new_job(job_key);
            }
            if rg_state.is_active {
                continue;
            }
            rg_state.is_active = true;
            self.active_rg_list.push(state_idx);
            tracing::info!(resource_group_id = ? rg_id, "Resource group activated.");
        }
    }

    /// # Returns
    ///
    /// The position of `rg_id`'s scheduling state in [`Self::rg_states`], appending a state built
    /// against the write side of the group's dispatch queue if the core has none.
    fn get_or_create_state(&mut self, rg_id: ResourceGroupId) -> usize {
        if let Some(state_idx) = self.rg_id_to_idx_map.get(&rg_id) {
            return *state_idx;
        }

        let writer = self
            .dispatch_queue_registry
            .get_dispatch_queue_writer(rg_id);
        let state_idx = self.rg_states.len();
        self.rg_states.push(RgSchedulingState::new(
            rg_id,
            writer,
            self.config.active_job_list_capacity.get(),
        ));
        self.rg_id_to_idx_map.insert(rg_id, state_idx);
        tracing::info!(resource_group_id = ? rg_id, "Resource group created.");
        state_idx
    }

    /// Publishes assignments into the per-resource-group dispatch queues under the admission
    /// policy, then deactivates the groups that ran out of work.
    ///
    /// # Returns
    ///
    /// The jobs that exhausted their downgrade budget and must be retired, on success.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`SchedulerError::DispatchQueueClosed`] if a group's dispatch queue or the broadcast queue
    ///   is closed, in which case the assignments the core makes can no longer reach an execution
    ///   manager.
    fn publish_task_assignments_into_dispatch_queues(
        &mut self,
    ) -> Result<Vec<JobKey>, SchedulerError> {
        let mut jobs_to_retire = Vec::new();
        if self.active_rg_list.is_empty() {
            tracing::debug!(
                dispatch_slots = self.config.dispatch_queue_capacity.get(),
                num_task_assignments_enqueued = 0,
                num_candidate_groups = 0,
                "Decision-making loop completed."
            );
            return Ok(jobs_to_retire);
        }

        // The decision loop needs the scheduling states and the job arena borrowed mutably at the
        // same time, which the borrow checker accepts only for bindings that name distinct fields.
        let Self {
            global_task_set,
            job_registry,
            rg_states,
            active_rg_list,
            last_served_rg,
            config,
            session_tracker,
            id_issuer,
            ..
        } = self;

        let mut rr_candidates = Vec::with_capacity(active_rg_list.len());
        let mut occupancy = 0;
        let mut last_served_idx = None;
        for (rr_idx, state_idx) in active_rg_list.iter().enumerate() {
            let rg_state = &mut rg_states[*state_idx];
            occupancy += rg_state.dispatch_queue_size();
            if Some(rg_state.rg_id) == *last_served_rg {
                last_served_idx = Some(rr_idx);
            }
            rg_state.promote_pending_jobs(job_registry, &mut jobs_to_retire);
            rr_candidates.push(*state_idx);
        }

        // Bounding by the free space measured here is what makes the loop terminate: the queues
        // drain concurrently, so the true free space only ever grows.
        let mut free = config
            .dispatch_queue_capacity
            .get()
            .saturating_sub(occupancy);

        let dispatch_slots = free;
        let num_candidate_groups = rr_candidates.len();

        // Rotating the arm rather than the list keeps the same group from always being visited
        // first, which matters because `free` shrinks as the tick proceeds.
        let mut arm = last_served_idx.map_or(0, |idx| (idx + 1) % rr_candidates.len());

        let session_id = session_tracker.current();
        let mut exhausted_states = Vec::new();
        while 0 != free && !rr_candidates.is_empty() {
            if arm == rr_candidates.len() {
                arm = 0;
            }
            let state_idx = rr_candidates[arm];
            let rg_state = &mut rg_states[state_idx];
            match rg_state.try_make_assignment(
                free,
                session_id,
                id_issuer,
                job_registry,
                &mut jobs_to_retire,
            ) {
                Ok((job_id, task_id)) => {
                    global_task_set.remove(job_id, task_id);
                    free -= 1;
                    *last_served_rg = Some(rg_state.rg_id);
                    arm += 1;
                }
                Err(err) => {
                    match err {
                        MakeAssignmentError::NoTask => exhausted_states.push(state_idx),
                        MakeAssignmentError::DispatchQueueFull => tracing::debug!(
                            resource_group_id = ? rg_state.rg_id,
                            dispatch_queue_size = rg_state.dispatch_queue_size(),
                            remaining_dispatch_slots = free,
                            "Resource group ended its turn because its dispatch queue is full."
                        ),
                        MakeAssignmentError::DispatchQueueClosed => {
                            return Err(SchedulerError::DispatchQueueClosed);
                        }
                    }
                    rr_candidates.swap_remove(arm);
                }
            }
        }

        for state_idx in &*active_rg_list {
            rg_states[*state_idx].apply_downgrades(job_registry);
        }
        tracing::debug!(
            dispatch_slots,
            num_task_assignments_enqueued = dispatch_slots - free,
            num_candidate_groups,
            "Decision-making loop completed."
        );
        self.deactivate_exhausted_states(exhausted_states);

        Ok(jobs_to_retire)
    }

    /// Takes every exhausted group that also holds no assignment off the active resource group
    /// list.
    ///
    /// The empty-queue condition is required for correctness: free space is summed over the active
    /// list alone, so a deactivated group still holding assignments would hide its occupancy and
    /// let the core over-admit.
    fn deactivate_exhausted_states(&mut self, exhausted_states: Vec<usize>) {
        for state_idx in exhausted_states {
            let rg_state = &mut self.rg_states[state_idx];
            if rg_state.has_schedulable_task() || 0 != rg_state.dispatch_queue_size() {
                continue;
            }
            rg_state.is_active = false;
            tracing::info!(
                resource_group_id = ? rg_state.rg_id,
                "Resource group deactivated."
            );
            if let Some(position) = self
                .active_rg_list
                .iter()
                .position(|active_idx| *active_idx == state_idx)
            {
                self.active_rg_list.swap_remove(position);
            }
        }
    }

    /// Records that `job_id` has reached a finalizing state, so that its later regular tasks are
    /// discarded rather than scheduled.
    ///
    /// A job that reaches both of its finalizations is recorded once: the table gates the job's
    /// regular tasks, which the first finalization already settles.
    ///
    /// # Returns
    ///
    /// Whether this is the job's first finalization.
    fn mark_job_finalizing(&mut self, job_id: JobId) -> bool {
        if !self.finalizing_jobs.insert(job_id) {
            return false;
        }
        self.finalizing_job_queue
            .push_back((job_id, Instant::now()));
        true
    }

    /// Drops the job registry's entry for every job that ran out of downgrade lives.
    ///
    /// A key that no longer resolves is skipped rather than reported: the job it referred to was
    /// removed when it became finalizing, and the key was buffered before that.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`SchedulerError::Internal`] if a retired job still buffers a ready task.
    fn retire_jobs(&mut self, jobs_to_retire: Vec<JobKey>) -> Result<(), SchedulerError> {
        for job_key in jobs_to_retire {
            let Some(job_entry) = self.job_registry.remove(job_key) else {
                continue;
            };
            if job_entry.has_ready_task() {
                return Err(SchedulerError::Internal(format!(
                    "retired job {:?} still buffers ready tasks",
                    job_entry.job_id()
                )));
            }
        }

        Ok(())
    }

    /// Drops every expired entry from the finalizing job table.
    fn retire_expired_finalizing_jobs(&mut self) {
        let expiration_time =
            Duration::from_secs(self.config.finalizing_job_expiration_timeout_sec);
        while let Some((job_id, insertion_time)) = self.finalizing_job_queue.front() {
            if insertion_time.elapsed() <= expiration_time {
                break;
            }
            tracing::info!(job_id = ? job_id, "Finalizing job table entry expired.");
            self.finalizing_jobs.remove(job_id);
            self.finalizing_job_queue.pop_front();
        }
    }

    /// Starts the next inbound poll, sizing each lane's fetch count by the buffer capacity that
    /// lane still has left.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`RgInboundQueueReader::start`]'s errors.
    fn start_inbound_poll(&mut self) -> Result<(), SchedulerError> {
        let max_ready_entries = self
            .config
            .ready_task_capacity
            .get()
            .saturating_sub(self.global_task_set.num_ready());
        let max_commit_ready_entries = self
            .config
            .commit_ready_task_capacity
            .get()
            .saturating_sub(self.global_task_set.num_commit_ready());
        let max_cleanup_ready_entries = self
            .config
            .cleanup_ready_task_capacity
            .get()
            .saturating_sub(self.global_task_set.num_cleanup_ready());

        self.inbound_queue_reader.start(
            Duration::from_millis(self.config.storage_poll_timeout_ms),
            max_ready_entries,
            max_commit_ready_entries,
            max_cleanup_ready_entries,
        )
    }
}

/// The core's set of buffered tasks, carrying a running count of the tasks each inbound-queue lane
/// contributed.
///
/// # Note
///
/// [`Self::tasks`] is marked `pub(super)` to allow the test module to inspect the internal state.
pub(super) struct GlobalTaskSet {
    pub(super) tasks: HashSet<(JobId, TaskId)>,
    num_ready: usize,
    num_commit_ready: usize,
    num_cleanup_ready: usize,
}

impl GlobalTaskSet {
    /// Factory function.
    ///
    /// # Returns
    ///
    /// A newly created set.
    pub(super) fn new() -> Self {
        Self {
            tasks: HashSet::new(),
            num_ready: 0,
            num_commit_ready: 0,
            num_cleanup_ready: 0,
        }
    }

    /// Buffers `job_id`'s `task_id`, counting it against the lane it arrived on.
    ///
    /// # Returns
    ///
    /// Whether this call buffered the task. A task already buffered is not counted twice.
    pub(super) fn insert(&mut self, job_id: JobId, task_id: TaskId) -> bool {
        if !self.tasks.insert((job_id, task_id)) {
            return false;
        }
        *self.lane_count_mut(task_id) += 1;
        true
    }

    /// Takes `job_id`'s `task_id` out of the buffer, discounting it from the lane it arrived on.
    ///
    /// A task that is not buffered leaves every count untouched.
    pub(super) fn remove(&mut self, job_id: JobId, task_id: TaskId) {
        if !self.tasks.remove(&(job_id, task_id)) {
            return;
        }
        // The count and the set membership only ever move together, so the guard above is what
        // makes this decrement unable to underflow.
        *self.lane_count_mut(task_id) -= 1;
    }

    /// Empties the buffer, zeroing every lane count with it.
    pub(super) fn clear(&mut self) {
        self.tasks.clear();
        self.num_ready = 0;
        self.num_commit_ready = 0;
        self.num_cleanup_ready = 0;
    }

    /// # Returns
    ///
    /// The number of buffered tasks, across every lane.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.tasks.len()
    }

    /// # Returns
    ///
    /// The number of buffered regular tasks.
    pub(super) const fn num_ready(&self) -> usize {
        self.num_ready
    }

    /// # Returns
    ///
    /// The number of buffered commit tasks.
    pub(super) const fn num_commit_ready(&self) -> usize {
        self.num_commit_ready
    }

    /// # Returns
    ///
    /// The number of buffered cleanup tasks.
    pub(super) const fn num_cleanup_ready(&self) -> usize {
        self.num_cleanup_ready
    }

    /// # Returns
    ///
    /// The count of the lane `task_id` arrives on.
    const fn lane_count_mut(&mut self, task_id: TaskId) -> &mut usize {
        match task_id {
            TaskId::Index(_) => &mut self.num_ready,
            TaskId::Commit => &mut self.num_commit_ready,
            TaskId::Cleanup => &mut self.num_cleanup_ready,
        }
    }
}

/// The updates one tick produced for a single resource group.
#[derive(Default)]
struct RgUpdate {
    finalizations: Vec<(JobId, FinalizeKind)>,
    new_jobs: Vec<JobKey>,
}
