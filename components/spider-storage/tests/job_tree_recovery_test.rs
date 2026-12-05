//! The recovery of job trees through restarts of the storage service on `MariaDB`.

use std::collections::HashMap;

use spider_core::job::JobState;
use spider_core::types::id::JobId;
use spider_core::types::id::TaskId;
use spider_storage::cache::error::CacheError;
use spider_storage::cache::error::InternalError;
use spider_storage::cache::error::ReportRejection;
use spider_storage::cache::error::StaleStateError;
use spider_storage::db::DbError;
use spider_storage::limits::MAX_DEPTH;
use spider_storage::state::StorageServerError;
use spider_storage::state::create_runtime_with_hooks;
use spider_storage::test_hooks::ArmedHook;
use spider_storage::test_hooks::HookAction;
use spider_storage::test_hooks::HookCount;
use spider_storage::test_hooks::HookFilter;
use spider_storage::test_hooks::HookPoint;
use spider_storage::test_hooks::InjectedFault;
use spider_storage::test_hooks::TestHooks;

use crate::runtime_infra::JobResult;
use crate::runtime_infra::JobShape;
use crate::runtime_infra::Lane;
use crate::runtime_infra::StoppedEnv;
use crate::runtime_infra::TestEnv;
use crate::runtime_infra::assert_job_result;
use crate::runtime_infra::assert_stale;
use crate::runtime_infra::join;
use crate::runtime_infra::reached;
use crate::runtime_infra::task_outputs;
use crate::runtime_infra::value;

const WITH_COMMIT: JobShape = JobShape {
    with_commit: true,
    ..JobShape::ONE_TASK
};

const WITH_CLEANUP: JobShape = JobShape {
    with_cleanup: true,
    ..JobShape::ONE_TASK
};

/// The check of a loaded job tree at a start of the storage service.
#[derive(Debug, PartialEq, Eq)]
struct TreeCheck {
    /// The IDs of the tree's loaded jobs, by ascending ID.
    loaded_job_ids: Vec<JobId>,

    /// The IDs of the jobs that the check failed, by ascending ID.
    failed_job_ids: Vec<JobId>,
}

impl TreeCheck {
    /// # Returns
    ///
    /// The check of a healthy tree that loaded `job_ids` and failed none of them.
    const fn healthy(job_ids: Vec<JobId>) -> Self {
        Self {
            loaded_job_ids: job_ids,
            failed_job_ids: Vec::new(),
        }
    }

    /// # Returns
    ///
    /// The check of a broken tree that loaded and failed `job_ids`.
    fn broken(job_ids: Vec<JobId>) -> Self {
        Self {
            failed_job_ids: job_ids.clone(),
            loaded_job_ids: job_ids,
        }
    }
}

impl TestEnv {
    /// # Returns
    ///
    /// A hook that panics the first committer that hits `point` on a hit that `filter` matches,
    /// which shuts the service down fatally.
    #[must_use]
    fn crash_committer(&self, point: HookPoint, filter: HookFilter) -> ArmedHook {
        self.hooks
            .arm(point, filter, HookAction::Panic, HookCount::Once)
    }

    /// Asserts that `result`, the result of an RPC whose committer `crash` crashed, is
    /// [`InternalError::TreePoisoned`], that `crash` fired once, and that the service has shut down
    /// fatally.
    ///
    /// # Panics
    ///
    /// Panics if the assertion fails.
    fn assert_crashed(&self, crash: &ArmedHook, result: &JobResult, what: &str) {
        assert!(
            matches!(
                result,
                Err(StorageServerError::Cache(CacheError::Internal(
                    InternalError::TreePoisoned
                )))
            ),
            "{what}: the RPC should fail with a poisoned tree, got {result:?}"
        );
        assert_eq!(crash.hits(), 1, "{what}: the crash");
        assert!(
            self.is_fatal(),
            "{what}: the service should shut down fatally"
        );
    }

    /// Runs a new instance of task 0 of `parent_id` to success with one child per shape of
    /// `shapes`.
    ///
    /// # Type Parameters
    ///
    /// * `NUM_CHILDREN` - The number of children.
    ///
    /// # Returns
    ///
    /// The IDs of the registered children, by ascending ID.
    ///
    /// # Panics
    ///
    /// Panics if the number of registered children is not `NUM_CHILDREN`.
    async fn register_child_array<const NUM_CHILDREN: usize>(
        &self,
        parent_id: JobId,
        shapes: &[JobShape; NUM_CHILDREN],
    ) -> [JobId; NUM_CHILDREN] {
        let child_ids = self
            .register_children(parent_id, &value(0xa0, 0), shapes)
            .await;
        <[JobId; NUM_CHILDREN]>::try_from(child_ids).expect("each shape should register one child")
    }

    /// Asserts that the root-only RPCs reject `child_id` as a job that is not a root.
    ///
    /// # Panics
    ///
    /// Panics if an RPC answers otherwise.
    async fn assert_rejected_as_a_child(&self, child_id: JobId) {
        let assert_rejected = |result: Result<(), StorageServerError>, what: &str| {
            assert!(
                matches!(
                    &result,
                    Err(StorageServerError::BadRequest(message))
                        if *message == format!("job {child_id} is not a root job")
                ),
                "{what} of the child {child_id}: got {result:?}"
            );
        };
        assert_rejected(self.service.start_job(child_id).await, "the start");
        assert_rejected(self.cancel(child_id).await.map(|_| ()), "the cancel");
        assert_rejected(
            self.service.get_job_outputs(child_id).await.map(|_| ()),
            "the outputs",
        );
    }

    /// Stops the runtime, sets the state of each row of `forced_states`, and starts a new runtime
    /// that observes the checks of the trees rooted at `root_ids` (see
    /// [`StoppedEnv::start_observing_checks`]).
    ///
    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The restarted environment.
    /// * The check of each tree of `root_ids` that the restart loaded, by root.
    async fn restart_forcing_states(
        self,
        forced_states: &[(JobId, JobState)],
        root_ids: &[JobId],
    ) -> (Self, HashMap<JobId, TreeCheck>) {
        let stopped_env = self.stop().await;
        for (job_id, state) in forced_states {
            stopped_env.set_row_state(*job_id, *state).await;
        }
        stopped_env.start_observing_checks(root_ids).await
    }

    /// Asserts that a start failed the tree rooted at `root_id` as a whole because of `violation`:
    ///
    /// * Each job of `loaded_states` that was [`JobState::Ready`] at the start is
    ///   [`JobState::Cancelled`].
    /// * Each other job of `loaded_states` is [`JobState::Failed`] with the tree's error message.
    /// * No other job of the tree has an error message.
    ///
    /// The tree's error message is `tree invariant violation: {violation}`.
    ///
    /// # Panics
    ///
    /// Panics if the assertion fails.
    async fn assert_tree_failed(
        &self,
        root_id: JobId,
        loaded_states: &[(JobId, JobState)],
        violation: &str,
        what: &str,
    ) {
        let error_message = format!("tree invariant violation: {violation}");
        let mut expected_states = HashMap::new();
        let mut expected_errors = HashMap::new();
        for (job_id, loaded_state) in loaded_states {
            if *loaded_state == JobState::Ready {
                expected_states.insert(*job_id, JobState::Cancelled);
            } else {
                expected_states.insert(*job_id, JobState::Failed);
                expected_errors.insert(*job_id, error_message.clone());
            }
        }
        self.assert_states(&expected_states, &format!("{what}: after the failure"))
            .await;
        assert_eq!(
            self.tree_errors(root_id).await,
            expected_errors,
            "{what}: the error messages"
        );
    }

    /// Restarts the environment, asserts that the restart loads no job, and finishes the restarted
    /// environment.
    ///
    /// # Panics
    ///
    /// Panics if the restart loads a job.
    async fn assert_restart_loads_nothing(self, what: &str) {
        let hooks = TestHooks::default();
        let check_hook = hooks.arm(
            HookPoint::TreeRecoveryBeforeCheck,
            HookFilter::default(),
            HookAction::Observe,
            HookCount::Always,
        );
        let env = self.stop().await.start(hooks).await;
        assert_eq!(
            check_hook.last_context().map(|context| context.job_ids),
            None,
            "{what}: the trees that the last restart loaded"
        );
        env.finish().await;
    }
}

impl StoppedEnv {
    /// Starts a runtime that observes the checks of the trees rooted at `root_ids`.
    ///
    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The started environment.
    /// * The check of each tree of `root_ids` that the start loaded, by root.
    ///
    /// # Panics
    ///
    /// Panics if the start checks a tree more than once, or if a check of a tree doesn't end.
    async fn start_observing_checks(
        self,
        root_ids: &[JobId],
    ) -> (TestEnv, HashMap<JobId, TreeCheck>) {
        let hooks = TestHooks::default();
        let observe = |point: HookPoint, root_id: JobId| {
            hooks.arm(
                point,
                HookFilter::root(root_id),
                HookAction::Observe,
                HookCount::Always,
            )
        };
        let check_hooks: Vec<(JobId, ArmedHook, ArmedHook)> = root_ids
            .iter()
            .map(|root_id| {
                (
                    *root_id,
                    observe(HookPoint::TreeRecoveryBeforeCheck, *root_id),
                    observe(HookPoint::TreeRecoveryAfterCheck, *root_id),
                )
            })
            .collect();
        let env = self.start(hooks).await;
        let mut checks = HashMap::new();
        for (root_id, before_check_hook, after_check_hook) in check_hooks {
            assert!(
                before_check_hook.hits() <= 1,
                "the start should check the tree of {root_id} at most once"
            );
            assert_eq!(
                after_check_hook.hits(),
                before_check_hook.hits(),
                "the check of the tree of {root_id} should end"
            );
            let (Some(before_check), Some(after_check)) = (
                before_check_hook.last_context(),
                after_check_hook.last_context(),
            ) else {
                continue;
            };
            checks.insert(
                root_id,
                TreeCheck {
                    loaded_job_ids: before_check.job_ids,
                    failed_job_ids: after_check.job_ids,
                },
            );
        }
        (env, checks)
    }

    /// Starts a runtime with `hooks` on the database, which must fail to start.
    ///
    /// # Returns
    ///
    /// The error of the start.
    ///
    /// # Panics
    ///
    /// Panics if the start succeeds.
    async fn start_failing(&self, hooks: TestHooks) -> StorageServerError {
        create_runtime_with_hooks(&self.config, hooks)
            .await
            .err()
            .expect("the start should fail")
    }

    /// # Returns
    ///
    /// The state of `job_id`'s row.
    ///
    /// # Panics
    ///
    /// Panics if the query fails.
    async fn row_state(&self, job_id: JobId) -> JobState {
        sqlx::query_scalar::<_, JobState>("SELECT `state` FROM `jobs` WHERE `id` = ?;")
            .bind(job_id)
            .fetch_one(&self.pool)
            .await
            .expect("the row state query should succeed")
    }

    /// Sets the state of `job_id`'s row to `state`, with an end time exactly if `state` is
    /// terminal.
    ///
    /// # Panics
    ///
    /// Panics if the update fails or doesn't change exactly one row.
    async fn set_row_state(&self, job_id: JobId, state: JobState) {
        let result = sqlx::query(
            "UPDATE `jobs` SET `state` = ?, `ended_at` = IF(?, CURRENT_TIMESTAMP, NULL) WHERE \
             `id` = ?;",
        )
        .bind(state)
        .bind(state.is_terminal())
        .bind(job_id)
        .execute(&self.pool)
        .await
        .expect("the row update should succeed");
        assert_eq!(
            result.rows_affected(),
            1,
            "the row of job {job_id} should change"
        );
    }

    /// Sets the parent and the root of `job_id`'s row to `parent_id` and `root_id`.
    ///
    /// # Panics
    ///
    /// Panics if the update fails or doesn't change exactly one row.
    async fn set_row_links(&self, job_id: JobId, parent_id: JobId, root_id: JobId) {
        let result =
            sqlx::query("UPDATE `jobs` SET `parent_id` = ?, `root_id` = ? WHERE `id` = ?;")
                .bind(parent_id)
                .bind(root_id)
                .bind(job_id)
                .execute(&self.pool)
                .await
                .expect("the row update should succeed");
        assert_eq!(
            result.rows_affected(),
            1,
            "the row of job {job_id} should change"
        );
    }

    /// Sets the serialized outputs of `job_id`'s row to `serialized_outputs`.
    ///
    /// # Returns
    ///
    /// The serialized outputs that the row had.
    ///
    /// # Panics
    ///
    /// Panics if a query fails.
    async fn replace_row_outputs(
        &self,
        job_id: JobId,
        serialized_outputs: Option<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        let previous_outputs = sqlx::query_scalar::<_, Option<Vec<u8>>>(
            "SELECT `serialized_job_outputs` FROM `jobs` WHERE `id` = ?;",
        )
        .bind(job_id)
        .fetch_one(&self.pool)
        .await
        .expect("the outputs query should succeed");
        sqlx::query("UPDATE `jobs` SET `serialized_job_outputs` = ? WHERE `id` = ?;")
            .bind(serialized_outputs)
            .bind(job_id)
            .execute(&self.pool)
            .await
            .expect("the outputs update should succeed");
        previous_outputs
    }
}

/// Asserts that `error`, the error of a start, is the injected fault of a crash at `point`.
///
/// # Panics
///
/// Panics if the assertion fails.
fn assert_crashed_at(error: &StorageServerError, point: HookPoint) {
    let expected_message = format!("{:?}", InjectedFault::Crash(point));
    assert!(
        matches!(
            error,
            StorageServerError::Cache(CacheError::Internal(InternalError::InjectedFault(message)))
                if *message == expected_message
        ),
        "the start should crash at {point:?}, got {error:?}"
    );
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_crash_after_a_registration_commits_recovers_the_blocked_parent_and_its_children()
-> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&WITH_COMMIT).await;
    let root_value = value(0x10, 0);
    let task_instance_id = env.create_instance(root_id, TaskId::Index(0)).await;
    let crash = env.crash_committer(
        HookPoint::CommitterRoundAfterDbWrite,
        HookFilter::job(root_id),
    );
    let report = env
        .task_success(
            root_id,
            0,
            task_instance_id,
            &root_value,
            vec![JobShape::ONE_TASK.child(); 3],
        )
        .await;
    env.assert_crashed(&crash, &report, "the registration");
    let child_ids = env.children_of(root_id).await;
    assert_eq!(child_ids.len(), 3);

    let env = env.restart().await;
    let mut expected_states = HashMap::from([(root_id, JobState::BlockingOnChildren)]);
    expected_states.extend(
        child_ids
            .iter()
            .map(|child_id| (*child_id, JobState::Running)),
    );
    env.assert_states(&expected_states, "after the restart")
        .await;
    for child_id in &child_ids {
        env.assert_rejected_as_a_child(*child_id).await;
    }
    let ready_tasks: Vec<(JobId, TaskId)> = child_ids
        .iter()
        .map(|child_id| (*child_id, TaskId::Index(0)))
        .collect();
    env.drain_lane(Lane::Task, &ready_tasks).await;
    env.assert_lanes_empty().await;

    for (index, child_id) in child_ids.iter().enumerate() {
        assert_eq!(
            env.run_task(*child_id, 0, &value(0x20, index)).await,
            JobState::Succeeded
        );
    }
    env.assert_job_state(root_id, JobState::CommitReady).await;
    let (commit_instance_id, outputs) = env.commit_instance(root_id).await;
    assert_eq!(outputs, task_outputs([root_value]));
    assert_eq!(
        env.commit_success(root_id, commit_instance_id).await?,
        JobState::Succeeded
    );
    let expected_rows: HashMap<JobId, JobState> = std::iter::once(root_id)
        .chain(child_ids)
        .map(|job_id| (job_id, JobState::Succeeded))
        .collect();
    env.assert_tree_rows(root_id, &expected_rows, "after the commit")
        .await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_crash_before_a_registration_commits_reruns_the_parent() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&JobShape::ONE_TASK).await;
    let task_instance_id = env.create_instance(root_id, TaskId::Index(0)).await;
    let crash = env.crash_committer(HookPoint::CommitterBeforeReceive, HookFilter::job(root_id));
    let report = env
        .task_success(
            root_id,
            0,
            task_instance_id,
            &value(0x10, 0),
            vec![JobShape::ONE_TASK.child(); 3],
        )
        .await;
    env.assert_crashed(&crash, &report, "the registration");

    let env = env.restart().await;
    assert_eq!(env.children_of(root_id).await, Vec::new());
    env.assert_job_state(root_id, JobState::Running).await;
    env.drain_lane(Lane::Task, &[(root_id, TaskId::Index(0))])
        .await;
    env.assert_lanes_empty().await;

    let child_ids = env
        .register_child_array(root_id, &[JobShape::ONE_TASK; 3])
        .await;
    for (index, child_id) in child_ids.iter().enumerate() {
        assert_eq!(
            env.run_task(*child_id, 0, &value(0x20, index)).await,
            JobState::Succeeded
        );
    }
    let expected_rows: HashMap<JobId, JobState> = std::iter::once(root_id)
        .chain(child_ids)
        .map(|job_id| (job_id, JobState::Succeeded))
        .collect();
    env.assert_tree_rows(root_id, &expected_rows, "after the rerun")
        .await;
    env.assert_job_state(root_id, JobState::Succeeded).await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_crash_in_the_middle_of_a_success_cascade_recovers_what_it_committed()
-> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&WITH_COMMIT).await;
    let [parent_id] = env.register_child_array(root_id, &[WITH_COMMIT]).await;
    let [leaf_id] = env
        .register_child_array(parent_id, &[JobShape::ONE_TASK])
        .await;
    let task_instance_id = env.create_instance(leaf_id, TaskId::Index(0)).await;
    let crash = env.crash_committer(
        HookPoint::CommitterRoundAfterDbWrite,
        HookFilter::job(leaf_id),
    );
    let report = env
        .task_success(leaf_id, 0, task_instance_id, &value(0x30, 0), Vec::new())
        .await;
    env.assert_crashed(&crash, &report, "the leaf's success");

    let env = env.restart().await;
    env.assert_states(
        &HashMap::from([
            (root_id, JobState::BlockingOnChildren),
            (parent_id, JobState::CommitReady),
            (leaf_id, JobState::Succeeded),
        ]),
        "after the restart",
    )
    .await;
    let (parent_commit_instance_id, _) = env.commit_instance(parent_id).await;
    env.assert_lanes_empty().await;
    assert_eq!(
        env.commit_success(parent_id, parent_commit_instance_id)
            .await?,
        JobState::Succeeded
    );
    env.assert_job_state(root_id, JobState::CommitReady).await;
    let (commit_instance_id, _) = env.commit_instance(root_id).await;
    env.assert_lanes_empty().await;
    assert_eq!(
        env.commit_success(root_id, commit_instance_id).await?,
        JobState::Succeeded
    );
    env.assert_quiescent(root_id).await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_crash_after_a_cancel_commits_recovers_only_the_cleanups() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&WITH_CLEANUP).await;
    let [parent_id, commit_ready_id] = env
        .register_child_array(
            root_id,
            &[
                WITH_CLEANUP,
                JobShape {
                    with_commit: true,
                    ..WITH_CLEANUP
                },
            ],
        )
        .await;
    let [leaf_id] = env.register_child_array(parent_id, &[WITH_CLEANUP]).await;
    assert_eq!(
        env.run_task(commit_ready_id, 0, &value(0x40, 0)).await,
        JobState::CommitReady
    );
    let crash = env.crash_committer(
        HookPoint::CommitterRoundAfterDbWrite,
        HookFilter::job(root_id),
    );
    let cancel = env.cancel(root_id).await;
    env.assert_crashed(&crash, &cancel, "the cancel");

    let env = env.restart().await;
    let job_ids = [root_id, parent_id, commit_ready_id, leaf_id];
    env.assert_states(
        &job_ids
            .into_iter()
            .map(|job_id| (job_id, JobState::CleanupReady))
            .collect(),
        "after the restart",
    )
    .await;
    env.run_cleanups(&job_ids).await;
    env.assert_lanes_empty().await;
    env.assert_states(
        &job_ids
            .into_iter()
            .map(|job_id| (job_id, JobState::Cancelled))
            .collect(),
        "after the cleanups",
    )
    .await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_restart_recovers_the_cleanups_of_a_cancelled_root() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&WITH_CLEANUP).await;
    let child_ids = env.register_child_array(root_id, &[WITH_CLEANUP; 2]).await;
    assert_job_result(
        &env.cancel(root_id).await,
        JobState::CleanupReady,
        "the cancel",
    );
    let cleanup_tasks: Vec<(JobId, TaskId)> = std::iter::once(root_id)
        .chain(child_ids)
        .map(|job_id| (job_id, TaskId::Cleanup))
        .collect();
    env.drain_lane(Lane::Cleanup, &cleanup_tasks).await;
    let task_instance_id = env.create_instance(root_id, TaskId::Cleanup).await;
    assert_eq!(
        env.cleanup_success(root_id, task_instance_id).await?,
        JobState::Cancelled
    );

    let env = env.restart().await;
    let mut expected_states = HashMap::from([(root_id, JobState::Cancelled)]);
    expected_states.extend(
        child_ids
            .iter()
            .map(|child_id| (*child_id, JobState::CleanupReady)),
    );
    env.assert_states(&expected_states, "after the restart")
        .await;
    env.run_cleanups(&child_ids).await;
    env.assert_lanes_empty().await;
    env.assert_states(
        &child_ids
            .into_iter()
            .map(|child_id| (child_id, JobState::Cancelled))
            .collect(),
        "after the cleanups",
    )
    .await;
    env.assert_quiescent(root_id).await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_recovered_job_keeps_its_depth() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&JobShape::ONE_TASK).await;
    let mut job_id = root_id;
    for _ in 1..MAX_DEPTH {
        [job_id] = env
            .register_child_array(job_id, &[JobShape::ONE_TASK])
            .await;
    }

    let env = env.restart().await;
    env.drain_lane(Lane::Task, &[(job_id, TaskId::Index(0))])
        .await;
    env.assert_lanes_empty().await;
    let [deepest_id] = env
        .register_child_array(job_id, &[JobShape::ONE_TASK])
        .await;
    let task_instance_id = env.create_instance(deepest_id, TaskId::Index(0)).await;
    assert_eq!(
        env.task_success(
            deepest_id,
            0,
            task_instance_id,
            &value(0x50, 0),
            vec![JobShape::ONE_TASK.child()]
        )
        .await?,
        JobState::Failed
    );
    assert_eq!(
        env.service.get_job_error(deepest_id).await?,
        ReportRejection::TooDeep {
            depth: MAX_DEPTH + 1,
            limit: MAX_DEPTH,
        }
        .to_string()
    );
    assert_eq!(env.children_of(deepest_id).await, Vec::new());
    env.assert_quiescent(root_id).await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn root_rpcs_after_a_restart_reach_the_recovered_root() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&WITH_CLEANUP).await;
    let child_ids = env.register_child_array(root_id, &[WITH_CLEANUP; 2]).await;

    let env = env.restart().await;
    assert_stale(
        &env.service.start_job(root_id).await,
        &StaleStateError::JobAlreadyStarted,
        "the start of the recovered root",
    );
    assert_job_result(
        &env.cancel(root_id).await,
        JobState::CleanupReady,
        "the cancel of the recovered root",
    );
    let job_ids = [root_id, child_ids[0], child_ids[1]];
    env.assert_states(
        &job_ids
            .into_iter()
            .map(|job_id| (job_id, JobState::CleanupReady))
            .collect(),
        "after the cancel",
    )
    .await;
    env.run_cleanups(&job_ids).await;
    env.assert_quiescent(root_id).await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_restart_recovers_each_live_tree_with_its_own_committer() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let first_root_id = env.start_root(&JobShape::ONE_TASK).await;
    let second_root_id = env.start_root(&WITH_COMMIT).await;
    let first_child_ids = env
        .register_child_array(first_root_id, &[JobShape::ONE_TASK; 2])
        .await;
    let second_child_ids = env
        .register_child_array(second_root_id, &[JobShape::ONE_TASK; 2])
        .await;

    let env = env.restart().await;
    let child_ids: Vec<JobId> = first_child_ids
        .into_iter()
        .chain(second_child_ids)
        .collect();
    let mut expected_states = HashMap::from([
        (first_root_id, JobState::BlockingOnChildren),
        (second_root_id, JobState::BlockingOnChildren),
    ]);
    expected_states.extend(
        child_ids
            .iter()
            .map(|child_id| (*child_id, JobState::Running)),
    );
    env.assert_states(&expected_states, "after the restart")
        .await;
    let ready_tasks: Vec<(JobId, TaskId)> = child_ids
        .iter()
        .map(|child_id| (*child_id, TaskId::Index(0)))
        .collect();
    env.drain_lane(Lane::Task, &ready_tasks).await;
    env.assert_lanes_empty().await;

    let [held_child_id, first_peer_id] = first_child_ids;
    let held_round = env.pause(
        HookPoint::CommitterRoundAfterDbWrite,
        HookFilter::job(held_child_id),
    );
    let task_instance_id = env.create_instance(held_child_id, TaskId::Index(0)).await;
    let held_report_join_handle = tokio::spawn(env.task_success(
        held_child_id,
        0,
        task_instance_id,
        &value(0x70, 0),
        Vec::new(),
    ));
    reached(&held_round, 1).await;

    for (index, child_id) in second_child_ids.iter().enumerate() {
        assert_eq!(
            env.run_task(*child_id, 0, &value(0x60, index)).await,
            JobState::Succeeded
        );
    }
    env.assert_job_state(second_root_id, JobState::CommitReady)
        .await;
    let (commit_instance_id, _) = env.commit_instance(second_root_id).await;
    assert_eq!(
        env.commit_success(second_root_id, commit_instance_id)
            .await?,
        JobState::Succeeded
    );
    env.assert_quiescent(second_root_id).await;
    assert!(
        !held_report_join_handle.is_finished(),
        "the report of the first tree should still be held"
    );
    env.assert_job_state(first_root_id, JobState::BlockingOnChildren)
        .await;

    held_round.release();
    assert_job_result(
        &join(held_report_join_handle).await,
        JobState::Succeeded,
        "the held report",
    );
    assert_eq!(
        env.run_task(first_peer_id, 0, &value(0x70, 1)).await,
        JobState::Succeeded
    );
    env.assert_job_state(first_root_id, JobState::Succeeded)
        .await;
    env.assert_lanes_empty().await;
    env.assert_quiescent(first_root_id).await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_with_an_orphan() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [parent_id, sibling_id] = env
        .register_child_array(root_id, &[JobShape::ONE_TASK; 2])
        .await;
    let [orphan_id] = env.register_child_array(parent_id, &[WITH_CLEANUP]).await;

    let (env, checks) = env
        .restart_forcing_states(&[(parent_id, JobState::Succeeded)], &[root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([(
            root_id,
            TreeCheck::broken(vec![root_id, sibling_id, orphan_id])
        )])
    );
    env.assert_tree_failed(
        root_id,
        &[
            (root_id, JobState::BlockingOnChildren),
            (sibling_id, JobState::Running),
            (orphan_id, JobState::Running),
        ],
        &format!(
            "I3: the active job {orphan_id} has a parent {parent_id} that does not block on its \
             children"
        ),
        "an orphan",
    )
    .await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("an orphan").await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_with_a_stuck_parent() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&WITH_COMMIT).await;
    let [parent_id] = env.register_child_array(root_id, &[WITH_COMMIT]).await;
    let [leaf_id] = env
        .register_child_array(parent_id, &[JobShape::ONE_TASK])
        .await;

    let (env, checks) = env
        .restart_forcing_states(&[(leaf_id, JobState::Succeeded)], &[root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([(root_id, TreeCheck::broken(vec![root_id, parent_id]))])
    );
    env.assert_tree_failed(
        root_id,
        &[
            (root_id, JobState::BlockingOnChildren),
            (parent_id, JobState::BlockingOnChildren),
        ],
        &format!("I2: the job {parent_id} blocks on its children without an active child"),
        "a stuck parent",
    )
    .await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("a stuck parent").await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_whose_blocked_parent_has_a_failed_child() -> anyhow::Result<()> {
    for forced_child_state in [JobState::Failed, JobState::Cancelled] {
        let what = format!("the forced child state: {forced_child_state:?}");
        let env = TestEnv::start().await;
        let root_id = env.start_root(&JobShape::ONE_TASK).await;
        let [failed_id, running_id] = env
            .register_child_array(root_id, &[JobShape::ONE_TASK, WITH_CLEANUP])
            .await;

        let (env, checks) = env
            .restart_forcing_states(&[(failed_id, forced_child_state)], &[root_id])
            .await;
        assert_eq!(
            checks,
            HashMap::from([(root_id, TreeCheck::broken(vec![root_id, running_id]))]),
            "{what}"
        );
        env.assert_tree_failed(
            root_id,
            &[
                (root_id, JobState::BlockingOnChildren),
                (running_id, JobState::Running),
            ],
            &format!(
                "I2: the job {root_id} blocks on its children with a failed or cancelled child"
            ),
            &what,
        )
        .await;
        env.assert_lanes_empty().await;
        env.assert_restart_loads_nothing(&what).await;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_with_a_cleanup_ready_child_of_a_blocked_parent() -> anyhow::Result<()>
{
    let env = TestEnv::start().await;
    let root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [cleanup_ready_id, running_id] = env
        .register_child_array(root_id, &[WITH_CLEANUP, JobShape::ONE_TASK])
        .await;

    let (env, checks) = env
        .restart_forcing_states(&[(cleanup_ready_id, JobState::CleanupReady)], &[root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([(
            root_id,
            TreeCheck::broken(vec![root_id, cleanup_ready_id, running_id])
        )])
    );
    env.assert_tree_failed(
        root_id,
        &[
            (root_id, JobState::BlockingOnChildren),
            (cleanup_ready_id, JobState::CleanupReady),
            (running_id, JobState::Running),
        ],
        &format!(
            "I2: the job {cleanup_ready_id} is cleanup-ready while its parent blocks on its \
             children"
        ),
        "a cleanup-ready child",
    )
    .await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("a cleanup-ready child")
        .await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_with_a_commit_ready_job_whose_child_has_not_succeeded()
-> anyhow::Result<()> {
    for forced_child_state in [None, Some(JobState::Failed), Some(JobState::Cancelled)] {
        let what = format!("the forced child state: {forced_child_state:?}");
        let env = TestEnv::start().await;
        let root_id = env.start_root(&JobShape::ONE_TASK).await;
        let [parent_id] = env.register_child_array(root_id, &[WITH_COMMIT]).await;
        let [child_id] = env
            .register_child_array(parent_id, &[JobShape::ONE_TASK])
            .await;

        let mut forced_states = vec![(parent_id, JobState::CommitReady)];
        forced_states.extend(forced_child_state.map(|state| (child_id, state)));
        let (env, checks) = env.restart_forcing_states(&forced_states, &[root_id]).await;
        let mut loaded_states = vec![
            (root_id, JobState::BlockingOnChildren),
            (parent_id, JobState::CommitReady),
        ];
        if forced_child_state.is_none() {
            loaded_states.push((child_id, JobState::Running));
        }
        let loaded_job_ids: Vec<JobId> = loaded_states.iter().map(|(job_id, _)| *job_id).collect();
        assert_eq!(
            checks,
            HashMap::from([(root_id, TreeCheck::broken(loaded_job_ids))]),
            "{what}"
        );
        env.assert_tree_failed(
            root_id,
            &loaded_states,
            &format!("I2: the commit-ready job {parent_id} has a child that has not succeeded"),
            &what,
        )
        .await;
        env.assert_lanes_empty().await;
        env.assert_restart_loads_nothing(&what).await;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_with_a_bad_parent_link() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [moved_id, new_parent_id] = env
        .register_child_array(root_id, &[JobShape::ONE_TASK; 2])
        .await;
    let [grandchild_id] = env
        .register_child_array(new_parent_id, &[JobShape::ONE_TASK])
        .await;
    let stopped_env = env.stop().await;
    stopped_env
        .set_row_links(moved_id, new_parent_id, root_id)
        .await;

    let (env, checks) = stopped_env.start_observing_checks(&[root_id]).await;
    assert_eq!(
        checks,
        HashMap::from([(
            root_id,
            TreeCheck::broken(vec![root_id, moved_id, new_parent_id, grandchild_id])
        )])
    );
    env.assert_tree_failed(
        root_id,
        &[
            (root_id, JobState::BlockingOnChildren),
            (moved_id, JobState::Running),
            (new_parent_id, JobState::BlockingOnChildren),
            (grandchild_id, JobState::Running),
        ],
        &format!("I1: the job {moved_id} has an ID not above its parent {new_parent_id}'s"),
        "a bad parent link",
    )
    .await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("a bad parent link").await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_both_trees_that_a_misplaced_row_splits() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [misplaced_id, child_id] = env
        .register_child_array(root_id, &[JobShape::ONE_TASK; 2])
        .await;
    let other_root_id = env.start_root(&JobShape::ONE_TASK).await;
    let stopped_env = env.stop().await;
    stopped_env
        .set_row_links(misplaced_id, root_id, other_root_id)
        .await;

    let (env, checks) = stopped_env
        .start_observing_checks(&[root_id, other_root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([
            (root_id, TreeCheck::broken(vec![root_id, child_id])),
            (
                other_root_id,
                TreeCheck::broken(vec![misplaced_id, other_root_id])
            ),
        ])
    );
    let violation =
        format!("I1: the root of the job {misplaced_id} disagrees with its parent chain");
    env.assert_tree_failed(
        root_id,
        &[
            (root_id, JobState::BlockingOnChildren),
            (child_id, JobState::Running),
        ],
        &violation,
        "the tree of the misplaced row's parent",
    )
    .await;
    env.assert_tree_failed(
        other_root_id,
        &[
            (misplaced_id, JobState::Running),
            (other_root_id, JobState::Running),
        ],
        &violation,
        "the tree of the misplaced row's root",
    )
    .await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("a misplaced row").await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_whose_ready_or_running_root_has_child_rows() -> anyhow::Result<()> {
    for forced_root_state in [JobState::Ready, JobState::Running] {
        let what = format!("the forced root state: {forced_root_state:?}");
        let env = TestEnv::start().await;
        let root_id = env.start_root(&JobShape::ONE_TASK).await;
        let [child_id] = env
            .register_child_array(root_id, &[JobShape::ONE_TASK])
            .await;

        let (env, checks) = env
            .restart_forcing_states(&[(root_id, forced_root_state)], &[root_id])
            .await;
        assert_eq!(
            checks,
            HashMap::from([(root_id, TreeCheck::broken(vec![root_id, child_id]))]),
            "{what}"
        );
        env.assert_tree_failed(
            root_id,
            &[(root_id, forced_root_state), (child_id, JobState::Running)],
            &format!("I1: the job {root_id} has child rows without having registered children"),
            &what,
        )
        .await;
        env.assert_lanes_empty().await;
        env.assert_restart_loads_nothing(&what).await;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_with_a_ready_child() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [ready_id, running_id] = env
        .register_child_array(root_id, &[JobShape::ONE_TASK; 2])
        .await;

    let (env, checks) = env
        .restart_forcing_states(&[(ready_id, JobState::Ready)], &[root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([(
            root_id,
            TreeCheck::broken(vec![root_id, ready_id, running_id])
        )])
    );
    env.assert_tree_failed(
        root_id,
        &[
            (root_id, JobState::BlockingOnChildren),
            (ready_id, JobState::Ready),
            (running_id, JobState::Running),
        ],
        &format!("I1: the non-root job {ready_id} is ready"),
        "a ready child",
    )
    .await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("a ready child").await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn startup_fails_a_tree_with_an_active_job_under_a_cleanup_ready_root() -> anyhow::Result<()>
{
    let env = TestEnv::start().await;
    let root_id = env.start_root(&WITH_CLEANUP).await;
    let [child_id] = env
        .register_child_array(root_id, &[JobShape::ONE_TASK])
        .await;

    let (env, checks) = env
        .restart_forcing_states(&[(root_id, JobState::CleanupReady)], &[root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([(root_id, TreeCheck::broken(vec![root_id, child_id]))])
    );
    env.assert_tree_failed(
        root_id,
        &[
            (root_id, JobState::CleanupReady),
            (child_id, JobState::Running),
        ],
        &format!("I4: the job {child_id} is abortable while its root is cleanup-ready or terminal"),
        "an active job under a cleanup-ready root",
    )
    .await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("an active job under a cleanup-ready root")
        .await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_healthy_tree_keeps_running_next_to_a_broken_one() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let broken_root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [succeeded_id] = env
        .register_child_array(broken_root_id, &[JobShape::ONE_TASK])
        .await;
    let healthy_root_id = env.start_root(&WITH_COMMIT).await;
    let child_ids = env
        .register_child_array(healthy_root_id, &[JobShape::ONE_TASK; 2])
        .await;

    let (env, checks) = env
        .restart_forcing_states(
            &[(succeeded_id, JobState::Succeeded)],
            &[broken_root_id, healthy_root_id],
        )
        .await;
    assert_eq!(
        checks,
        HashMap::from([
            (broken_root_id, TreeCheck::broken(vec![broken_root_id])),
            (
                healthy_root_id,
                TreeCheck::healthy(vec![healthy_root_id, child_ids[0], child_ids[1]])
            ),
        ])
    );
    env.assert_tree_failed(
        broken_root_id,
        &[(broken_root_id, JobState::BlockingOnChildren)],
        &format!("I2: the job {broken_root_id} blocks on its children without an active child"),
        "the broken tree",
    )
    .await;
    env.assert_states(
        &HashMap::from([
            (healthy_root_id, JobState::BlockingOnChildren),
            (child_ids[0], JobState::Running),
            (child_ids[1], JobState::Running),
        ]),
        "the healthy tree after the restart",
    )
    .await;
    let ready_tasks: Vec<(JobId, TaskId)> = child_ids
        .iter()
        .map(|child_id| (*child_id, TaskId::Index(0)))
        .collect();
    env.drain_lane(Lane::Task, &ready_tasks).await;
    env.assert_lanes_empty().await;

    for (index, child_id) in child_ids.iter().enumerate() {
        assert_eq!(
            env.run_task(*child_id, 0, &value(0x80, index)).await,
            JobState::Succeeded
        );
    }
    env.assert_job_state(healthy_root_id, JobState::CommitReady)
        .await;
    let (commit_instance_id, _) = env.commit_instance(healthy_root_id).await;
    assert_eq!(
        env.commit_success(healthy_root_id, commit_instance_id)
            .await?,
        JobState::Succeeded
    );
    env.assert_quiescent(healthy_root_id).await;
    env.assert_lanes_empty().await;
    env.assert_restart_loads_nothing("a healthy tree next to a broken one")
        .await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_crash_during_the_check_of_a_tree_leaves_it_failed_once() -> anyhow::Result<()> {
    for (point, is_failure_written_before_the_crash) in [
        (HookPoint::TreeRecoveryBeforeCheck, false),
        (HookPoint::TreeRecoveryAfterCheck, true),
    ] {
        let what = format!("a crash at {point:?}");
        let env = TestEnv::start().await;
        let root_id = env.start_root(&JobShape::ONE_TASK).await;
        let child_ids = env
            .register_child_array(root_id, &[JobShape::ONE_TASK; 2])
            .await;
        let stopped_env = env.stop().await;
        for child_id in child_ids {
            stopped_env
                .set_row_state(child_id, JobState::Succeeded)
                .await;
        }
        let crashing_hooks = TestHooks::default();
        let crash = crashing_hooks.arm(
            point,
            HookFilter::root(root_id),
            HookAction::Crash,
            HookCount::Once,
        );
        let error = stopped_env.start_failing(crashing_hooks).await;
        assert_crashed_at(&error, point);
        assert_eq!(crash.hits(), 1, "{what}");
        let (expected_root_state, expected_checks) = if is_failure_written_before_the_crash {
            (JobState::Failed, HashMap::new())
        } else {
            (
                JobState::BlockingOnChildren,
                HashMap::from([(root_id, TreeCheck::broken(vec![root_id]))]),
            )
        };
        assert_eq!(
            stopped_env.row_state(root_id).await,
            expected_root_state,
            "{what}: after the crash"
        );

        let (env, checks) = stopped_env.start_observing_checks(&[root_id]).await;
        assert_eq!(checks, expected_checks, "{what}: the next start");
        env.assert_tree_failed(
            root_id,
            &[(root_id, JobState::BlockingOnChildren)],
            &format!("I2: the job {root_id} blocks on its children without an active child"),
            &what,
        )
        .await;
        env.assert_restart_loads_nothing(&what).await;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_crash_in_the_recovery_of_one_tree_keeps_the_failure_written_for_another()
-> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let broken_root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [succeeded_id] = env
        .register_child_array(broken_root_id, &[JobShape::ONE_TASK])
        .await;
    let healthy_root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [running_id] = env
        .register_child_array(healthy_root_id, &[JobShape::ONE_TASK])
        .await;
    let stopped_env = env.stop().await;
    stopped_env
        .set_row_state(succeeded_id, JobState::Succeeded)
        .await;

    let crashing_hooks = TestHooks::default();
    let broken_check_hook = crashing_hooks.arm(
        HookPoint::TreeRecoveryAfterCheck,
        HookFilter::root(broken_root_id),
        HookAction::Observe,
        HookCount::Always,
    );
    let pause = crashing_hooks.arm(
        HookPoint::TreeRecoveryBeforeCheck,
        HookFilter::root(healthy_root_id),
        HookAction::Pause,
        HookCount::Once,
    );
    let crash = crashing_hooks.arm(
        HookPoint::TreeRecoveryAfterCheck,
        HookFilter::root(healthy_root_id),
        HookAction::Crash,
        HookCount::Once,
    );
    let (error, ()) = tokio::join!(stopped_env.start_failing(crashing_hooks), async {
        reached(&broken_check_hook, 1).await;
        reached(&pause, 1).await;
        pause.release();
    });
    assert_crashed_at(&error, HookPoint::TreeRecoveryAfterCheck);
    assert_eq!(crash.hits(), 1, "the crash");
    assert_eq!(
        broken_check_hook
            .last_context()
            .map(|context| context.job_ids),
        Some(vec![broken_root_id]),
        "the failed jobs of the broken tree"
    );

    let (env, checks) = stopped_env
        .start_observing_checks(&[broken_root_id, healthy_root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([(
            healthy_root_id,
            TreeCheck::healthy(vec![healthy_root_id, running_id])
        )]),
        "the next start"
    );
    env.assert_tree_failed(
        broken_root_id,
        &[(broken_root_id, JobState::BlockingOnChildren)],
        &format!("I2: the job {broken_root_id} blocks on its children without an active child"),
        "the broken tree",
    )
    .await;
    env.drain_lane(Lane::Task, &[(running_id, TaskId::Index(0))])
        .await;
    assert_eq!(
        env.run_task(running_id, 0, &value(0x90, 0)).await,
        JobState::Succeeded
    );
    env.assert_job_state(healthy_root_id, JobState::Succeeded)
        .await;
    env.assert_lanes_empty().await;
    env.finish().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_corrupted_row_fails_every_startup_before_any_tree_is_checked() -> anyhow::Result<()> {
    let env = TestEnv::start().await;
    let broken_root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [succeeded_id] = env
        .register_child_array(broken_root_id, &[JobShape::ONE_TASK])
        .await;
    let corrupted_root_id = env.start_root(&JobShape::ONE_TASK).await;
    let [running_id] = env
        .register_child_array(corrupted_root_id, &[JobShape::ONE_TASK])
        .await;
    let stopped_env = env.stop().await;
    stopped_env
        .set_row_state(succeeded_id, JobState::Succeeded)
        .await;
    let outputs = stopped_env
        .replace_row_outputs(corrupted_root_id, None)
        .await;

    let expected_message =
        format!("job `{corrupted_root_id}` blocks on its children without outputs");
    for start in ["the first start", "the second start"] {
        let hooks = TestHooks::default();
        let check_hook = hooks.arm(
            HookPoint::TreeRecoveryBeforeCheck,
            HookFilter::default(),
            HookAction::Observe,
            HookCount::Always,
        );
        let error = stopped_env.start_failing(hooks).await;
        assert!(
            matches!(
                &error,
                StorageServerError::Db(DbError::CorruptedDbState(message))
                    if *message == expected_message
            ),
            "{start}: the start should fail on the corrupted row, got {error:?}"
        );
        assert_eq!(check_hook.hits(), 0, "{start}: the checked trees");
        assert_eq!(
            stopped_env.row_state(broken_root_id).await,
            JobState::BlockingOnChildren,
            "{start}: the broken tree should not fail"
        );
    }

    assert_eq!(
        stopped_env
            .replace_row_outputs(corrupted_root_id, outputs)
            .await,
        None
    );
    let (env, checks) = stopped_env
        .start_observing_checks(&[broken_root_id, corrupted_root_id])
        .await;
    assert_eq!(
        checks,
        HashMap::from([
            (broken_root_id, TreeCheck::broken(vec![broken_root_id])),
            (
                corrupted_root_id,
                TreeCheck::healthy(vec![corrupted_root_id, running_id])
            ),
        ]),
        "the start after the fix"
    );
    env.assert_tree_failed(
        broken_root_id,
        &[(broken_root_id, JobState::BlockingOnChildren)],
        &format!("I2: the job {broken_root_id} blocks on its children without an active child"),
        "the broken tree",
    )
    .await;
    env.drain_lane(Lane::Task, &[(running_id, TaskId::Index(0))])
        .await;
    assert_eq!(
        env.run_task(running_id, 0, &value(0xa0, 0)).await,
        JobState::Succeeded
    );
    env.assert_job_state(corrupted_root_id, JobState::Succeeded)
        .await;
    env.assert_lanes_empty().await;
    env.finish().await;
    Ok(())
}
