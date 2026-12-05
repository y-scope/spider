//! The recovery of job trees through restarts of the storage service on `MariaDB`.

use std::collections::HashMap;

use spider_core::job::JobState;
use spider_core::types::id::JobId;
use spider_core::types::id::TaskId;
use spider_storage::cache::error::CacheError;
use spider_storage::cache::error::InternalError;
use spider_storage::cache::error::ReportRejection;
use spider_storage::cache::error::StaleStateError;
use spider_storage::limits::MAX_DEPTH;
use spider_storage::state::StorageServerError;
use spider_storage::test_hooks::ArmedHook;
use spider_storage::test_hooks::HookAction;
use spider_storage::test_hooks::HookCount;
use spider_storage::test_hooks::HookFilter;
use spider_storage::test_hooks::HookPoint;

use crate::runtime_infra::JobResult;
use crate::runtime_infra::JobShape;
use crate::runtime_infra::Lane;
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
