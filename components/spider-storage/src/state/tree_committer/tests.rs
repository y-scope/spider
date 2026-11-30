//! Unit tests for the tree committer's loop, its pending queue and its context guard.

use std::time::Duration;

use spider_core::job::JobState;
use spider_core::types::id::ExecutionManagerId;
use spider_core::types::id::TaskId;

use super::*;
use crate::cache::error::InternalError;
use crate::cache::error::StaleStateError;
use crate::cache::task::PreparedChild;
use crate::cache::tree::Lane;
use crate::cache::tree::TreeControlBlock;
use crate::cache::tree::TreeEvent;
use crate::db::DbError;
use crate::inbound_queue::CleanupTaskMarker;
use crate::inbound_queue::InboundQueueEntry;
use crate::inbound_queue::create_inbound_queue;
use crate::job_submission::CompressedJobSubmission;
use crate::job_submission::compress_job_inputs;
use crate::job_submission::compress_task_graph;
use crate::limits::MAX_JOB_CHILDREN_DECOMPRESSED_SIZE;
use crate::state::test_utils::MOCK_FIRST_JOB_ID;
use crate::state::test_utils::MockInboundQueueSender;
use crate::state::test_utils::create_test_checked_success_report;
use crate::state::test_utils::create_test_child_submissions;
use crate::state::test_utils::create_test_prepared_child;
use crate::state::test_utils::create_test_prepared_children;
use crate::state::test_utils::create_test_task_graph_input;
use crate::state::test_utils::create_test_task_graph_with_termination_tasks;
use crate::state::tree_committer::test_utils::ROOT_ID;
use crate::state::tree_committer::test_utils::TIMEOUT;
use crate::state::tree_committer::test_utils::TestTree;
use crate::state::tree_committer::test_utils::payload_rejected;
use crate::state::tree_committer::test_utils::pending;
use crate::state::tree_committer::test_utils::registration;
use crate::state::tree_committer::test_utils::reply;
use crate::state::tree_committer::test_utils::start;
use crate::state::tree_committer::test_utils::termination_task;

#[tokio::test]
async fn an_idle_committer_exits_when_the_service_shuts_down() {
    let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
    tokio::task::yield_now().await;

    tree.shutdown_handle.shut_down_gracefully();
    tree.wait_for_exit().await;
    assert!(!tree.shutdown_handle.is_fatal());
}

#[tokio::test]
async fn an_error_in_a_round_poisons_the_service_and_wakes_every_waiter_with_tree_poisoned() {
    let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
    tree.db.states.remove(&ROOT_ID);

    let start = tree.submit(start());
    let cancel = tree.submit(TreeEventKind::CancelRoot);
    for reply in [reply(start).await, reply(cancel).await] {
        assert!(
            matches!(
                reply,
                Err(CacheError::Internal(InternalError::TreePoisoned))
            ),
            "an event of a failed committer gave {reply:?}"
        );
    }
    tree.wait_for_exit().await;
    assert!(tree.shutdown_handle.is_fatal());
}

#[tokio::test]
async fn a_fast_forward_event_is_planned_before_an_earlier_regular_event() {
    let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;

    let start = tree.submit(start());
    let cancel = tree.submit(TreeEventKind::CancelRoot);
    let cancel = reply(cancel).await;
    assert!(
        matches!(cancel, Ok(TreeEventOutcome::Applied(JobState::Cancelled))),
        "a cancel gave {cancel:?}"
    );
    let start = reply(start).await;
    assert!(
        matches!(
            start,
            Ok(TreeEventOutcome::Stale(StaleStateError::JobAlreadyStarted))
        ),
        "a start submitted before the cancel gave {start:?}"
    );
}

#[tokio::test]
async fn a_registration_blocks_the_parent_and_publishes_its_childrens_ready_tasks()
-> anyhow::Result<()> {
    const NUM_CHILDREN: usize = 3;
    let (inbound_queue_sender, inbound_queue_receiver) = create_inbound_queue();
    let tree = TestTree::spawn(false, false, inbound_queue_sender).await;
    reply(tree.submit(start())).await?;
    inbound_queue_receiver.recv_tasks(1, TIMEOUT).await?;

    let children = create_test_prepared_children(u8::try_from(NUM_CHILDREN)?).await;
    let registration = reply(tree.submit(registration(children))).await;
    assert!(
        matches!(
            registration,
            Ok(TreeEventOutcome::Applied(JobState::BlockingOnChildren))
        ),
        "a registration gave {registration:?}"
    );
    assert_eq!(
        tree.db.states.get(&ROOT_ID).map(|state| *state),
        Some(JobState::BlockingOnChildren)
    );
    assert_eq!(
        tree.db.outputs.get(&ROOT_ID).map(|outputs| outputs.clone()),
        Some(vec![vec![1]])
    );
    assert_eq!(tree.jcb.state().await, JobState::BlockingOnChildren);

    let mut child_ids: Vec<JobId> = tree.db.parents.iter().map(|entry| *entry.key()).collect();
    child_ids.sort_unstable_by_key(JobId::get);
    assert_eq!(
        child_ids,
        (MOCK_FIRST_JOB_ID..)
            .take(NUM_CHILDREN)
            .map(JobId::from)
            .collect::<Vec<_>>()
    );
    for child_id in &child_ids {
        tree.assert_running_child(*child_id, ROOT_ID, 1).await;
    }
    assert_eq!(
        inbound_queue_receiver
            .recv_tasks(NUM_CHILDREN, TIMEOUT)
            .await?,
        child_ids
            .iter()
            .map(|child_id| InboundQueueEntry {
                resource_group_id: tree.owner_id,
                job_id: *child_id,
                task_kind: 0,
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(
        inbound_queue_receiver.recv_tasks(1, Duration::ZERO).await?,
        []
    );

    tree.shutdown_handle.shut_down_gracefully();
    tree.wait_for_exit().await;
    assert!(!tree.shutdown_handle.is_fatal());
    Ok(())
}

#[tokio::test]
async fn the_last_reporter_registers_the_children_that_its_jobs_tasks_prepared()
-> anyhow::Result<()> {
    let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
    tree.jcb.start().await?;
    let execution_context = tree
        .jcb
        .create_task_instance(TaskId::Index(0), ExecutionManagerId::random())
        .await?;

    let state = tree
        .jcb
        .succeed_task_instance(
            execution_context.task_instance_id,
            0,
            create_test_checked_success_report(vec![vec![1]], create_test_child_submissions(2)),
        )
        .await?;
    assert_eq!(state, JobState::BlockingOnChildren);
    assert_eq!(tree.db.parents.len(), 2);

    tree.shutdown_handle.shut_down_gracefully();
    tree.wait_for_exit().await;
    assert!(!tree.shutdown_handle.is_fatal());
    Ok(())
}

#[tokio::test]
async fn a_registration_blocks_the_parent_until_every_child_succeeds() -> anyhow::Result<()> {
    let root_outputs = vec![vec![1]];
    let mut tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
    tree.jcb.start().await?;
    let execution_context = tree
        .jcb
        .create_task_instance(TaskId::Index(0), ExecutionManagerId::random())
        .await?;
    let state = tree
        .jcb
        .succeed_task_instance(
            execution_context.task_instance_id,
            0,
            create_test_checked_success_report(
                root_outputs.clone(),
                create_test_child_submissions(2),
            ),
        )
        .await?;
    assert_eq!(state, JobState::BlockingOnChildren);
    let mut child_ids: Vec<JobId> = tree.db.parents.iter().map(|entry| *entry.key()).collect();
    child_ids.sort_unstable_by_key(JobId::get);

    for (index, child_id) in child_ids.iter().enumerate() {
        let child = tree
            .job_cache
            .get(*child_id)
            .await
            .expect("a registered child should be cached");
        let execution_context = child
            .create_task_instance(TaskId::Index(0), ExecutionManagerId::random())
            .await?;
        let state = child
            .succeed_task_instance(
                execution_context.task_instance_id,
                0,
                create_test_checked_success_report(vec![vec![2]], Vec::new()),
            )
            .await?;
        assert_eq!(state, JobState::Succeeded);
        let expected_root_state = if index + 1 < child_ids.len() {
            JobState::BlockingOnChildren
        } else {
            JobState::Succeeded
        };
        assert_eq!(tree.jcb.state().await, expected_root_state);
        assert_eq!(
            tree.db.states.get(&ROOT_ID).map(|state| *state),
            Some(expected_root_state)
        );
    }
    assert_eq!(
        tree.receive_terminated_job_ids(),
        child_ids
            .iter()
            .copied()
            .chain([ROOT_ID])
            .collect::<Vec<_>>()
    );
    assert_eq!(
        tree.db.outputs.get(&ROOT_ID).map(|outputs| outputs.clone()),
        Some(root_outputs)
    );
    tree.wait_for_exit().await;
    assert!(!tree.shutdown_handle.is_fatal());
    Ok(())
}

#[tokio::test]
async fn a_cancel_deactivates_every_abortable_job_of_the_tree_and_publishes_their_cleanups()
-> anyhow::Result<()> {
    let (inbound_queue_sender, inbound_queue_receiver) = create_inbound_queue();
    let mut tree = TestTree::spawn(false, true, inbound_queue_sender).await;
    reply(tree.submit(start())).await?;
    let child_with_cleanup = PreparedChild::create(
        CompressedJobSubmission {
            compressed_serialized_task_graph: compress_task_graph(
                &create_test_task_graph_with_termination_tasks(None, Some(termination_task())),
            ),
            compressed_serialized_job_inputs: compress_job_inputs(&create_test_task_graph_input()),
        },
        MAX_JOB_CHILDREN_DECOMPRESSED_SIZE,
    )
    .await?;
    let children = vec![child_with_cleanup, create_test_prepared_child(0).await];
    reply(tree.submit(registration(children))).await?;
    let [child_with_cleanup_id, child_without_cleanup_id] =
        [MOCK_FIRST_JOB_ID, MOCK_FIRST_JOB_ID + 1].map(JobId::from);

    let cancel = reply(tree.submit(TreeEventKind::CancelRoot)).await;
    assert!(
        matches!(
            cancel,
            Ok(TreeEventOutcome::Applied(JobState::CleanupReady))
        ),
        "a cancel of a tree gave {cancel:?}"
    );
    for (job_id, state) in [
        (ROOT_ID, JobState::CleanupReady),
        (child_with_cleanup_id, JobState::CleanupReady),
        (child_without_cleanup_id, JobState::Cancelled),
    ] {
        let jcb = tree
            .job_cache
            .get(job_id)
            .await
            .expect("every job of the tree should be cached");
        assert_eq!(jcb.state().await, state, "the cached state of {job_id:?}");
        assert_eq!(
            tree.db.states.get(&job_id).map(|state| *state),
            Some(state),
            "the stored state of {job_id:?}"
        );
    }
    assert_eq!(
        inbound_queue_receiver.recv_cleanups(2, TIMEOUT).await?,
        [ROOT_ID, child_with_cleanup_id].map(|job_id| InboundQueueEntry {
            resource_group_id: tree.owner_id,
            job_id,
            task_kind: CleanupTaskMarker,
        })
    );
    assert_eq!(
        inbound_queue_receiver
            .recv_cleanups(1, Duration::ZERO)
            .await?,
        []
    );
    assert_eq!(
        tree.receive_terminated_job_ids(),
        [child_without_cleanup_id]
    );

    for job_id in [child_with_cleanup_id, ROOT_ID] {
        let cleanup_done = reply(tree.control_block.submit(TreeEvent {
            job_id,
            kind: TreeEventKind::CleanupDone,
        }))
        .await;
        assert!(
            matches!(
                cleanup_done,
                Ok(TreeEventOutcome::Applied(JobState::Cancelled))
            ),
            "the cleanup of {job_id:?} gave {cleanup_done:?}"
        );
        assert_eq!(tree.receive_terminated_job_ids(), [job_id]);
    }
    tree.wait_for_exit().await;
    assert!(!tree.shutdown_handle.is_fatal());
    Ok(())
}

#[tokio::test]
async fn a_rejected_payload_poisons_the_tree_with_or_without_a_registration() -> anyhow::Result<()>
{
    for children in [Vec::new(), create_test_prepared_children(1).await] {
        let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;
        tree.inject_transition_error(payload_rejected());

        let event_reply = reply(tree.submit(registration(children))).await;
        assert!(
            matches!(
                event_reply,
                Err(CacheError::Internal(InternalError::TreePoisoned))
            ),
            "a rejected payload of a round gave {event_reply:?}"
        );
        assert!(
            tree.db.parents.is_empty(),
            "a rejected payload should insert no child"
        );
        tree.wait_for_exit().await;
        assert!(tree.shutdown_handle.is_fatal());
    }
    Ok(())
}

#[tokio::test]
async fn a_transient_error_of_a_registration_poisons_the_tree() -> anyhow::Result<()> {
    let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
    reply(tree.submit(start())).await?;
    tree.inject_transition_error(DbError::Sql(sqlx::Error::PoolTimedOut));

    let children = create_test_prepared_children(1).await;
    let registration = reply(tree.submit(registration(children))).await;
    assert!(
        matches!(
            registration,
            Err(CacheError::Internal(InternalError::TreePoisoned))
        ),
        "a transient error of a registration gave {registration:?}"
    );
    assert!(
        tree.db.parents.is_empty(),
        "a failed write should insert no child"
    );
    tree.wait_for_exit().await;
    assert!(tree.shutdown_handle.is_fatal());
    Ok(())
}

#[tokio::test]
async fn a_database_returning_a_wrong_number_of_child_ids_poisons_the_tree() -> anyhow::Result<()> {
    const NUM_CHILDREN: usize = 2;
    for child_id_count in [NUM_CHILDREN - 1, NUM_CHILDREN + 1] {
        let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;
        tree.inject_child_id_count(child_id_count);

        let children = create_test_prepared_children(u8::try_from(NUM_CHILDREN)?).await;
        let registration = reply(tree.submit(registration(children))).await;
        assert!(
            matches!(
                registration,
                Err(CacheError::Internal(InternalError::TreePoisoned))
            ),
            "a registration whose write returns {child_id_count} child IDs gave {registration:?}"
        );
        for child_id in (MOCK_FIRST_JOB_ID..)
            .take(NUM_CHILDREN.max(child_id_count))
            .map(JobId::from)
        {
            assert!(
                tree.job_cache.get(child_id).await.is_none(),
                "a write that returns {child_id_count} child IDs should cache no child"
            );
        }
        tree.wait_for_exit().await;
        assert!(tree.shutdown_handle.is_fatal());
    }
    Ok(())
}

#[test]
fn take_events_fills_a_round_with_cancels_and_failures_first() {
    const NUM_FAST_FORWARD: u64 = 300;
    const NUM_REGULAR: u64 = 5;
    let mut pending_queue = PendingQueue {
        fast_forward: (0..NUM_FAST_FORWARD)
            .map(|id| {
                let kind = if id % 2 == 0 {
                    failure("boom")
                } else {
                    TreeEventKind::CancelRoot
                };
                pending(id, kind)
            })
            .collect(),
        regular: (NUM_FAST_FORWARD..NUM_FAST_FORWARD + NUM_REGULAR)
            .map(|id| pending(id, TreeEventKind::CommitDone))
            .collect(),
    };
    let num_cancels = NUM_FAST_FORWARD / 2;
    let num_failures_taken = MAX_EVENTS_PER_ROUND as u64 - num_cancels;

    let round = pending_queue.take_events();
    assert_eq!(
        job_ids_of(&round),
        (0..num_cancels)
            .map(|index| 2 * index + 1)
            .chain((0..num_failures_taken).map(|index| 2 * index))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        job_ids_of(&pending_queue.fast_forward),
        (num_failures_taken..num_cancels)
            .map(|index| 2 * index)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        job_ids_of(&pending_queue.regular),
        (NUM_FAST_FORWARD..NUM_FAST_FORWARD + NUM_REGULAR).collect::<Vec<_>>()
    );

    let round = pending_queue.take_events();
    assert_eq!(
        job_ids_of(&round),
        (num_failures_taken..num_cancels)
            .map(|index| 2 * index)
            .chain(NUM_FAST_FORWARD..NUM_FAST_FORWARD + NUM_REGULAR)
            .collect::<Vec<_>>()
    );
    assert!(pending_queue.is_empty());
}

#[test]
fn take_events_takes_the_cancels_beyond_a_round_before_the_failures_of_the_next_round() {
    const NUM_FAILURES: u64 = 10;
    const NUM_FAST_FORWARD: u64 = NUM_FAILURES + MAX_EVENTS_PER_ROUND as u64 + 20;
    const NUM_REGULAR: u64 = 5;
    let mut pending_queue = PendingQueue {
        fast_forward: (0..NUM_FAST_FORWARD)
            .map(|id| {
                let kind = if id < NUM_FAILURES {
                    failure("boom")
                } else {
                    TreeEventKind::CancelRoot
                };
                pending(id, kind)
            })
            .collect(),
        regular: (NUM_FAST_FORWARD..NUM_FAST_FORWARD + NUM_REGULAR)
            .map(|id| pending(id, TreeEventKind::CommitDone))
            .collect(),
    };
    let first_cancel_left = NUM_FAILURES + MAX_EVENTS_PER_ROUND as u64;

    let round = pending_queue.take_events();
    assert_eq!(
        job_ids_of(&round),
        (NUM_FAILURES..first_cancel_left).collect::<Vec<_>>()
    );

    let round = pending_queue.take_events();
    assert_eq!(
        job_ids_of(&round),
        (first_cancel_left..NUM_FAST_FORWARD)
            .chain(0..NUM_FAILURES)
            .chain(NUM_FAST_FORWARD..NUM_FAST_FORWARD + NUM_REGULAR)
            .collect::<Vec<_>>()
    );
    assert!(pending_queue.is_empty());
}

#[test]
fn take_events_takes_at_most_a_round_of_regular_events() {
    let mut pending_queue = PendingQueue {
        fast_forward: VecDeque::from([pending(0, TreeEventKind::CancelRoot)]),
        regular: (1..=MAX_EVENTS_PER_ROUND as u64)
            .map(|id| pending(id, TreeEventKind::CommitDone))
            .collect(),
    };

    let round = pending_queue.take_events();
    assert_eq!(
        job_ids_of(&round),
        (0..MAX_EVENTS_PER_ROUND as u64).collect::<Vec<_>>()
    );
    assert_eq!(
        job_ids_of(&pending_queue.regular),
        [MAX_EVENTS_PER_ROUND as u64]
    );
}

#[test]
fn receive_moves_every_cancel_and_failure_but_at_most_a_round_of_other_events() {
    const NUM_FAST_FORWARD: usize = MAX_EVENTS_PER_ROUND + 44;
    const NUM_REGULAR: usize = MAX_EVENTS_PER_ROUND + 10;
    const NUM_TAKEN: usize = 20;
    let (control_block, mut receivers) = TreeControlBlock::new(ShutdownHandle::new());
    for _ in 0..NUM_REGULAR {
        drop(control_block.submit(TreeEvent {
            job_id: ROOT_ID,
            kind: TreeEventKind::CommitDone,
        }));
    }
    for _ in 0..NUM_FAST_FORWARD {
        drop(control_block.submit(TreeEvent {
            job_id: ROOT_ID,
            kind: TreeEventKind::CancelRoot,
        }));
    }
    let mut pending_queue = PendingQueue::default();

    pending_queue.receive(&mut receivers);
    assert_eq!(
        (
            pending_queue.fast_forward.len(),
            pending_queue.regular.len()
        ),
        (NUM_FAST_FORWARD, MAX_EVENTS_PER_ROUND)
    );
    pending_queue.receive(&mut receivers);
    assert_eq!(pending_queue.regular.len(), MAX_EVENTS_PER_ROUND);

    pending_queue.regular.drain(..NUM_TAKEN);
    pending_queue.receive(&mut receivers);
    assert_eq!(pending_queue.regular.len(), NUM_REGULAR - NUM_TAKEN);
    assert!(
        receivers.fast_forward.is_empty() && receivers.regular.is_empty(),
        "every submitted event should be in the pending queue"
    );
}

#[test]
fn requeued_events_go_back_to_the_front_of_their_own_channel_in_order() {
    let mut pending_queue = PendingQueue {
        fast_forward: VecDeque::from([pending(9, TreeEventKind::CancelRoot)]),
        regular: VecDeque::from([pending(8, start())]),
    };
    pending_queue.requeue(vec![
        pending(1, failure("first")),
        pending(2, TreeEventKind::CommitDone),
        pending(3, failure("second")),
        pending(4, TreeEventKind::CleanupDone),
    ]);
    assert_eq!(job_ids_of(&pending_queue.fast_forward), [1, 3, 9]);
    assert_eq!(job_ids_of(&pending_queue.regular), [2, 4, 8]);
}

#[test]
fn an_armed_context_guard_shuts_the_service_down_fatally_even_during_a_graceful_shutdown() {
    for (is_gracefully_cancelled_first, is_disarmed, is_cancelled, is_fatal) in [
        (false, false, true, true),
        (true, false, true, true),
        (false, true, false, false),
    ] {
        let shutdown_handle = ShutdownHandle::new();
        let (_control_block, receivers) = TreeControlBlock::new(shutdown_handle.clone());
        if is_gracefully_cancelled_first {
            shutdown_handle.shut_down_gracefully();
        }

        drop(CommitterContextGuard {
            receivers,
            pending_queue: PendingQueue::default(),
            in_flight: Vec::new(),
            shutdown_handle: shutdown_handle.clone(),
            root_id: ROOT_ID,
            is_disarmed,
        });
        assert_eq!(
            (shutdown_handle.is_cancelled(), shutdown_handle.is_fatal()),
            (is_cancelled, is_fatal),
            "a guard dropped with is_disarmed {is_disarmed} after a graceful shutdown \
             {is_gracefully_cancelled_first}"
        );
    }
}

/// # Returns
///
/// A terminal failure, with `message`, of a regular task.
fn failure(message: &str) -> TreeEventKind {
    TreeEventKind::TerminalFailure {
        lane: Lane::Regular,
        message: message.to_owned(),
    }
}

/// # Type Parameters
///
/// * `'pending_lifetime` - The lifetime of the borrowed events.
///
/// # Returns
///
/// The job IDs of `events`, in order.
fn job_ids_of<'pending_lifetime>(
    events: impl IntoIterator<Item = &'pending_lifetime Pending>,
) -> Vec<u64> {
    events
        .into_iter()
        .map(|pending| pending.event.job_id.get())
        .collect()
}

#[cfg(feature = "test-hooks")]
mod hooked {
    use spider_core::task::TaskIndex;
    use spider_core::types::id::ResourceGroupId;

    use super::*;
    use crate::state::test_utils::MOCK_MAX_CHILD_SIZE;
    use crate::state::test_utils::MOCK_MAX_OUTPUTS_SIZE;
    use crate::state::test_utils::create_test_incompressible_prepared_child;
    use crate::state::tree_committer::test_utils::join_reply;
    use crate::state::tree_committer::test_utils::regular_tasks_done;
    use crate::test_hooks::HookAction;
    use crate::test_hooks::HookCount;
    use crate::test_hooks::HookFilter;

    /// An inbound queue sender that panics on every send.
    #[derive(Clone)]
    struct PanickingInboundQueueSender;

    #[async_trait::async_trait]
    impl InboundQueueSender for PanickingInboundQueueSender {
        async fn send_task_ready(
            &self,
            _resource_group_id: ResourceGroupId,
            _job_id: JobId,
            _task_indices: Vec<TaskIndex>,
        ) -> Result<(), InternalError> {
            panic!("the test's inbound queue sender should panic on a send");
        }

        async fn send_commit_ready(
            &self,
            _resource_group_id: ResourceGroupId,
            _job_id: JobId,
        ) -> Result<(), InternalError> {
            panic!("the test's inbound queue sender should panic on a send");
        }

        async fn send_cleanup_ready(
            &self,
            _resource_group_id: ResourceGroupId,
            _job_id: JobId,
        ) -> Result<(), InternalError> {
            panic!("the test's inbound queue sender should panic on a send");
        }
    }

    #[tokio::test]
    async fn committer_exits_once_its_tree_is_quiescent_and_answers_waiting_events_untracked()
    -> anyhow::Result<()> {
        let mut tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
        let start = reply(tree.submit(start())).await;
        assert!(
            matches!(start, Ok(TreeEventOutcome::Applied(JobState::Running))),
            "a start gave {start:?}"
        );

        let pause = tree.arm_pause(HookPoint::CommitterRoundAfterDbWrite);
        let regular_tasks_done = tree.submit(regular_tasks_done());
        pause.reached(1, TIMEOUT).await?;
        let commit_done = tree.submit(TreeEventKind::CommitDone);
        let cancel = tree.submit(TreeEventKind::CancelRoot);
        pause.release();

        let regular_tasks_done = reply(regular_tasks_done).await;
        assert!(
            matches!(
                regular_tasks_done,
                Ok(TreeEventOutcome::Applied(JobState::Succeeded))
            ),
            "the regular tasks being done gave {regular_tasks_done:?}"
        );
        for reply in [reply(commit_done).await, reply(cancel).await] {
            assert!(
                matches!(reply, Ok(TreeEventOutcome::Untracked)),
                "an event waiting when the tree became quiescent gave {reply:?}"
            );
        }
        assert_eq!(tree.gc_receiver.try_recv(), Ok(ROOT_ID));
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_cancelled());
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn a_round_of_stale_events_writes_nothing_to_the_database() -> anyhow::Result<()> {
        let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
        let write_pause = tree.hooks.arm(
            HookPoint::CommitterRoundAfterDbWrite,
            HookFilter::default(),
            HookAction::Pause,
            HookCount::Once,
        );

        let commit_done = reply(tree.submit(TreeEventKind::CommitDone)).await;
        assert!(
            matches!(
                commit_done,
                Ok(TreeEventOutcome::Stale(
                    StaleStateError::JobNoLongerCommitReady
                ))
            ),
            "a commit of a ready job gave {commit_done:?}"
        );
        assert_eq!(write_pause.hits(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_finishes_the_round_in_flight_and_answers_waiting_events_with_stopping()
    -> anyhow::Result<()> {
        let (inbound_queue_sender, inbound_queue_receiver) = create_inbound_queue();
        let tree = TestTree::spawn(false, false, inbound_queue_sender).await;
        let pause = tree.arm_pause(HookPoint::CommitterRoundAfterDbWrite);
        let start = tree.submit(start());
        tokio::pin!(start);
        pause.reached(1, TIMEOUT).await?;

        assert_eq!(
            tree.db.states.get(&ROOT_ID).map(|state| *state),
            Some(JobState::Running)
        );
        assert_eq!(tree.jcb.state().await, JobState::Ready);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut start)
                .await
                .is_err(),
            "a start should not be answered before its apply"
        );
        assert_eq!(
            inbound_queue_receiver.recv_tasks(1, Duration::ZERO).await?,
            []
        );

        let cancel = tree.submit(TreeEventKind::CancelRoot);
        tree.shutdown_handle.shut_down_gracefully();

        let start = reply(start).await;
        assert!(
            matches!(start, Ok(TreeEventOutcome::Applied(JobState::Running))),
            "the start in flight gave {start:?}"
        );
        let cancel = reply(cancel).await;
        assert!(
            matches!(cancel, Err(CacheError::ServiceStopping)),
            "a cancel waiting during a shutdown gave {cancel:?}"
        );
        assert_eq!(
            inbound_queue_receiver.recv_tasks(1, TIMEOUT).await?,
            [InboundQueueEntry {
                resource_group_id: tree.owner_id,
                job_id: ROOT_ID,
                task_kind: 0,
            }]
        );
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_fatal());
        assert_eq!(tree.jcb.state().await, JobState::Running);
        assert_eq!(
            tree.db.states.get(&ROOT_ID).map(|state| *state),
            Some(JobState::Running)
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_panic_in_a_round_poisons_the_service_even_during_a_graceful_shutdown()
    -> anyhow::Result<()> {
        let tree = TestTree::spawn(false, false, PanickingInboundQueueSender).await;
        let pause = tree.arm_pause(HookPoint::CommitterRoundAfterDbWrite);
        let start = tree.submit(start());
        pause.reached(1, TIMEOUT).await?;
        let cancel = tree.submit(TreeEventKind::CancelRoot);
        tree.shutdown_handle.shut_down_gracefully();

        let start = reply(start).await;
        assert!(
            matches!(start, Ok(TreeEventOutcome::Applied(JobState::Running))),
            "a start whose publish panics gave {start:?}"
        );
        let cancel = reply(cancel).await;
        assert!(
            matches!(
                cancel,
                Err(CacheError::Internal(InternalError::TreePoisoned))
            ),
            "a cancel waiting when the committer panicked gave {cancel:?}"
        );
        tree.wait_for_exit().await;
        assert!(tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn two_failures_of_one_job_in_one_round_fail_it_once() -> anyhow::Result<()> {
        let tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;

        let reply_join_handles = tree
            .submit_in_one_round(vec![failure("first"), failure("second")])
            .await;
        let [first_join_handle, second_join_handle] =
            <[_; 2]>::try_from(reply_join_handles).expect("two events were submitted");
        let first = join_reply(first_join_handle).await;
        assert!(
            matches!(first, Ok(TreeEventOutcome::Applied(JobState::Failed))),
            "the first failure gave {first:?}"
        );
        let second = join_reply(second_join_handle).await;
        assert!(
            matches!(
                second,
                Ok(TreeEventOutcome::Stale(
                    StaleStateError::JobAlreadyTerminated(JobState::Failed)
                ))
            ),
            "the second failure of the round gave {second:?}"
        );
        assert_eq!(
            tree.db.errors.get(&ROOT_ID).as_deref(),
            Some(&"first".to_owned())
        );
        assert_eq!(tree.jcb.state().await, JobState::Failed);
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn a_cancel_is_planned_before_a_failure_that_arrived_first() -> anyhow::Result<()> {
        let tree = TestTree::spawn(false, true, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;

        let reply_join_handles = tree
            .submit_in_one_round(vec![failure("boom"), TreeEventKind::CancelRoot])
            .await;
        let [failure_join_handle, cancel_join_handle] =
            <[_; 2]>::try_from(reply_join_handles).expect("two events were submitted");
        let failure = join_reply(failure_join_handle).await;
        assert!(
            matches!(
                failure,
                Ok(TreeEventOutcome::Stale(StaleStateError::JobNoLongerRunning))
            ),
            "a failure that arrived before the round's cancel gave {failure:?}"
        );
        let cancel = join_reply(cancel_join_handle).await;
        assert!(
            matches!(
                cancel,
                Ok(TreeEventOutcome::Applied(JobState::CleanupReady))
            ),
            "a cancel gave {cancel:?}"
        );
        assert!(
            !tree.db.errors.contains_key(&ROOT_ID),
            "a stale failure should store no error"
        );
        assert_eq!(
            tree.db.states.get(&ROOT_ID).map(|state| *state),
            Some(JobState::CleanupReady)
        );
        assert_eq!(tree.jcb.state().await, JobState::CleanupReady);
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn an_event_that_would_change_a_job_twice_in_one_round_poisons_the_service()
    -> anyhow::Result<()> {
        let tree = TestTree::spawn(false, true, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;

        let reply_join_handles = tree
            .submit_in_one_round(vec![TreeEventKind::CleanupDone, TreeEventKind::CancelRoot])
            .await;
        for reply_join_handle in reply_join_handles {
            let reply = join_reply(reply_join_handle).await;
            assert!(
                matches!(
                    reply,
                    Err(CacheError::Internal(InternalError::TreePoisoned))
                ),
                "an event of a round that would change its job twice gave {reply:?}"
            );
        }
        assert_eq!(
            tree.db.states.get(&ROOT_ID).map(|state| *state),
            Some(JobState::Running)
        );
        tree.wait_for_exit().await;
        assert!(tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn two_parents_register_their_children_in_one_round() -> anyhow::Result<()> {
        let (inbound_queue_sender, inbound_queue_receiver) = create_inbound_queue();
        let tree = TestTree::spawn(false, false, inbound_queue_sender).await;
        let parent_ids = tree
            .start_and_register_children(create_test_prepared_children(2).await)
            .await;
        let [first_parent_id, second_parent_id] =
            <[JobId; 2]>::try_from(parent_ids).expect("the root should have two children");
        inbound_queue_receiver.recv_tasks(3, TIMEOUT).await?;

        let write_hook = tree.hooks.arm(
            HookPoint::CommitterRoundAfterDbWrite,
            HookFilter::job(first_parent_id),
            HookAction::Pause,
            HookCount::Once,
        );
        write_hook.release();
        let reply_join_handles = tree
            .submit_events_in_one_round(vec![
                TreeEvent {
                    job_id: first_parent_id,
                    kind: registration(create_test_prepared_children(1).await),
                },
                TreeEvent {
                    job_id: second_parent_id,
                    kind: registration(create_test_prepared_children(2).await),
                },
            ])
            .await;
        for reply_join_handle in reply_join_handles {
            let registration = join_reply(reply_join_handle).await;
            assert!(
                matches!(
                    registration,
                    Ok(TreeEventOutcome::Applied(JobState::BlockingOnChildren))
                ),
                "a registration of a round with two registrations gave {registration:?}"
            );
        }
        assert_eq!(
            write_hook.last_context().map(|context| context.job_ids),
            Some(vec![first_parent_id, second_parent_id])
        );
        for parent_id in [first_parent_id, second_parent_id] {
            assert_eq!(
                tree.db.states.get(&parent_id).map(|state| *state),
                Some(JobState::BlockingOnChildren)
            );
            let parent = tree
                .job_cache
                .get(parent_id)
                .await
                .expect("a registering parent should be cached");
            assert_eq!(parent.state().await, JobState::BlockingOnChildren);
        }

        let grandchild_ids: Vec<JobId> = (second_parent_id.get() + 1..)
            .take(3)
            .map(JobId::from)
            .collect();
        assert_eq!(tree.db.parents.len(), 5);
        for (grandchild_id, parent_id) in
            grandchild_ids
                .iter()
                .zip([first_parent_id, second_parent_id, second_parent_id])
        {
            tree.assert_running_child(*grandchild_id, parent_id, 2)
                .await;
        }
        assert_eq!(
            inbound_queue_receiver.recv_tasks(3, TIMEOUT).await?,
            grandchild_ids
                .iter()
                .map(|grandchild_id| InboundQueueEntry {
                    resource_group_id: tree.owner_id,
                    job_id: *grandchild_id,
                    task_kind: 0,
                })
                .collect::<Vec<_>>()
        );
        assert_eq!(
            inbound_queue_receiver.recv_tasks(1, Duration::ZERO).await?,
            []
        );

        tree.shutdown_handle.shut_down_gracefully();
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn a_completion_rolled_back_with_a_rejected_registration_is_planned_again()
    -> anyhow::Result<()> {
        let (inbound_queue_sender, inbound_queue_receiver) = create_inbound_queue();
        let mut tree = TestTree::spawn(false, false, inbound_queue_sender).await;
        let child_ids = tree
            .start_and_register_children(create_test_prepared_children(2).await)
            .await;
        let [registering_child_id, completing_child_id] =
            <[JobId; 2]>::try_from(child_ids).expect("the root should have two children");
        inbound_queue_receiver.recv_tasks(3, TIMEOUT).await?;

        let oversized_child = create_test_incompressible_prepared_child(MOCK_MAX_CHILD_SIZE).await;
        let expected_message = DbError::ChildTooLarge {
            parent_id: registering_child_id,
            size: oversized_child.submission().size(),
            limit: MOCK_MAX_CHILD_SIZE,
        }
        .to_string();
        let reply_join_handles = tree
            .submit_events_in_one_round(vec![
                TreeEvent {
                    job_id: registering_child_id,
                    kind: registration(vec![oversized_child]),
                },
                TreeEvent {
                    job_id: completing_child_id,
                    kind: regular_tasks_done(),
                },
            ])
            .await;
        let [registration_join_handle, completion_join_handle] =
            <[_; 2]>::try_from(reply_join_handles).expect("two events were submitted");
        let registration = join_reply(registration_join_handle).await;
        assert!(
            matches!(
                registration,
                Ok(TreeEventOutcome::Applied(JobState::Failed))
            ),
            "a registration of a child too large gave {registration:?}"
        );
        let completion = join_reply(completion_join_handle).await;
        assert!(
            matches!(
                completion,
                Ok(TreeEventOutcome::Stale(
                    StaleStateError::JobAlreadyTerminated(JobState::Cancelled)
                ))
            ),
            "a completion of the rolled-back round gave {completion:?}"
        );
        for (job_id, state, error) in [
            (
                ROOT_ID,
                JobState::Failed,
                Some(format!(
                    "descendant job {registering_child_id} failed: {expected_message}"
                )),
            ),
            (
                registering_child_id,
                JobState::Failed,
                Some(expected_message.clone()),
            ),
            (completing_child_id, JobState::Cancelled, None),
        ] {
            assert_eq!(
                tree.db.states.get(&job_id).as_deref(),
                Some(&state),
                "the stored state of {job_id:?}"
            );
            assert_eq!(
                tree.db.errors.get(&job_id).as_deref(),
                error.as_ref(),
                "the stored error of {job_id:?}"
            );
        }
        assert!(
            !tree.db.outputs.contains_key(&completing_child_id),
            "the outputs of the rolled-back completion should not be stored"
        );
        assert_eq!(tree.db.parents.len(), 2, "no grandchild should be inserted");
        let mut terminated_job_ids = tree.receive_terminated_job_ids();
        terminated_job_ids.sort_unstable_by_key(JobId::get);
        assert_eq!(
            terminated_job_ids,
            [ROOT_ID, registering_child_id, completing_child_id]
        );
        assert_eq!(
            inbound_queue_receiver.recv_tasks(1, Duration::ZERO).await?,
            []
        );
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn a_registration_of_a_child_too_large_fails_the_parent_in_the_next_round()
    -> anyhow::Result<()> {
        let mut tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;

        let oversized_child = create_test_incompressible_prepared_child(MOCK_MAX_CHILD_SIZE).await;
        let expected_message = DbError::ChildTooLarge {
            parent_id: ROOT_ID,
            size: oversized_child.submission().size(),
            limit: MOCK_MAX_CHILD_SIZE,
        }
        .to_string();
        let reply_join_handles = tree
            .submit_in_one_round(vec![registration(vec![oversized_child]), start()])
            .await;
        let [registration_join_handle, start_join_handle] =
            <[_; 2]>::try_from(reply_join_handles).expect("two events were submitted");
        let registration = join_reply(registration_join_handle).await;
        assert!(
            matches!(
                registration,
                Ok(TreeEventOutcome::Applied(JobState::Failed))
            ),
            "a registration of a child too large gave {registration:?}"
        );
        let start = join_reply(start_join_handle).await;
        assert!(
            matches!(
                start,
                Ok(TreeEventOutcome::Stale(StaleStateError::JobAlreadyStarted))
            ),
            "a stale start of the round with a child too large gave {start:?}"
        );
        assert_eq!(
            tree.db.errors.get(&ROOT_ID).as_deref(),
            Some(&expected_message)
        );
        assert!(
            tree.db.parents.is_empty(),
            "a registration of a child too large should insert no child"
        );
        assert_eq!(tree.jcb.state().await, JobState::Failed);
        assert_eq!(tree.gc_receiver.try_recv(), Ok(ROOT_ID));
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn rejected_outputs_put_the_whole_round_back_and_fail_their_job_in_the_next_round()
    -> anyhow::Result<()> {
        let mut tree = TestTree::spawn(true, false, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;

        let outputs = vec![vec![0; usize::try_from(MOCK_MAX_OUTPUTS_SIZE)? + 1]];
        let reply_join_handles = tree
            .submit_in_one_round(vec![
                TreeEventKind::RegularTasksDone {
                    outputs,
                    children: Vec::new(),
                },
                regular_tasks_done(),
            ])
            .await;
        let [oversized_join_handle, stale_join_handle] =
            <[_; 2]>::try_from(reply_join_handles).expect("two events were submitted");
        let oversized = join_reply(oversized_join_handle).await;
        assert!(
            matches!(oversized, Ok(TreeEventOutcome::Applied(JobState::Failed))),
            "outputs too large for the database gave {oversized:?}"
        );
        let stale = join_reply(stale_join_handle).await;
        assert!(
            matches!(
                stale,
                Ok(TreeEventOutcome::Stale(
                    StaleStateError::JobAlreadyTerminated(JobState::Failed)
                ))
            ),
            "a stale completion of the round that the database rejected gave {stale:?}"
        );
        let expected_message = DbError::OutputsTooLarge {
            job_id: ROOT_ID,
            size: MOCK_MAX_OUTPUTS_SIZE + 1,
            limit: MOCK_MAX_OUTPUTS_SIZE,
        }
        .to_string();
        assert_eq!(
            tree.db.errors.get(&ROOT_ID).as_deref(),
            Some(&expected_message)
        );
        assert!(
            !tree.db.outputs.contains_key(&ROOT_ID),
            "outputs too large for the database should not be stored"
        );
        assert_eq!(tree.gc_receiver.try_recv(), Ok(ROOT_ID));
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }

    #[tokio::test]
    async fn a_round_applies_its_changes_to_the_cache_deepest_first_and_the_root_last()
    -> anyhow::Result<()> {
        let [leaf_child_id, blocking_child_id, grandchild_id] = [
            MOCK_FIRST_JOB_ID,
            MOCK_FIRST_JOB_ID + 1,
            MOCK_FIRST_JOB_ID + 2,
        ]
        .map(JobId::from);
        let mut tree = TestTree::spawn(false, false, MockInboundQueueSender).await;
        reply(tree.submit(start())).await?;
        reply(tree.submit(registration(create_test_prepared_children(2).await))).await?;
        let registration_reply = reply(tree.control_block.submit(TreeEvent {
            job_id: blocking_child_id,
            kind: registration(create_test_prepared_children(1).await),
        }))
        .await;
        assert!(
            matches!(
                registration_reply,
                Ok(TreeEventOutcome::Applied(JobState::BlockingOnChildren))
            ),
            "a child's registration gave {registration_reply:?}"
        );

        let reply_join_handles = tree
            .submit_events_in_one_round(
                [leaf_child_id, grandchild_id]
                    .into_iter()
                    .map(|job_id| TreeEvent {
                        job_id,
                        kind: regular_tasks_done(),
                    })
                    .collect(),
            )
            .await;
        for reply_join_handle in reply_join_handles {
            let success_reply = join_reply(reply_join_handle).await;
            assert!(
                matches!(
                    success_reply,
                    Ok(TreeEventOutcome::Applied(JobState::Succeeded))
                ),
                "a success of the round gave {success_reply:?}"
            );
        }
        assert_eq!(
            tree.receive_terminated_job_ids(),
            [grandchild_id, leaf_child_id, blocking_child_id, ROOT_ID]
        );
        assert_eq!(tree.jcb.state().await, JobState::Succeeded);
        tree.wait_for_exit().await;
        assert!(!tree.shutdown_handle.is_fatal());
        Ok(())
    }
}
