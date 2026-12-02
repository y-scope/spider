//! The running of a tree's committer: its spawn, its queue of pending events and its context guard.

use std::collections::VecDeque;
use std::sync::Arc;

use spider_core::types::id::JobId;
use spider_utils::shutdown::ShutdownHandle;
use tokio_util::task::TaskTracker;

use crate::cache::error::CacheError;
use crate::cache::job::SharedJobControlBlock;
use crate::cache::tree::EventReceivers;
use crate::cache::tree::Pending;
use crate::cache::tree::TreeEventKind;
use crate::cache::tree::TreeEventOutcome;
use crate::cache::tree::TreeEventReply;
use crate::db::InternalJobOrchestration;
use crate::inbound_queue::InboundQueueSender;
use crate::limits::MAX_EVENTS_PER_ROUND;
use crate::state::recovery::RecoveredJobTree;
use crate::state::tree_committer::CommitterEnv;
use crate::state::tree_committer::round::Committer;
use crate::task_instance_pool::TaskInstancePoolConnector;
use crate::test_hooks::HookContext;
use crate::test_hooks::HookPoint;

/// Spawns into `task_tracker` the committer of the one-job tree rooted at `root`, which receives
/// the tree's events from `receivers` until the tree is quiescent or `env.shutdown_handle` is
/// cancelled.
///
/// `root` must not be terminal: a terminal root panics the spawned committer, which shuts the
/// service down fatally.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The type of the inbound queue sender.
/// * `DbConnectorType` - The type of the DB-layer connector.
/// * `TaskInstancePoolConnectorType` - The type of the task instance pool connector.
pub fn spawn_committer<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: InternalJobOrchestration + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
>(
    task_tracker: &TaskTracker,
    env: Arc<CommitterEnv<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>>,
    root: SharedJobControlBlock<InboundQueueSenderType, TaskInstancePoolConnectorType>,
    receivers: EventReceivers,
) {
    task_tracker.spawn(run_committer(
        Arc::clone(&env),
        root.id(),
        Committer::new_root(env, root),
        receivers,
    ));
}

/// Spawns into `task_tracker` the committer of `tree`, a recovered tree. The committer receives the
/// tree's events until the tree is quiescent or `env.shutdown_handle` is cancelled.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The type of the inbound queue sender.
/// * `DbConnectorType` - The type of the DB-layer connector.
/// * `TaskInstancePoolConnectorType` - The type of the task instance pool connector.
pub(in crate::state) fn spawn_recovered_committer<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: InternalJobOrchestration + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
>(
    task_tracker: &TaskTracker,
    env: Arc<CommitterEnv<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>>,
    tree: RecoveredJobTree<InboundQueueSenderType, TaskInstancePoolConnectorType>,
) {
    let root_id = tree.root_id();
    let (committer, receivers) = Committer::new_recovered(Arc::clone(&env), tree);
    task_tracker.spawn(run_committer(
        env,
        root_id,
        std::future::ready(committer),
        receivers,
    ));
}

/// The committer's queue of received events that are not yet planned, one queue per event channel.
/// Each holds the events that earlier rounds deferred first, then the events received since.
#[derive(Default)]
struct PendingQueue {
    fast_forward: VecDeque<Pending>,
    regular: VecDeque<Pending>,
}

impl PendingQueue {
    /// # Returns
    ///
    /// Whether the queue holds no event.
    // TODO: Make this function `const` once stable Rust allows `VecDeque::is_empty` in `const fn`
    // (see #544).
    #[allow(clippy::missing_const_for_fn)]
    fn is_empty(&self) -> bool {
        self.fast_forward.is_empty() && self.regular.is_empty()
    }

    /// Moves, without waiting, every event queued in `receivers`' fast-forward channel to the back
    /// of the queue, then the events queued in the regular channel until the queue holds
    /// [`MAX_EVENTS_PER_ROUND`] regular events.
    fn receive(&mut self, receivers: &mut EventReceivers) {
        while let Ok(pending) = receivers.fast_forward.try_recv() {
            self.fast_forward.push_back(pending);
        }
        while self.regular.len() < MAX_EVENTS_PER_ROUND
            && let Ok(pending) = receivers.regular.try_recv()
        {
            self.regular.push_back(pending);
        }
    }

    /// Takes the events of the next round, at most [`MAX_EVENTS_PER_ROUND`], in this order: every
    /// queued [`TreeEventKind::CancelRoot`], then the queued [`TreeEventKind::TerminalFailure`]s,
    /// then the regular events, each in its channel's order.
    ///
    /// # Returns
    ///
    /// The taken events, in that order.
    fn take_events(&mut self) -> Vec<Pending> {
        let (mut cancels, mut failures): (VecDeque<Pending>, VecDeque<Pending>) =
            std::mem::take(&mut self.fast_forward)
                .into_iter()
                .partition(|pending| matches!(pending.event.kind, TreeEventKind::CancelRoot));
        let mut events = Vec::new();
        for queue in [&mut cancels, &mut failures, &mut self.regular] {
            let num_taken = queue.len().min(MAX_EVENTS_PER_ROUND - events.len());
            events.extend(queue.drain(..num_taken));
        }
        cancels.append(&mut failures);
        self.fast_forward = cancels;
        events
    }

    /// Puts each event of `events` back at the front of the queue, ahead of the queued events of
    /// its channel, keeping their order.
    fn requeue(&mut self, events: Vec<Pending>) {
        for pending in events.into_iter().rev() {
            if pending.event.kind.is_fast_forward() {
                self.fast_forward.push_front(pending);
            } else {
                self.regular.push_front(pending);
            }
        }
    }
}

/// The committer's context: the tree's event receivers, its received events not yet planned and the
/// events of the round that is running. Dropping it armed shuts the service down fatally before its
/// fields drop; they then drop every unanswered event's reply, which wakes its waiter with
/// [`InternalError::TreePoisoned`](crate::cache::error::InternalError::TreePoisoned).
struct CommitterContextGuard {
    receivers: EventReceivers,
    pending_queue: PendingQueue,

    /// The events of the round that is running, which the round answers and removes, leaving the
    /// events to put back into the pending queue (see [`Committer::run_round`]). The guard owns
    /// them, rather than the round, so that a round that errors or panics before answering drops
    /// them only after [`Drop::drop`] has shut the service down: an event's waiter never sees
    /// `TreePoisoned` before the service is fatal.
    in_flight: Vec<Pending>,

    shutdown_handle: ShutdownHandle,
    root_id: JobId,
    is_disarmed: bool,
}

impl CommitterContextGuard {
    /// Closes the tree's event receivers, answers every event in the pending queue and every event
    /// still in the receivers with `make_reply()`, and disarms the guard.
    ///
    /// # Type Parameters
    ///
    /// * `MakeReplyType` - The type of the closure that builds the reply to each event.
    async fn close_and_answer<MakeReplyType: Fn() -> TreeEventReply>(
        mut self,
        make_reply: MakeReplyType,
    ) {
        self.receivers.fast_forward.close();
        self.receivers.regular.close();
        // `try_recv` can miss a send in flight after `close`; `recv` returns `None` only once none
        // is.
        while let Some(pending) = self.receivers.fast_forward.recv().await {
            self.pending_queue.fast_forward.push_back(pending);
        }
        while let Some(pending) = self.receivers.regular.recv().await {
            self.pending_queue.regular.push_back(pending);
        }
        let pending_queue = std::mem::take(&mut self.pending_queue);
        for Pending { reply, .. } in pending_queue
            .fast_forward
            .into_iter()
            .chain(pending_queue.regular)
        {
            // The event's waiter may have dropped its future, which is not an error of the
            // committer.
            let _ = reply.send(make_reply());
        }
        self.is_disarmed = true;
    }
}

impl Drop for CommitterContextGuard {
    fn drop(&mut self) {
        if self.is_disarmed {
            return;
        }
        tracing::error!(
            root_id = ? self.root_id,
            "Tree committer exited abnormally. Shutting down the service."
        );
        self.shutdown_handle.shut_down_fatally();
    }
}

/// Runs the committer that `committer` builds, of the tree rooted at `root_id`, until its tree is
/// quiescent or the service shuts down.
///
/// # Type Parameters
///
/// * `InboundQueueSenderType` - The type of the inbound queue sender.
/// * `DbConnectorType` - The type of the DB-layer connector.
/// * `TaskInstancePoolConnectorType` - The type of the task instance pool connector.
/// * `CommitterFutureType` - The type of the future that builds the committer.
async fn run_committer<
    InboundQueueSenderType: InboundQueueSender + 'static,
    DbConnectorType: InternalJobOrchestration + 'static,
    TaskInstancePoolConnectorType: TaskInstancePoolConnector + 'static,
    CommitterFutureType: Future<
        Output = Committer<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>,
    >,
>(
    env: Arc<CommitterEnv<InboundQueueSenderType, DbConnectorType, TaskInstancePoolConnectorType>>,
    root_id: JobId,
    committer: CommitterFutureType,
    receivers: EventReceivers,
) {
    let shutdown_handle = env.shutdown_handle.clone();
    let hooks = env.hooks.clone();
    let mut ctx = CommitterContextGuard {
        receivers,
        pending_queue: PendingQueue::default(),
        in_flight: Vec::new(),
        shutdown_handle: shutdown_handle.clone(),
        root_id,
        is_disarmed: false,
    };
    let mut committer = committer.await;
    loop {
        if ctx.pending_queue.is_empty() {
            tokio::select! {
                biased;
                Some(pending) = ctx.receivers.fast_forward.recv() => {
                    ctx.pending_queue.fast_forward.push_back(pending);
                }
                Some(pending) = ctx.receivers.regular.recv() => {
                    ctx.pending_queue.regular.push_back(pending);
                }
                () = shutdown_handle.cancelled() => {}
            }
        }
        // A pause that the service's shutdown ends lets the committer go on to stop, as it would
        // without the hook.
        let _ = hooks
            .hit(HookPoint::CommitterBeforeReceive, || {
                HookContext::job(root_id)
            })
            .await;
        ctx.pending_queue.receive(&mut ctx.receivers);
        if shutdown_handle.is_cancelled() {
            ctx.close_and_answer(|| Err(CacheError::ServiceStopping))
                .await;
            return;
        }
        ctx.in_flight = ctx.pending_queue.take_events();
        if let Err(error) = committer.run_round(&mut ctx.in_flight).await {
            tracing::error!(
                root_id = ? root_id,
                error = % error,
                "A round of a tree's committer failed."
            );
            return;
        }
        ctx.pending_queue
            .requeue(std::mem::take(&mut ctx.in_flight));
        if committer.is_quiescent() {
            ctx.close_and_answer(|| Ok(TreeEventOutcome::Untracked))
                .await;
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use spider_utils::shutdown::ShutdownHandle;

    use super::*;
    use crate::cache::tree::TreeControlBlock;
    use crate::cache::tree::TreeEvent;
    use crate::state::tree_committer::test_utils::ROOT_ID;
    use crate::state::tree_committer::test_utils::failure;
    use crate::state::tree_committer::test_utils::pending;
    use crate::state::tree_committer::test_utils::start;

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
}
