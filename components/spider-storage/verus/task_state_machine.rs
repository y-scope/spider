//! Verus model of the task state machine of `components/spider-storage/src/cache/task.rs`.
//!
//! The model mirrors the production code function by function. `README.md` in this directory maps
//! every model function to its production counterpart and lists the differences between them.
//!
//! The properties proved here are the ones that C6 of `notionsdoc.md` §7.2 states:
//!
//! * C6.a: the task state machine. Every state change follows an allowed edge, and the terminal
//!   states have no outgoing edge.
//! * C6.b: one success per task. A task admits at most one success report.
//! * C6.c: a terminal task accepts no new instance.
//! * C6.d: an unknown instance is rejected.

use vstd::hash_set::HashSetWithView;
use vstd::prelude::*;

verus! {

broadcast use vstd::set::group_set_axioms;

/// The state of a task.
///
/// Mirrors `spider_core::task::TaskState`. The model drops the error message that
/// `TaskState::Failed(String)` carries, because the message does not affect the state machine.
#[derive(PartialEq, Eq, StructuralEq)]
pub enum TaskState {
    Pending,
    Ready,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl Clone for TaskState {
    /// Clones the state.
    ///
    /// Verus does not derive a specification for the `Clone` implementation of an enum, so the
    /// model writes its own.
    fn clone(&self) -> (result: Self)
        ensures
            result == *self,
    {
        match self {
            TaskState::Pending => TaskState::Pending,
            TaskState::Ready => TaskState::Ready,
            TaskState::Running => TaskState::Running,
            TaskState::Succeeded => TaskState::Succeeded,
            TaskState::Failed => TaskState::Failed,
            TaskState::Cancelled => TaskState::Cancelled,
        }
    }
}

impl TaskState {
    /// Whether the state is a terminal state.
    ///
    /// Mirrors `TaskState::is_terminal`.
    pub open spec fn is_terminal_spec(&self) -> bool {
        match self {
            TaskState::Succeeded | TaskState::Failed | TaskState::Cancelled => true,
            TaskState::Pending | TaskState::Ready | TaskState::Running => false,
        }
    }

    /// Whether the state is a terminal state.
    ///
    /// Mirrors `TaskState::is_terminal`.
    pub fn is_terminal(&self) -> (result: bool)
        ensures
            result == self.is_terminal_spec(),
    {
        match self {
            TaskState::Succeeded | TaskState::Failed | TaskState::Cancelled => true,
            TaskState::Pending | TaskState::Ready | TaskState::Running => false,
        }
    }
}

/// The state changes that the task state machine allows.
///
/// C6 lists `Pending → Ready → Running → {Succeeded, Failed, Cancelled}`, with `Running → Ready` on
/// a retry. The implementation allows two more edges, both of them the cancellation of a task that
/// has not run yet: `Pending → Cancelled` and `Ready → Cancelled`. §8.5 of `notionsdoc.md` gives
/// the cancel rule that needs them: a non-terminal task becomes `Cancelled`.
///
/// A transition that leaves the state unchanged is not listed here. The model states every
/// operation's effect as "the state is unchanged, or it changed along an allowed edge".
pub open spec fn allowed_transition(from: TaskState, to: TaskState) -> bool {
    match from {
        TaskState::Pending => to == TaskState::Ready || to == TaskState::Cancelled,
        TaskState::Ready => to == TaskState::Running || to == TaskState::Cancelled,
        TaskState::Running => to == TaskState::Succeeded
            || to == TaskState::Failed
            || to == TaskState::Ready
            || to == TaskState::Cancelled,
        TaskState::Succeeded | TaskState::Failed | TaskState::Cancelled => false,
    }
}

/// The errors that the task control block's operations return.
///
/// Mirrors the `CacheError` variants that the production `TaskControlBlockBase` produces.
#[derive(PartialEq, Eq, StructuralEq)]
pub enum TaskError {
    /// `StaleStateError::TaskAlreadyTerminated`.
    TaskAlreadyTerminated,

    /// `StaleStateError::InvalidTaskInstanceId`.
    InvalidTaskInstanceId,

    /// `StaleStateError::TaskInstanceLimitExceeded`.
    TaskInstanceLimitExceeded,

    /// `InternalError::TaskNotReady`.
    TaskNotReady,

    /// `InternalError::TaskNotRunning`.
    TaskNotRunning,

    /// `InternalError::TaskGraphCorrupted`: the task has no unfinished parent left.
    NoUnfinishedParent,
}

/// A pool of task instances that are currently running the same task.
///
/// Mirrors `InstancePool` in `components/spider-storage/src/cache/task.rs`. The model stores the
/// instance ids in `HashSetWithView<u64>` instead of `HashSet<TaskInstanceId>`;
/// `TaskInstanceId` is a `u64` alias.
pub struct InstancePool {
    pub instance_ids: HashSetWithView<u64>,
    pub max_num_instances: usize,
}

impl InstancePool {
    /// Factory function.
    ///
    /// Mirrors `InstancePool::create`.
    pub fn create(max_num_instances: usize) -> (result: Self)
        ensures
            result.max_num_instances() == if max_num_instances < 1 { 1 } else { max_num_instances },
            result.live_instances() == Set::<u64>::empty(),
    {
        InstancePool {
            instance_ids: HashSetWithView::new(),
            max_num_instances: if max_num_instances < 1 { 1 } else { max_num_instances },
        }
    }

    /// The ids of the live task instances.
    pub open spec fn live_instances(&self) -> Set<u64> {
        self.instance_ids@
    }

    /// The upper limit on the number of living task instances.
    pub open spec fn max_num_instances(&self) -> usize {
        self.max_num_instances
    }

    /// Whether the number of living task instances has reached the upper limit.
    pub open spec fn is_full_spec(&self) -> bool {
        self.live_instances().len() >= self.max_num_instances()
    }

    /// Whether the number of living task instances has reached the upper limit.
    ///
    /// Mirrors `InstancePool::is_full`.
    pub fn is_full(&self) -> (result: bool)
        ensures
            result == (self.live_instances().len() >= self.max_num_instances()),
    {
        self.instance_ids.len() >= self.max_num_instances
    }

    /// Adds a task instance to the pool.
    ///
    /// Mirrors `InstancePool::add`.
    pub fn add(&mut self, instance_id: u64) -> (result: bool)
        ensures
            result == !old(self).live_instances().contains(instance_id),
            final(self).live_instances() == old(self).live_instances().insert(instance_id),
            final(self).max_num_instances() == old(self).max_num_instances(),
    {
        self.instance_ids.insert(instance_id)
    }

    /// Removes a task instance from the pool.
    ///
    /// Mirrors `InstancePool::remove`.
    pub fn remove(&mut self, instance_id: u64) -> (result: bool)
        ensures
            result == old(self).live_instances().contains(instance_id),
            final(self).live_instances() == old(self).live_instances().remove(instance_id),
            final(self).max_num_instances() == old(self).max_num_instances(),
    {
        self.instance_ids.remove(&instance_id)
    }

    /// Whether the task instance is in the pool.
    ///
    /// Mirrors `InstancePool::contains`.
    pub fn contains(&self, instance_id: u64) -> (result: bool)
        ensures
            result == self.live_instances().contains(instance_id),
    {
        self.instance_ids.contains(&instance_id)
    }

    /// Whether the pool is empty.
    ///
    /// Mirrors `InstancePool::is_empty`.
    pub fn is_empty(&self) -> (result: bool)
        ensures
            result == self.live_instances().is_empty(),
    {
        self.instance_ids.is_empty()
    }
}

/// A counter for tracking the number of retries left for a task.
///
/// Mirrors `RetryCounter` in `components/spider-storage/src/cache/task.rs`.
pub struct RetryCounter {
    pub max_num_retries_allowed: usize,
    pub retry_count: usize,
}

impl RetryCounter {
    /// Factory function.
    ///
    /// Mirrors `RetryCounter::new`.
    pub fn new(max_num_retries_allowed: usize) -> (result: Self)
        ensures
            result.max_num_retries_allowed == max_num_retries_allowed,
            result.retry_count == max_num_retries_allowed,
    {
        RetryCounter {
            max_num_retries_allowed,
            retry_count: max_num_retries_allowed,
        }
    }

    /// Consumes one retry, if any is left.
    ///
    /// Mirrors `RetryCounter::retry`.
    pub fn retry(&mut self) -> (result: usize)
        requires
            self.retry_count <= self.max_num_retries_allowed,
        ensures
            old(self).retry_count == 0 ==> result == 0 && final(self).retry_count == 0,
            old(self).retry_count > 0 ==> result == old(self).retry_count
                && final(self).retry_count == old(self).retry_count - 1,
            final(self).retry_count <= final(self).max_num_retries_allowed,
    {
        if self.retry_count == 0 {
            return 0;
        }
        let num_retries_left = self.retry_count;
        self.retry_count -= 1;
        num_retries_left
    }
}

/// The basic control block for a task in the task graph.
///
/// Mirrors `TaskControlBlockBase` in `components/spider-storage/src/cache/task.rs`, together with
/// the two fields of `TaskControlBlock` that the state machine reads: the number of parents and
/// the number of parents that have not succeeded yet.
///
/// The model drops the `tdl_context` and `timeout_policy` fields, which do not affect the state
/// machine, and adds the ghost `success_count` counter, which counts the success reports that the
/// task admitted.
pub struct TaskControlBlockBase {
    pub state: TaskState,
    pub instance_pool: InstancePool,
    pub retry_counter: RetryCounter,
    pub num_parents: usize,
    pub num_unfinished_parents: usize,
    pub success_count: Ghost<nat>,
}

impl TaskControlBlockBase {
    /// Factory function.
    ///
    /// Mirrors the construction of `TaskControlBlockBase` in `SharedTaskControlBlock::create`. A
    /// task with parents starts `Pending`, a task without parents starts `Ready`.
    pub fn create(
        num_parents: usize,
        max_num_instances: usize,
        max_num_retries_allowed: usize,
    ) -> (result: Self)
        ensures
            result.state() == if num_parents == 0 { TaskState::Ready } else { TaskState::Pending },
            result.num_parents() == num_parents,
            result.num_unfinished_parents() == num_parents,
            result.instance_pool.live_instances() == Set::<u64>::empty(),
            result.instance_pool.max_num_instances()
                == if max_num_instances < 1 { 1 } else { max_num_instances },
            result.success_count@ == 0,
            result.invariant(),
    {
        let state = if num_parents == 0 {
            TaskState::Ready
        } else {
            TaskState::Pending
        };
        TaskControlBlockBase {
            state,
            instance_pool: InstancePool::create(max_num_instances),
            retry_counter: RetryCounter::new(max_num_retries_allowed),
            num_parents,
            num_unfinished_parents: num_parents,
            success_count: Ghost(0),
        }
    }

    /// The invariant that every operation of the control block preserves.
    ///
    /// The first clause is C6's "one success per task": the control block admits at most one
    /// success report. The second clause says that a task that admitted a success is `Succeeded`,
    /// which together with the terminal finality of `Succeeded` gives the "only one success" half
    /// of C6.
    pub open spec fn invariant(&self) -> bool {
        &&& self.success_count@ <= 1
        &&& (self.state != TaskState::Succeeded ==> self.success_count@ == 0)
        &&& self.retry_counter.retry_count <= self.retry_counter.max_num_retries_allowed
        &&& self.num_unfinished_parents <= self.num_parents
    }

    /// The state of the task.
    ///
    /// Mirrors the `state` field of the production `TaskControlBlockBase`.
    pub open spec fn state(&self) -> TaskState {
        self.state
    }

    /// The number of success reports that the task admitted.
    pub open spec fn success_count(&self) -> nat {
        self.success_count@
    }

    /// The ids of the task's live instances.
    pub open spec fn live_instances(&self) -> Set<u64> {
        self.instance_pool.live_instances()
    }

    /// The upper limit on the number of living task instances of the task.
    pub open spec fn instance_limit(&self) -> usize {
        self.instance_pool.max_num_instances()
    }

    /// The number of the task's parents.
    pub open spec fn num_parents(&self) -> usize {
        self.num_parents
    }

    /// The number of the task's parents that have not succeeded yet.
    pub open spec fn num_unfinished_parents(&self) -> usize {
        self.num_unfinished_parents
    }

    /// Registers a new task instance to the control block.
    ///
    /// Mirrors `TaskControlBlockBase::register_task_instance`.
    pub fn register_task_instance(&mut self, instance_id: u64) -> (result: Result<(), TaskError>)
        requires
            self.invariant(),
        ensures
            // The operation either succeeds or fails.
            !result.is_ok() ==> result.is_err(),
            // C6.a: the state machine.
            final(self).state == old(self).state
                || allowed_transition(old(self).state, final(self).state),
            // C6.a: a terminal state has no outgoing edge.
            old(self).state.is_terminal_spec() ==> final(self).state == old(self).state,
            // C6.c: a terminal task accepts no new instance.
            old(self).state.is_terminal_spec() ==> result.is_err(),
            old(self).state.is_terminal_spec() ==> final(self).instance_pool.live_instances()
                == old(self).instance_pool.live_instances(),
            // The instance is live and the task is `Running` on success.
            result.is_ok() ==> final(self).state == TaskState::Running,
            result.is_ok() ==> final(self).instance_pool.live_instances().contains(instance_id),
            result.is_ok() ==> final(self).instance_pool.live_instances()
                == old(self).instance_pool.live_instances().insert(instance_id),
            result.is_err() ==> final(self).instance_pool.live_instances()
                == old(self).instance_pool.live_instances(),
            result.is_err() ==> final(self).state == old(self).state,
            // A registration is rejected unless the task is `Ready` or `Running`.
            old(self).state != TaskState::Ready && old(self).state != TaskState::Running ==>
                result.is_err(),
            // A registration of a `Ready` or `Running` task succeeds unless the instance limit is
            // reached.
            (old(self).state == TaskState::Ready || old(self).state == TaskState::Running) ==>
                (result.is_ok() || old(self).instance_pool.is_full_spec()),
            // The registration leaves the counters alone.
            final(self).num_parents() == old(self).num_parents(),
            final(self).num_unfinished_parents() == old(self).num_unfinished_parents(),
            // C6.b: the success count does not change.
            final(self).success_count@ == old(self).success_count@,
            final(self).instance_limit() == old(self).instance_limit(),
            final(self).invariant(),
    {
        self.ensure_registrable()?;
        self.add_task_instance(instance_id);
        Ok(())
    }

    /// Ensures that a new task instance can be registered to the control block.
    ///
    /// Mirrors `TaskControlBlockBase::ensure_registrable`.
    fn ensure_registrable(&self) -> (result: Result<(), TaskError>)
        ensures
            result.is_ok() ==> !self.state.is_terminal_spec(),
            result.is_ok() ==> !self.instance_pool.is_full_spec(),
            result.is_ok() ==> (self.state == TaskState::Ready || self.state == TaskState::Running),
            // A rejected registration fails because the task has terminated, because the task is
            // not ready, or because the instance limit is reached.
            result.is_err() ==>
                (self.state.is_terminal_spec()
                    || !(self.state == TaskState::Ready || self.state == TaskState::Running)
                    || self.instance_pool.is_full_spec()),
    {
        if self.state.is_terminal() {
            return Err(TaskError::TaskAlreadyTerminated);
        }
        if !matches!(self.state, TaskState::Ready | TaskState::Running) {
            return Err(TaskError::TaskNotReady);
        }
        if self.instance_pool.is_full() {
            return Err(TaskError::TaskInstanceLimitExceeded);
        }
        Ok(())
    }

    /// Adds a task instance that `ensure_registrable` admitted to the instance pool, and moves the
    /// task to `Running`.
    ///
    /// Mirrors `TaskControlBlockBase::add_task_instance`.
    fn add_task_instance(&mut self, instance_id: u64)
        requires
            self.invariant(),
            self.state == TaskState::Ready || self.state == TaskState::Running,
        ensures
            final(self).state == TaskState::Running,
            final(self).instance_pool.live_instances()
                == old(self).instance_pool.live_instances().insert(instance_id),
            final(self).success_count@ == old(self).success_count@,
            final(self).instance_limit() == old(self).instance_limit(),
            final(self).num_parents() == old(self).num_parents(),
            final(self).num_unfinished_parents() == old(self).num_unfinished_parents(),
            final(self).invariant(),
    {
        proof {
            // The task is `Ready` or `Running`, so it admitted no success.
            assert(self.state != TaskState::Succeeded);
            assert(self.success_count@ == 0);
        }
        self.instance_pool.add(instance_id);
        self.state = TaskState::Running;
    }

    /// Ensures that a task instance can succeed, and removes it from the instance pool if the task
    /// has already terminated.
    ///
    /// Mirrors `TaskControlBlockBase::admit_success`.
    pub fn admit_success(&mut self, instance_id: u64) -> (result: Result<(), TaskError>)
        requires
            self.invariant(),
        ensures
            // The operation either succeeds or fails.
            !result.is_ok() ==> result.is_err(),
            // C6.d: an unknown instance is rejected.
            !old(self).instance_pool.live_instances().contains(instance_id) ==> result.is_err(),
            // The instance leaves the pool when the task has already terminated.
            result.is_err() && old(self).state.is_terminal_spec() ==>
                !final(self).instance_pool.live_instances().contains(instance_id),
            result.is_err() && old(self).state.is_terminal_spec() ==>
                final(self).instance_pool.live_instances()
                    == old(self).instance_pool.live_instances().remove(instance_id),
            result.is_ok() ==>
                final(self).instance_pool.live_instances()
                    == old(self).instance_pool.live_instances(),
            // C6.a: the state machine.
            final(self).state == old(self).state,
            old(self).state.is_terminal_spec() ==> final(self).state == old(self).state,
            final(self).success_count@ == old(self).success_count@,
            final(self).instance_limit() == old(self).instance_limit(),
            final(self).invariant(),
    {
        if !self.instance_pool.contains(instance_id) {
            return Err(TaskError::InvalidTaskInstanceId);
        }
        if self.state.is_terminal() {
            self.instance_pool.remove(instance_id);
            return Err(TaskError::TaskAlreadyTerminated);
        }
        if self.state != TaskState::Running {
            return Err(TaskError::TaskNotRunning);
        }
        Ok(())
    }

    /// Marks a task instance as succeeded.
    ///
    /// Mirrors `TaskControlBlockBase::succeed_task_instance`.
    pub fn succeed_task_instance(&mut self, instance_id: u64) -> (result: Result<(), TaskError>)
        requires
            self.invariant(),
        ensures
            // The operation either succeeds or fails.
            !result.is_ok() ==> result.is_err(),
            // C6.a: the state machine.
            final(self).state == old(self).state
                || allowed_transition(old(self).state, final(self).state),
            old(self).state.is_terminal_spec() ==> final(self).state == old(self).state,
            // A rejected success leaves the state alone.
            result.is_err() ==> final(self).state == old(self).state,
            // C6.d: an unknown instance is rejected.
            !old(self).instance_pool.live_instances().contains(instance_id) ==> result.is_err(),
            !old(self).instance_pool.live_instances().contains(instance_id) ==>
                final(self).instance_pool.live_instances()
                    == old(self).instance_pool.live_instances(),
            result.is_ok() ==> old(self).instance_pool.live_instances().contains(instance_id),
            // A known instance leaves the pool, even when a later check fails.
            old(self).instance_pool.live_instances().contains(instance_id) ==>
                !final(self).instance_pool.live_instances().contains(instance_id),
            old(self).instance_pool.live_instances().contains(instance_id) ==>
                final(self).instance_pool.live_instances()
                    == old(self).instance_pool.live_instances().remove(instance_id),
            // A live instance of a running task succeeds.
            old(self).state == TaskState::Running
                && old(self).instance_pool.live_instances().contains(instance_id) ==>
                result.is_ok(),
            // The task succeeds, and the success is counted once.
            result.is_ok() ==> final(self).state == TaskState::Succeeded,
            result.is_ok() ==> final(self).success_count@ == old(self).success_count@ + 1,
            result.is_err() ==> final(self).success_count@ == old(self).success_count@,
            final(self).success_count@ <= 1,
            final(self).invariant(),
    {
        if !self.instance_pool.remove(instance_id) {
            return Err(TaskError::InvalidTaskInstanceId);
        }
        if self.state.is_terminal() {
            return Err(TaskError::TaskAlreadyTerminated);
        }
        if self.state != TaskState::Running {
            return Err(TaskError::TaskNotRunning);
        }
        proof {
            // The task is `Running`, so it admitted no success yet.
            assert(self.state != TaskState::Succeeded);
            assert(self.success_count@ == 0);
        }
        self.state = TaskState::Succeeded;
        proof {
            self.success_count = Ghost(self.success_count@ + 1);
        }
        Ok(())
    }

    /// Marks a task instance as failed.
    ///
    /// Mirrors `TaskControlBlockBase::fail_task_instance`.
    pub fn fail_task_instance(&mut self, instance_id: u64) -> (result: Result<TaskState, TaskError>)
        requires
            self.invariant(),
        ensures
            // The operation either succeeds or fails.
            !result.is_ok() ==> result.is_err(),
            // C6.a: the state machine.
            final(self).state == old(self).state
                || allowed_transition(old(self).state, final(self).state),
            old(self).state.is_terminal_spec() ==> final(self).state == old(self).state,
            // A rejected success leaves the state alone.
            result.is_err() ==> final(self).state == old(self).state,
            // C6.d: an unknown instance is rejected.
            !old(self).instance_pool.live_instances().contains(instance_id) ==> result.is_err(),
            !old(self).instance_pool.live_instances().contains(instance_id) ==>
                final(self).instance_pool.live_instances()
                    == old(self).instance_pool.live_instances(),
            old(self).instance_pool.live_instances().contains(instance_id) ==>
                !final(self).instance_pool.live_instances().contains(instance_id),
            old(self).instance_pool.live_instances().contains(instance_id) ==>
                final(self).instance_pool.live_instances()
                    == old(self).instance_pool.live_instances().remove(instance_id),
            // A live instance of a running task fails.
            old(self).state == TaskState::Running
                && old(self).instance_pool.live_instances().contains(instance_id) ==>
                result.is_ok(),
            // A failure with a retry left leaves the task `Ready` when no other instance is live,
            // and `Running` otherwise. A failure without a retry left fails the task.
            result.is_ok() && old(self).retry_counter.retry_count > 0 ==>
                final(self).state == (if final(self).instance_pool.live_instances().is_empty() {
                    TaskState::Ready
                } else {
                    TaskState::Running
                }),
            result.is_ok() && old(self).retry_counter.retry_count == 0 ==>
                final(self).state == TaskState::Failed,
            result.is_ok() ==> result->Ok_0 == final(self).state,
            final(self).success_count@ == old(self).success_count@,
            final(self).instance_limit() == old(self).instance_limit(),
            final(self).invariant(),
    {
        if !self.instance_pool.remove(instance_id) {
            return Err(TaskError::InvalidTaskInstanceId);
        }
        if self.state.is_terminal() {
            return Err(TaskError::TaskAlreadyTerminated);
        }
        if self.state != TaskState::Running {
            return Err(TaskError::TaskNotRunning);
        }

        proof {
            // The task is `Running`, so it admitted no success yet.
            assert(self.state != TaskState::Succeeded);
            assert(self.success_count@ == 0);
        }
        if self.retry_counter.retry() != 0 {
            self.state = if self.instance_pool.is_empty() {
                TaskState::Ready
            } else {
                TaskState::Running
            };
        } else {
            self.state = TaskState::Failed;
        }
        Ok(self.state.clone())
    }

    /// Forcefully removes a task instance from the instance pool.
    ///
    /// Mirrors `TaskControlBlockBase::force_remove_task_instance`.
    pub fn force_remove_task_instance(&mut self, instance_id: u64) -> (result: bool)
        requires
            self.invariant(),
        ensures
            // C6.a: the state machine.
            final(self).state == old(self).state
                || allowed_transition(old(self).state, final(self).state),
            old(self).state.is_terminal_spec() ==> final(self).state == old(self).state,
            result == old(self).instance_pool.live_instances().contains(instance_id),
            !result ==> final(self).instance_pool.live_instances()
                == old(self).instance_pool.live_instances(),
            result ==> !final(self).instance_pool.live_instances().contains(instance_id),
            result ==>
                final(self).instance_pool.live_instances()
                    == old(self).instance_pool.live_instances().remove(instance_id),
            // The task goes back to `Ready` when its last live instance leaves.
            result && old(self).state == TaskState::Running
                && final(self).instance_pool.live_instances().is_empty() ==>
                final(self).state == TaskState::Ready,
            result && old(self).state == TaskState::Running
                && !final(self).instance_pool.live_instances().is_empty() ==>
                final(self).state == TaskState::Running,
            final(self).success_count@ == old(self).success_count@,
            final(self).instance_limit() == old(self).instance_limit(),
            final(self).invariant(),
    {
        let existed = self.instance_pool.remove(instance_id);
        if existed && self.state == TaskState::Running && self.instance_pool.is_empty() {
            self.state = TaskState::Ready;
        }
        existed
    }

    /// Cancels the task if it is in a non-terminal state.
    ///
    /// Mirrors `TaskControlBlockBase::cancel_non_terminal`.
    pub fn cancel_non_terminal(&mut self)
        requires
            self.invariant(),
        ensures
            // C6.a: the state machine.
            final(self).state == old(self).state
                || allowed_transition(old(self).state, final(self).state),
            // C6.a: a terminal state has no outgoing edge.
            old(self).state.is_terminal_spec() ==> final(self).state == old(self).state,
            !old(self).state.is_terminal_spec() ==> final(self).state == TaskState::Cancelled,
            final(self).instance_pool.live_instances()
                == old(self).instance_pool.live_instances(),
            final(self).success_count@ == old(self).success_count@,
            final(self).instance_limit() == old(self).instance_limit(),
            final(self).invariant(),
    {
        if !self.state.is_terminal() {
            proof {
                // The task is not `Succeeded`, so it admitted no success.
                assert(self.state != TaskState::Succeeded);
                assert(self.success_count@ == 0);
            }
            self.state = TaskState::Cancelled;
        }
    }

    /// Records that one parent of the task has succeeded.
    ///
    /// Mirrors the successor bookkeeping in `SharedTaskControlBlock::succeed_task_instance`: the
    /// task's count of unfinished parents is decremented, and the task becomes `Ready` when the
    /// count reaches 0.
    ///
    /// The count of unfinished parents matches the task's predecessors that have not succeeded
    /// (C7), which this model does not prove.
    pub fn parent_succeeded(&mut self) -> (result: Result<bool, TaskError>)
        requires
            self.invariant(),
        ensures
            // The operation either succeeds or fails.
            !result.is_ok() ==> result.is_err(),
            // C6.a: the state machine.
            final(self).state == old(self).state
                || allowed_transition(old(self).state, final(self).state),
            old(self).state.is_terminal_spec() ==> final(self).state == old(self).state,
            // The task becomes `Ready` when its last parent succeeds.
            result.is_ok() ==> result->Ok_0 == (old(self).num_unfinished_parents == 1),
            result.is_ok() && result->Ok_0 ==> final(self).state == TaskState::Ready,
            result.is_ok() && !result->Ok_0 ==> final(self).state == old(self).state,
            result.is_err() ==> final(self).state == old(self).state,
            // The operation fails only when the task has no unfinished parent left, or when the
            // task has already terminated.
            old(self).num_unfinished_parents == 0 ==> result.is_err(),
            old(self).num_unfinished_parents > 0 && !old(self).state.is_terminal_spec() ==>
                result.is_ok(),
            // The count of unfinished parents.
            old(self).num_unfinished_parents == 0 ==>
                final(self).num_unfinished_parents == old(self).num_unfinished_parents,
            old(self).num_unfinished_parents > 0 ==>
                final(self).num_unfinished_parents == old(self).num_unfinished_parents - 1,
            final(self).num_unfinished_parents <= final(self).num_parents,
            final(self).instance_pool.live_instances()
                == old(self).instance_pool.live_instances(),
            final(self).success_count@ == old(self).success_count@,
            final(self).instance_limit() == old(self).instance_limit(),
            final(self).invariant(),
    {
        if self.num_unfinished_parents == 0 {
            return Err(TaskError::NoUnfinishedParent);
        }
        self.num_unfinished_parents -= 1;
        if self.num_unfinished_parents != 0 {
            return Ok(false);
        }
        if self.state.is_terminal() {
            return Err(TaskError::TaskAlreadyTerminated);
        }
        proof {
            // The task is not `Succeeded`, so it admitted no success.
            assert(self.state != TaskState::Succeeded);
            assert(self.success_count@ == 0);
        }
        self.state = TaskState::Ready;
        Ok(true)
    }
}

/// A demonstration of the C6 properties on a task with one parent.
fn main() {
    let mut tcb = TaskControlBlockBase::create(1, 1, 0);

    // A task with a parent starts `Pending`, and no instance can be registered yet.
    assert(tcb.state() == TaskState::Pending);
    let registered = tcb.register_task_instance(1);
    assert(registered.is_err());

    // The task's last parent succeeds, and the task becomes `Ready`.
    let unblocked = tcb.parent_succeeded();
    assert(unblocked.is_ok());
    assert(unblocked->Ok_0);
    assert(tcb.state() == TaskState::Ready);

    // The task runs, and its instance succeeds.
    proof {
        assert(tcb.state() == TaskState::Ready);
        assert(tcb.live_instances() == Set::<u64>::empty());
        assert(tcb.live_instances().len() == 0);
        assert(tcb.instance_pool.max_num_instances() == 1);
        assert(!tcb.instance_pool.is_full_spec());
    }
    let registered = tcb.register_task_instance(1);
    assert(registered.is_ok());
    assert(tcb.state() == TaskState::Running);
    let succeeded = tcb.succeed_task_instance(1);
    assert(succeeded.is_ok());
    assert(tcb.state() == TaskState::Succeeded);

    // C6.b: the task admitted exactly one success.
    assert(tcb.success_count() == 1);

    // C6.b: a second success is rejected, and the task stays `Succeeded`.
    proof {
        assert(!tcb.live_instances().contains(1));
        assert(!tcb.instance_pool.live_instances().contains(1));
    }
    let succeeded = tcb.succeed_task_instance(1);
    assert(!succeeded.is_ok());
    assert(succeeded.is_err());
    assert(tcb.state() == TaskState::Succeeded);
    assert(tcb.success_count() == 1);

    // C6.c: a terminal task accepts no new instance.
    let registered = tcb.register_task_instance(2);
    assert(registered.is_err());
    assert(tcb.state() == TaskState::Succeeded);
    assert(!tcb.live_instances().contains(2));

    // C6.d: an unknown instance is rejected.
    let mut tcb = TaskControlBlockBase::create(0, 1, 0);
    let registered = tcb.register_task_instance(1);
    assert(registered.is_ok());
    proof {
        assert(tcb.instance_pool.live_instances() == Set::<u64>::empty().insert(1));
        assert(!tcb.instance_pool.live_instances().contains(2));
    }
    let succeeded = tcb.succeed_task_instance(2);
    assert(succeeded.is_err());
    let failed = tcb.fail_task_instance(2);
    assert(failed.is_err());
    assert(tcb.state() == TaskState::Running);
}

} // verus!
