//! A Verus proof of invariant C6 for Spider's task control blocks.

use vstd::prelude::*;

verus! {

broadcast use vstd::set::group_set_axioms;

/// A task instance identifier.
pub type InstanceId = u64;

/// The state of a task. Failure messages do not affect C6 and are omitted.
#[derive(PartialEq, Eq)]
pub enum TaskState {
    Pending,
    Ready,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl TaskState {
    /// Returns whether no further task-state transition is allowed.
    pub open spec fn is_terminal(self) -> bool {
        matches!(self, TaskState::Succeeded | TaskState::Failed | TaskState::Cancelled)
    }
}

/// The task state relevant to C6, including ghost history of accepted successes.
pub struct Task {
    pub state: TaskState,
    pub live_instances: Set<InstanceId>,
    pub retries_left: nat,
    pub unfinished_parents: nat,
    pub success_count: nat,
}

impl Task {
    /// Returns whether the task satisfies the state, instance, and success-history invariants.
    pub open spec fn wf(self) -> bool {
        &&& self.success_count <= 1
        &&& self.live_instances.finite()
        &&& (self.state == TaskState::Succeeded <==> self.success_count == 1)
        &&& ((self.state == TaskState::Pending || self.state == TaskState::Ready)
            ==> self.live_instances.len() == 0)
        &&& (self.state == TaskState::Running ==> self.live_instances.len() != 0)
        &&& ((self.state == TaskState::Ready || self.state == TaskState::Running)
            ==> self.unfinished_parents == 0)
        &&& (self.state == TaskState::Pending ==> self.unfinished_parents != 0)
    }
}

/// A rejected operation. `Remove` uses `UnknownInstance` for the production return value `false`.
#[derive(PartialEq, Eq)]
pub enum Rejection {
    UnknownInstance,
    AlreadyTerminated,
    NotReady,
    NotRunning,
    InstanceLimit,
    NoUnfinishedParents,
}

/// Whether an operation was accepted or rejected.
#[derive(PartialEq, Eq)]
pub enum Verdict {
    Accepted,
    Rejected(Rejection),
}

/// The post-state and verdict of one operation.
pub struct Transition {
    pub post: Task,
    pub verdict: Verdict,
}

/// One operation exposed by a regular or termination task control block.
pub enum Operation {
    Register { instance_id: InstanceId, instance_limit: nat },
    Succeed { instance_id: InstanceId },
    Fail { instance_id: InstanceId },
    Remove { instance_id: InstanceId },
    Cancel,
    ParentSucceeded,
}

/// Returns an accepted transition to `post`.
pub open spec fn accept(post: Task) -> Transition {
    Transition { post, verdict: Verdict::Accepted }
}

/// Returns a rejection that leaves `pre` unchanged.
pub open spec fn reject(pre: Task, rejection: Rejection) -> Transition {
    Transition { post: pre, verdict: Verdict::Rejected(rejection) }
}

/// Returns the initial state of a task with `num_parents` and `retry_limit`.
pub open spec fn initial(num_parents: nat, retry_limit: nat) -> Task {
    Task {
        state: if num_parents == 0 { TaskState::Ready } else { TaskState::Pending },
        live_instances: Set::empty(),
        retries_left: retry_limit,
        unfinished_parents: num_parents,
        success_count: 0,
    }
}

/// Returns whether `from -> to` is a C6 task-state edge or an unchanged state.
pub open spec fn allowed_state_transition(from: TaskState, to: TaskState) -> bool {
    ||| from == to
    ||| matches!(
        (from, to),
        (TaskState::Pending, TaskState::Ready)
            | (TaskState::Pending, TaskState::Cancelled)
            | (TaskState::Ready, TaskState::Running)
            | (TaskState::Ready, TaskState::Cancelled)
            | (TaskState::Running, TaskState::Ready)
            | (TaskState::Running, TaskState::Succeeded)
            | (TaskState::Running, TaskState::Failed)
            | (TaskState::Running, TaskState::Cancelled)
    )
}

/// Models instance registration after the input fetch has succeeded.
pub open spec fn register(pre: Task, instance_id: InstanceId, instance_limit: nat) -> Transition {
    if pre.state.is_terminal() {
        reject(pre, Rejection::AlreadyTerminated)
    } else if !matches!(pre.state, TaskState::Ready | TaskState::Running) {
        reject(pre, Rejection::NotReady)
    } else if pre.live_instances.len() >= instance_limit {
        reject(pre, Rejection::InstanceLimit)
    } else {
        accept(Task {
            state: TaskState::Running,
            live_instances: pre.live_instances.insert(instance_id),
            ..pre
        })
    }
}

/// Models a success report after the output-count check has passed.
pub open spec fn succeed(pre: Task, instance_id: InstanceId) -> Transition {
    if !pre.live_instances.contains(instance_id) {
        reject(pre, Rejection::UnknownInstance)
    } else {
        let remaining = pre.live_instances.remove(instance_id);
        if pre.state.is_terminal() {
            reject_terminal(pre, remaining)
        } else if pre.state != TaskState::Running {
            reject(Task { live_instances: remaining, ..pre }, Rejection::NotRunning)
        } else {
            accept(Task {
                state: TaskState::Succeeded,
                live_instances: remaining,
                success_count: pre.success_count + 1,
                ..pre
            })
        }
    }
}

/// Returns the terminal rejection shared by success and failure reports.
pub open spec fn reject_terminal(pre: Task, remaining: Set<InstanceId>) -> Transition {
    Transition {
        post: Task { live_instances: remaining, ..pre },
        verdict: Verdict::Rejected(Rejection::AlreadyTerminated),
    }
}

/// Models a failure report, including retry consumption and the terminal-failure case.
pub open spec fn fail(pre: Task, instance_id: InstanceId) -> Transition {
    if !pre.live_instances.contains(instance_id) {
        reject(pre, Rejection::UnknownInstance)
    } else {
        let remaining = pre.live_instances.remove(instance_id);
        if pre.state.is_terminal() {
            reject_terminal(pre, remaining)
        } else if pre.state != TaskState::Running {
            reject(Task { live_instances: remaining, ..pre }, Rejection::NotRunning)
        } else if pre.retries_left != 0 {
            accept(Task {
                state: if remaining.len() == 0 { TaskState::Ready } else { TaskState::Running },
                live_instances: remaining,
                retries_left: sub(pre.retries_left, 1),
                ..pre
            })
        } else {
            accept(Task {
                state: TaskState::Failed,
                live_instances: remaining,
                ..pre
            })
        }
    }
}

/// Models instance-pool removal of a live or unknown instance.
pub open spec fn remove(pre: Task, instance_id: InstanceId) -> Transition {
    if !pre.live_instances.contains(instance_id) {
        reject(pre, Rejection::UnknownInstance)
    } else {
        let remaining = pre.live_instances.remove(instance_id);
        accept(Task {
            state: if pre.state == TaskState::Running && remaining.len() == 0 {
                TaskState::Ready
            } else {
                pre.state
            },
            live_instances: remaining,
            ..pre
        })
    }
}

/// Models cancellation of a non-terminal task and idempotent cancellation of a terminal task.
pub open spec fn cancel(pre: Task) -> Transition {
    if pre.state.is_terminal() {
        accept(pre)
    } else {
        accept(Task { state: TaskState::Cancelled, ..pre })
    }
}

/// Models the successor update performed after a parent task succeeds.
pub open spec fn parent_succeeded(pre: Task) -> Transition {
    if pre.unfinished_parents == 0 {
        reject(pre, Rejection::NoUnfinishedParents)
    } else {
        let remaining = sub(pre.unfinished_parents, 1);
        if remaining != 0 {
            accept(Task { unfinished_parents: remaining, ..pre })
        } else if pre.state.is_terminal() {
            Transition {
                post: Task { unfinished_parents: remaining, ..pre },
                verdict: Verdict::Rejected(Rejection::AlreadyTerminated),
            }
        } else {
            accept(Task {
                state: TaskState::Ready,
                unfinished_parents: remaining,
                ..pre
            })
        }
    }
}

/// Applies one modeled operation to `pre`.
pub open spec fn apply(pre: Task, operation: Operation) -> Transition {
    match operation {
        Operation::Register { instance_id, instance_limit } => {
            register(pre, instance_id, instance_limit)
        }
        Operation::Succeed { instance_id } => succeed(pre, instance_id),
        Operation::Fail { instance_id } => fail(pre, instance_id),
        Operation::Remove { instance_id } => remove(pre, instance_id),
        Operation::Cancel => cancel(pre),
        Operation::ParentSucceeded => parent_succeeded(pre),
    }
}

/// Returns whether one result satisfies every C6 obligation for its operation.
pub open spec fn c6_transition(pre: Task, operation: Operation, result: Transition) -> bool {
    &&& result.post.wf()
    &&& allowed_state_transition(pre.state, result.post.state)
    &&& (pre.state.is_terminal() ==>
        (pre.state == result.post.state && pre.success_count == result.post.success_count))
    &&& match operation {
        Operation::Register { instance_id, instance_limit } => {
            &&& (pre.state.is_terminal() ==> result.verdict == Verdict::Rejected(
                Rejection::AlreadyTerminated,
            ))
            &&& (result.verdict == Verdict::Accepted ==>
                (matches!(pre.state, TaskState::Ready | TaskState::Running)
                    && pre.live_instances.len() < instance_limit
                    && result.post.state == TaskState::Running
                    && result.post.live_instances == pre.live_instances.insert(instance_id)
                    && result.post.success_count == pre.success_count))
        }
        Operation::Succeed { instance_id } => {
            &&& (!pre.live_instances.contains(instance_id) ==>
                (result.verdict == Verdict::Rejected(Rejection::UnknownInstance)
                    && result.post.state == pre.state
                    && result.post.success_count == pre.success_count))
            &&& (pre.state.is_terminal() && pre.live_instances.contains(instance_id) ==>
                result.verdict == Verdict::Rejected(Rejection::AlreadyTerminated))
            &&& (result.verdict == Verdict::Accepted ==>
                (pre.state == TaskState::Running
                    && pre.live_instances.contains(instance_id)
                    && pre.success_count == 0
                    && result.post.state == TaskState::Succeeded
                    && result.post.success_count == 1))
        }
        Operation::Fail { instance_id } => {
            &&& (!pre.live_instances.contains(instance_id) ==>
                (result.verdict == Verdict::Rejected(Rejection::UnknownInstance)
                    && result.post.state == pre.state
                    && result.post.success_count == pre.success_count))
            &&& (pre.state.is_terminal() && pre.live_instances.contains(instance_id) ==>
                result.verdict == Verdict::Rejected(Rejection::AlreadyTerminated))
            &&& (result.verdict == Verdict::Accepted ==>
                (pre.state == TaskState::Running
                    && pre.live_instances.contains(instance_id)
                    && result.post.success_count == pre.success_count
                    && matches!(
                        result.post.state,
                        TaskState::Ready | TaskState::Running | TaskState::Failed
                    )))
        }
        Operation::Remove { instance_id } => {
            &&& (!pre.live_instances.contains(instance_id) ==>
                (result.verdict == Verdict::Rejected(Rejection::UnknownInstance)
                    && result.post.state == pre.state
                    && result.post.success_count == pre.success_count))
            &&& (result.verdict == Verdict::Accepted ==>
                (pre.live_instances.contains(instance_id)
                    && result.post.success_count == pre.success_count))
        }
        Operation::Cancel => {
            &&& result.post.success_count == pre.success_count
            &&& (!pre.state.is_terminal() ==>
                (result.verdict == Verdict::Accepted
                    && result.post.state == TaskState::Cancelled))
        }
        Operation::ParentSucceeded => {
            &&& result.post.success_count == pre.success_count
            &&& (pre.unfinished_parents == 0 ==>
                (result.verdict == Verdict::Rejected(Rejection::NoUnfinishedParents)
                    && result.post.state == pre.state))
            &&& (pre.unfinished_parents == 1 && pre.state.is_terminal() ==>
                (result.verdict == Verdict::Rejected(Rejection::AlreadyTerminated)
                    && result.post.state == pre.state))
            &&& (result.verdict == Verdict::Accepted && pre.unfinished_parents == 1 ==>
                result.post.state == TaskState::Ready)
        }
    }
}

/// Proves that every individual operation preserves C6.
proof fn operation_preserves_c6(pre: Task, operation: Operation)
    requires
        pre.wf(),
    ensures
        c6_transition(pre, operation, apply(pre, operation)),
{
}

/// Returns whether every step and intermediate state in a finite operation sequence satisfies C6.
pub open spec fn valid_trace(pre: Task, operations: Seq<Operation>) -> bool
    decreases operations.len(),
{
    if operations.len() == 0 {
        pre.wf()
    } else {
        let result = apply(pre, operations[0]);
        &&& c6_transition(pre, operations[0], result)
        &&& valid_trace(result.post, operations.drop_first())
    }
}

/// Proves C6 for every finite interleaving that starts in a well-formed state.
pub proof fn c6_holds_for_every_trace(pre: Task, operations: Seq<Operation>)
    requires
        pre.wf(),
    ensures
        valid_trace(pre, operations),
    decreases operations.len(),
{
    if operations.len() != 0 {
        operation_preserves_c6(pre, operations[0]);
        c6_holds_for_every_trace(apply(pre, operations[0]).post, operations.drop_first());
    }
}

/// Proves C6 for every finite trace from the initial state of a regular or termination task.
pub proof fn c6_holds_from_initial(num_parents: nat, retry_limit: nat, operations: Seq<Operation>)
    ensures
        valid_trace(initial(num_parents, retry_limit), operations),
{
    c6_holds_for_every_trace(initial(num_parents, retry_limit), operations);
}

/// Runs no executable code; C6 is proved entirely in ghost code.
fn main() {
}

}
