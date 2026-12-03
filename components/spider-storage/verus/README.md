# C6: the task state machine

This directory holds a Verus model of the task state machine of `components/spider-storage/src/cache/task.rs`, and the proofs that the model satisfies C6 of `notionsdoc.md` §7.2:

> **C6 | Task state machine, and one success per task.** `Pending → Ready → Running → Succeeded`, `Failed` or `Cancelled`, with `Running → Ready` on a retry. A terminal task accepts no new instance, and an unknown instance is rejected. | always | The task checks under the task's lock: unknown instance, terminal task (§8.5) | Straggler and duplicate-report tests |

The model is a transcription of the production code, not the production code itself: the production control block is asynchronous, holds its lock in a `tokio::sync::Mutex`, and reaches the job cache, the DB layer and the task graph. The model keeps the part that C6 is about: the state of a task, the ids of its live instances, and the number of retries left.

## How to run the proofs

```bash
verus --crate-type=lib components/spider-storage/verus/task_state_machine.rs
```

The expected output is:

```
verification results:: 21 verified, 0 errors
```

Verus writes the compiled crate into the current directory, so run the command from a scratch directory, or use the `task verify` target, which runs it from the repository's build directory.

The proofs were written against Verus `0.2026.05.03.8b81855` (toolchain `1.95.0`). The `task verify` task needs the repository's git submodules, which the `verus` command itself does not.

## What the proofs say

The model states C6 as four claims.

**C6.a, the task state machine.** Every operation of the control block either leaves the task's state alone or moves it along an edge of `allowed_transition`. The terminal states have no outgoing edge, so a terminal task stays terminal.

`allowed_transition` is the transition table of §8.5 of `notionsdoc.md`, with two edges that C6's arrow chain leaves out:

| Edge | Why the implementation has it |
| --- | --- |
| `Pending → Cancelled` | A job can be aborted while one of its tasks still waits for a parent. §8.5 gives the cancel rule: a non-terminal task becomes `Cancelled`. |
| `Ready → Cancelled` | The same, for a task that has not run yet. |

The arrow chain in C6 also attributes `Running → Ready` to a retry alone. The implementation moves a task back to `Ready` in two cases: a failure with a retry left and no other live instance, and the removal of the last live instance of a dead execution manager (§8.5, "Remove an instance"). The proof covers both.

**C6.b, one success per task.** The control block counts the success reports it admits in a ghost counter. The counter never exceeds one, because a task that admitted a success is `Succeeded`, and only a `Running` task can be admitted a success. The model's `main` checks the counter after a success, after a rejected second success, and after a rejected registration.

**C6.c, a terminal task accepts no new instance.** Registering an instance on a terminal task fails, and the task's state and its live instances stay as they were.

**C6.d, an unknown instance is rejected.** A success or a failure report for an instance that is not live fails. A report for a live instance of a terminal task also fails, and the instance leaves the pool, which is what §8.5 requires of the check order.

## The correspondence with the production code

| Model | Production |
| --- | --- |
| `TaskState` | `spider_core::task::TaskState` |
| `TaskState::is_terminal_spec` | `TaskState::is_terminal` |
| `allowed_transition` | The transition table of §2.2 and §8.5 |
| `InstancePool` | `InstancePool` in `cache/task.rs` |
| `InstancePool::create`, `is_full`, `add`, `remove`, `contains`, `is_empty` | The same functions in `cache/task.rs` |
| `RetryCounter::new`, `retry` | The same functions in `cache/task.rs` |
| `TaskControlBlockBase::create` | The construction of `TaskControlBlockBase` in `SharedTaskControlBlock::create` |
| `TaskControlBlockBase::register_task_instance` | `TaskControlBlockBase::register_task_instance` |
| `TaskControlBlockBase::ensure_registrable` | `TaskControlBlockBase::ensure_registrable` |
| `TaskControlBlockBase::add_task_instance` | `TaskControlBlockBase::add_task_instance` |
| `TaskControlBlockBase::admit_success` | `TaskControlBlockBase::admit_success` |
| `TaskControlBlockBase::succeed_task_instance` | `TaskControlBlockBase::succeed_task_instance` |
| `TaskControlBlockBase::fail_task_instance` | `TaskControlBlockBase::fail_task_instance` |
| `TaskControlBlockBase::force_remove_task_instance` | `TaskControlBlockBase::force_remove_task_instance` |
| `TaskControlBlockBase::cancel_non_terminal` | `TaskControlBlockBase::cancel_non_terminal` |
| `TaskControlBlockBase::parent_succeeded` | The successor bookkeeping in `SharedTaskControlBlock::succeed_task_instance` |

The model differs from the production code in these ways:

- The model has no `tdl_context` and no `timeout_policy`. Neither takes part in the state machine.
- The model has no error message. `TaskState::Failed(String)` carries one in the production code, and the message does not affect the state machine.
- The model's instance pool holds its ids in `HashSetWithView<u64>`. The production pool holds them in a `HashSet<TaskInstanceId>`, and `TaskInstanceId` is a `u64` alias. The wrapper is vstd's spec'd view of `std::collections::HashSet`.
- The model counts the admitted successes in a ghost counter, which has no run-time counterpart.
- The model keeps `num_parents`, the number of a task's parents, and `max_num_retries_allowed`, the task's retry limit. The production control block keeps neither: the total number of parents was read only by `SharedTaskControlBlock::reset`, and the retry limit was read only by `RetryCounter::reset`.
- The model's `InstancePool::create` clamps the instance limit with `if max_num_instances < 1 { 1 } else { max_num_instances }` instead of `max(max_num_instances, 1)`, because Verus has no specification for `std::cmp::max`.
- The model has no `SharedTaskControlBlock::reset`. That function was never called, and it would have broken C6: it moved a terminal task back to `Ready` or `Pending`, which un-terminates a task and lets it succeed twice. It was removed, together with the two fields that only it read.

## What the proofs assume

- **The task lock serializes the operations.** The model's functions take `&mut self`, which is what the task's lock gives the production code. The proof says nothing about the lock itself.
- **The callers honour the preconditions.** The model's functions have `requires` clauses: the control block holds its invariant, and `add_task_instance` runs on a `Ready` or `Running` task only. The production code establishes the same facts at the same points.
- **The count of unfinished parents is correct.** The model proves that the count only decreases and stays within the number of parents. That the count equals the number of predecessors that have not succeeded is C7, and it is not proved here.
- **The model is the production code.** The correspondence above is by transcription and review. The proofs are about the model; that the model matches the production code is an assumption, not a theorem.

## What the proofs do not cover

- The job's count of unfinished tasks, and the outputs a task writes (C7 and C8).
- The concurrency of the reports, the locks, and the tree (chapters 5 and 8).
- The commit and cleanup tasks, whose control block is a `TerminationTaskControlBlock` and whose state machine the model does not mirror.

## Checking that the proofs have teeth

Each of these mutations of the model breaks the verification. Copy the model, apply the change, and run the same command.

| Mutation | What breaks |
| --- | --- |
| `succeed_task_instance` leaves the state at `Running` instead of `Succeeded` | C6.b: a second success is admitted. |
| `cancel_non_terminal` overwrites a terminal state | C6.a: a terminal state has an outgoing edge. |
| `succeed_task_instance` drops the "the instance is live" check | C6.d: an unknown instance is accepted. |
| `fail_task_instance` sets `Pending` instead of `Failed` | C6.a: the state moves along an edge that the table does not have. |
| `ensure_registrable` admits a `Succeeded` task | C6.c: a terminal task accepts a new instance. |
