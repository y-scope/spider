# Task graph

In Spider, a task graph serves as the underlying representation of a job. It is a directed acyclic
graph (DAG) that captures a collection of tasks and the dependency relationships among them.

This document specifies the design and semantics of the task graph.

## Specification

### Task

A task is a vertex in the task graph. Each task contains metadata required for execution, including:

* TDL package name: The identifier of the TDL package that contains the task function
  implementation.
* Task function name: The name of the function that implements the task's logic.
* Other metadata such as maximum number of retries allowed.

Tasks are classified based on their position in the graph:

* Entry task: A task with no parent tasks. It serves as a starting point for execution.
* Input task: A task whose inputs are all job inputs. Every entry task is an input task. An input
  task may still have parent tasks through [control-flow dependencies](#control-flow-dependencies),
  in which case it isn't an entry task.
* Output task: A task whose outputs aren't consumed by any other task, i.e., a task with no
  data-flow child tasks. Its outputs are job outputs. An output task may still have child tasks
  through [control-flow dependencies](#control-flow-dependencies).
* Intermediate task: A task that is neither an input task nor an output task.

### Task inputs

Each task defines a finite, ordered list of task inputs.

* Task inputs are positional and typed.
* Each input position expects exactly one instance of the declared type.

### Task outputs

Each task defines a finite, ordered list of task outputs.

* Task outputs are positional and typed.
* Each output position produces at most one instance of the declared type upon successful task
  execution.

### Task dependencies

There are two types of dependencies between tasks in the task graph: data flow dependencies and
control flow dependencies.

#### Data and data-flow dependencies

A task data-flow dependency represents a data dependency between tasks in a task graph.

Conceptually, the task graph maintains a set of data objects, each of which represents the flow of a
single typed value from one source to one or more destinations.

##### The endpoints of a data object

The source of a data object is exactly one of the following:

* An external job input provided by the job creator, or
* An output of a task in the task graph.

The destination(s) of a data object are zero or more of the following:

* Inputs of tasks in the task graph, or
* The job output.

A data object **may** have multiple destinations, enabling fan-out from a single source.

##### Task-level data-flow dependencies

Within the task graph, a data object implies one or more task data-flow dependencies.

A task data-flow dependency chains a task output of a parent task (the data source) to a task input
of a child task (the data destination).

The type of the task output and the type of the task input **must** match exactly.

**Constraints on task inputs**

* Input tasks:
  * All task inputs must be provided at job creation time.
  * Each task input corresponds to a data object whose source is an external job input.
  * Input tasks must not depend on the output of any other task. They may still wait for other tasks
    through control-flow dependencies.
* Non-input tasks:
  * Every task input must be chained to exactly one output of another task.
  * Each task input corresponds to a data object whose source is a task output.

**Constraints on task outputs**

* A task output may be chained to zero or more task inputs.
  * In this case, the task output serves as the source of a data object consumed by one or more
    downstream task inputs.
* A task output may be dangling.
  * A dangling output is the source of a data object with no task-level destinations and may
    optionally be designated as a job output.

#### Control-flow dependencies

A task control-flow dependency represents an execution ordering constraint between tasks. It is
either implied by a data-flow dependency or declared explicitly.

* If there exists a task data-flow dependency from an output of task **A** to an input of task
  **B**, then **A** is a *data-flow parent* of **B**.
* If task **B** lists task **A** in its `wait_for` list, then **A** is a *control-flow parent* of
  **B**.
* A data-flow parent or a control-flow parent of **B** is a *parent* of **B**, and **B** is a
  *child* of each of its parents.
* The set of all parent–child relationships defines the **directed edges** of the task graph.

The `wait_for` list of a task declares the tasks that must succeed before the task can be scheduled,
without passing any data between them:

* Each entry must reference a task inserted before the task. This keeps the task graph acyclic.
* Entries may repeat, and may reference tasks that are already data-flow parents of the task.
* Each parent is recorded once, whether it's a data-flow parent, a control-flow parent, or both.
* A control-flow child doesn't consume any output of its parent, so a task that other tasks only
  wait for is still an output task, and its outputs are still job outputs.

### Execution implication

In Spider, a task is eligible to be scheduled for execution if and only if all its parent tasks
(data-flow and control-flow) have completed successfully. An entry task is eligible as soon as the
job starts.

### Termination tasks

Termination Tasks

Spider provides a built-in mechanism that enables users to execute custom logic after a task graph
finishes execution. This mechanism defines two types of post-execution stages:

Commit stage: Automatically executed when all tasks in the task graph complete successfully.
Cleanup stage: Automatically executed when the task graph execution is cancelled, or can be
manually triggered after a failed execution.

We refer to these stages collectively as termination tasks. Termination tasks do not produce
outputs or accept explicit inputs. Instead:

Commit tasks can access the inputs of input tasks and the outputs of output tasks.
Cleanup tasks can only access the inputs of input tasks, as they must not assume any
successful execution state within the task graph.

Spider assumes that all termination tasks are idempotent. User implementations must adhere to
this requirement to avoid undefined behavior.

### Execution policy

Spider defines execution policies at the task level, providing the following parameters:

* **Maximum number of retries**: The maximum number of retry attempts allowed for a task after a
  reported failure.
* **Maximum number of concurrent task instances**: The maximum number of task instances that may run
  concurrently. Spider may create multiple instances of the same task to mitigate potential blocking
  or stalled executions.
* **Timeout policy**: Defines time-based controls for task execution. The policy includes two
  thresholds:
  * **Soft timeout**: When a task exceeds the soft timeout, Spider may schedule an additional
    instance of the task to run in parallel, subject to the concurrency limit.
  * **Hard timeout**: When a task exceeds the hard timeout, Spider marks the execution as failed and
    triggers the failure-handling process (e.g., retries or termination).

## Implementation requirements

:::{warning} 🚧 This section is still under construction. :::