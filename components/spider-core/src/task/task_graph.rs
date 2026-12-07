use semver::Version;
use semver::VersionReq;
use serde::Deserialize;
use serde::Serialize;
use serde::de::MapAccess;
use serde::de::Visitor;
use serde::de::{self};
use serde::ser::SerializeMap;
use serde::ser::SerializeSeq;
use serde::ser::Serializer;
use strum::AsRefStr;
use strum::EnumCount;
use strum::EnumIter;
use strum::IntoEnumIterator;

use crate::compression::decode_zstd_bytes;
use crate::compression::encode_zstd_bytes;
use crate::task::DataTypeDescriptor;
use crate::task::Error;

/// A unique identifier for a task within a task graph, assigned based on insertion order.
///
/// The task graph maintains tasks in topologically sorted order according to their insertion
/// sequence, ensuring that dependencies are always inserted before their dependents.
///
/// # Note
///
/// This type differs from [`crate::types::id::TaskId`]:
///
/// * [`TaskIndex`]: Local to a specific task graph instance, zero-based sequential identifier.
/// * [`crate::types::id::TaskId`]: Globally unique identifier for persisted tasks in storage.
pub type TaskIndex = usize;

/// A unique identifier for a data-flow dependency within a task graph, assigned based on insertion
/// order.
pub type DataflowDependencyIndex = usize;

/// A unique identifier for a task input/output in the task graph, including the task index and the
/// position of the input/output within that task.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskInputOutputIndex {
    pub task_idx: TaskIndex,
    pub position: usize,
}

/// The TDL context for a task, containing the package name and task function name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TdlContext {
    /// The TDL package containing the task function to execute.
    pub package: String,

    /// The TDL function name to execute within the package.
    pub task_func: String,
}

/// Timeout policy for a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeoutPolicy {
    /// The soft timeout for the task, in milliseconds. If the task's execution exceeds this
    /// duration, Spider may create a new task instance to mitigate potential blocking or stalled
    /// executions.
    ///
    /// Default to 150,000ms (2.5 minutes).
    ///
    /// Must be within the range of [[`MIN_TIMEOUT_MS`], [`MAX_TIMEOUT_MS`]] (inclusive).
    pub soft_timeout_ms: u64,

    /// The hard timeout for the task, in milliseconds. If the task's execution exceeds this
    /// duration, the task will be terminated and considered failed.
    ///
    /// Default to 300,000ms (5 minutes).
    ///
    /// Must be greater than or equal to [`MIN_TIMEOUT_MS`].
    ///
    /// Must be greater than `soft_timeout_ms`.
    ///
    /// Must be smaller than or equal to [`MAX_TIMEOUT_MS`].
    pub hard_timeout_ms: u64,
}

impl TimeoutPolicy {
    /// Validates the timeout policy.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`Error::InvalidTimeoutPolicy`] if:
    ///   * `soft_timeout_ms` is less than [`MIN_TIMEOUT_MS`] or greater than [`MAX_TIMEOUT_MS`].
    ///   * `hard_timeout_ms` is less than [`MIN_TIMEOUT_MS`] or greater than [`MAX_TIMEOUT_MS`].
    ///   * `hard_timeout_ms` is less than or equal to `soft_timeout_ms`.
    fn validate(&self) -> Result<(), Error> {
        if self.soft_timeout_ms < MIN_TIMEOUT_MS {
            return Err(Error::InvalidTimeoutPolicy(format!(
                "`soft_timeout_ms` must be >= {MIN_TIMEOUT_MS}ms"
            )));
        }
        if self.soft_timeout_ms > MAX_TIMEOUT_MS {
            return Err(Error::InvalidTimeoutPolicy(format!(
                "`soft_timeout_ms` must be <= {MAX_TIMEOUT_MS}ms"
            )));
        }
        if self.hard_timeout_ms < MIN_TIMEOUT_MS {
            return Err(Error::InvalidTimeoutPolicy(format!(
                "`hard_timeout_ms` must be >= {MIN_TIMEOUT_MS}ms"
            )));
        }
        if self.hard_timeout_ms > MAX_TIMEOUT_MS {
            return Err(Error::InvalidTimeoutPolicy(format!(
                "`hard_timeout_ms` must be <= {MAX_TIMEOUT_MS}ms"
            )));
        }
        if self.hard_timeout_ms <= self.soft_timeout_ms {
            return Err(Error::InvalidTimeoutPolicy(
                "`hard_timeout_ms` must be greater than `soft_timeout_ms`".to_owned(),
            ));
        }
        Ok(())
    }
}

impl Default for TimeoutPolicy {
    fn default() -> Self {
        Self {
            soft_timeout_ms: 150_000,
            hard_timeout_ms: 300_000,
        }
    }
}

/// Execution policy for a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPolicy {
    /// The maximum number of retry attempts for a task in case of failure.
    ///
    /// Default to 0.
    pub max_num_retry: u32,

    /// The maximum number of concurrent task instances allowed for a task.
    ///
    /// Default to 1.
    pub max_num_instances: u32,

    /// The timeout policy for task execution.
    #[serde(default)]
    pub timeout_policy: TimeoutPolicy,
}

impl ExecutionPolicy {
    /// Validates the execution policy.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`Error::InvalidExecutionPolicy`] if `max_num_instances` is 0 (i.e., no task instance can
    ///   be executed).
    ///
    /// ## Forwarded from calls
    ///
    /// * [`TimeoutPolicy::validate`]'s errors.
    fn validate(&self) -> Result<(), Error> {
        if self.max_num_instances == 0 {
            return Err(Error::InvalidExecutionPolicy(
                "`max_num_instances` must be greater than 0".to_owned(),
            ));
        }
        self.timeout_policy.validate()
    }
}

impl Default for ExecutionPolicy {
    fn default() -> Self {
        Self {
            max_num_retry: 0,
            max_num_instances: 1,
            timeout_policy: TimeoutPolicy::default(),
        }
    }
}

/// An in-memory representation of a task within a task graph.
///
/// This structure maintains:
///
/// * TDL context (including package name and task function name).
/// * Execution policy (e.g., retry and concurrency settings).
/// * Task inputs and outputs, represented as data-flow dependencies (positionally).
/// * Parent and child tasks, connected by data-flow or control-flow dependencies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task {
    idx: TaskIndex,
    tdl_context: TdlContext,
    execution_policy: ExecutionPolicy,
    has_only_job_inputs: bool,
    parent_indices: Vec<TaskIndex>,
    has_control_only_parents: bool,
    child_indices: Vec<TaskIndex>,
    has_dataflow_children: bool,
    input_dep_indices: Vec<DataflowDependencyIndex>,
    output_dep_indices: Vec<DataflowDependencyIndex>,
}

impl Task {
    #[must_use]
    pub const fn get_index(&self) -> TaskIndex {
        self.idx
    }

    #[must_use]
    pub const fn get_num_parents(&self) -> usize {
        self.parent_indices.len()
    }

    #[must_use]
    pub const fn get_num_children(&self) -> usize {
        self.child_indices.len()
    }

    /// # Returns
    ///
    /// Whether all inputs of this task are job inputs. Such a task is considered an input task.
    #[must_use]
    pub const fn is_input_task(&self) -> bool {
        self.has_only_job_inputs
    }

    /// # Returns
    ///
    /// Whether this task has no parent tasks. A task with no parent tasks is considered an entry
    /// task.
    #[must_use]
    pub const fn is_entry_task(&self) -> bool {
        self.parent_indices.is_empty()
    }

    /// # Returns
    ///
    /// Whether no other task consumes any output of this task. Such a task is considered an output
    /// task.
    #[must_use]
    pub const fn is_output_task(&self) -> bool {
        !self.has_dataflow_children
    }

    #[must_use]
    pub const fn get_parent_indices(&self) -> &[TaskIndex] {
        self.parent_indices.as_slice()
    }

    #[must_use]
    pub const fn get_child_indices(&self) -> &[TaskIndex] {
        self.child_indices.as_slice()
    }

    #[must_use]
    pub const fn get_input_dep_indices(&self) -> &[DataflowDependencyIndex] {
        self.input_dep_indices.as_slice()
    }

    #[must_use]
    pub const fn get_output_dep_indices(&self) -> &[DataflowDependencyIndex] {
        self.output_dep_indices.as_slice()
    }

    #[must_use]
    pub const fn get_tdl_context(&self) -> &TdlContext {
        &self.tdl_context
    }

    #[must_use]
    pub const fn get_execution_policy(&self) -> &ExecutionPolicy {
        &self.execution_policy
    }

    /// Creates a task with no child tasks.
    ///
    /// # Returns
    ///
    /// The newly created task.
    fn new(
        idx: TaskIndex,
        tdl_context: TdlContext,
        execution_policy: Option<ExecutionPolicy>,
        has_only_job_inputs: bool,
        input_dep_indices: Vec<DataflowDependencyIndex>,
        output_dep_indices: Vec<DataflowDependencyIndex>,
        parent_indices: ParentIndices,
    ) -> Self {
        let has_control_only_parents = parent_indices
            .tagged_indices
            .iter()
            .any(|tagged_parent_idx| tagged_parent_idx.parent_source == ParentSource::WaitFor);
        Self {
            idx,
            tdl_context,
            execution_policy: execution_policy.unwrap_or_default(),
            has_only_job_inputs,
            parent_indices: parent_indices
                .tagged_indices
                .into_iter()
                .map(|tagged_parent_idx| tagged_parent_idx.task_idx)
                .collect(),
            has_control_only_parents,
            child_indices: Vec::new(),
            has_dataflow_children: false,
            input_dep_indices,
            output_dep_indices,
        }
    }

    /// Adds a task index as a child.
    ///
    /// # NOTE
    ///
    /// There is no validation on the uniqueness of the child index. The caller must ensure that the
    /// index is unique to avoid duplicate child relationships.
    fn add_child(&mut self, idx: TaskIndex) {
        self.child_indices.push(idx);
    }

    /// Computes the parent tasks that this task depends on only through control flow.
    ///
    /// # Returns
    ///
    /// The indices of the parent tasks not referenced by `input_sources`, sorted in ascending order
    /// without duplicates.
    fn compute_wait_for(&self, input_sources: Option<&[TaskInputOutputIndex]>) -> Vec<TaskIndex> {
        if !self.has_control_only_parents {
            return Vec::new();
        }
        let Some(input_sources) = input_sources else {
            return self.parent_indices.clone();
        };
        let mut dataflow_parent_indices: Vec<TaskIndex> = input_sources
            .iter()
            .map(|input_source| input_source.task_idx)
            .collect();
        dataflow_parent_indices.sort_unstable();
        dataflow_parent_indices.dedup();

        // `parent_indices` is sorted without duplicates and contains every data-flow parent, as
        // computed by `TaskGraph::validate_and_compute_parent_indices`.
        let mut dataflow_parent_idx_iter = dataflow_parent_indices.into_iter().peekable();
        self.parent_indices
            .iter()
            .copied()
            .filter(|parent_idx| dataflow_parent_idx_iter.next_if_eq(parent_idx).is_none())
            .collect()
    }
}

/// Represents a data-flow dependency connecting tasks in a task graph.
///
/// # Semantics
///
/// * The data type is marked using [`DataTypeDescriptor`] to ensure type safety across the
///   dependency.
/// * An optional source indicating where the data originates:
///   * `None` if the data is an initial input to the graph.
///   * A specific task output in the graph otherwise.
/// * A list of destinations indicating where the data is consumed in the graph as a task input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataflowDependency {
    index: DataflowDependencyIndex,
    type_descriptor: DataTypeDescriptor,
    src: Option<TaskInputOutputIndex>,
    dst: Vec<TaskInputOutputIndex>,
}

impl DataflowDependency {
    #[must_use]
    pub const fn get_index(&self) -> DataflowDependencyIndex {
        self.index
    }

    #[must_use]
    pub const fn get_type_descriptor(&self) -> &DataTypeDescriptor {
        &self.type_descriptor
    }

    #[must_use]
    pub const fn get_src(&self) -> Option<TaskInputOutputIndex> {
        self.src
    }

    #[must_use]
    pub const fn get_dst(&self) -> &Vec<TaskInputOutputIndex> {
        &self.dst
    }

    const fn new(
        index: DataflowDependencyIndex,
        type_descriptor: DataTypeDescriptor,
        src: Option<TaskInputOutputIndex>,
    ) -> Self {
        Self {
            index,
            type_descriptor,
            src,
            dst: Vec::new(),
        }
    }

    fn add_dst(&mut self, dst: TaskInputOutputIndex) {
        self.dst.push(dst);
    }
}

/// A self-contained descriptor of a task that captures all information needed for task creation.
///
/// This structure serves two primary purposes:
/// * **Task Creation**: Provides all parameters required by [`TaskGraph::insert_task`] to add a new
///   task to a graph.
/// * **Serialization**: Enables task graph serialization by capturing insertion-time information
///   that can be replayed during deserialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDescriptor {
    /// The TDL context containing the package name and task function name.
    pub tdl_context: TdlContext,

    /// The execution policy for the task.
    ///
    /// Defaults to `None` for using the default execution policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_policy: Option<ExecutionPolicy>,

    /// The data types of the task's positional inputs, in order.
    pub inputs: Vec<DataTypeDescriptor>,

    /// The data types of the task's positional outputs, in order.
    pub outputs: Vec<DataTypeDescriptor>,

    /// The source of each positional input.
    ///
    /// * `Some(sources)`: Each input comes from a specific task output in the graph. The vector
    ///   length must match the length of `inputs`.
    /// * `None`: All inputs are graph inputs (i.e., external inputs with no source tasks). This
    ///   indicates the task is an input task to the graph.
    pub input_sources: Option<Vec<TaskInputOutputIndex>>,

    /// Tasks that must succeed before this task can be scheduled, in addition to the tasks implied
    /// by `input_sources`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_for: Vec<TaskIndex>,
}

/// A self-contained descriptor of a termination task that captures all information needed for a
/// termination task creation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminationTaskDescriptor {
    /// The TDL context containing the package name and task function name.
    pub tdl_context: TdlContext,

    /// The execution policy for the task.
    ///
    /// Defaults to `None` for using the default execution policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_policy: Option<ExecutionPolicy>,
}

/// An in-memory representation of a directed acyclic graph (DAG) of tasks and their dependencies.
#[derive(Debug, PartialEq, Eq, Default)]
pub struct TaskGraph {
    dataflow_deps: Vec<DataflowDependency>,
    tasks: Vec<Task>,
    commit_task: Option<TerminationTaskDescriptor>,
    cleanup_task: Option<TerminationTaskDescriptor>,
}

impl TaskGraph {
    /// Loads a task graph from a serialized task graph in JSON format.
    ///
    /// # Returns
    ///
    /// The deserialized task graph on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`serde_json::from_str`]'s errors, as [`Error::SerdeJsonError`].
    pub fn from_json(json_str: &str) -> Result<Self, Error> {
        serde_json::from_str(json_str).map_err(Into::into)
    }

    /// Loads a task graph from the bytes of a serialized task graph in JSON format.
    ///
    /// # Returns
    ///
    /// The deserialized task graph on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`serde_json::from_slice`]'s errors, as [`Error::SerdeJsonError`].
    pub fn from_json_bytes(json: &[u8]) -> Result<Self, Error> {
        serde_json::from_slice(json).map_err(Error::from)
    }

    /// Loads a task graph from a zstd-compressed serialized task graph in JSON format.
    ///
    /// # Returns
    ///
    /// The deserialized task graph on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`decode_zstd_bytes`]'s errors.
    /// * [`Self::from_json_bytes`]'s errors.
    pub fn from_zstd_compressed_json(bytes: &[u8]) -> Result<Self, Error> {
        Self::from_json_bytes(&decode_zstd_bytes(bytes)?)
    }

    /// Loads a task graph from a serialized task graph in `MessagePack` format.
    ///
    /// # Returns
    ///
    /// The deserialized task graph on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`rmp_serde::from_slice`]'s errors, as [`Error::RmpSerdeDecodeError`].
    pub fn from_msgpack(bytes: &[u8]) -> Result<Self, Error> {
        rmp_serde::from_slice(bytes).map_err(Into::into)
    }

    /// Factory function.
    ///
    /// # Returns
    ///
    /// An empty task graph with optional termination tasks on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`ExecutionPolicy::validate`]'s errors.
    pub fn new(
        commit_task: Option<TerminationTaskDescriptor>,
        cleanup_task: Option<TerminationTaskDescriptor>,
    ) -> Result<Self, Error> {
        if let Some(ref task) = commit_task
            && let Some(ref policy) = task.execution_policy
        {
            policy.validate()?;
        }
        if let Some(ref task) = cleanup_task
            && let Some(ref policy) = task.execution_policy
        {
            policy.validate()?;
        }
        Ok(Self {
            dataflow_deps: Vec::new(),
            tasks: Vec::new(),
            commit_task,
            cleanup_task,
        })
    }

    /// Serializes the task graph into JSON format.
    ///
    /// # Returns
    ///
    /// The serialized task graph as a JSON string.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`serde_json::to_string`]'s errors, as [`Error::SerdeJsonError`].
    pub fn to_json(&self) -> Result<String, Error> {
        serde_json::to_string(&self).map_err(Into::into)
    }

    /// Serializes the task graph into zstd-compressed JSON format.
    ///
    /// # Returns
    ///
    /// The zstd-compressed serialized task graph as bytes.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`serde_json::to_vec`]'s errors.
    /// * [`encode_zstd_bytes`]'s errors, as [`Error::CompressionError`].
    pub fn to_zstd_compressed_json(&self) -> Result<Vec<u8>, Error> {
        let json = serde_json::to_vec(self)?;
        encode_zstd_bytes(&json).map_err(Error::from)
    }

    /// Serializes the task graph into `MessagePack` format.
    ///
    /// # Returns
    ///
    /// The serialized task graph as a `MessagePack` byte vector.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`rmp_serde::to_vec_named`]'s errors, as [`Error::RmpSerdeEncodeError`].
    pub fn to_msgpack(&self) -> Result<Vec<u8>, Error> {
        rmp_serde::to_vec_named(&self).map_err(Into::into)
    }

    /// Inserts a new task into the graph with the given details.
    ///
    /// The task graph is only updated after the task descriptor has been validated. If the
    /// validation fails, the task graph remains unchanged.
    ///
    /// # Returns
    ///
    /// The index of the newly inserted task on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`ExecutionPolicy::validate`]'s errors.
    /// * [`Self::validate_and_retrieve_input_dep_indices`]'s errors.
    /// * [`Self::validate_and_compute_parent_indices`]'s errors.
    ///
    /// # Panics
    ///
    /// Panics if any computed parent task index references a non-existent task, which indicates a
    /// bug in the task graph implementation.
    pub fn insert_task(&mut self, task_descriptor: TaskDescriptor) -> Result<TaskIndex, Error> {
        let TaskDescriptor {
            tdl_context,
            execution_policy,
            inputs,
            outputs,
            input_sources,
            wait_for,
        } = task_descriptor;
        if let Some(execution_policy) = &execution_policy {
            execution_policy.validate()?;
        }

        let has_only_job_inputs = input_sources.is_none();
        let sourced_input_dep_indices = input_sources
            .as_deref()
            .map(|input_sources| {
                self.validate_and_retrieve_input_dep_indices(&inputs, input_sources)
            })
            .transpose()?;
        let parent_indices =
            self.validate_and_compute_parent_indices(input_sources.as_deref(), wait_for)?;

        let task_idx = self.get_next_task_index();
        let input_dep_indices = match sourced_input_dep_indices {
            Some(sourced_input_dep_indices) => {
                self.connect_sourced_inputs(task_idx, &sourced_input_dep_indices);
                sourced_input_dep_indices
            }
            None => self.create_job_inputs(task_idx, inputs),
        };
        for TaggedParentIndex {
            task_idx: parent_idx,
            parent_source,
        } in &parent_indices.tagged_indices
        {
            let parent_task = self
                .tasks
                .get_mut(*parent_idx)
                .expect("parent indices should be validated in the previous step");
            parent_task.add_child(task_idx);
            if *parent_source == ParentSource::InputSource {
                parent_task.has_dataflow_children = true;
            }
        }

        let mut output_dep_indices: Vec<DataflowDependencyIndex> = Vec::new();
        for (position, output_type) in outputs.into_iter().enumerate() {
            let output_dep_idx = self.get_next_dataflow_dep_index();
            let output_dep = DataflowDependency::new(
                output_dep_idx,
                output_type,
                Some(TaskInputOutputIndex { task_idx, position }),
            );
            self.dataflow_deps.push(output_dep);
            output_dep_indices.push(output_dep_idx);
        }

        self.tasks.push(Task::new(
            task_idx,
            tdl_context,
            execution_policy,
            has_only_job_inputs,
            input_dep_indices,
            output_dep_indices,
            parent_indices,
        ));
        Ok(task_idx)
    }

    /// Retrieves a reference to task from the given task index.
    ///
    /// # Returns
    ///
    /// * [`Some(&Task)`] if the task index is valid.
    /// * [`None`] if the task index is out of bounds.
    #[must_use]
    pub fn get_task(&self, index: TaskIndex) -> Option<&Task> {
        self.tasks.get(index)
    }

    /// # Returns
    ///
    /// A vector of data-flow dependency indices that are inputs to the task graph. It is guaranteed
    /// that these indices are sorted in ascending order.
    #[must_use]
    pub fn get_task_graph_input_indices(&self) -> Vec<DataflowDependencyIndex> {
        self.tasks
            .iter()
            .filter(|task| task.is_input_task())
            .flat_map(|task| task.input_dep_indices.clone())
            .collect()
    }

    /// # Returns
    ///
    /// A vector of data-flow dependency indices that are outputs of the task graph. It is
    /// guaranteed that these indices are sorted in ascending order.
    #[must_use]
    pub fn get_task_graph_output_indices(&self) -> Vec<DataflowDependencyIndex> {
        self.tasks
            .iter()
            .filter(|task| task.is_output_task())
            .flat_map(|task| task.output_dep_indices.clone())
            .collect()
    }

    /// Retrieves a reference to the specified task input as a data-flow dependency.
    ///
    /// # Returns
    ///
    /// * [`Some(&DataflowDependency)`] if the task and input position are valid.
    /// * [`None`] if the task index or input position is out of bounds.
    #[must_use]
    pub fn get_task_input(&self, index: TaskInputOutputIndex) -> Option<&DataflowDependency> {
        let input_dep_idx = self
            .get_task(index.task_idx)?
            .input_dep_indices
            .get(index.position)?;
        self.dataflow_deps.get(*input_dep_idx)
    }

    /// Retrieves a reference to the specified task output as a data-flow dependency.
    ///
    /// # Returns
    ///
    /// * [`Some(&DataflowDependency)`] if the task and output position are valid.
    /// * [`None`] if the task index or output position is out of bounds.
    #[must_use]
    pub fn get_task_output(&self, index: TaskInputOutputIndex) -> Option<&DataflowDependency> {
        let output_dep_idx = self
            .get_task(index.task_idx)?
            .output_dep_indices
            .get(index.position)?;
        self.dataflow_deps.get(*output_dep_idx)
    }

    #[must_use]
    pub const fn get_num_tasks(&self) -> usize {
        self.tasks.len()
    }

    #[must_use]
    pub const fn get_num_dataflow_deps(&self) -> usize {
        self.dataflow_deps.len()
    }

    #[must_use]
    pub const fn get_commit_task_descriptor(&self) -> Option<&TerminationTaskDescriptor> {
        self.commit_task.as_ref()
    }

    #[must_use]
    pub const fn get_cleanup_task_descriptor(&self) -> Option<&TerminationTaskDescriptor> {
        self.cleanup_task.as_ref()
    }

    /// Validates the control-flow dependencies of the task to be inserted, and computes its parent
    /// tasks.
    ///
    /// The parent tasks are the tasks referenced by `input_sources` and the tasks in `wait_for`.
    ///
    /// # Returns
    ///
    /// The parent task indices, each tagged with the source that references it, on success.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`Error::InvalidTaskWaitFor`] if any entry of `wait_for` doesn't reference an existing
    ///   task.
    fn validate_and_compute_parent_indices(
        &self,
        input_sources: Option<&[TaskInputOutputIndex]>,
        wait_for: Vec<TaskIndex>,
    ) -> Result<ParentIndices, Error> {
        let num_tasks = self.get_num_tasks();
        if let Some((position, task_idx)) = wait_for
            .iter()
            .enumerate()
            .find(|(_, task_idx)| **task_idx >= num_tasks)
        {
            return Err(Error::InvalidTaskWaitFor {
                position,
                task_idx: *task_idx,
            });
        }

        let mut tagged_parent_indices: Vec<TaggedParentIndex> = input_sources
            .unwrap_or_default()
            .iter()
            .map(|input_source| TaggedParentIndex {
                task_idx: input_source.task_idx,
                parent_source: ParentSource::InputSource,
            })
            .chain(wait_for.into_iter().map(|task_idx| TaggedParentIndex {
                task_idx,
                parent_source: ParentSource::WaitFor,
            }))
            .collect();
        // Sort by both fields rather than by the task index alone, so that a task's data-flow entry
        // precedes its `wait_for` entries and is the one kept by `dedup_by_key`.
        tagged_parent_indices.sort_unstable();
        tagged_parent_indices.dedup_by_key(|tagged_parent_idx| tagged_parent_idx.task_idx);
        Ok(ParentIndices {
            tagged_indices: tagged_parent_indices,
        })
    }

    /// Adds each input of the task to be inserted as a destination of the data-flow dependency at
    /// the same position in `sourced_input_dep_indices`.
    ///
    /// # Panics
    ///
    /// Panics if any of `sourced_input_dep_indices` references a non-existent data-flow dependency,
    /// which indicates a bug in the task graph implementation.
    fn connect_sourced_inputs(
        &mut self,
        task_idx: TaskIndex,
        sourced_input_dep_indices: &[DataflowDependencyIndex],
    ) {
        for (position, input_dep_idx) in sourced_input_dep_indices.iter().enumerate() {
            self.dataflow_deps
                .get_mut(*input_dep_idx)
                .expect("input dep indices should be validated in the previous step")
                .add_dst(TaskInputOutputIndex { task_idx, position });
        }
    }

    /// Creates a new data-flow dependency without a source task for each input of the task to be
    /// inserted.
    ///
    /// # Returns
    ///
    /// A vector of the created data-flow dependency indices, in the same order as `inputs`.
    fn create_job_inputs(
        &mut self,
        task_idx: TaskIndex,
        inputs: Vec<DataTypeDescriptor>,
    ) -> Vec<DataflowDependencyIndex> {
        let mut input_dep_indices = Vec::new();
        for (position, input_type) in inputs.into_iter().enumerate() {
            let input_dep_idx = self.get_next_dataflow_dep_index();
            let mut input_dep = DataflowDependency::new(input_dep_idx, input_type, None);
            input_dep.add_dst(TaskInputOutputIndex { task_idx, position });
            self.dataflow_deps.push(input_dep);
            input_dep_indices.push(input_dep_idx);
        }
        input_dep_indices
    }

    /// Validates the given inputs and retrieves their corresponding data-flow dependency indices.
    ///
    /// # Returns
    ///
    /// A vector of data-flow dependency indices corresponding to the validated input sources, in
    /// the same order as those input sources.
    ///
    /// # Errors
    ///
    /// ## Returned directly
    ///
    /// * [`Error::InvalidTaskInputs`] if:
    ///   * `input` is empty, since a task without inputs can't have input sources.
    ///   * The number of inputs doesn't match the number of input sources.
    ///   * The given input doesn't correspond to a valid task output in the graph.
    ///   * The type of input doesn't match the type of its corresponding input source.
    fn validate_and_retrieve_input_dep_indices(
        &self,
        input: &[DataTypeDescriptor],
        input_sources: &[TaskInputOutputIndex],
    ) -> Result<Vec<DataflowDependencyIndex>, Error> {
        let mut input_dep_indices = Vec::new();
        let num_inputs = input.len();
        if num_inputs == 0 {
            return Err(Error::InvalidTaskInputs(
                "input task cannot have input sources specified".to_owned(),
            ));
        }
        let num_input_sources = input_sources.len();
        if num_inputs != num_input_sources {
            return Err(Error::InvalidTaskInputs(format!(
                "mismatched number of positional inputs ({num_inputs}) and input sources \
                 ({num_input_sources})."
            )));
        }
        for (input_position, src_idx) in input_sources.iter().enumerate() {
            let dataflow_dep = self.get_task_output(*src_idx).ok_or_else(|| {
                Error::InvalidTaskInputs(format!(
                    "invalid input source at position {input_position} with task output index: \
                     {src_idx:?}",
                ))
            })?;
            let expected_type = &input[input_position];
            let actual_type = dataflow_dep.get_type_descriptor();
            if expected_type == actual_type {
                input_dep_indices.push(dataflow_dep.get_index());
                continue;
            }
            return Err(Error::InvalidTaskInputs(format!(
                "mismatched input type for input at position {input_position}: expected \
                 {expected_type:?}, found {actual_type:?}",
            )));
        }
        Ok(input_dep_indices)
    }

    const fn get_next_dataflow_dep_index(&self) -> DataflowDependencyIndex {
        self.dataflow_deps.len()
    }

    const fn get_next_task_index(&self) -> TaskIndex {
        self.tasks.len()
    }

    /// Serializes the tasks as a sequence of [`TaskDescriptor`].
    ///
    /// # Type Parameters
    ///
    /// * `SequenceSerializer` - Serializer for the sequence of task descriptors.
    ///
    /// # Returns
    ///
    /// `Ok(())` on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`SerializeSeq::serialize_element`]'s errors.
    ///
    /// # Panics
    ///
    /// This method panics to signal internal consistency violations (indicative of a bug in the
    /// task graph implementation).
    fn serialize_tasks_as_task_descriptor_seq<SequenceSerializer: SerializeSeq>(
        &self,
        sequence: &mut SequenceSerializer,
    ) -> Result<(), SequenceSerializer::Error> {
        for task in &self.tasks {
            let inputs: Vec<_> = task
                .get_input_dep_indices()
                .iter()
                .map(|input_dep_idx| {
                    self.dataflow_deps
                        .get(*input_dep_idx)
                        .expect("input dep idx should reference to a valid data-flow dep")
                        .get_type_descriptor()
                        .clone()
                })
                .collect();
            let outputs: Vec<_> = task
                .get_output_dep_indices()
                .iter()
                .map(|output_dep_idx| {
                    self.dataflow_deps
                        .get(*output_dep_idx)
                        .expect("output dep idx should reference to a valid data-flow dep")
                        .get_type_descriptor()
                        .clone()
                })
                .collect();
            let input_sources: Option<Vec<_>> = if task.is_input_task() {
                None
            } else {
                Some(
                    task.get_input_dep_indices()
                        .iter()
                        .map(|input_dep_idx| {
                            self.dataflow_deps
                                .get(*input_dep_idx)
                                .expect("input dep idx should reference to a valid data-flow dep")
                                .src
                                .expect("src must exist for non-input tasks")
                        })
                        .collect(),
                )
            };
            let wait_for = task.compute_wait_for(input_sources.as_deref());
            let execution_policy = if task.execution_policy == ExecutionPolicy::default() {
                None
            } else {
                Some(task.execution_policy.clone())
            };
            let task_descriptor = TaskDescriptor {
                tdl_context: task.tdl_context.clone(),
                execution_policy,
                inputs,
                outputs,
                input_sources,
                wait_for,
            };
            sequence.serialize_element(&task_descriptor)?;
        }
        Ok(())
    }
}

impl Serialize for TaskGraph {
    fn serialize<SerializerImpl: Serializer>(
        &self,
        serializer: SerializerImpl,
    ) -> Result<SerializerImpl::Ok, SerializerImpl::Error> {
        let mut map = serializer.serialize_map(Some(SerializableTaskGraphField::COUNT))?;
        // Iterate the field enum to ensure all fields are serialized and only once.
        for field in SerializableTaskGraphField::iter() {
            match field {
                SerializableTaskGraphField::Tasks => map.serialize_entry(
                    SerializableTaskGraphField::Tasks.as_ref(),
                    &TaskDescriptorSequence { graph: self },
                )?,
                SerializableTaskGraphField::SchemaVersion => map.serialize_entry(
                    SerializableTaskGraphField::SchemaVersion.as_ref(),
                    TASK_GRAPH_SCHEMA_VERSION,
                )?,
                SerializableTaskGraphField::CommitTask => map.serialize_entry(
                    SerializableTaskGraphField::CommitTask.as_ref(),
                    &self.commit_task,
                )?,
                SerializableTaskGraphField::CleanupTask => map.serialize_entry(
                    SerializableTaskGraphField::CleanupTask.as_ref(),
                    &self.cleanup_task,
                )?,
            }
        }

        map.end()
    }
}

impl<'deserializer_lifetime> Deserialize<'deserializer_lifetime> for TaskGraph {
    fn deserialize<DeserializerImpl: serde::Deserializer<'deserializer_lifetime>>(
        deserializer: DeserializerImpl,
    ) -> Result<Self, DeserializerImpl::Error> {
        deserializer.deserialize_map(TaskGraphVisitor)
    }
}

/// Task graph schema version of the current build.
const TASK_GRAPH_SCHEMA_VERSION: &str = "0.1.0";

/// Task graph schema version compatibility requirement.
const TASK_GRAPH_SCHEMA_COMPATIBLE_VERSION: &str = ">=0.1.0,<0.2.0";

/// The minimum allowed timeout value in milliseconds.
const MIN_TIMEOUT_MS: u64 = 100;

/// The maximum allowed timeout value in milliseconds.
const MAX_TIMEOUT_MS: u64 = 1000 * 60 * 60 * 24; // 24 hours

static TASK_GRAPH_SCHEMA_COMPATIBLE_VERSION_REQUIREMENT: std::sync::LazyLock<VersionReq> =
    std::sync::LazyLock::new(|| {
        VersionReq::parse(TASK_GRAPH_SCHEMA_COMPATIBLE_VERSION)
            .expect("`TASK_GRAPH_SCHEMA_COMPATIBLE_VERSION` must be a valid semver requirement")
    });

/// The parent tasks of a task to be inserted into a task graph.
///
/// * `tagged_indices` - The parent task indices, sorted in ascending order without duplicates. Each
///   index is tagged with [`ParentSource::InputSource`] if the task's inputs reference the parent
///   task, or with [`ParentSource::WaitFor`] otherwise.
struct ParentIndices {
    tagged_indices: Vec<TaggedParentIndex>,
}

/// A parent task index tagged with the source that references the parent task.
///
/// The fields are declared in sort order, so that the derived ordering sorts by the task index
/// first and by the source second.
///
/// * `task_idx` - The index of the parent task.
/// * `parent_source` - The source that references the parent task.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct TaggedParentIndex {
    task_idx: TaskIndex,
    parent_source: ParentSource,
}

/// The source that references a parent task of a task to be inserted into a task graph.
///
/// The variants are declared in sort order, so that an entry from the task's input sources sorts
/// before a `wait_for` entry of the same parent task.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum ParentSource {
    InputSource,
    WaitFor,
}

/// Fields of a serializable task graph.
#[derive(Deserialize, EnumIter, EnumCount, AsRefStr)]
#[serde(field_identifier, rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
enum SerializableTaskGraphField {
    SchemaVersion,
    Tasks,
    CommitTask,
    CleanupTask,
}

/// Visitor for deserializing a task graph from a map.
struct TaskGraphVisitor;

impl<'deserializer_lifetime> Visitor<'deserializer_lifetime> for TaskGraphVisitor {
    type Value = TaskGraph;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let names: Vec<String> = SerializableTaskGraphField::iter()
            .map(|field| field.as_ref().to_string())
            .collect();
        write!(f, "a map with fields: {}", names.join(","))
    }

    fn visit_map<MapAccessImpl: MapAccess<'deserializer_lifetime>>(
        self,
        mut map: MapAccessImpl,
    ) -> Result<TaskGraph, MapAccessImpl::Error> {
        let mut schema_version_raw: Option<String> = None;
        let mut tasks_result: Option<Result<Vec<TaskDescriptor>, _>> = None;
        let mut commit_task_result: Option<Result<Option<TerminationTaskDescriptor>, _>> = None;
        let mut cleanup_task_result: Option<Result<Option<TerminationTaskDescriptor>, _>> = None;

        while let Some(key) = map.next_key::<SerializableTaskGraphField>()? {
            match key {
                SerializableTaskGraphField::SchemaVersion => {
                    if schema_version_raw.is_some() {
                        return Err(de::Error::duplicate_field(
                            SerializableTaskGraphField::SchemaVersion.as_ref(),
                        ));
                    }
                    schema_version_raw = Some(map.next_value()?);
                }
                SerializableTaskGraphField::Tasks => {
                    if tasks_result.is_some() {
                        return Err(de::Error::duplicate_field(
                            SerializableTaskGraphField::Tasks.as_ref(),
                        ));
                    }
                    // To enforce version checking before deserializing tasks, we capture the result
                    // but defer the dispatching.
                    tasks_result = Some(map.next_value());
                }
                SerializableTaskGraphField::CommitTask => {
                    if commit_task_result.is_some() {
                        return Err(de::Error::duplicate_field(
                            SerializableTaskGraphField::CommitTask.as_ref(),
                        ));
                    }
                    commit_task_result = Some(map.next_value());
                }
                SerializableTaskGraphField::CleanupTask => {
                    if cleanup_task_result.is_some() {
                        return Err(de::Error::duplicate_field(
                            SerializableTaskGraphField::CleanupTask.as_ref(),
                        ));
                    }
                    cleanup_task_result = Some(map.next_value());
                }
            }
        }

        let schema_version_raw = schema_version_raw.ok_or_else(|| {
            de::Error::missing_field(SerializableTaskGraphField::SchemaVersion.as_ref())
        })?;
        let tasks_result = tasks_result
            .ok_or_else(|| de::Error::missing_field(SerializableTaskGraphField::Tasks.as_ref()))?;

        let schema_version = Version::parse(&schema_version_raw).map_err(|error| {
            de::Error::custom(format!(
                "invalid schema version string '{schema_version_raw}': {error}"
            ))
        })?;

        if !TASK_GRAPH_SCHEMA_COMPATIBLE_VERSION_REQUIREMENT.matches(&schema_version) {
            return Err(de::Error::custom(format!(
                "incompatible task graph schema version: found {schema_version_raw}, compatible \
                 requirement: {TASK_GRAPH_SCHEMA_COMPATIBLE_VERSION}"
            )));
        }

        let commit_task = commit_task_result.ok_or_else(|| {
            de::Error::missing_field(SerializableTaskGraphField::CommitTask.as_ref())
        })??;
        let cleanup_task = cleanup_task_result.ok_or_else(|| {
            de::Error::missing_field(SerializableTaskGraphField::CleanupTask.as_ref())
        })??;
        let mut graph = TaskGraph::new(commit_task, cleanup_task).map_err(|error| {
            de::Error::custom(format!(
                "failed to create task graph during deserialization: {error}"
            ))
        })?;
        for (idx, task_descriptor) in tasks_result?.into_iter().enumerate() {
            let inserted_idx = graph.insert_task(task_descriptor).map_err(|error| {
                de::Error::custom(format!(
                    "failed to insert task (index={idx}) during deserialization: {error}"
                ))
            })?;

            if inserted_idx != idx {
                return Err(de::Error::custom(format!(
                    "task insertion order corrupted: expected index {idx}, got {inserted_idx}"
                )));
            }
        }

        Ok(graph)
    }
}

/// Wrapper of a task graph that enables streaming serialization of the underlying tasks.
///
/// # Type Parameters
///
/// * `'task_graph_lifetime` - The lifetime of the borrowed [`TaskGraph`].
struct TaskDescriptorSequence<'task_graph_lifetime> {
    graph: &'task_graph_lifetime TaskGraph,
}

impl Serialize for TaskDescriptorSequence<'_> {
    fn serialize<SerializerImpl: Serializer>(
        &self,
        serializer: SerializerImpl,
    ) -> Result<SerializerImpl::Ok, SerializerImpl::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.graph.get_num_tasks()))?;
        self.graph
            .serialize_tasks_as_task_descriptor_seq(&mut sequence)?;
        sequence.end()
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use super::*;
    use crate::task::DataTypeDescriptor;
    use crate::task::IntTypeDescriptor;
    use crate::task::MapKeyTypeDescriptor;
    use crate::task::ValueTypeDescriptor;

    const TEST_PACKAGE: &str = "test_pkg";

    /// Creates a complex task graph with the following structure:
    ///
    /// ```
    /// Graph inputs (dependencies with no source tasks):
    ///  * task_0.input_0: Int32 (graph input)
    ///  * task_0.input_1: Float64 (graph input)
    ///  * task_1.input_0: Bytes (graph input)
    ///
    /// Tasks and dependencies:
    ///
    ///   task_0: "test_pkg::fn_1" (input task)
    ///     Inputs:  [task_0.input_0: Int32, task_0.input_1: Float64]
    ///     Outputs: [task_0.output_0: Int64, task_0.output_1: Boolean]
    ///     Parents: []
    ///
    ///   task_1: "test_pkg::fn_2" (input task)
    ///     Inputs:  [task_1.input_0: Bytes]
    ///     Outputs: [task_1.output_0: List<Int32>, task_1.output_1: Bytes]
    ///     Parents: []
    ///
    ///   task_2: "test_pkg::fn_3" (intermediate task, fan-out source)
    ///     Inputs:  [task_2.input_0: Int64 (from task_0.output_0)]
    ///     Outputs: [task_2.output_0: Map<Int32, Float64>, task_2.output_1: Struct("Result")]
    ///     Parents: [task_0]
    ///
    ///   task_3: "test_pkg::fn_4" (intermediate task, fan-in destination)
    ///     Inputs:  [task_3.input_0: Map<Int32, Float64> (from task_2.output_0),
    ///               task_3.input_1: Boolean (from task_0.output_1)]
    ///     Outputs: [task_3.output_0: Int32]
    ///     Parents: [task_0, task_2]
    ///
    ///   task_4: "test_pkg::fn_5" (intermediate task, fan-in destination)
    ///     Inputs:  [task_4.input_0: Map<Int32, Float64> (from task_2.output_0),
    ///               task_4.input_1: List<Int32> (from task_1.output_0)]
    ///     Outputs: [task_4.output_0: Float32, task_4.output_1: Bytes]
    ///     Parents: [task_1, task_2]
    ///
    ///   task_5: "test_pkg::fn_6" (intermediate task with complex fan-out source)
    ///     Inputs:  [task_5.input_0: Int32 (from task_3.output_0)]
    ///     Outputs: [task_5.output_0: Boolean, task_5.output_1: List<Bytes>]
    ///     Parents: [task_3]
    ///
    ///   task_6: "test_pkg::fn_7" (output task with fan-in, uses the same output more than once)
    ///     Inputs:  [task_6.input_0: List<Bytes> (from task_5.output_1),
    ///               task_6.input_1: List<Bytes> (from task_5.output_1),
    ///               task_6.input_2: Boolean (from task_5.output_0),
    ///               task_6.input_3: Bytes (from task_4.output_1)]
    ///     Outputs: [task_6.output_0: Int64]
    ///     Parents: [task_4, task_5]
    ///
    ///   task_7: "test_pkg::fn_8" (output task, also uses task_5.output_1)
    ///     Inputs:  [task_7.input_0: List<Bytes> (from task_5.output_1)]
    ///     Outputs: [task_7.output_0: Float64]
    ///     Parents: [task_5]
    ///
    ///   task_8: "test_pkg::fn_9" (output task, swapped input order)
    ///     Inputs:  [task_8.input_0: Bytes (from task_1.output_1),
    ///               task_8.input_1: List<Int32> (from task_1.output_0)]
    ///     Outputs: [task_8.output_0: Int32]
    ///     Parents: [task_1]
    ///
    ///   task_9: "test_pkg::fn_10" (both an input task and an output task without inputs/outputs)
    ///     Inputs:  []
    ///     Outputs: []
    ///     Parents: []
    ///
    /// Dependency indices (in insertion order: inputs then outputs for each task):
    ///   task_0: inputs [0 (dst), 1 (dst)],
    ///           outputs [2 (src), 3 (src)]
    ///   task_1: inputs [4 (dst)],
    ///           outputs [5 (src), 6 (src)]
    ///   task_2: inputs [2 (dst)],
    ///           outputs [7 (src), 8 (src)]
    ///   task_3: inputs [7 (dst), 3 (dst)],
    ///           outputs [9 (src)]
    ///   task_4: inputs [7 (dst), 5 (dst)],
    ///           outputs [10 (src), 11 (src)]
    ///   task_5: inputs [9 (dst)],
    ///           outputs [12 (src), 13 (src)]
    ///   task_6: inputs [13 (dst), 13 (dst), 12 (dst), 11 (dst)],
    ///           outputs [14 (src)]
    ///   task_7: inputs [13 (dst)],
    ///           outputs [15 (src)]
    ///   task_8: inputs [6 (dst), 5 (dst)],
    ///           outputs [16 (src)]
    ///   task_9: inputs []
    ///           outputs []
    ///
    /// Dangling outputs (not consumed by any task):
    ///   * task_2.output_1 (index 8): Struct("Result")
    ///   * task_4.output_0 (index 10): Float32
    ///   * task_6.output_0 (index 14): Int64
    ///   * task_7.output_0 (index 15): Float64
    ///   * task_8.output_0 (index 16): Int32
    ///
    /// Control-flow dependencies:
    ///   * task_0 -> children: [task_2, task_3]
    ///   * task_1 -> children: [task_4, task_8]
    ///   * task_2 -> children: [task_3, task_4]
    ///   * task_3 -> children: [task_5]
    ///   * task_4 -> children: [task_6]
    ///   * task_5 -> children: [task_6, task_7]
    /// ```
    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_task_graph_construction() {
        let mut graph = TaskGraph::default();

        // Type descriptors
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let int64_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int64());
        let float32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::float32());
        let float64_type = DataTypeDescriptor::Value(ValueTypeDescriptor::float64());
        let bool_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bool());
        let bytes_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bytes());
        let list_int32_type =
            DataTypeDescriptor::Value(ValueTypeDescriptor::list(ValueTypeDescriptor::int32()));
        let list_bytes_type =
            DataTypeDescriptor::Value(ValueTypeDescriptor::list(ValueTypeDescriptor::bytes()));
        let map_type = DataTypeDescriptor::Value(ValueTypeDescriptor::map(
            MapKeyTypeDescriptor::Int(IntTypeDescriptor::Int32),
            ValueTypeDescriptor::float64(),
        ));
        let struct_type = DataTypeDescriptor::Value(
            ValueTypeDescriptor::struct_from_name("Result").expect("struct name should be valid"),
        );

        let task_0_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_1".to_string(),
                },
                inputs: vec![int32_type.clone(), float64_type.clone()],
                outputs: vec![int64_type.clone(), bool_type.clone()],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_0 insertion should succeed");

        assert_eq!(task_0_idx, 0, "task_0 should have index 0");

        let task_1_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_2".to_string(),
                },
                inputs: vec![bytes_type.clone()],
                outputs: vec![list_int32_type.clone(), bytes_type.clone()],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_1 insertion should succeed");

        assert_eq!(task_1_idx, 1, "task_1 should have index 1");

        let task_2_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_3".to_string(),
                },
                inputs: vec![int64_type.clone()],
                outputs: vec![map_type.clone(), struct_type.clone()],
                input_sources: Some(vec![TaskInputOutputIndex {
                    task_idx: 0,
                    position: 0,
                }]),
                wait_for: Vec::new(),
            })
            .expect("task_2 insertion should succeed");

        assert_eq!(task_2_idx, 2, "task_2 should have index 2");

        let task_3_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_4".to_string(),
                },
                inputs: vec![map_type.clone(), bool_type.clone()],
                outputs: vec![int32_type.clone()],
                input_sources: Some(vec![
                    TaskInputOutputIndex {
                        task_idx: 2,
                        position: 0,
                    },
                    TaskInputOutputIndex {
                        task_idx: 0,
                        position: 1,
                    },
                ]),
                wait_for: Vec::new(),
            })
            .expect("task_3 insertion should succeed");

        assert_eq!(task_3_idx, 3, "task_3 should have index 3");

        let task_4_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_5".to_string(),
                },
                inputs: vec![map_type.clone(), list_int32_type.clone()],
                outputs: vec![float32_type.clone(), bytes_type.clone()],
                input_sources: Some(vec![
                    TaskInputOutputIndex {
                        task_idx: 2,
                        position: 0,
                    },
                    TaskInputOutputIndex {
                        task_idx: 1,
                        position: 0,
                    },
                ]),
                wait_for: Vec::new(),
            })
            .expect("task_4 insertion should succeed");

        assert_eq!(task_4_idx, 4, "task_4 should have index 4");

        let task_5_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_6".to_string(),
                },
                inputs: vec![int32_type.clone()],
                outputs: vec![bool_type.clone(), list_bytes_type.clone()],
                input_sources: Some(vec![TaskInputOutputIndex {
                    task_idx: 3,
                    position: 0,
                }]),
                wait_for: Vec::new(),
            })
            .expect("task_5 insertion should succeed");

        assert_eq!(task_5_idx, 5, "task_5 should have index 5");

        let task_6_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_7".to_string(),
                },
                inputs: vec![
                    list_bytes_type.clone(),
                    list_bytes_type.clone(),
                    bool_type.clone(),
                    bytes_type.clone(),
                ],
                outputs: vec![int64_type.clone()],
                input_sources: Some(vec![
                    TaskInputOutputIndex {
                        task_idx: 5,
                        position: 1,
                    },
                    TaskInputOutputIndex {
                        task_idx: 5,
                        position: 1,
                    },
                    TaskInputOutputIndex {
                        task_idx: 5,
                        position: 0,
                    },
                    TaskInputOutputIndex {
                        task_idx: 4,
                        position: 1,
                    },
                ]),
                wait_for: Vec::new(),
            })
            .expect("task_6 insertion should succeed");

        assert_eq!(task_6_idx, 6, "task_6 should have index 6");

        let task_7_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_8".to_string(),
                },
                inputs: vec![list_bytes_type.clone()],
                outputs: vec![float64_type.clone()],
                input_sources: Some(vec![TaskInputOutputIndex {
                    task_idx: 5,
                    position: 1,
                }]),
                wait_for: Vec::new(),
            })
            .expect("task_7 insertion should succeed");

        assert_eq!(task_7_idx, 7, "task_7 should have index 7");

        let task_8_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_9".to_string(),
                },
                inputs: vec![bytes_type.clone(), list_int32_type.clone()],
                outputs: vec![int32_type.clone()],
                input_sources: Some(vec![
                    TaskInputOutputIndex {
                        task_idx: 1,
                        position: 1,
                    },
                    TaskInputOutputIndex {
                        task_idx: 1,
                        position: 0,
                    },
                ]),
                wait_for: Vec::new(),
            })
            .expect("task_8 insertion should succeed");

        assert_eq!(task_8_idx, 8, "task_8 should have index 8");

        let task_9_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_10".to_string(),
                },
                inputs: vec![],
                outputs: vec![],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_9 insertion should succeed");

        assert_eq!(task_9_idx, 9, "task_9 should have index 9");

        // Validate task_0
        let task_0 = graph.get_task(0).expect("task_0 should exist");
        assert_eq!(task_0.get_index(), 0);
        assert_eq!(
            *task_0.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_1".to_string(),
            }
        );
        assert_eq!(task_0.get_num_parents(), 0);
        assert_eq!(task_0.get_num_children(), 2);
        assert!(task_0.is_input_task(), "task_0 should be an input task");
        assert!(
            !task_0.is_output_task(),
            "task_0 should not be an output task"
        );
        assert_eq!(task_0.get_child_indices(), &vec![2, 3]);
        assert_eq!(task_0.get_input_dep_indices(), &vec![0, 1]);
        assert_eq!(task_0.get_output_dep_indices(), &vec![2, 3]);

        // Validate task_1
        let task_1 = graph.get_task(1).expect("task_1 should exist");
        assert_eq!(task_1.get_index(), 1);
        assert_eq!(
            *task_1.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            }
        );
        assert_eq!(task_1.get_num_parents(), 0);
        assert_eq!(task_1.get_num_children(), 2);
        assert!(task_1.is_input_task(), "task_1 should be an input task");
        assert!(
            !task_1.is_output_task(),
            "task_1 should not be an output task"
        );
        assert_eq!(task_1.get_child_indices(), &vec![4, 8]);
        assert_eq!(task_1.get_input_dep_indices(), &vec![4]);
        assert_eq!(task_1.get_output_dep_indices(), &vec![5, 6]);

        // Validate task_2
        let task_2 = graph.get_task(2).expect("task_2 should exist");
        assert_eq!(task_2.get_index(), 2);
        assert_eq!(
            *task_2.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_3".to_string(),
            }
        );
        assert_eq!(task_2.get_num_parents(), 1);
        assert_eq!(task_2.get_parent_indices(), &vec![0]);
        assert_eq!(task_2.get_num_children(), 2);
        assert_eq!(task_2.get_child_indices(), &vec![3, 4]);
        assert!(
            !task_2.is_input_task(),
            "task_2 should not be an input task"
        );
        assert!(
            !task_2.is_output_task(),
            "task_2 should not be an output task"
        );
        assert_eq!(task_2.get_input_dep_indices(), &vec![2]);
        assert_eq!(task_2.get_output_dep_indices(), &vec![7, 8]);

        // Validate task_3
        let task_3 = graph.get_task(3).expect("task_3 should exist");
        assert_eq!(task_3.get_index(), 3);
        assert_eq!(
            *task_3.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_4".to_string(),
            }
        );
        assert_eq!(task_3.get_num_parents(), 2);
        assert_eq!(task_3.get_parent_indices(), &vec![0, 2]);
        assert_eq!(task_3.get_num_children(), 1);
        assert_eq!(task_3.get_child_indices(), &vec![5]);
        assert!(
            !task_3.is_input_task(),
            "task_3 should not be an input task"
        );
        assert!(
            !task_3.is_output_task(),
            "task_3 should not be an output task"
        );
        assert_eq!(task_3.get_input_dep_indices(), &vec![7, 3]);
        assert_eq!(task_3.get_output_dep_indices(), &vec![9]);

        // Validate task_4
        let task_4 = graph.get_task(4).expect("task_4 should exist");
        assert_eq!(task_4.get_index(), 4);
        assert_eq!(
            *task_4.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_5".to_string(),
            }
        );
        assert_eq!(task_4.get_num_parents(), 2);
        assert_eq!(task_4.get_parent_indices(), &vec![1, 2]);
        assert_eq!(task_4.get_num_children(), 1);
        assert_eq!(task_4.get_child_indices(), &vec![6]);
        assert!(
            !task_4.is_input_task(),
            "task_4 should not be an input task"
        );
        assert!(
            !task_4.is_output_task(),
            "task_4 should not be an output task"
        );
        assert_eq!(task_4.get_input_dep_indices(), &vec![7, 5]);
        assert_eq!(task_4.get_output_dep_indices(), &vec![10, 11]);

        // Validate task_5
        let task_5 = graph.get_task(5).expect("task_5 should exist");
        assert_eq!(task_5.get_index(), 5);
        assert_eq!(
            *task_5.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_6".to_string(),
            }
        );
        assert_eq!(task_5.get_num_parents(), 1);
        assert_eq!(task_5.get_parent_indices(), &vec![3]);
        assert_eq!(task_5.get_num_children(), 2);
        assert_eq!(task_5.get_child_indices(), &vec![6, 7]);
        assert!(
            !task_5.is_input_task(),
            "task_5 should not be an input task"
        );
        assert!(
            !task_5.is_output_task(),
            "task_5 should not be an output task"
        );
        assert_eq!(task_5.get_input_dep_indices(), &vec![9]);
        assert_eq!(task_5.get_output_dep_indices(), &vec![12, 13]);

        // Validate task_6
        let task_6 = graph.get_task(6).expect("task_6 should exist");
        assert_eq!(task_6.get_index(), 6);
        assert_eq!(
            *task_6.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_7".to_string(),
            }
        );
        assert_eq!(task_6.get_num_parents(), 2);
        assert_eq!(task_6.get_parent_indices(), &vec![4, 5]);
        assert_eq!(task_6.get_num_children(), 0);
        assert!(
            !task_6.is_input_task(),
            "task_6 should not be an input task"
        );
        assert!(task_6.is_output_task(), "task_6 should be an output task");
        assert_eq!(task_6.get_input_dep_indices(), &vec![13, 13, 12, 11]);
        assert_eq!(task_6.get_output_dep_indices(), &vec![14]);

        // Validate task_7
        let task_7 = graph.get_task(7).expect("task_7 should exist");
        assert_eq!(task_7.get_index(), 7);
        assert_eq!(
            *task_7.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_8".to_string(),
            }
        );
        assert_eq!(task_7.get_num_parents(), 1);
        assert_eq!(task_7.get_parent_indices(), &vec![5]);
        assert_eq!(task_7.get_num_children(), 0);
        assert!(
            !task_7.is_input_task(),
            "task_7 should not be an input task"
        );
        assert!(task_7.is_output_task(), "task_7 should be an output task");
        assert_eq!(task_7.get_input_dep_indices(), &vec![13]);
        assert_eq!(task_7.get_output_dep_indices(), &vec![15]);

        // Validate task_8
        let task_8 = graph.get_task(8).expect("task_8 should exist");
        assert_eq!(task_8.get_index(), 8);
        assert_eq!(
            *task_8.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_9".to_string(),
            }
        );
        assert_eq!(task_8.get_num_parents(), 1);
        assert_eq!(task_8.get_parent_indices(), &vec![1]);
        assert_eq!(task_8.get_num_children(), 0);
        assert!(
            !task_8.is_input_task(),
            "task_8 should not be an input task"
        );
        assert!(task_8.is_output_task(), "task_8 should be an output task");
        assert_eq!(task_8.get_input_dep_indices(), &vec![6, 5]);
        assert_eq!(task_8.get_output_dep_indices(), &vec![16]);

        // Validate task_9
        let task_9 = graph.get_task(9).expect("task_9 should exist");
        assert_eq!(task_9.get_index(), 9);
        assert_eq!(
            *task_9.get_tdl_context(),
            TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_10".to_string(),
            }
        );
        assert_eq!(task_9.get_num_parents(), 0);
        assert_eq!(task_9.get_parent_indices(), &Vec::<TaskIndex>::new());
        assert_eq!(task_9.get_num_children(), 0);
        assert!(task_9.is_input_task(), "task_8 should be an input task");
        assert!(task_9.is_output_task(), "task_9 should be an output task");
        assert_eq!(
            task_9.get_input_dep_indices(),
            &Vec::<DataflowDependencyIndex>::new()
        );
        assert_eq!(
            task_9.get_output_dep_indices(),
            &Vec::<DataflowDependencyIndex>::new()
        );

        // Validate graph inputs (dataflow dependencies with no source)
        let task_0_input_0 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 0,
                position: 0,
            })
            .expect("task_0.input_0 should exist");
        assert_eq!(task_0_input_0.get_index(), 0);
        assert_eq!(task_0_input_0.get_type_descriptor(), &int32_type);
        assert!(
            task_0_input_0.get_src().is_none(),
            "task_0.input_0 should be a graph input"
        );
        assert_eq!(task_0_input_0.get_dst().len(), 1);
        assert_eq!(
            task_0_input_0.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 0,
                position: 0
            }
        );

        let task_0_input_1 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 0,
                position: 1,
            })
            .expect("task_0.input_1 should exist");
        assert_eq!(task_0_input_1.get_index(), 1);
        assert_eq!(task_0_input_1.get_type_descriptor(), &float64_type);
        assert!(
            task_0_input_1.get_src().is_none(),
            "task_0.input_1 should be a graph input"
        );
        assert_eq!(task_0_input_1.get_dst().len(), 1);
        assert_eq!(
            task_0_input_1.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 0,
                position: 1
            }
        );

        let task_1_input_0 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 1,
                position: 0,
            })
            .expect("task_1.input_0 should exist");
        assert_eq!(task_1_input_0.get_index(), 4);
        assert_eq!(task_1_input_0.get_type_descriptor(), &bytes_type);
        assert!(
            task_1_input_0.get_src().is_none(),
            "task_1.input_0 should be a graph input"
        );
        assert_eq!(task_1_input_0.get_dst().len(), 1);
        assert_eq!(
            task_1_input_0.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 1,
                position: 0
            }
        );

        // Validate task_0 outputs
        let task_0_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 0,
                position: 0,
            })
            .expect("task_0.output_0 should exist");
        assert_eq!(task_0_output_0.get_index(), 2);
        assert_eq!(task_0_output_0.get_type_descriptor(), &int64_type);
        assert_eq!(
            task_0_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 0,
                position: 0,
            })
        );
        assert_eq!(
            task_0_output_0.get_dst().len(),
            1,
            "task_0.output_0 should connect to task_2"
        );
        assert_eq!(
            task_0_output_0.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 2,
                position: 0
            }
        );

        let task_0_output_1 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 0,
                position: 1,
            })
            .expect("task_0.output_1 should exist");
        assert_eq!(task_0_output_1.get_index(), 3);
        assert_eq!(task_0_output_1.get_type_descriptor(), &bool_type);
        assert_eq!(
            task_0_output_1.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 0,
                position: 1,
            })
        );
        assert_eq!(
            task_0_output_1.get_dst().len(),
            1,
            "task_0.output_1 should connect to task_3"
        );
        assert_eq!(
            task_0_output_1.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 3,
                position: 1
            }
        );

        // Validate task_1 outputs (both used by task_8 in swapped order)
        let task_1_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 1,
                position: 0,
            })
            .expect("task_1.output_0 should exist");
        assert_eq!(task_1_output_0.get_index(), 5);
        assert_eq!(task_1_output_0.get_type_descriptor(), &list_int32_type);
        assert_eq!(
            task_1_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 1,
                position: 0,
            })
        );
        assert_eq!(
            task_1_output_0.get_dst().len(),
            2,
            "task_1.output_0 should fan out to task_4 and task_8"
        );
        assert!(task_1_output_0.get_dst().contains(&TaskInputOutputIndex {
            task_idx: 4,
            position: 1
        }));
        assert!(task_1_output_0.get_dst().contains(&TaskInputOutputIndex {
            task_idx: 8,
            position: 1
        }));

        let task_1_output_1 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 1,
                position: 1,
            })
            .expect("task_1.output_1 should exist");
        assert_eq!(task_1_output_1.get_index(), 6);
        assert_eq!(task_1_output_1.get_type_descriptor(), &bytes_type);
        assert_eq!(
            task_1_output_1.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 1,
                position: 1,
            })
        );
        assert_eq!(
            task_1_output_1.get_dst().len(),
            1,
            "task_1.output_1 should connect to task_8.input_0"
        );
        assert_eq!(
            task_1_output_1.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 8,
                position: 0
            }
        );

        // Validate fan-out case: task_2.output_0 -> task_3.input_0 and task_4.input_0
        let task_2_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 2,
                position: 0,
            })
            .expect("task_2.output_0 should exist");
        assert_eq!(task_2_output_0.get_index(), 7);
        assert_eq!(task_2_output_0.get_type_descriptor(), &map_type);
        assert_eq!(
            task_2_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 2,
                position: 0,
            })
        );
        assert_eq!(
            task_2_output_0.get_dst().len(),
            2,
            "task_2.output_0 should fan out to 2 destinations"
        );
        assert!(
            task_2_output_0.get_dst().contains(&TaskInputOutputIndex {
                task_idx: 3,
                position: 0,
            }),
            "task_2.output_0 should connect to task_3.input_0"
        );
        assert!(
            task_2_output_0.get_dst().contains(&TaskInputOutputIndex {
                task_idx: 4,
                position: 0,
            }),
            "task_2.output_0 should connect to task_4.input_0"
        );

        // Validate dangling output: task_2.output_1
        let task_2_output_1 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 2,
                position: 1,
            })
            .expect("task_2.output_1 should exist");
        assert_eq!(task_2_output_1.get_index(), 8);
        assert_eq!(task_2_output_1.get_type_descriptor(), &struct_type);
        assert_eq!(
            task_2_output_1.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 2,
                position: 1,
            })
        );
        assert_eq!(
            task_2_output_1.get_dst().len(),
            0,
            "task_2.output_1 should be a dangling output"
        );

        // Validate task_3.output_0
        let task_3_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 3,
                position: 0,
            })
            .expect("task_3.output_0 should exist");
        assert_eq!(task_3_output_0.get_index(), 9);
        assert_eq!(task_3_output_0.get_type_descriptor(), &int32_type);
        assert_eq!(
            task_3_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 3,
                position: 0,
            })
        );
        assert_eq!(
            task_3_output_0.get_dst().len(),
            1,
            "task_3.output_0 should connect to task_5"
        );
        assert_eq!(
            task_3_output_0.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 5,
                position: 0
            }
        );

        // Validate dangling output: task_4.output_0
        let task_4_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 4,
                position: 0,
            })
            .expect("task_4.output_0 should exist");
        assert_eq!(task_4_output_0.get_index(), 10);
        assert_eq!(task_4_output_0.get_type_descriptor(), &float32_type);
        assert_eq!(
            task_4_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 4,
                position: 0,
            })
        );
        assert_eq!(
            task_4_output_0.get_dst().len(),
            0,
            "task_4.output_0 should be a dangling output"
        );

        // Validate task_4.output_1
        let task_4_output_1 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 4,
                position: 1,
            })
            .expect("task_4.output_1 should exist");
        assert_eq!(task_4_output_1.get_index(), 11);
        assert_eq!(task_4_output_1.get_type_descriptor(), &bytes_type);
        assert_eq!(
            task_4_output_1.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 4,
                position: 1,
            })
        );
        assert_eq!(
            task_4_output_1.get_dst().len(),
            1,
            "task_4.output_1 should connect to task_6"
        );
        assert_eq!(
            task_4_output_1.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 6,
                position: 3
            }
        );

        // Validate task_5.output_0
        let task_5_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 5,
                position: 0,
            })
            .expect("task_5.output_0 should exist");
        assert_eq!(task_5_output_0.get_index(), 12);
        assert_eq!(task_5_output_0.get_type_descriptor(), &bool_type);
        assert_eq!(
            task_5_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 5,
                position: 0,
            })
        );
        assert_eq!(
            task_5_output_0.get_dst().len(),
            1,
            "task_5.output_0 should connect to task_6"
        );
        assert_eq!(
            task_5_output_0.get_dst()[0],
            TaskInputOutputIndex {
                task_idx: 6,
                position: 2
            }
        );

        // Validate fan-out case:
        // task_5.output_1 -> task_6.input_0, task_6.input_1, and task_7.input_0
        let task_5_output_1 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 5,
                position: 1,
            })
            .expect("task_5.output_1 should exist");
        assert_eq!(task_5_output_1.get_index(), 13);
        assert_eq!(task_5_output_1.get_type_descriptor(), &list_bytes_type);
        assert_eq!(
            task_5_output_1.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 5,
                position: 1,
            })
        );
        assert_eq!(
            task_5_output_1.get_dst().len(),
            3,
            "task_5.output_1 should fan out to 3 destinations (2 in same task, 1 in different \
             task)"
        );
        assert!(
            task_5_output_1.get_dst().contains(&TaskInputOutputIndex {
                task_idx: 6,
                position: 0,
            }),
            "task_5.output_1 should connect to task_6.input_0"
        );
        assert!(
            task_5_output_1.get_dst().contains(&TaskInputOutputIndex {
                task_idx: 6,
                position: 1,
            }),
            "task_5.output_1 should connect to task_6.input_1 (same output used twice in same \
             task)"
        );
        assert!(
            task_5_output_1.get_dst().contains(&TaskInputOutputIndex {
                task_idx: 7,
                position: 0,
            }),
            "task_5.output_1 should connect to task_7.input_0"
        );

        // Validate dangling outputs from task_6, task_7, and task_8
        let task_6_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 6,
                position: 0,
            })
            .expect("task_6.output_0 should exist");
        assert_eq!(task_6_output_0.get_index(), 14);
        assert_eq!(task_6_output_0.get_type_descriptor(), &int64_type);
        assert_eq!(
            task_6_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 6,
                position: 0,
            })
        );
        assert_eq!(
            task_6_output_0.get_dst().len(),
            0,
            "task_6.output_0 should be a dangling output"
        );

        let task_7_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 7,
                position: 0,
            })
            .expect("task_7.output_0 should exist");
        assert_eq!(task_7_output_0.get_index(), 15);
        assert_eq!(task_7_output_0.get_type_descriptor(), &float64_type);
        assert_eq!(
            task_7_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 7,
                position: 0,
            })
        );
        assert_eq!(
            task_7_output_0.get_dst().len(),
            0,
            "task_7.output_0 should be a dangling output"
        );

        let task_8_output_0 = graph
            .get_task_output(TaskInputOutputIndex {
                task_idx: 8,
                position: 0,
            })
            .expect("task_8.output_0 should exist");
        assert_eq!(task_8_output_0.get_index(), 16);
        assert_eq!(task_8_output_0.get_type_descriptor(), &int32_type);
        assert_eq!(
            task_8_output_0.get_src(),
            Some(TaskInputOutputIndex {
                task_idx: 8,
                position: 0,
            })
        );
        assert_eq!(
            task_8_output_0.get_dst().len(),
            0,
            "task_8.output_0 should be a dangling output"
        );

        // Validate intermediate connections using get_task_input
        let task_3_input_0 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 3,
                position: 0,
            })
            .expect("task_3.input_0 should exist");
        assert_eq!(task_3_input_0.get_index(), 7);
        assert_eq!(task_3_input_0.get_type_descriptor(), &map_type);

        let task_3_input_1 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 3,
                position: 1,
            })
            .expect("task_3.input_1 should exist");
        assert_eq!(task_3_input_1.get_index(), 3);
        assert_eq!(task_3_input_1.get_type_descriptor(), &bool_type);

        let task_4_input_0 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 4,
                position: 0,
            })
            .expect("task_4.input_0 should exist");
        assert_eq!(task_4_input_0.get_index(), 7);
        assert_eq!(task_4_input_0.get_type_descriptor(), &map_type);

        let task_4_input_1 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 4,
                position: 1,
            })
            .expect("task_4.input_1 should exist");
        assert_eq!(task_4_input_1.get_index(), 5);
        assert_eq!(task_4_input_1.get_type_descriptor(), &list_int32_type);

        // Validate task_6's complex inputs
        let task_6_input_0 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 6,
                position: 0,
            })
            .expect("task_6.input_0 should exist");
        assert_eq!(
            task_6_input_0.get_index(),
            13,
            "task_6.input_0 should be task_5.output_1"
        );
        assert_eq!(task_6_input_0.get_type_descriptor(), &list_bytes_type);

        let task_6_input_1 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 6,
                position: 1,
            })
            .expect("task_6.input_1 should exist");
        assert_eq!(
            task_6_input_1.get_index(),
            13,
            "task_6.input_1 should also be task_5.output_1"
        );
        assert_eq!(task_6_input_1.get_type_descriptor(), &list_bytes_type);

        let task_6_input_2 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 6,
                position: 2,
            })
            .expect("task_6.input_2 should exist");
        assert_eq!(
            task_6_input_2.get_index(),
            12,
            "task_6.input_2 should be task_5.output_0"
        );
        assert_eq!(task_6_input_2.get_type_descriptor(), &bool_type);

        let task_6_input_3 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 6,
                position: 3,
            })
            .expect("task_6.input_3 should exist");
        assert_eq!(
            task_6_input_3.get_index(),
            11,
            "task_6.input_3 should be task_4.output_1"
        );
        assert_eq!(task_6_input_3.get_type_descriptor(), &bytes_type);

        // Validate task_7's input
        let task_7_input_0 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 7,
                position: 0,
            })
            .expect("task_7.input_0 should exist");
        assert_eq!(
            task_7_input_0.get_index(),
            13,
            "task_7.input_0 should be task_5.output_1"
        );
        assert_eq!(task_7_input_0.get_type_descriptor(), &list_bytes_type);

        // Validate task_8's swapped inputs
        let task_8_input_0 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 8,
                position: 0,
            })
            .expect("task_8.input_0 should exist");
        assert_eq!(
            task_8_input_0.get_index(),
            6,
            "task_8.input_0 should be task_1.output_1 (swapped)"
        );
        assert_eq!(task_8_input_0.get_type_descriptor(), &bytes_type);

        let task_8_input_1 = graph
            .get_task_input(TaskInputOutputIndex {
                task_idx: 8,
                position: 1,
            })
            .expect("task_8.input_1 should exist");
        assert_eq!(
            task_8_input_1.get_index(),
            5,
            "task_8.input_1 should be task_1.output_0 (swapped)"
        );
        assert_eq!(task_8_input_1.get_type_descriptor(), &list_int32_type);
    }

    /// Tests error handling when the number of inputs doesn't match the number of input sources.
    #[test]
    fn test_insert_task_mismatched_input_source_count() {
        let mut graph = TaskGraph::default();

        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let float64_type = DataTypeDescriptor::Value(ValueTypeDescriptor::float64());
        let bool_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bool());

        // Create task_0 with 2 outputs
        let task_0_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_1".to_string(),
                },
                inputs: vec![int32_type.clone()],
                outputs: vec![float64_type.clone(), bool_type.clone()],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_0 insertion should succeed");

        assert_eq!(task_0_idx, 0);

        // Attempt to create task_1 with 3 inputs but only 2 input sources (mismatched count)
        assert_invalid_task_inputs(&graph.insert_task(TaskDescriptor {
            execution_policy: None,
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            },
            inputs: vec![float64_type.clone(), bool_type, int32_type.clone()],
            outputs: vec![int32_type.clone()],
            input_sources: Some(vec![
                TaskInputOutputIndex {
                    task_idx: 0,
                    position: 0,
                },
                TaskInputOutputIndex {
                    task_idx: 0,
                    position: 1,
                },
            ]),
            wait_for: Vec::new(),
        }));

        // Attempt to create task_1 with 1 input but 0 input sources (mismatched count)
        assert_invalid_task_inputs(&graph.insert_task(TaskDescriptor {
            execution_policy: None,
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            },
            inputs: vec![float64_type],
            outputs: vec![int32_type.clone()],
            input_sources: Some(vec![]),
            wait_for: Vec::new(),
        }));

        // Attempt to create task_1 with 0 input but 1 input sources (mismatched count)
        assert_invalid_task_inputs(&graph.insert_task(TaskDescriptor {
            execution_policy: None,
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            },
            inputs: vec![],
            outputs: vec![int32_type],
            input_sources: Some(vec![TaskInputOutputIndex {
                task_idx: 0,
                position: 0,
            }]),
            wait_for: Vec::new(),
        }));

        // Verify graph state is unchanged
        assert_eq!(
            graph
                .get_task(0)
                .expect("task_0 should still exist")
                .get_num_children(),
            0
        );
    }

    /// Tests error handling when input sources are specified, but the task doesn't have any inputs.
    #[test]
    fn test_invalid_task_input_source_for_zero_input() {
        let mut graph = TaskGraph::default();

        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());

        // Create task_0 with a single Int32 output
        let task_0_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_1".to_string(),
                },
                inputs: vec![],
                outputs: vec![int32_type.clone()],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_0 insertion should succeed");

        assert_eq!(task_0_idx, 0);

        // Attempt to create task_1 with no input but the source is not `None`
        assert_invalid_task_inputs(&graph.insert_task(TaskDescriptor {
            execution_policy: None,
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            },
            inputs: vec![],
            outputs: vec![int32_type],
            input_sources: Some(vec![]),
            wait_for: Vec::new(),
        }));
    }

    /// Tests error handling when the input type doesn't match the source output type.
    #[test]
    fn test_insert_task_type_mismatch() {
        let mut graph = TaskGraph::default();

        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let float64_type = DataTypeDescriptor::Value(ValueTypeDescriptor::float64());
        let bool_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bool());
        let bytes_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bytes());

        // Create task_0 with Float64 and Boolean outputs
        let task_0_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_1".to_string(),
                },
                inputs: vec![int32_type.clone()],
                outputs: vec![float64_type, bool_type],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_0 insertion should succeed");

        assert_eq!(task_0_idx, 0);

        // Attempt to create task_1 with Bytes input but the source is Float64 (type mismatch)
        assert_invalid_task_inputs(&graph.insert_task(TaskDescriptor {
            execution_policy: None,
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            },
            inputs: vec![bytes_type],
            outputs: vec![int32_type],
            input_sources: Some(vec![TaskInputOutputIndex {
                task_idx: 0,
                position: 0,
            }]),
            wait_for: Vec::new(),
        }));
    }

    /// Tests error handling when the input source references an invalid task index.
    #[test]
    fn test_insert_task_invalid_task_index() {
        let mut graph = TaskGraph::default();

        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let float64_type = DataTypeDescriptor::Value(ValueTypeDescriptor::float64());

        // Create task_0
        let task_0_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_1".to_string(),
                },
                inputs: vec![int32_type.clone()],
                outputs: vec![float64_type.clone()],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_0 insertion should succeed");

        assert_eq!(task_0_idx, 0);

        // Attempt to create task_1 with the source referencing non-existent task_5
        assert_invalid_task_inputs(&graph.insert_task(TaskDescriptor {
            execution_policy: None,
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            },
            inputs: vec![float64_type],
            outputs: vec![int32_type],
            input_sources: Some(vec![TaskInputOutputIndex {
                task_idx: 5,
                position: 0,
            }]),
            wait_for: Vec::new(),
        }));
    }

    /// Tests error handling when the input source references an invalid output position.
    #[test]
    fn test_insert_task_invalid_output_position() {
        let mut graph = TaskGraph::default();

        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let float64_type = DataTypeDescriptor::Value(ValueTypeDescriptor::float64());
        let bool_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bool());

        // Create task_0 with 2 outputs (positions 0 and 1)
        let task_0_idx = graph
            .insert_task(TaskDescriptor {
                execution_policy: None,
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "fn_1".to_string(),
                },
                inputs: vec![int32_type.clone()],
                outputs: vec![float64_type.clone(), bool_type],
                input_sources: None,
                wait_for: Vec::new(),
            })
            .expect("task_0 insertion should succeed");

        assert_eq!(task_0_idx, 0);

        // Attempt to create task_1 with the source referencing non-existent output position 2
        assert_invalid_task_inputs(&graph.insert_task(TaskDescriptor {
            execution_policy: None,
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_2".to_string(),
            },
            inputs: vec![float64_type],
            outputs: vec![int32_type],
            input_sources: Some(vec![TaskInputOutputIndex {
                task_idx: 0,
                position: 2,
            }]),
            wait_for: Vec::new(),
        }));
    }

    /// Tests that [`TaskGraph::new`] validates the execution policy of termination tasks.
    #[test]
    fn test_new_invalid_termination_task_execution_policy() {
        let invalid_policy = Some(ExecutionPolicy {
            max_num_retry: 0,
            max_num_instances: 0,
            timeout_policy: TimeoutPolicy::default(),
        });

        // Invalid commit task execution policy
        assert_invalid_execution_policy(&TaskGraph::new(
            Some(TerminationTaskDescriptor {
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "commit_fn".to_string(),
                },
                execution_policy: invalid_policy.clone(),
            }),
            None,
        ));

        // Invalid cleanup task execution policy
        assert_invalid_execution_policy(&TaskGraph::new(
            None,
            Some(TerminationTaskDescriptor {
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "cleanup_fn".to_string(),
                },
                execution_policy: invalid_policy,
            }),
        ));
    }

    /// Tests that [`TaskGraph::new`] validates the timeout policy of termination tasks.
    #[test]
    fn test_new_invalid_termination_task_timeout_policy() {
        // soft_timeout_ms < MIN_TIMEOUT_MS
        assert_invalid_timeout_policy(&TaskGraph::new(
            Some(TerminationTaskDescriptor {
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "commit_fn".to_string(),
                },
                execution_policy: Some(ExecutionPolicy {
                    max_num_retry: 0,
                    max_num_instances: 1,
                    timeout_policy: TimeoutPolicy {
                        soft_timeout_ms: MIN_TIMEOUT_MS - 1,
                        hard_timeout_ms: 300_000,
                    },
                }),
            }),
            None,
        ));

        // hard_timeout_ms < MIN_TIMEOUT_MS
        assert_invalid_timeout_policy(&TaskGraph::new(
            None,
            Some(TerminationTaskDescriptor {
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "cleanup_fn".to_string(),
                },
                execution_policy: Some(ExecutionPolicy {
                    max_num_retry: 0,
                    max_num_instances: 1,
                    timeout_policy: TimeoutPolicy {
                        soft_timeout_ms: 150_000,
                        hard_timeout_ms: MIN_TIMEOUT_MS - 1,
                    },
                }),
            }),
        ));

        // hard_timeout_ms == soft_timeout_ms
        assert_invalid_timeout_policy(&TaskGraph::new(
            Some(TerminationTaskDescriptor {
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "commit_fn".to_string(),
                },
                execution_policy: Some(ExecutionPolicy {
                    max_num_retry: 0,
                    max_num_instances: 1,
                    timeout_policy: TimeoutPolicy {
                        soft_timeout_ms: 1000,
                        hard_timeout_ms: 1000,
                    },
                }),
            }),
            None,
        ));

        // hard_timeout_ms > MAX_TIMEOUT_MS
        assert_invalid_timeout_policy(&TaskGraph::new(
            Some(TerminationTaskDescriptor {
                tdl_context: TdlContext {
                    package: TEST_PACKAGE.to_string(),
                    task_func: "commit_fn".to_string(),
                },
                execution_policy: Some(ExecutionPolicy {
                    max_num_retry: 0,
                    max_num_instances: 1,
                    timeout_policy: TimeoutPolicy {
                        soft_timeout_ms: 1000,
                        hard_timeout_ms: MAX_TIMEOUT_MS + 1,
                    },
                }),
            }),
            None,
        ));
    }

    /// Tests that [`TaskGraph::insert_task`] validates the execution policy.
    #[test]
    fn test_insert_task_invalid_execution_policy() {
        let mut graph = TaskGraph::default();
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());

        assert_invalid_execution_policy(&graph.insert_task(TaskDescriptor {
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_1".to_string(),
            },
            execution_policy: Some(ExecutionPolicy {
                max_num_retry: 0,
                max_num_instances: 0,
                timeout_policy: TimeoutPolicy::default(),
            }),
            inputs: vec![int32_type.clone()],
            outputs: vec![int32_type],
            input_sources: None,
            wait_for: Vec::new(),
        }));
    }

    /// Tests that [`TaskGraph::insert_task`] validates the timeout policy.
    #[test]
    fn test_insert_task_invalid_timeout_policy() {
        let mut graph = TaskGraph::default();
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());

        assert_invalid_timeout_policy(&graph.insert_task(TaskDescriptor {
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_string(),
                task_func: "fn_1".to_string(),
            },
            execution_policy: Some(ExecutionPolicy {
                max_num_retry: 0,
                max_num_instances: 1,
                timeout_policy: TimeoutPolicy {
                    soft_timeout_ms: MIN_TIMEOUT_MS - 1,
                    hard_timeout_ms: 300_000,
                },
            }),
            inputs: vec![int32_type.clone()],
            outputs: vec![int32_type],
            input_sources: None,
            wait_for: Vec::new(),
        }));
    }

    #[test]
    fn insert_task_rejects_wait_for_on_non_existent_tasks_without_changing_the_graph() {
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let mut graph = build_dataflow_chain_graph();
        let next_task_idx = graph.get_num_tasks();

        for (wait_for, expected_position, expected_task_idx) in [
            (vec![next_task_idx], 0, next_task_idx),
            (vec![0, next_task_idx + 1], 1, next_task_idx + 1),
        ] {
            for input_sources in [
                None,
                Some(vec![TaskInputOutputIndex {
                    task_idx: 1,
                    position: 0,
                }]),
            ] {
                let result = graph.insert_task(TaskDescriptor {
                    inputs: vec![int32_type.clone()],
                    outputs: vec![int32_type.clone()],
                    input_sources,
                    wait_for: wait_for.clone(),
                    ..new_task_descriptor("fn_3")
                });
                assert!(
                    matches!(
                        result,
                        Err(Error::InvalidTaskWaitFor { position, task_idx })
                            if position == expected_position && task_idx == expected_task_idx
                    ),
                    "expected InvalidTaskWaitFor error at position {expected_position} for task \
                     {expected_task_idx}, got: {result:?}"
                );
                assert_eq!(
                    graph,
                    build_dataflow_chain_graph(),
                    "a failed insertion should leave the graph unchanged"
                );
            }
        }
    }

    #[test]
    fn wait_for_on_a_dataflow_parent_adds_no_extra_edge() -> anyhow::Result<()> {
        let mut graph = build_dataflow_chain_graph();
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());

        let task_idx = graph.insert_task(TaskDescriptor {
            inputs: vec![int32_type.clone()],
            outputs: vec![int32_type],
            input_sources: Some(vec![TaskInputOutputIndex {
                task_idx: 1,
                position: 0,
            }]),
            wait_for: vec![1],
            ..new_task_descriptor("fn_3")
        })?;

        let task = graph.get_task(task_idx).expect("task should exist");
        assert_eq!(task.get_parent_indices(), &[1]);
        assert!(!task.has_control_only_parents);
        let parent = graph.get_task(1).expect("parent task should exist");
        assert_eq!(parent.get_child_indices(), &[task_idx]);
        Ok(())
    }

    #[test]
    fn duplicate_wait_for_entries_add_one_edge_per_parent() -> anyhow::Result<()> {
        let mut graph = build_dataflow_chain_graph();

        let task_idx = graph.insert_task(TaskDescriptor {
            wait_for: vec![1, 0, 1, 0],
            ..new_task_descriptor("fn_3")
        })?;

        let task = graph.get_task(task_idx).expect("task should exist");
        assert_eq!(task.get_parent_indices(), &[0, 1]);
        assert!(task.has_control_only_parents);
        let first_parent = graph.get_task(0).expect("task 0 should exist");
        assert_eq!(first_parent.get_child_indices(), &[1, task_idx]);
        let second_parent = graph.get_task(1).expect("task 1 should exist");
        assert_eq!(second_parent.get_child_indices(), &[task_idx]);
        Ok(())
    }

    #[test]
    fn input_task_with_wait_for_keeps_its_job_inputs() -> anyhow::Result<()> {
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let bytes_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bytes());
        let bool_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bool());
        let mut graph = TaskGraph::default();
        let first_task_idx = graph.insert_task(TaskDescriptor {
            inputs: vec![int32_type.clone()],
            outputs: vec![int32_type],
            ..new_task_descriptor("fn_1")
        })?;

        let second_task_idx = graph.insert_task(TaskDescriptor {
            inputs: vec![bytes_type, bool_type],
            wait_for: vec![first_task_idx],
            ..new_task_descriptor("fn_2")
        })?;

        let second_task = graph
            .get_task(second_task_idx)
            .expect("second task should exist");
        assert!(second_task.is_input_task());
        assert!(!second_task.is_entry_task());
        assert_eq!(second_task.get_parent_indices(), &[first_task_idx]);

        let first_task = graph
            .get_task(first_task_idx)
            .expect("first task should exist");
        assert_eq!(first_task.get_child_indices(), &[second_task_idx]);
        let mut expected_input_indices = first_task.get_input_dep_indices().to_vec();
        expected_input_indices.extend(second_task.get_input_dep_indices());
        assert_eq!(graph.get_task_graph_input_indices(), expected_input_indices);
        for input_dep_idx in second_task.get_input_dep_indices() {
            assert_eq!(graph.dataflow_deps[*input_dep_idx].get_src(), None);
        }
        Ok(())
    }

    #[test]
    fn task_that_is_only_waited_for_stays_an_output_task() -> anyhow::Result<()> {
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let bool_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bool());
        let mut graph = TaskGraph::default();
        let first_task_idx = graph.insert_task(TaskDescriptor {
            outputs: vec![int32_type],
            ..new_task_descriptor("fn_1")
        })?;

        let second_task_idx = graph.insert_task(TaskDescriptor {
            outputs: vec![bool_type],
            wait_for: vec![first_task_idx],
            ..new_task_descriptor("fn_2")
        })?;

        let first_task = graph
            .get_task(first_task_idx)
            .expect("first task should exist");
        assert!(first_task.is_output_task());
        let second_task = graph
            .get_task(second_task_idx)
            .expect("second task should exist");
        let mut expected_output_indices = first_task.get_output_dep_indices().to_vec();
        expected_output_indices.extend(second_task.get_output_dep_indices());
        assert_eq!(
            graph.get_task_graph_output_indices(),
            expected_output_indices
        );
        Ok(())
    }

    #[test]
    fn task_with_dataflow_and_control_flow_children_is_not_an_output_task() -> anyhow::Result<()> {
        let bool_type = DataTypeDescriptor::Value(ValueTypeDescriptor::bool());
        let mut graph = build_dataflow_chain_graph();
        let waiting_task_idx = graph.insert_task(TaskDescriptor {
            outputs: vec![bool_type],
            wait_for: vec![0],
            ..new_task_descriptor("fn_3")
        })?;

        let first_task = graph.get_task(0).expect("task 0 should exist");
        assert_eq!(first_task.get_child_indices(), &[1, waiting_task_idx]);
        assert!(!first_task.is_output_task());
        let second_task = graph.get_task(1).expect("task 1 should exist");
        assert!(second_task.is_output_task());
        let waiting_task = graph
            .get_task(waiting_task_idx)
            .expect("waiting task should exist");
        let mut expected_output_indices = second_task.get_output_dep_indices().to_vec();
        expected_output_indices.extend(waiting_task.get_output_dep_indices());
        assert_eq!(
            graph.get_task_graph_output_indices(),
            expected_output_indices
        );
        Ok(())
    }

    /// # Returns
    ///
    /// A descriptor of an input task that calls `task_func` in [`TEST_PACKAGE`], without inputs,
    /// outputs or control-flow dependencies.
    fn new_task_descriptor(task_func: &str) -> TaskDescriptor {
        TaskDescriptor {
            tdl_context: TdlContext {
                package: TEST_PACKAGE.to_owned(),
                task_func: task_func.to_owned(),
            },
            execution_policy: None,
            inputs: Vec::new(),
            outputs: Vec::new(),
            input_sources: None,
            wait_for: Vec::new(),
        }
    }

    /// Builds a task graph with two tasks:
    ///
    /// * Task 0 is an input task with an `Int32` input and an `Int32` output.
    /// * Task 1 has an `Int32` input from task 0's output, and an `Int32` output.
    ///
    /// # Returns
    ///
    /// The built task graph.
    ///
    /// # Panics
    ///
    /// Panics if any task insertion fails.
    fn build_dataflow_chain_graph() -> TaskGraph {
        let int32_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int32());
        let mut graph = TaskGraph::default();
        graph
            .insert_task(TaskDescriptor {
                inputs: vec![int32_type.clone()],
                outputs: vec![int32_type.clone()],
                ..new_task_descriptor("fn_1")
            })
            .expect("task 0 insertion should succeed");
        graph
            .insert_task(TaskDescriptor {
                inputs: vec![int32_type.clone()],
                outputs: vec![int32_type],
                input_sources: Some(vec![TaskInputOutputIndex {
                    task_idx: 0,
                    position: 0,
                }]),
                ..new_task_descriptor("fn_2")
            })
            .expect("task 1 insertion should succeed");
        graph
    }

    /// # Type Parameters
    ///
    /// * `T` - The type of the result's success value.
    ///
    /// # Panics
    ///
    /// If the result is not [`Error::InvalidTaskInputs`].
    fn assert_invalid_task_inputs<T: Debug>(result: &Result<T, Error>) {
        match result {
            Err(Error::InvalidTaskInputs(_)) => (),
            _ => panic!("expected InvalidTaskInputs error, got: {result:?}"),
        }
    }

    /// # Type Parameters
    ///
    /// * `T` - The type of the result's success value.
    ///
    /// # Panics
    ///
    /// If the result is not [`Error::InvalidExecutionPolicy`].
    fn assert_invalid_execution_policy<T: Debug>(result: &Result<T, Error>) {
        match result {
            Err(Error::InvalidExecutionPolicy(_)) => (),
            _ => panic!("expected InvalidExecutionPolicy error, got: {result:?}"),
        }
    }

    /// # Type Parameters
    ///
    /// * `T` - The type of the result's success value.
    ///
    /// # Panics
    ///
    /// If the result is not [`Error::InvalidTimeoutPolicy`].
    fn assert_invalid_timeout_policy<T: Debug>(result: &Result<T, Error>) {
        match result {
            Err(Error::InvalidTimeoutPolicy(_)) => (),
            _ => panic!("expected InvalidTimeoutPolicy error, got: {result:?}"),
        }
    }
}
