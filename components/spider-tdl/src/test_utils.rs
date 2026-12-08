//! Test-only construction of task contexts, available with the `test-utils` feature.

use spider_core::job::submission::CompressedJobSubmission;
use spider_core::task::TaskContext as CoreTaskContext;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;
use spider_core::types::id::TaskId;
use spider_core::types::id::TaskInstanceId;
use spider_core::types::io::SerializedTaskOutputs;
use spider_core::types::io::TaskOutput;

use crate::error::TdlError;
use crate::task_context::ChildJobSubmissionReceiver;
use crate::task_context::TaskContext;

/// Builds [`TaskContext`]s for tests only. Available with the `test-utils` feature.
///
/// Unset fields default to:
///
/// * A random job ID.
/// * Task instance ID 0.
/// * A random resource group ID.
/// * No task-graph outputs.
#[derive(Debug)]
pub struct TaskContextBuilder {
    job_id: JobId,
    task_id: TaskId,
    task_instance_id: TaskInstanceId,
    resource_group_id: ResourceGroupId,
    task_graph_outputs: Option<Vec<TaskOutput>>,
}

impl TaskContextBuilder {
    /// Creates a builder for a context of the given task.
    ///
    /// # Returns
    ///
    /// The builder with the default metadata.
    #[must_use]
    pub fn new(task_id: TaskId) -> Self {
        Self {
            job_id: JobId::random(),
            task_id,
            task_instance_id: 0,
            resource_group_id: ResourceGroupId::random(),
            task_graph_outputs: None,
        }
    }

    /// Sets the ID of the job the task belongs to.
    ///
    /// # Returns
    ///
    /// The builder with `job_id` set.
    #[must_use]
    pub const fn job_id(mut self, job_id: JobId) -> Self {
        self.job_id = job_id;
        self
    }

    /// Sets the ID of the task instance.
    ///
    /// # Returns
    ///
    /// The builder with `task_instance_id` set.
    #[must_use]
    pub const fn task_instance_id(mut self, task_instance_id: TaskInstanceId) -> Self {
        self.task_instance_id = task_instance_id;
        self
    }

    /// Sets the ID of the resource group the job belongs to.
    ///
    /// # Returns
    ///
    /// The builder with `resource_group_id` set.
    #[must_use]
    pub const fn resource_group_id(mut self, resource_group_id: ResourceGroupId) -> Self {
        self.resource_group_id = resource_group_id;
        self
    }

    /// Sets the job's task-graph outputs, which a commit task requires and any other task rejects.
    ///
    /// # Returns
    ///
    /// The builder with `task_graph_outputs` set.
    #[must_use]
    pub fn task_graph_outputs(mut self, task_graph_outputs: Vec<TaskOutput>) -> Self {
        self.task_graph_outputs = Some(task_graph_outputs);
        self
    }

    /// Builds the task context.
    ///
    /// # Returns
    ///
    /// A tuple on success, containing:
    ///
    /// * The task context.
    /// * The handle to the context's child job submissions.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`SerializedTaskOutputs::serialize_with_size_hint`]'s errors, as
    ///   [`TdlError::SerializationError`].
    /// * [`CoreTaskContext::new`]'s errors, as [`TdlError::InvalidTaskContext`].
    pub fn build(self) -> Result<(TaskContext, ChildJobSubmissionHandle), TdlError> {
        let serialized_task_graph_outputs = match self.task_graph_outputs {
            Some(task_graph_outputs) => Some(
                SerializedTaskOutputs::serialize_with_size_hint(&task_graph_outputs)
                    .map_err(|e| TdlError::SerializationError(e.to_string()))?
                    .to_raw(),
            ),
            None => None,
        };
        let raw = CoreTaskContext::new(
            self.job_id,
            self.task_id,
            self.task_instance_id,
            self.resource_group_id,
            serialized_task_graph_outputs,
        )
        .map_err(|e| TdlError::InvalidTaskContext(e.to_string()))?;
        let (task_context, child_job_submission_receiver) = TaskContext::from_raw(raw);
        Ok((
            task_context,
            ChildJobSubmissionHandle {
                child_job_submission_receiver,
            },
        ))
    }
}

/// Collects the child job submissions of a [`TaskContext`] built by [`TaskContextBuilder`], for
/// tests only. Available with the `test-utils` feature.
///
/// Dropping the handle discards any uncollected submissions and rejects later ones.
#[derive(Debug)]
#[must_use = "dropping the handle closes child job submissions"]
pub struct ChildJobSubmissionHandle {
    child_job_submission_receiver: ChildJobSubmissionReceiver,
}

impl ChildJobSubmissionHandle {
    /// Closes child job submissions and takes the collected ones.
    ///
    /// # Returns
    ///
    /// The child job submissions in submission order.
    #[must_use]
    pub fn take(self) -> Vec<CompressedJobSubmission> {
        self.child_job_submission_receiver.take()
    }
}

#[cfg(test)]
mod tests {
    use spider_core::task::TaskContext as CoreTaskContext;
    use spider_core::task::TaskGraph;
    use spider_core::types::id::JobId;
    use spider_core::types::id::ResourceGroupId;
    use spider_core::types::id::TaskId;
    use spider_core::types::io::TaskGraphInput;
    use spider_core::types::io::TaskGraphInputBuilder;
    use spider_core::types::io::TaskOutput;

    use super::TaskContextBuilder;
    use crate::error::TdlError;

    #[test]
    fn index_context_carries_set_metadata() -> anyhow::Result<()> {
        let job_id = JobId::random();
        let resource_group_id = ResourceGroupId::random();
        let (task_context, _child_job_submission_handle) =
            TaskContextBuilder::new(TaskId::Index(3))
                .job_id(job_id)
                .task_instance_id(13)
                .resource_group_id(resource_group_id)
                .build()?;
        assert_eq!(task_context.job_id(), job_id);
        assert_eq!(task_context.task_id(), TaskId::Index(3));
        assert_eq!(task_context.task_instance_id(), 13);
        assert_eq!(task_context.resource_group_id(), resource_group_id);
        assert_eq!(task_context.get_task_graph_outputs()?, None);
        Ok(())
    }

    #[test]
    fn cleanup_context_uses_default_metadata() -> anyhow::Result<()> {
        let (task_context, _child_job_submission_handle) =
            TaskContextBuilder::new(TaskId::Cleanup).build()?;
        assert_eq!(task_context.task_id(), TaskId::Cleanup);
        assert_eq!(task_context.task_instance_id(), 0);
        assert_eq!(task_context.get_task_graph_outputs()?, None);
        Ok(())
    }

    #[test]
    fn commit_context_carries_task_graph_outputs() -> anyhow::Result<()> {
        let task_graph_outputs: Vec<TaskOutput> = vec![vec![1, 2, 3], vec![4, 5, 6]];
        let (task_context, _child_job_submission_handle) = TaskContextBuilder::new(TaskId::Commit)
            .task_graph_outputs(task_graph_outputs.clone())
            .build()?;
        assert_eq!(task_context.task_id(), TaskId::Commit);
        assert_eq!(
            task_context.get_task_graph_outputs()?,
            Some(task_graph_outputs)
        );
        Ok(())
    }

    #[test]
    fn commit_context_without_task_graph_outputs_is_rejected() {
        let core_error = CoreTaskContext::new(
            JobId::random(),
            TaskId::Commit,
            0,
            ResourceGroupId::random(),
            None,
        )
        .expect_err("a commit task context without task-graph outputs must be invalid");
        let Err(error) = TaskContextBuilder::new(TaskId::Commit).build() else {
            panic!("a commit task context without task-graph outputs must be rejected");
        };
        assert_eq!(error, TdlError::InvalidTaskContext(core_error.to_string()));
    }

    #[test]
    fn index_context_with_task_graph_outputs_is_rejected() {
        let core_error = CoreTaskContext::new(
            JobId::random(),
            TaskId::Index(0),
            0,
            ResourceGroupId::random(),
            Some(Vec::new()),
        )
        .expect_err("an index task context with task-graph outputs must be invalid");
        let Err(error) = TaskContextBuilder::new(TaskId::Index(0))
            .task_graph_outputs(Vec::new())
            .build()
        else {
            panic!("an index task context with task-graph outputs must be rejected");
        };
        assert_eq!(error, TdlError::InvalidTaskContext(core_error.to_string()));
    }

    #[test]
    fn child_job_submissions_are_taken_from_handle() -> anyhow::Result<()> {
        let (task_context, child_job_submission_handle) =
            TaskContextBuilder::new(TaskId::Index(0)).build()?;
        let task_graph = TaskGraph::default();
        let mut task_graph_inputs = Vec::new();
        for value in [11i32, 22] {
            let mut task_graph_input_builder = TaskGraphInputBuilder::new();
            task_graph_input_builder.append_task_input(&value)?;
            let task_graph_input = task_graph_input_builder.build();
            task_context.create_child_job_submission(&task_graph, &task_graph_input)?;
            task_graph_inputs.push(task_graph_input);
        }
        let compressed_job_submissions = child_job_submission_handle.take();
        assert_eq!(compressed_job_submissions.len(), task_graph_inputs.len());
        for (compressed_job_submission, task_graph_input) in
            compressed_job_submissions.iter().zip(task_graph_inputs)
        {
            assert_eq!(
                TaskGraphInput::from_zstd_compressed_bytes(
                    &compressed_job_submission.compressed_serialized_job_inputs
                )?,
                task_graph_input
            );
        }
        Ok(())
    }

    #[test]
    fn dropping_handle_rejects_child_job_submissions() -> anyhow::Result<()> {
        let (task_context, child_job_submission_handle) =
            TaskContextBuilder::new(TaskId::Index(0)).build()?;
        drop(child_job_submission_handle);
        assert_eq!(
            task_context.create_child_job_submission(
                &TaskGraph::default(),
                &TaskGraphInputBuilder::new().build()
            ),
            Err(TdlError::InvalidTaskContext(
                "child job submissions are closed".to_owned()
            ))
        );
        Ok(())
    }
}
