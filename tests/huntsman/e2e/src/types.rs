//! Public types shared across the end-to-end test driver.

use spider_client::ExternalResourceGroupCredentials;
use spider_client::TaskGraph;
use spider_client::TaskGraphInput;
use spider_client::TaskOutput;

/// The terminal outcome of a job returned from the test driver.
pub enum TerminationResult {
    /// The job succeeded, carrying the collected task outputs.
    Success(Vec<TaskOutput>),

    /// The job failed, carrying the reported error message.
    Failure(String),

    /// The job was cancelled before completion.
    Cancelled,
}

/// A description of a single job to submit through the test driver.
pub struct JobSubmission {
    /// The task graph describing the job's computation.
    pub task_graph: TaskGraph,

    /// The task graph input supplied to the job's input tasks.
    pub task_graph_input: TaskGraphInput,

    /// The credentials of the external resource group that the job runs in.
    pub resource_group_credentials: ExternalResourceGroupCredentials,
}
