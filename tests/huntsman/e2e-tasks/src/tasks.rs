//! The tasks of a job-tree job.

use spider_tdl::TaskContext;
use spider_tdl::TdlError;
use spider_tdl::r#std::int64;
use spider_tdl::task;

use crate::NodeOutputs;
use crate::NodeSpec;
use crate::own_value_from_code;
use crate::sink::Event;
use crate::sink::EventDetail;
use crate::sink::SinkConfig;

/// Computes the job's path code.
///
/// # Returns
///
/// A tuple on success, containing:
///
/// * The sink config.
/// * The node.
/// * The node's path code.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`TdlError::ExecutionError`] if the path code overflows `i64`.
#[task(name = "seed")]
pub fn seed(
    _ctx: TaskContext,
    sink_config: SinkConfig,
    node: NodeSpec,
) -> Result<(SinkConfig, NodeSpec, int64), TdlError> {
    let code = node.path.code().ok_or_else(|| {
        TdlError::ExecutionError(format!("the code of path {} overflows i64", node.path))
    })?;
    Ok((sink_config, node, code))
}

/// Submits the job's children, then records the job's task event.
///
/// # Returns
///
/// A tuple on success, containing:
///
/// * The sink config.
/// * The node.
/// * The job's own value, computed from the path code.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`TdlError::ExecutionError`] if:
///   * The own value overflows `i64`.
///   * A child's task graph or job inputs can't be built.
///   * The event can't be recorded.
/// * Forwards [`TaskContext::create_child_job_submission`]'s return values on failure.
#[task(name = "expand")]
pub fn expand(
    ctx: TaskContext,
    sink_config: SinkConfig,
    node: NodeSpec,
    code: int64,
) -> Result<(SinkConfig, NodeSpec, int64), TdlError> {
    let own_value = own_value_from_code(code).ok_or_else(|| {
        TdlError::ExecutionError(format!("the own value of path {} overflows i64", node.path))
    })?;
    for child in node.linked_children(ctx.job_id()) {
        let task_graph = child
            .to_task_graph()
            .map_err(|error| TdlError::ExecutionError(error.to_string()))?;
        let job_inputs = child
            .to_job_inputs(&sink_config)
            .map_err(|error| TdlError::ExecutionError(error.to_string()))?;
        ctx.create_child_job_submission(&task_graph, &job_inputs)?;
    }
    sink_config
        .upsert_event(&Event {
            job_id: ctx.job_id(),
            task_instance_id: ctx.task_instance_id(),
            node: &node,
            detail: EventDetail::Task { own_value },
        })
        .map_err(|error| to_execution_error(&error))?;
    Ok((sink_config, node, own_value))
}

/// Checks that every commit anchored at the job is recorded, then records the job's commit event.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`TdlError::InvalidTaskContext`] if the task doesn't run as a commit task.
/// * [`TdlError::ExecutionError`] if:
///   * The job outputs can't be decoded.
///   * The number of recorded commits anchored at the job differs from the plan's.
///   * The commits can't be counted, or the event can't be recorded.
/// * Forwards [`TaskContext::get_task_graph_outputs`]'s return values on failure.
#[task(name = "publish_commit")]
pub fn publish_commit(ctx: TaskContext) -> Result<(), TdlError> {
    let outputs = ctx.get_task_graph_outputs()?.ok_or_else(|| {
        TdlError::InvalidTaskContext("publish_commit must run as a commit task".to_owned())
    })?;
    let NodeOutputs {
        sink_config,
        node,
        own_value,
    } = NodeOutputs::try_from(outputs).map_err(|error| to_execution_error(&error))?;
    let job_id = ctx.job_id();
    let expected_count = node.anchored_commit_count();
    let seen_count = sink_config
        .count_anchored_commits(job_id)
        .map_err(|error| to_execution_error(&error))?;
    if seen_count != expected_count {
        return Err(TdlError::ExecutionError(format!(
            "job {job_id} ({}): expected {expected_count} descendant commits, saw {seen_count}",
            node.path
        )));
    }
    sink_config
        .upsert_event(&Event {
            job_id,
            task_instance_id: ctx.task_instance_id(),
            node: &node,
            detail: EventDetail::Commit {
                own_value,
                children_seen: seen_count,
            },
        })
        .map_err(|error| to_execution_error(&error))
}

fn to_execution_error(error: &anyhow::Error) -> TdlError {
    TdlError::ExecutionError(format!("{error:#}"))
}
