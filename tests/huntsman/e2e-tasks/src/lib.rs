//! TDL package for the Huntsman end-to-end tests, and the job types its driver shares with it.

pub mod sink;
mod tasks;

use std::fmt::Display;

use anyhow::Context;
use serde::Deserialize;
use serde::Serialize;
use spider_core::task::DataTypeDescriptor;
use spider_core::task::TaskDescriptor;
use spider_core::task::TaskGraph;
use spider_core::task::TaskInputOutputIndex;
use spider_core::task::TdlContext;
use spider_core::task::TerminationTaskDescriptor;
use spider_core::task::ValueTypeDescriptor;
use spider_core::types::id::Id;
use spider_core::types::id::JobId;
use spider_core::types::io::TaskGraphInput;
use spider_core::types::io::TaskGraphInputBuilder;
use spider_core::types::io::TaskGraphInputError;
use spider_core::types::io::TaskOutput;
use spider_tdl::Task;

use crate::sink::SinkConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunTagMarker {}

/// A random tag shared by every job of one job tree, which isolates the tree's events from those of
/// other trees.
pub type RunTag = Id<RunTagMarker>;

/// The position of a job in its job tree, as the child indices on the way down from the root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodePath {
    child_indices: Vec<u32>,
}

impl NodePath {
    /// # Returns
    ///
    /// The path of the root job.
    #[must_use]
    pub const fn root() -> Self {
        Self {
            child_indices: Vec::new(),
        }
    }

    /// # Returns
    ///
    /// The path of the child at `child_index` of the job at this path.
    #[must_use]
    pub fn child(&self, child_index: u32) -> Self {
        let mut child_indices = self.child_indices.clone();
        child_indices.push(child_index);
        Self { child_indices }
    }

    /// Computes the path's code: starting from `1`, each child index `i` turns the code `c` into
    /// `10 * c + i + 1`.
    ///
    /// # Returns
    ///
    /// * The computed code, if it fits in `i64`.
    /// * [`None`] otherwise.
    #[must_use]
    pub fn code(&self) -> Option<i64> {
        self.child_indices.iter().try_fold(1_i64, |code, &index| {
            code.checked_mul(10)?
                .checked_add(i64::from(index))?
                .checked_add(1)
        })
    }

    /// Computes the value the job at this path reports for itself.
    ///
    /// # Returns
    ///
    /// * The [`own_value_from_code`] of the path's [`Self::code`], if both fit in `i64`.
    /// * [`None`] otherwise.
    #[must_use]
    pub fn own_value(&self) -> Option<i64> {
        self.code().and_then(own_value_from_code)
    }
}

impl Display for NodePath {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("r")?;
        for index in &self.child_indices {
            write!(formatter, ".{index}")?;
        }
        Ok(())
    }
}

/// A job of a job tree, together with the sub-plan of its descendants.
///
/// The root is submitted with no parent link. Each job fills in the parent link of the children it
/// submits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSpec {
    pub run_tag: RunTag,
    pub path: NodePath,
    pub parent_link: Option<ParentLink>,
    pub has_commit: bool,
    pub children: Vec<Self>,
}

impl NodeSpec {
    /// Counts the descendant jobs whose commit tasks have this job as their anchor.
    ///
    /// # Returns
    ///
    /// One for each child that has a commit task, plus the count of each child that doesn't.
    #[must_use]
    pub fn anchored_commit_count(&self) -> u64 {
        self.children
            .iter()
            .map(|child| {
                if child.has_commit {
                    1
                } else {
                    child.anchored_commit_count()
                }
            })
            .sum()
    }

    /// Builds the task graph of the job.
    ///
    /// The graph chains `seed` into `expand`, and adds `publish_commit` as the commit task if the
    /// job has one.
    ///
    /// # Returns
    ///
    /// The built task graph on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`ValueTypeDescriptor::struct_from_name`]'s return values on failure.
    /// * Forwards [`TaskGraph::new`]'s return values on failure.
    /// * Forwards [`TaskGraph::insert_task`]'s return values on failure.
    pub fn to_task_graph(&self) -> Result<TaskGraph, spider_core::task::Error> {
        let sink_config_type =
            DataTypeDescriptor::Value(ValueTypeDescriptor::struct_from_name("SinkConfig")?);
        let node_spec_type =
            DataTypeDescriptor::Value(ValueTypeDescriptor::struct_from_name("NodeSpec")?);
        let int64_type = DataTypeDescriptor::Value(ValueTypeDescriptor::int64());
        let outputs = vec![sink_config_type.clone(), node_spec_type.clone(), int64_type];

        let commit_task = self.has_commit.then(|| TerminationTaskDescriptor {
            tdl_context: tdl_context(<tasks::publish_commit as Task>::NAME),
            execution_policy: None,
        });
        let mut task_graph = TaskGraph::new(commit_task, None)?;
        let seed_index = task_graph.insert_task(TaskDescriptor {
            tdl_context: tdl_context(<tasks::seed as Task>::NAME),
            execution_policy: None,
            inputs: vec![sink_config_type, node_spec_type],
            outputs: outputs.clone(),
            input_sources: None,
        })?;
        let expand_input_sources = (0..outputs.len())
            .map(|position| TaskInputOutputIndex {
                task_idx: seed_index,
                position,
            })
            .collect();
        task_graph.insert_task(TaskDescriptor {
            tdl_context: tdl_context(<tasks::expand as Task>::NAME),
            execution_policy: None,
            inputs: outputs.clone(),
            outputs,
            input_sources: Some(expand_input_sources),
        })?;
        Ok(task_graph)
    }

    /// Builds the job inputs of the job.
    ///
    /// # Returns
    ///
    /// The job inputs, holding the sink config and then this node, on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`TaskGraphInputBuilder::append_task_input`]'s return values on failure.
    pub fn to_job_inputs(
        &self,
        sink_config: &SinkConfig,
    ) -> Result<TaskGraphInput, TaskGraphInputError> {
        let mut task_graph_input_builder = TaskGraphInputBuilder::new();
        task_graph_input_builder.append_task_input(sink_config)?;
        task_graph_input_builder.append_task_input(self)?;
        Ok(task_graph_input_builder.build())
    }

    /// Links each child to this job, which is about to submit it.
    ///
    /// # Returns
    ///
    /// The children, each with this job as its parent and with its nearest committing ancestor as
    /// its anchor.
    pub(crate) fn linked_children(&self, own_job_id: JobId) -> impl Iterator<Item = Self> + '_ {
        let anchor_job_id = if self.has_commit {
            Some(own_job_id)
        } else {
            self.parent_link
                .as_ref()
                .and_then(|parent_link| parent_link.anchor_job_id)
        };
        self.children.iter().map(move |child| Self {
            parent_link: Some(ParentLink {
                parent_job_id: own_job_id,
                anchor_job_id,
            }),
            ..child.clone()
        })
    }
}

/// The link from a non-root job of a job tree to its ancestors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentLink {
    pub parent_job_id: JobId,

    /// The nearest ancestor job that has a commit task.
    pub anchor_job_id: Option<JobId>,
}

/// The outputs of a job of a job tree.
#[derive(Debug)]
pub struct NodeOutputs {
    pub sink_config: SinkConfig,
    pub node: NodeSpec,
    pub own_value: i64,
}

impl TryFrom<Vec<TaskOutput>> for NodeOutputs {
    type Error = anyhow::Error;

    fn try_from(outputs: Vec<TaskOutput>) -> Result<Self, Self::Error> {
        let [sink_config, node, own_value] = <[TaskOutput; 3]>::try_from(outputs)
            .map_err(|outputs| anyhow::anyhow!("expected 3 job outputs, got {}", outputs.len()))?;
        Ok(Self {
            sink_config: rmp_serde::from_slice(&sink_config)
                .context("invalid sink config output")?,
            node: rmp_serde::from_slice(&node).context("invalid node output")?,
            own_value: rmp_serde::from_slice(&own_value).context("invalid own value output")?,
        })
    }
}

/// Computes the value a job reports for itself from its path's [`NodePath::code`].
///
/// # Returns
///
/// * `2 * code + 1`, if it fits in `i64`.
/// * [`None`] otherwise.
#[must_use]
pub fn own_value_from_code(code: i64) -> Option<i64> {
    code.checked_mul(2)?.checked_add(1)
}

/// The name this package is registered and loaded under.
const TDL_PACKAGE_NAME: &str = "e2e_tasks";

fn tdl_context(task_func: &str) -> TdlContext {
    TdlContext {
        package: TDL_PACKAGE_NAME.to_owned(),
        task_func: task_func.to_owned(),
    }
}

spider_tdl::register_tdl_package! {
    package_name: TDL_PACKAGE_NAME,
    tasks: [
        tasks::seed,
        tasks::expand,
        tasks::publish_commit,
    ],
}
