//! End-to-end test of job trees built from child jobs that regular tasks submit.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use anyhow::ensure;
use e2e::JobSubmission;
use e2e::SpiderTestDriver;
use e2e::TerminationResult;
use e2e::sink::EventCounts;
use e2e::sink::EventRow;
use e2e::sink::EventRowDetail;
use e2e::sink::Sink;
use e2e_tasks::NodeOutputs;
use e2e_tasks::NodePath;
use e2e_tasks::NodeSpec;
use e2e_tasks::ParentLink;
use e2e_tasks::RunTag;
use e2e_tasks::sink::SinkConfig;
use futures_util::future::join_all;
use spider_client::SpiderClient;
use spider_core::job::JobState;
use spider_core::types::id::JobId;
use spider_core::types::resource_group::ExternalResourceGroupCredentials;

/// The tree every test run submits.
///
/// ```text
/// r      [C]
/// ├─ r.0 [C]
/// ├─ r.1 [C]
/// │  ├─ r.1.0 [C]
/// │  │  └─ r.1.0.0 [C]
/// │  └─ r.1.1 [C]
/// └─ r.2 [-]
///    ├─ r.2.0 [C]
///    └─ r.2.1 [-]
/// ```
///
/// `[C]` marks a job with a commit task.
const TREE_SHAPE: TreeShape = TreeShape {
    has_commit: true,
    children: &[
        TreeShape::LEAF_WITH_COMMIT,
        TreeShape {
            has_commit: true,
            children: &[
                TreeShape {
                    has_commit: true,
                    children: &[TreeShape::LEAF_WITH_COMMIT],
                },
                TreeShape::LEAF_WITH_COMMIT,
            ],
        },
        TreeShape {
            has_commit: false,
            children: &[
                TreeShape::LEAF_WITH_COMMIT,
                TreeShape {
                    has_commit: false,
                    children: &[],
                },
            ],
        },
    ],
};

/// The shape of a job tree: which jobs have a commit task, and how they nest.
struct TreeShape {
    has_commit: bool,
    children: &'static [Self],
}

impl TreeShape {
    const LEAF_WITH_COMMIT: Self = Self {
        has_commit: true,
        children: &[],
    };

    /// Builds the plan of the subtree that this shape describes at `path`.
    ///
    /// # Returns
    ///
    /// The plan's root node, with no parent link set anywhere in the plan.
    ///
    /// # Panics
    ///
    /// Panics if a child index doesn't fit in `u32`.
    fn to_plan(&self, run_tag: RunTag, path: NodePath) -> NodeSpec {
        let children = self
            .children
            .iter()
            .enumerate()
            .map(|(child_index, child_shape)| {
                let child_index =
                    u32::try_from(child_index).expect("child index doesn't fit in u32");
                child_shape.to_plan(run_tag, path.child(child_index))
            })
            .collect();
        NodeSpec {
            run_tag,
            path,
            parent_link: None,
            has_commit: self.has_commit,
            children,
        }
    }
}

/// A job of a plan, with the paths of the jobs the result database must link it to.
///
/// # Type Parameters
///
/// * `'plan` - The lifetime of the plan the job belongs to.
struct PlannedJob<'plan> {
    node: &'plan NodeSpec,
    path: String,
    parent_link: Option<PlannedParentLink>,
    descendant_paths: Vec<String>,
}

impl<'plan> PlannedJob<'plan> {
    /// Flattens a plan.
    ///
    /// # Returns
    ///
    /// Every job of the plan, parents before their children.
    fn flatten(root: &'plan NodeSpec) -> Vec<Self> {
        let mut planned_jobs = Vec::new();
        Self::flatten_into(root, None, &mut planned_jobs);
        planned_jobs
    }

    /// Appends `node`'s subtree to `planned_jobs`, parents before their children.
    fn flatten_into(
        node: &'plan NodeSpec,
        parent_link: Option<PlannedParentLink>,
        planned_jobs: &mut Vec<Self>,
    ) {
        let path = node.path.to_string();
        let child_anchor_path = if node.has_commit {
            Some(path.clone())
        } else {
            parent_link
                .as_ref()
                .and_then(|planned_parent_link| planned_parent_link.anchor_path.clone())
        };
        let index = planned_jobs.len();
        planned_jobs.push(Self {
            node,
            path: path.clone(),
            parent_link,
            descendant_paths: Vec::new(),
        });
        for child in &node.children {
            let child_parent_link = PlannedParentLink {
                parent_path: path.clone(),
                anchor_path: child_anchor_path.clone(),
            };
            Self::flatten_into(child, Some(child_parent_link), planned_jobs);
        }
        let descendant_paths = planned_jobs[index + 1..]
            .iter()
            .map(|descendant| descendant.path.clone())
            .collect();
        planned_jobs[index].descendant_paths = descendant_paths;
    }
}

/// The paths of the jobs a non-root planned job links to.
struct PlannedParentLink {
    parent_path: String,

    /// The path of the nearest ancestor that has a commit task.
    anchor_path: Option<String>,
}

/// The events of one job tree, keyed by path.
struct TreeEvents {
    tasks: BTreeMap<String, EventRow>,
    commits: BTreeMap<String, EventRow>,
}

impl TreeEvents {
    /// Factory function.
    ///
    /// # Returns
    ///
    /// The events keyed by path on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`anyhow::Error`] if two events of the same kind share a path.
    fn from_rows(rows: Vec<EventRow>) -> anyhow::Result<Self> {
        let mut tasks = BTreeMap::new();
        let mut commits = BTreeMap::new();
        for row in rows {
            let events = match row.detail {
                EventRowDetail::Task { .. } => &mut tasks,
                EventRowDetail::Commit { .. } => &mut commits,
            };
            if let Some(duplicate) = events.insert(row.path.clone(), row) {
                bail!(
                    "duplicate {:?} event at {}",
                    duplicate.detail.kind(),
                    duplicate.path
                );
            }
        }
        Ok(Self { tasks, commits })
    }

    /// # Returns
    ///
    /// The task event at `path` on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * [`anyhow::Error`] if there's no task event at `path`.
    fn task(&self, path: &str) -> anyhow::Result<&EventRow> {
        self.tasks
            .get(path)
            .with_context(|| format!("no task event at {path}"))
    }

    /// # Returns
    ///
    /// The ID of the job at `path`, or [`None`] if `path` isn't given, on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// * Forwards [`Self::task`]'s return values on failure.
    fn job_id(&self, path: Option<&str>) -> anyhow::Result<Option<JobId>> {
        path.map(|path| self.task(path).map(|task| task.job_id))
            .transpose()
    }
}

#[tokio::test]
async fn concurrent_job_trees_succeed_and_commit_after_their_subtrees() -> anyhow::Result<()> {
    const NUM_TREES: usize = 16;
    const ALL_TREES_TIMEOUT: Duration = Duration::from_secs(600);

    let sink = Sink::connect_from_env().await?;
    let client = SpiderTestDriver::client().await?;
    let run_tags: Vec<RunTag> = (0..NUM_TREES).map(|_| RunTag::random()).collect();

    let tree_futures = run_tags.iter().enumerate().map(|(tree_index, &run_tag)| {
        let (sink, client) = (&sink, &client);
        async move {
            run_job_tree(sink, client, run_tag)
                .await
                .with_context(|| format!("job tree {tree_index} with run tag {run_tag} failed"))
        }
    });
    let tree_results = tokio::time::timeout(ALL_TREES_TIMEOUT, join_all(tree_futures))
        .await
        .with_context(|| format!("job trees did not finish within {ALL_TREES_TIMEOUT:?}"))?;
    let failures: Vec<String> = tree_results
        .into_iter()
        .filter_map(Result::err)
        .map(|error| format!("{error:#}"))
        .collect();
    if !failures.is_empty() {
        bail!(
            "{} job tree(s) failed:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }

    let plan = TREE_SHAPE.to_plan(RunTag::random(), NodePath::root());
    let planned_jobs = PlannedJob::flatten(&plan);
    let num_jobs_per_tree = u64::try_from(planned_jobs.len())?;
    let num_commits_per_tree = u64::try_from(
        planned_jobs
            .iter()
            .filter(|planned_job| planned_job.node.has_commit)
            .count(),
    )?;
    let num_trees = u64::try_from(NUM_TREES)?;
    assert_eq!(
        sink.count_events_for_runs(&run_tags).await?,
        EventCounts {
            num_events: num_trees * (num_jobs_per_tree + num_commits_per_tree),
            num_distinct_job_ids: num_trees * num_jobs_per_tree,
        }
    );
    Ok(())
}

/// Runs one job tree and checks its outcome, its events and its child jobs' states.
///
/// # Errors
///
/// Returns an error if:
///
/// * Forwards [`NodeSpec::to_task_graph`]'s return values on failure.
/// * Forwards [`NodeSpec::to_job_inputs`]'s return values on failure.
/// * Forwards [`SpiderTestDriver::run`]'s return values on failure.
/// * Forwards [`check_root_outcome`]'s return values on failure.
/// * Forwards [`Sink::events_for_run`]'s return values on failure.
/// * Forwards [`TreeEvents::from_rows`]'s return values on failure.
/// * Forwards [`check_events`]'s return values on failure.
/// * Forwards [`check_child_job_states`]'s return values on failure.
async fn run_job_tree(sink: &Sink, client: &SpiderClient, run_tag: RunTag) -> anyhow::Result<()> {
    const JOB_TIMEOUT: Duration = Duration::from_secs(120);
    const RESOURCE_GROUP_ID: &str = "e2e-job-tree";
    const RESOURCE_GROUP_PASSWORD: &[u8] = b"";

    let plan = TREE_SHAPE.to_plan(run_tag, NodePath::root());
    let job_submission = JobSubmission {
        task_graph: plan.to_task_graph()?,
        task_graph_input: plan.to_job_inputs(sink.task_sink_config())?,
        resource_group_credentials: ExternalResourceGroupCredentials::new(
            RESOURCE_GROUP_ID.to_owned(),
            RESOURCE_GROUP_PASSWORD.to_vec(),
        ),
    };
    SpiderTestDriver::run(job_submission, JOB_TIMEOUT, async |root_job_id, result| {
        check_root_outcome(result, sink.task_sink_config(), &plan)?;
        let events = TreeEvents::from_rows(sink.events_for_run(run_tag).await?)?;
        let planned_jobs = PlannedJob::flatten(&plan);
        check_events(&planned_jobs, &events, root_job_id)?;
        check_child_job_states(client, &events, root_job_id).await
    })
    .await
}

/// Checks that the root job succeeded with its own outputs.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`anyhow::Error`] if:
///   * The root job didn't succeed.
///   * The outputs differ from the sink config and the plan that were submitted.
///   * The root's own value is wrong.
/// * Forwards [`NodeOutputs::try_from`]'s return values on failure.
fn check_root_outcome(
    result: TerminationResult,
    task_sink_config: &SinkConfig,
    plan: &NodeSpec,
) -> anyhow::Result<()> {
    let outputs = match result {
        TerminationResult::Success(outputs) => outputs,
        TerminationResult::Failure(message) => bail!("root job failed: {message}"),
        TerminationResult::Cancelled => bail!("root job cancelled"),
    };
    let root_outputs = NodeOutputs::try_from(outputs)?;
    ensure!(
        &root_outputs.sink_config == task_sink_config,
        "root sink config output {:?} differs from the submitted {task_sink_config:?}",
        root_outputs.sink_config
    );
    ensure!(
        &root_outputs.node == plan,
        "root node output {:?} differs from the plan {plan:?}",
        root_outputs.node
    );
    ensure!(
        Some(root_outputs.own_value) == plan.path.own_value(),
        "root own value output is {}",
        root_outputs.own_value
    );
    Ok(())
}

/// Checks the events of a job tree against its plan.
///
/// The checks are:
///
/// * Every planned job has a task event, and every planned job with a commit task has a commit
///   event. There are no other events.
/// * Each event carries the job's own value, was written once and belongs to the same job as the
///   task event at its path.
/// * Each commit saw exactly the commits anchored at its job.
/// * Each job links to its parent's and its anchor's jobs, and every job is distinct.
/// * Each job's task event precedes every event of its descendants.
/// * Each job's commit event follows every event of its descendants.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`anyhow::Error`] if any of the checks fails.
/// * Forwards [`TreeEvents::task`]'s return values on failure.
/// * Forwards [`TreeEvents::job_id`]'s return values on failure.
fn check_events(
    planned_jobs: &[PlannedJob<'_>],
    events: &TreeEvents,
    root_job_id: JobId,
) -> anyhow::Result<()> {
    let planned_paths: BTreeSet<&str> = planned_jobs
        .iter()
        .map(|planned_job| planned_job.path.as_str())
        .collect();
    let task_paths: BTreeSet<&str> = events.tasks.keys().map(String::as_str).collect();
    ensure!(
        task_paths == planned_paths,
        "task events at {task_paths:?}, expected {planned_paths:?}"
    );
    let planned_commit_paths: BTreeSet<&str> = planned_jobs
        .iter()
        .filter(|planned_job| planned_job.node.has_commit)
        .map(|planned_job| planned_job.path.as_str())
        .collect();
    let commit_paths: BTreeSet<&str> = events.commits.keys().map(String::as_str).collect();
    ensure!(
        commit_paths == planned_commit_paths,
        "commit events at {commit_paths:?}, expected {planned_commit_paths:?}"
    );

    let job_ids: HashSet<JobId> = events.tasks.values().map(|task| task.job_id).collect();
    ensure!(
        job_ids.len() == planned_jobs.len(),
        "{} distinct job IDs for {} jobs",
        job_ids.len(),
        planned_jobs.len()
    );

    for planned_job in planned_jobs {
        let path = &planned_job.path;
        let task = events.task(path)?;
        let expected_own_value = planned_job.node.path.own_value();
        let expected_parent_link = planned_job
            .parent_link
            .as_ref()
            .map(|planned_parent_link| -> anyhow::Result<ParentLink> {
                Ok(ParentLink {
                    parent_job_id: events.task(&planned_parent_link.parent_path)?.job_id,
                    anchor_job_id: events.job_id(planned_parent_link.anchor_path.as_deref())?,
                })
            })
            .transpose()?;
        ensure!(
            planned_job.parent_link.is_some() || task.job_id == root_job_id,
            "task event at {path} is {task:?}, expected the submitted job {root_job_id}"
        );
        ensure!(
            matches!(
                task.detail,
                EventRowDetail::Task { own_value } if Some(own_value) == expected_own_value
            ) && task.attempts == 1,
            "task event at {path} is {task:?}, expected own value {expected_own_value:?} written \
             once"
        );
        ensure!(
            task.parent_link == expected_parent_link,
            "task event at {path} is {task:?}, expected parent link {expected_parent_link:?}"
        );

        let commit = events.commits.get(path);
        if let Some(commit) = commit {
            let expected_children_seen = planned_job.node.anchored_commit_count();
            ensure!(
                commit.job_id == task.job_id
                    && matches!(
                        commit.detail,
                        EventRowDetail::Commit { own_value, children_seen }
                            if Some(own_value) == expected_own_value
                                && children_seen == expected_children_seen
                    )
                    && commit.parent_link == expected_parent_link
                    && commit.attempts == 1,
                "commit event at {path} is {commit:?}, expected job {}, own value \
                 {expected_own_value:?} and {expected_children_seen} children seen, written once",
                task.job_id
            );
        }

        for descendant_path in &planned_job.descendant_paths {
            let descendant_events = [
                events.tasks.get(descendant_path),
                events.commits.get(descendant_path),
            ];
            for descendant_event in descendant_events.into_iter().flatten() {
                ensure!(
                    descendant_event.seq > task.seq,
                    "{:?} event at {descendant_path} precedes the task event at {path}",
                    descendant_event.detail.kind()
                );
                if let Some(commit) = commit {
                    ensure!(
                        descendant_event.seq < commit.seq,
                        "{:?} event at {descendant_path} follows the commit event at {path}",
                        descendant_event.detail.kind()
                    );
                }
            }
        }
    }
    Ok(())
}

/// Checks that Spider reports every child job of the tree as succeeded.
///
/// # Errors
///
/// Returns an error if:
///
/// * [`anyhow::Error`] if a child job isn't in [`JobState::Succeeded`].
/// * Forwards [`SpiderClient::get_job_state`]'s return values on failure.
async fn check_child_job_states(
    client: &SpiderClient,
    events: &TreeEvents,
    root_job_id: JobId,
) -> anyhow::Result<()> {
    for (path, task) in &events.tasks {
        if task.job_id == root_job_id {
            continue;
        }
        let job_state = client.get_job_state(task.job_id).await?;
        ensure!(
            job_state == JobState::Succeeded,
            "child job {} at {path} is {job_state:?}",
            task.job_id
        );
    }
    Ok(())
}
