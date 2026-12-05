//! The check of random job trees at startup.

use std::collections::BTreeMap;
use std::env::VarError;

use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use spider_core::job::JobState;
use spider_core::types::id::JobId;

use crate::cache::tree::LoadedTree;
use crate::cache::tree::TreeFailure;
use crate::cache::tree::recovery::RecoveredRow;
use crate::cache::tree::test_utils::load;
use crate::db::JobLineage;

/// The maximum depth of a generated tree.
const MAX_GENERATED_DEPTH: u32 = 5;

/// The maximum number of children of a generated job.
const MAX_FAN_OUT: usize = 4;

/// The maximum number of corruptions injected into a generated tree.
const MAX_CORRUPTIONS: usize = 3;

/// The ID of the root of every generated tree.
const ROOT_ID: u64 = 1;

/// A job row of a generated tree.
#[derive(Debug)]
struct GeneratedRow {
    lineage: Option<JobLineage>,
    state: JobState,
    has_commit: bool,
    has_cleanup: bool,
}

impl GeneratedRow {
    /// Factory function.
    ///
    /// # Returns
    ///
    /// A row in `state` under the parent of `lineage` if it is a child, that can be loaded (see
    /// [`Self::make_loadable`]), with a random commit task and cleanup task.
    fn new(lineage: Option<JobLineage>, state: JobState, rng: &mut StdRng) -> Self {
        let mut row = Self {
            lineage,
            state,
            has_commit: rng.random_bool(0.4),
            has_cleanup: rng.random_bool(0.4),
        };
        row.make_loadable();
        row
    }

    /// # Returns
    ///
    /// The ID of the row's parent, or [`None`] if the row has none.
    fn parent_id(&self) -> Option<u64> {
        self.lineage.map(|lineage| lineage.parent_id.get())
    }

    /// # Returns
    ///
    /// The ID of the root of the tree of the row of the job `id`: the row's root, or `id` if the
    /// row has none.
    fn tree_id(&self, id: u64) -> u64 {
        self.lineage.map_or(id, |lineage| lineage.root_id.get())
    }

    /// Gives a [`JobState::CommitReady`] row a commit task and a [`JobState::CleanupReady`] row a
    /// cleanup task, without which the row is corrupted and fails the startup before any tree is
    /// checked.
    fn make_loadable(&mut self) {
        match self.state {
            JobState::CommitReady => self.has_commit = true,
            JobState::CleanupReady => self.has_cleanup = true,
            JobState::Ready
            | JobState::Running
            | JobState::BlockingOnChildren
            | JobState::Succeeded
            | JobState::Failed
            | JobState::Cancelled => {}
        }
    }
}

/// How often the generated trees reached each outcome.
#[derive(Debug, Default)]
struct CheckCoverage {
    consistent: usize,
    valid_corrupted: usize,
    failed: usize,
}

/// Prints the seed of a failing tree.
#[must_use = "dropping the reporter right away loses the seed of a failing tree"]
struct SeedReporter {
    seed: u64,
}

impl Drop for SeedReporter {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "The check of the random tree of seed {seed} failed; rerun it with \
                 JOB_TREE_PROPERTY_SEED={seed}.",
                seed = self.seed
            );
        }
    }
}

/// Generates a consistent tree.
///
/// # Returns
///
/// The tree's rows, by ID.
fn generate_tree(rng: &mut StdRng) -> BTreeMap<u64, GeneratedRow> {
    /// The states of a generated root, weighted towards trees with live children.
    const ROOT_STATES: [JobState; 10] = [
        JobState::Ready,
        JobState::Running,
        JobState::BlockingOnChildren,
        JobState::BlockingOnChildren,
        JobState::BlockingOnChildren,
        JobState::CommitReady,
        JobState::CleanupReady,
        JobState::Succeeded,
        JobState::Failed,
        JobState::Cancelled,
    ];

    let root_state = *ROOT_STATES.choose(rng).expect("there are root states");
    let mut rows = BTreeMap::from([(ROOT_ID, GeneratedRow::new(None, root_state, rng))]);
    add_generated_children(&mut rows, ROOT_ID, 0, rng);
    rows
}

/// Adds children under the generated job `parent_id` at `depth`, consistently with its state, and
/// their subtrees, numbering every new job after the last one.
///
/// # Panics
///
/// Panics if `parent_id` is not in `rows`.
fn add_generated_children(
    rows: &mut BTreeMap<u64, GeneratedRow>,
    parent_id: u64,
    depth: u32,
    rng: &mut StdRng,
) {
    if depth >= MAX_GENERATED_DEPTH {
        return;
    }
    let parent_state = rows[&parent_id].state;
    let child_states: &[JobState] = match parent_state {
        JobState::BlockingOnChildren => &[
            JobState::Running,
            JobState::BlockingOnChildren,
            JobState::CommitReady,
            JobState::Succeeded,
        ],
        JobState::CommitReady | JobState::Succeeded => &[JobState::Succeeded],
        JobState::CleanupReady | JobState::Failed | JobState::Cancelled => &[
            JobState::Succeeded,
            JobState::Failed,
            JobState::Cancelled,
            JobState::CleanupReady,
        ],
        JobState::Ready | JobState::Running => return,
    };
    let is_blocking = parent_state == JobState::BlockingOnChildren;
    let num_children = rng.random_range(usize::from(is_blocking)..=MAX_FAN_OUT);
    let mut states: Vec<JobState> = (0..num_children)
        .map(|_| {
            let state = *child_states.choose(rng).expect("there are child states");
            if state == JobState::BlockingOnChildren && depth + 1 == MAX_GENERATED_DEPTH {
                JobState::Running
            } else {
                state
            }
        })
        .collect();
    if is_blocking && states.iter().all(|state| *state == JobState::Succeeded) {
        states[0] = JobState::Running;
    }
    for state in states {
        let id = u64::try_from(rows.len()).expect("`usize` always fits in `u64`") + 1;
        let lineage = JobLineage {
            parent_id: JobId::from(parent_id),
            root_id: JobId::from(ROOT_ID),
        };
        rows.insert(id, GeneratedRow::new(Some(lineage), state, rng));
        add_generated_children(rows, id, depth + 1, rng);
    }
}

/// Injects up to [`MAX_CORRUPTIONS`] random corruptions into `rows`: a random state, parent, root
/// or cleanup task, or an absent parent and root. Every corrupted row can still be loaded (see
/// [`GeneratedRow::make_loadable`]).
///
/// # Returns
///
/// The number of injected corruptions.
///
/// # Panics
///
/// Panics if the IDs of `rows` are not `1` to the number of rows.
fn corrupt(rows: &mut BTreeMap<u64, GeneratedRow>, rng: &mut StdRng) -> usize {
    /// Every state of a job.
    const ALL_STATES: [JobState; 8] = [
        JobState::Ready,
        JobState::Running,
        JobState::BlockingOnChildren,
        JobState::CommitReady,
        JobState::CleanupReady,
        JobState::Succeeded,
        JobState::Failed,
        JobState::Cancelled,
    ];

    let num_rows = u64::try_from(rows.len()).expect("`usize` always fits in `u64`");
    let num_corruptions = rng.random_range(0..=MAX_CORRUPTIONS);
    for _ in 0..num_corruptions {
        let id = rng.random_range(1..=num_rows);
        let row = rows.get_mut(&id).expect("a corrupted row should exist");
        match (rng.random_range(0..12), &mut row.lineage) {
            (0, Some(lineage)) => lineage.parent_id = JobId::from(rng.random_range(1..=num_rows)),
            (1, Some(lineage)) => {
                lineage.root_id = JobId::from(rng.random_range(1..=num_rows + 1));
            }
            (2, _) => row.has_cleanup = !row.has_cleanup,
            (3, lineage @ Some(_)) => *lineage = None,
            _ => row.state = *ALL_STATES.choose(rng).expect("there are states"),
        }
        row.make_loadable();
    }
    num_corruptions
}

/// # Returns
///
/// The trees that recovery loads from `rows`: their non-terminal rows, each with the states of its
/// child rows.
fn load_trees(rows: &BTreeMap<u64, GeneratedRow>) -> Vec<LoadedTree> {
    let loaded_rows = rows
        .iter()
        .filter(|(_, row)| !row.state.is_terminal())
        .map(|(id, row)| {
            let loaded_row = RecoveredRow {
                id: JobId::from(*id),
                lineage: row.lineage,
                state: row.state,
                has_commit: row.has_commit,
                has_cleanup: row.has_cleanup,
            };
            let child_states = rows
                .values()
                .filter(|child| child.parent_id() == Some(*id))
                .map(|child| child.state)
                .collect();
            (loaded_row, child_states)
        })
        .collect();
    load(loaded_rows)
}

/// Writes `failure`, the failure of `tree` as a whole, into `rows`.
///
/// # Panics
///
/// Panics if:
///
/// * The updates don't update every job of the tree, in the order of its jobs.
/// * An update's `from` is not the job's loaded state.
/// * An update doesn't move a [`JobState::Ready`] job to [`JobState::Cancelled`] without an error
///   message, or any other job to [`JobState::Failed`] with the error message that names the
///   failure's violation.
fn write_tree_failure(
    rows: &mut BTreeMap<u64, GeneratedRow>,
    tree: &LoadedTree,
    failure: TreeFailure,
) {
    let (violation, updates) = failure.into_parts();
    let updated_job_ids: Vec<JobId> = updates.iter().map(|update| update.job_id).collect();
    assert_eq!(
        updated_job_ids,
        tree.job_ids(),
        "the failure of the tree of root {}: {rows:?}",
        tree.root_id()
    );
    let error_message = format!("tree invariant violation: {violation}");
    for update in &updates {
        let row = rows
            .get_mut(&update.job_id.get())
            .expect("a failed row should exist");
        let expected = if row.state == JobState::Ready {
            (JobState::Ready, JobState::Cancelled, None)
        } else {
            (row.state, JobState::Failed, Some(error_message.as_str()))
        };
        assert_eq!(
            (update.from, update.to, update.error_message.as_deref()),
            expected,
            "the failure of job {}",
            update.job_id
        );
        row.state = update.to;
    }
}

/// Asserts that `rows` are consistent after the broken trees failed.
///
/// # Panics
///
/// Panics if:
///
/// * A tree fails the check again.
/// * A job blocks on its children with a failed, cancelled or cleanup-ready child.
/// * A job is commit-ready with a child that has not succeeded.
/// * A ready or running job has a child row.
/// * A non-terminal job's non-terminal parent or root is in another tree.
fn assert_rows_consistent_after_failures(rows: &BTreeMap<u64, GeneratedRow>) {
    for tree in load_trees(rows) {
        if let Err(failure) = tree.check() {
            panic!("a tree should pass the check after the failures: {failure:?}: {rows:?}");
        }
    }
    for (id, row) in rows {
        let mut child_states = rows
            .values()
            .filter(|child| child.parent_id() == Some(*id))
            .map(|child| child.state);
        match row.state {
            JobState::BlockingOnChildren => assert!(
                child_states.all(|state| !matches!(
                    state,
                    JobState::Failed | JobState::Cancelled | JobState::CleanupReady
                )),
                "the job {id} blocks on a failed child after the failures: {rows:?}"
            ),
            JobState::CommitReady => assert!(
                child_states.all(|state| state == JobState::Succeeded),
                "the job {id} is commit-ready with a child that has not succeeded after the \
                 failures: {rows:?}"
            ),
            JobState::Ready | JobState::Running => assert_eq!(
                child_states.next(),
                None,
                "the job {id} has a child row while {} after the failures: {rows:?}",
                row.state
            ),
            JobState::CleanupReady
            | JobState::Succeeded
            | JobState::Failed
            | JobState::Cancelled => {}
        }
        if row.state.is_terminal() {
            continue;
        }
        for linked_id in row
            .lineage
            .into_iter()
            .flat_map(|lineage| [lineage.parent_id.get(), lineage.root_id.get()])
        {
            if let Some(linked_row) = rows
                .get(&linked_id)
                .filter(|linked_row| !linked_row.state.is_terminal())
            {
                assert_eq!(
                    linked_row.tree_id(linked_id),
                    row.tree_id(*id),
                    "the job {id} and its parent or root {linked_id} are in different trees after \
                     the failures: {rows:?}"
                );
            }
        }
    }
}

/// Generates a consistent tree from `seed`, checks that it passes the check, injects corruptions,
/// fails each loaded tree that is broken, and checks the rows after the failures. Counts the
/// outcomes of the tree in `coverage`.
///
/// # Panics
///
/// Panics if a check fails.
fn run_random_tree_case(seed: u64, coverage: &mut CheckCoverage) {
    let _seed_reporter = SeedReporter { seed };
    let mut rng = StdRng::seed_from_u64(seed);
    let mut rows = generate_tree(&mut rng);
    for tree in load_trees(&rows) {
        if let Err(failure) = tree.check() {
            panic!("a consistent tree should pass the check: {failure:?}: {rows:?}");
        }
    }
    let is_corrupted = corrupt(&mut rows, &mut rng) > 0;
    if !is_corrupted {
        coverage.consistent += 1;
    }
    for tree in load_trees(&rows) {
        if let Err(failure) = tree.check() {
            write_tree_failure(&mut rows, &tree, failure);
            coverage.failed += 1;
        } else {
            coverage.valid_corrupted += usize::from(is_corrupted);
        }
    }
    assert_rows_consistent_after_failures(&rows);
}

/// # Returns
///
/// The value of the environment variable `name` as a number, or [`None`] if it is not set.
///
/// # Panics
///
/// Panics if the variable is set to anything but a number.
fn env_number(name: &str) -> Option<u64> {
    match std::env::var(name) {
        Ok(value) => Some(
            value
                .parse()
                .unwrap_or_else(|error| panic!("`{name}` should be a number: {error}")),
        ),
        Err(VarError::NotPresent) => None,
        Err(error) => panic!("`{name}` should be a number: {error}"),
    }
}

#[test]
fn random_trees_keep_the_invariants_or_fail_as_a_whole() {
    /// The default seed of the first generated tree.
    const BASE_SEED: u64 = 0x5eed;

    if let Some(seed) = env_number("JOB_TREE_PROPERTY_SEED") {
        run_random_tree_case(seed, &mut CheckCoverage::default());
        return;
    }
    let num_trees = env_number("JOB_TREE_PROPERTY_CASES").unwrap_or(if cfg!(debug_assertions) {
        3_000
    } else {
        20_000
    });
    let base_seed = env_number("JOB_TREE_PROPERTY_BASE_SEED").unwrap_or(BASE_SEED);
    let mut coverage = CheckCoverage::default();
    for tree in 0..num_trees {
        run_random_tree_case(base_seed.wrapping_add(tree), &mut coverage);
    }
    println!("Checked {num_trees} random trees from the base seed {base_seed}: {coverage:?}.");
    for (case, count) in [
        ("consistent trees", coverage.consistent),
        ("valid corrupted trees", coverage.valid_corrupted),
        ("failed trees", coverage.failed),
    ] {
        assert!(
            count > 0,
            "no generated tree of the base seed {base_seed} reached {case}: {coverage:?}"
        );
    }
}
