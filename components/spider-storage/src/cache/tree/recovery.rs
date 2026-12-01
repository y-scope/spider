//! The rows of job trees loaded at startup, and the rebuild of the trees' structures.

use std::collections::BTreeMap;

use spider_core::job::JobState;
use spider_core::types::id::JobId;

use crate::cache::tree::TreeStructure;
use crate::db::JobLineage;
use crate::db::RecoverableJobContext;

/// A job row loaded at startup, as a tree's rebuild sees it.
pub struct RecoveredRow {
    pub(super) id: JobId,
    pub(super) lineage: Option<JobLineage>,
    pub(super) state: JobState,
    pub(super) has_commit: bool,
    pub(super) has_cleanup: bool,
}

impl RecoveredRow {
    /// Factory function.
    ///
    /// # Returns
    ///
    /// The row of the job of `context`.
    #[must_use]
    pub const fn new(context: &RecoverableJobContext) -> Self {
        let task_graph = context.submission().task_graph();
        Self {
            id: context.id(),
            lineage: context.lineage(),
            state: context.state().job_state(),
            has_commit: task_graph.get_commit_task_descriptor().is_some(),
            has_cleanup: task_graph.get_cleanup_task_descriptor().is_some(),
        }
    }

    /// # Returns
    ///
    /// The ID of the root of the row's tree: the row's root, or the row's own ID if it has none.
    fn tree_id(&self) -> JobId {
        self.lineage.map_or(self.id, |lineage| lineage.root_id)
    }
}

/// The loaded rows of one job tree, each with a job.
///
/// # Type Parameters
///
/// * `JobType` - The type of the job of each row.
pub struct RecoveredTree<JobType> {
    root_id: JobId,
    rows: Vec<(RecoveredRow, JobType)>,
}

impl<JobType> RecoveredTree<JobType> {
    /// Groups `rows` and their jobs into trees by the root of each row's tree: the row's root, or
    /// the row's own ID if it has none. A tree's root row is absent if the root is terminal.
    ///
    /// # Returns
    ///
    /// The trees, by ascending root ID, each with its rows by ascending ID.
    #[must_use]
    pub fn group(mut rows: Vec<(RecoveredRow, JobType)>) -> Vec<Self> {
        rows.sort_unstable_by_key(|(row, _)| row.id.get());
        let mut rows_by_tree: BTreeMap<u64, Vec<(RecoveredRow, JobType)>> = BTreeMap::new();
        for (row, job) in rows {
            rows_by_tree
                .entry(row.tree_id().get())
                .or_default()
                .push((row, job));
        }
        rows_by_tree
            .into_iter()
            .map(|(root_id, rows)| Self {
                root_id: JobId::from(root_id),
                rows,
            })
            .collect()
    }

    /// # Returns
    ///
    /// The ID of the tree's root.
    #[must_use]
    pub const fn root_id(&self) -> JobId {
        self.root_id
    }

    /// # Returns
    ///
    /// The structure of the tree, rebuilt from its rows (see [`TreeStructure::from_rows`]).
    #[must_use]
    pub fn rebuild_structure(&self) -> TreeStructure {
        TreeStructure::from_rows(self.root_id, self.rows())
    }

    /// # Returns
    ///
    /// The jobs of the tree's rows, in the order of the rows.
    #[must_use]
    pub fn into_jobs(self) -> Vec<JobType> {
        self.rows.into_iter().map(|(_, job)| job).collect()
    }

    /// # Returns
    ///
    /// An iterator over the tree's rows, by ascending ID.
    fn rows(&self) -> impl Iterator<Item = &RecoveredRow> + Clone {
        self.rows.iter().map(|(row, _)| row)
    }
}

#[cfg(test)]
mod tests {
    use spider_core::job::JobState;
    use spider_core::types::id::JobId;

    use crate::cache::tree::RecoveredRow;
    use crate::cache::tree::RecoveredTree;
    use crate::cache::tree::test_utils::ROOT_ROW;
    use crate::cache::tree::test_utils::lineage;
    use crate::cache::tree::test_utils::row;

    #[test]
    fn rows_are_grouped_by_the_root_of_their_tree_in_ascending_id_order() {
        let other_root = RecoveredRow {
            id: JobId::from(4),
            state: JobState::Running,
            ..ROOT_ROW
        };
        let row_of_a_terminal_root = RecoveredRow {
            lineage: Some(lineage(6, 5)),
            ..row(7, 6, JobState::CleanupReady)
        };
        let trees = RecoveredTree::group(
            [
                row(3, 2, JobState::Running),
                row_of_a_terminal_root,
                other_root,
                row(2, 1, JobState::BlockingOnChildren),
                ROOT_ROW,
            ]
            .into_iter()
            .map(|row| {
                let job_id = row.id;
                (row, job_id)
            })
            .collect(),
        );
        let groups: Vec<(JobId, Vec<JobId>, Vec<JobId>)> = trees
            .into_iter()
            .map(|tree| {
                let row_ids = tree.rows().map(|row| row.id).collect();
                (tree.root_id(), row_ids, tree.into_jobs())
            })
            .collect();
        let job_ids =
            |ids: &[u64]| -> Vec<JobId> { ids.iter().copied().map(JobId::from).collect() };
        assert_eq!(
            groups,
            [
                (JobId::from(1), job_ids(&[1, 2, 3]), job_ids(&[1, 2, 3])),
                (JobId::from(4), job_ids(&[4]), job_ids(&[4])),
                (JobId::from(5), job_ids(&[7]), job_ids(&[7])),
            ]
        );
    }
}
