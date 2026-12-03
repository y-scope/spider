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
    /// # Returns
    ///
    /// The ID of the root of the row's tree: the row's root, or the row's own ID if it has none.
    fn tree_id(&self) -> JobId {
        self.lineage.map_or(self.id, |lineage| lineage.root_id)
    }
}

impl From<&RecoverableJobContext> for RecoveredRow {
    fn from(context: &RecoverableJobContext) -> Self {
        let task_graph = context.submission().task_graph();
        Self {
            id: context.id(),
            lineage: context.lineage(),
            state: context.state().job_state(),
            has_commit: task_graph.get_commit_task_descriptor().is_some(),
            has_cleanup: task_graph.get_cleanup_task_descriptor().is_some(),
        }
    }
}

/// The loaded rows of one job tree, each with the context of its job.
pub struct RecoveredTree {
    root_id: JobId,
    jobs: Vec<RecoveredJob>,
}

impl RecoveredTree {
    /// Groups the jobs of `contexts` into trees, each job with its row built from its context, by
    /// the root of each row's tree: the row's root, or the row's own ID if it has none. A tree's
    /// root row is absent if the root is terminal.
    ///
    /// # Returns
    ///
    /// The trees, by ascending root ID, each with its rows by ascending ID.
    #[must_use]
    pub fn group(contexts: Vec<RecoverableJobContext>) -> Vec<Self> {
        let mut jobs: Vec<RecoveredJob> = contexts
            .into_iter()
            .map(|context| RecoveredJob {
                row: RecoveredRow::from(&context),
                context,
            })
            .collect();
        jobs.sort_unstable_by_key(|job| job.row.id.get());
        let mut jobs_by_tree: BTreeMap<u64, Vec<RecoveredJob>> = BTreeMap::new();
        for job in jobs {
            jobs_by_tree
                .entry(job.row.tree_id().get())
                .or_default()
                .push(job);
        }
        jobs_by_tree
            .into_iter()
            .map(|(root_id, jobs)| Self {
                root_id: JobId::from(root_id),
                jobs,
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
    /// The contexts of the tree's jobs, in the order of the rows.
    #[must_use]
    pub fn into_contexts(self) -> Vec<RecoverableJobContext> {
        self.jobs.into_iter().map(|job| job.context).collect()
    }

    /// # Returns
    ///
    /// An iterator over the tree's rows, by ascending ID.
    fn rows(&self) -> impl Iterator<Item = &RecoveredRow> + Clone {
        self.jobs.iter().map(|job| &job.row)
    }
}

/// A loaded job, with its row built from its context.
struct RecoveredJob {
    row: RecoveredRow,
    context: RecoverableJobContext,
}

#[cfg(test)]
mod tests {
    use spider_core::job::JobState;
    use spider_core::types::id::JobId;

    use crate::cache::tree::RecoveredTree;
    use crate::cache::tree::test_utils::context;
    use crate::cache::tree::test_utils::lineage;
    use crate::db::RecoverableJobContext;

    #[test]
    fn rows_are_grouped_by_the_root_of_their_tree_in_ascending_id_order() {
        let contexts = vec![
            context(3, Some(lineage(2, 1)), JobState::Running),
            context(7, Some(lineage(6, 5)), JobState::Running),
            context(4, None, JobState::Running),
            context(2, Some(lineage(1, 1)), JobState::BlockingOnChildren),
            context(1, None, JobState::BlockingOnChildren),
        ];
        let groups: Vec<(JobId, Vec<JobId>, Vec<JobId>)> = RecoveredTree::group(contexts)
            .into_iter()
            .map(|tree| {
                let root_id = tree.root_id();
                let row_ids = tree.rows().map(|row| row.id).collect();
                let context_ids = tree
                    .into_contexts()
                    .iter()
                    .map(RecoverableJobContext::id)
                    .collect();
                (root_id, row_ids, context_ids)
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
