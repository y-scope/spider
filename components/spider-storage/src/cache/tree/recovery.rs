//! The jobs of job trees loaded at startup, and the rebuild of the trees' structures.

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

/// The loaded jobs of one job tree.
pub struct LoadedTree {
    root_id: JobId,
    contexts: Vec<RecoverableJobContext>,
}

impl LoadedTree {
    /// Groups `contexts` by the root of each job's tree: the lineage's root, or the job's own ID if
    /// it has no lineage. A tree's root job is absent if the root is terminal.
    ///
    /// # Returns
    ///
    /// The trees, by ascending root ID, each with its contexts by ascending ID.
    #[must_use]
    pub(crate) fn group(mut contexts: Vec<RecoverableJobContext>) -> Vec<Self> {
        contexts.sort_unstable_by_key(|context| context.id().get());
        let mut contexts_by_root: BTreeMap<u64, Vec<RecoverableJobContext>> = BTreeMap::new();
        for context in contexts {
            let root_id = context
                .lineage()
                .map_or_else(|| context.id(), |lineage| lineage.root_id);
            contexts_by_root
                .entry(root_id.get())
                .or_default()
                .push(context);
        }
        contexts_by_root
            .into_iter()
            .map(|(root_id, contexts)| Self {
                root_id: JobId::from(root_id),
                contexts,
            })
            .collect()
    }

    /// # Returns
    ///
    /// The structure of the tree, rebuilt from the rows of its jobs (see
    /// [`TreeStructure::from_rows`]).
    #[must_use]
    pub(crate) fn rebuild_structure(&self) -> TreeStructure {
        let rows: Vec<RecoveredRow> = self.contexts.iter().map(RecoveredRow::from).collect();
        TreeStructure::from_rows(self.root_id, rows.iter())
    }

    /// # Returns
    ///
    /// A tuple containing:
    ///
    /// * The ID of the tree's root.
    /// * The contexts of the tree's jobs, by ascending ID.
    #[must_use]
    pub(crate) fn into_parts(self) -> (JobId, Vec<RecoverableJobContext>) {
        (self.root_id, self.contexts)
    }
}

#[cfg(test)]
mod tests {
    use spider_core::job::JobState;
    use spider_core::types::id::JobId;

    use crate::cache::tree::LoadedTree;
    use crate::cache::tree::test_utils::context;
    use crate::cache::tree::test_utils::lineage;
    use crate::db::RecoverableJobContext;

    #[test]
    fn jobs_are_grouped_by_the_root_of_their_tree_in_ascending_id_order() {
        let contexts = vec![
            context(3, Some(lineage(2, 1)), JobState::Running),
            context(7, Some(lineage(6, 5)), JobState::Running),
            context(4, None, JobState::Running),
            context(2, Some(lineage(1, 1)), JobState::BlockingOnChildren),
            context(1, None, JobState::BlockingOnChildren),
        ];
        let groups: Vec<(JobId, Vec<JobId>)> = LoadedTree::group(contexts)
            .into_iter()
            .map(|tree| {
                let (root_id, contexts) = tree.into_parts();
                (
                    root_id,
                    contexts.iter().map(RecoverableJobContext::id).collect(),
                )
            })
            .collect();
        let job_ids =
            |ids: &[u64]| -> Vec<JobId> { ids.iter().copied().map(JobId::from).collect() };
        assert_eq!(
            groups,
            [
                (JobId::from(1), job_ids(&[1, 2, 3])),
                (JobId::from(4), job_ids(&[4])),
                (JobId::from(5), job_ids(&[7])),
            ]
        );
    }
}
