use std::collections::BTreeMap;
use std::collections::HashMap;

use spider_core::job::JobState;
use spider_core::types::id::JobId;
use spider_core::types::id::ResourceGroupId;
use spider_core::types::io::TaskOutput;
use spider_storage::db::ChildJobInsertion;
use spider_storage::db::DbError;
use spider_storage::db::ExternalJobOrchestration;
use spider_storage::db::InternalJobOrchestration;
use spider_storage::db::JobLineage;
use spider_storage::db::JobStateUpdate;
use spider_storage::db::MariaDbStorageConnector;
use spider_storage::db::RecoverableJobParts;
use spider_storage::db::TreeTransition;
use sqlx::Row;

use super::mariadb_infra::IsolatedTestDb;
use super::mariadb_infra::create_raw_pool;
use super::mariadb_infra::create_test_resource_group;
use super::task_graph_builder::build_flat_task_graph;
use super::task_graph_builder::create_validated_submission;
use super::task_graph_builder::incompressible;
use super::task_graph_builder::submission_with_input;

/// # Returns
///
/// An update of each of `job_ids` from `from` to `to`, without outputs or an error message.
fn updates(job_ids: &[JobId], from: JobState, to: JobState) -> Vec<JobStateUpdate> {
    job_ids
        .iter()
        .map(|job_id| JobStateUpdate::new(*job_id, from, to))
        .collect()
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn guard_miss_is_corruption_and_rolls_back_every_earlier_statement() -> anyhow::Result<()> {
    const NUM_OUTPUT_JOBS: usize = 501;

    let isolated_test_db = IsolatedTestDb::create().await;
    let config = isolated_test_db.config();
    let storage = MariaDbStorageConnector::connect(&config).await?;
    let pool = create_raw_pool(&config).await;
    let resource_group_id = create_test_resource_group(&storage).await;
    let job_ids = register_jobs(&storage, resource_group_id, NUM_OUTPUT_JOBS + 2).await;

    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(
                &job_ids[..=NUM_OUTPUT_JOBS],
                JobState::Ready,
                JobState::Running,
            ),
            child_insertions: Vec::new(),
        })
        .await?;
    let mut tree_updates = job_ids[..NUM_OUTPUT_JOBS]
        .iter()
        .map(|job_id| JobStateUpdate {
            outputs: Some(vec![vec![7]]),
            ..JobStateUpdate::new(*job_id, JobState::Running, JobState::Succeeded)
        })
        .collect::<Vec<_>>();
    tree_updates.extend(updates(
        &job_ids[NUM_OUTPUT_JOBS..],
        JobState::Running,
        JobState::Cancelled,
    ));
    let result = storage
        .apply_tree_transition(TreeTransition {
            updates: tree_updates,
            child_insertions: Vec::new(),
        })
        .await;

    assert!(
        matches!(result, Err(DbError::CorruptedDbState(_))),
        "a guard miss should be corruption, got {result:?}"
    );
    let rows = sqlx::query(
        "SELECT `state`, `serialized_job_outputs`, `ended_at` IS NOT NULL AS `has_ended_at` FROM \
         `jobs` WHERE `resource_group_id` = ? ORDER BY `id`;",
    )
    .bind(resource_group_id)
    .fetch_all(&pool)
    .await?;
    let mut expected_states = vec![JobState::Running; NUM_OUTPUT_JOBS + 1];
    expected_states.push(JobState::Ready);
    assert_eq!(
        rows.iter()
            .map(|row| row.get::<JobState, _>("state"))
            .collect::<Vec<_>>(),
        expected_states
    );
    for row in rows {
        assert_eq!(
            row.get::<Option<Vec<u8>>, _>("serialized_job_outputs"),
            None
        );
        assert!(!row.get::<bool, _>("has_ended_at"));
    }
    pool.close().await;
    drop(storage);
    isolated_test_db.drop_database().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn outputs_larger_than_one_statement_payload_are_all_written() -> anyhow::Result<()> {
    use rand::Rng;
    use rand::SeedableRng;
    use spider_core::types::io::SerializedTaskOutputs;

    const OUTPUT_SIZE: usize = 1536 * 1024;

    let isolated_test_db = IsolatedTestDb::create().await;
    let config = isolated_test_db.config();
    let storage = MariaDbStorageConnector::connect(&config).await?;
    let pool = create_raw_pool(&config).await;
    let resource_group_id = create_test_resource_group(&storage).await;
    let job_ids = register_jobs(&storage, resource_group_id, 3).await;
    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&job_ids, JobState::Ready, JobState::Running),
            child_insertions: Vec::new(),
        })
        .await?;

    let mut rng = rand::rngs::StdRng::seed_from_u64(0);
    let job_outputs: Vec<Vec<TaskOutput>> = job_ids
        .iter()
        .map(|_| {
            let mut output = vec![0; OUTPUT_SIZE];
            rng.fill(output.as_mut_slice());
            vec![output]
        })
        .collect();
    let mut serialized_size = 0;
    for outputs in &job_outputs {
        serialized_size += SerializedTaskOutputs::serialize_with_size_hint(outputs)?
            .to_raw()
            .len() as u64;
    }
    let max_allowed_packet: u64 = sqlx::query_scalar("SELECT @@max_allowed_packet;")
        .fetch_one(&pool)
        .await?;
    let max_statement_payload = (4 * 1024 * 1024).min(max_allowed_packet / 2);
    assert!(
        serialized_size > max_statement_payload,
        "serialized outputs must exceed one statement's payload budget"
    );
    let tree_updates = job_ids
        .iter()
        .zip(&job_outputs)
        .map(|(job_id, outputs)| JobStateUpdate {
            outputs: Some(outputs.clone()),
            ..JobStateUpdate::new(*job_id, JobState::Running, JobState::Succeeded)
        })
        .collect();
    storage
        .apply_tree_transition(TreeTransition {
            updates: tree_updates,
            child_insertions: Vec::new(),
        })
        .await?;

    for (job_id, outputs) in job_ids.iter().zip(job_outputs) {
        assert_eq!(storage.get_outputs(*job_id).await?, outputs);
    }
    pool.close().await;
    drop(storage);
    isolated_test_db.drop_database().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn only_terminal_states_set_the_end_timestamp() -> anyhow::Result<()> {
    let isolated_test_db = IsolatedTestDb::create().await;
    let config = isolated_test_db.config();
    let storage = MariaDbStorageConnector::connect(&config).await?;
    let pool = create_raw_pool(&config).await;
    let resource_group_id = create_test_resource_group(&storage).await;
    let job_ids = register_jobs(&storage, resource_group_id, 2).await;
    let (committing, failing) = (job_ids[0], job_ids[1]);

    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&job_ids, JobState::Ready, JobState::Running),
            child_insertions: Vec::new(),
        })
        .await?;
    storage
        .apply_tree_transition(TreeTransition {
            updates: vec![
                JobStateUpdate {
                    outputs: Some(vec![vec![7]]),
                    ..JobStateUpdate::new(committing, JobState::Running, JobState::CommitReady)
                },
                JobStateUpdate {
                    error_message: Some("failed on purpose".to_owned()),
                    ..JobStateUpdate::new(failing, JobState::Running, JobState::Failed)
                },
            ],
            child_insertions: Vec::new(),
        })
        .await?;
    let ended: Vec<bool> = sqlx::query_scalar(
        "SELECT `ended_at` IS NOT NULL FROM `jobs` WHERE `resource_group_id` = ? ORDER BY `id`;",
    )
    .bind(resource_group_id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(ended, vec![false, true]);
    assert_eq!(storage.get_error(failing).await?, "failed on purpose");

    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&[committing], JobState::CommitReady, JobState::Succeeded),
            child_insertions: Vec::new(),
        })
        .await?;
    let has_ended_at: bool =
        sqlx::query_scalar("SELECT `ended_at` IS NOT NULL FROM `jobs` WHERE `id` = ?;")
            .bind(committing)
            .fetch_one(&pool)
            .await?;
    assert!(has_ended_at);
    assert_eq!(storage.get_outputs(committing).await?, vec![vec![7u8]]);
    pool.close().await;
    drop(storage);
    isolated_test_db.drop_database().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn child_insertions_return_their_ids_in_order_across_chunks() -> anyhow::Result<()> {
    const NUM_CHILDREN: usize = 1_200;

    let isolated_test_db = IsolatedTestDb::create().await;
    let config = isolated_test_db.config();
    let storage = MariaDbStorageConnector::connect(&config).await?;
    let pool = create_raw_pool(&config).await;
    let resource_group_id = create_test_resource_group(&storage).await;
    let parent_id = register_jobs(&storage, resource_group_id, 1).await[0];
    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&[parent_id], JobState::Ready, JobState::Running),
            child_insertions: Vec::new(),
        })
        .await?;
    let job_submissions: Vec<_> = (0..NUM_CHILDREN)
        .map(|index| submission_with_input(&index.to_le_bytes()))
        .collect();

    let child_ids = storage
        .apply_tree_transition(TreeTransition {
            updates: updates(
                &[parent_id],
                JobState::Running,
                JobState::BlockingOnChildren,
            ),
            child_insertions: job_submissions
                .iter()
                .map(|job_submission| ChildJobInsertion {
                    parent_id,
                    root_id: parent_id,
                    depth: 1,
                    resource_group_id,
                    compressed_job_submission: job_submission.compressed(),
                })
                .collect(),
        })
        .await?;

    let rows = sqlx::query(
        "SELECT `id`, `compressed_serialized_task_graph`, `compressed_serialized_job_inputs`, \
         `parent_id`, `root_id`, `depth`, `state` FROM `jobs` WHERE `id` <> ? ORDER BY `id`;",
    )
    .bind(parent_id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        rows.iter()
            .map(|row| row.get::<JobId, _>("id"))
            .collect::<Vec<_>>(),
        child_ids
    );
    assert_eq!(
        rows.iter()
            .map(|row| (
                row.get::<Vec<u8>, _>("compressed_serialized_task_graph"),
                row.get::<Vec<u8>, _>("compressed_serialized_job_inputs"),
            ))
            .collect::<Vec<_>>(),
        job_submissions
            .iter()
            .map(|job_submission| (
                job_submission
                    .compressed()
                    .compressed_serialized_task_graph()
                    .to_vec(),
                job_submission
                    .compressed()
                    .compressed_serialized_job_inputs()
                    .to_vec(),
            ))
            .collect::<Vec<_>>()
    );
    for row in rows {
        assert_eq!(
            (
                row.get::<Option<JobId>, _>("parent_id"),
                row.get::<Option<JobId>, _>("root_id"),
                row.get::<u32, _>("depth"),
                row.get::<JobState, _>("state"),
            ),
            (Some(parent_id), Some(parent_id), 1, JobState::Running)
        );
    }
    assert_eq!(
        storage.get_state(parent_id).await?,
        JobState::BlockingOnChildren
    );
    assert_eq!(
        storage.get_state_and_parent(parent_id).await?,
        (JobState::BlockingOnChildren, None)
    );
    for child_id in child_ids {
        assert_eq!(
            storage.get_state_and_parent(child_id).await?,
            (JobState::Running, Some(parent_id))
        );
    }
    pool.close().await;
    drop(storage);
    isolated_test_db.drop_database().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn recoverable_jobs_carry_their_tree_and_child_rows_are_counted_by_state_across_chunks()
-> anyhow::Result<()> {
    const NUM_PARENTS: usize = 501;

    let isolated_test_db = IsolatedTestDb::create().await;
    let config = isolated_test_db.config();
    let storage = MariaDbStorageConnector::connect(&config).await?;
    let resource_group_id = create_test_resource_group(&storage).await;
    let parent_ids = register_jobs(&storage, resource_group_id, NUM_PARENTS).await;
    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&parent_ids, JobState::Ready, JobState::Running),
            child_insertions: Vec::new(),
        })
        .await?;
    let job_submission = submission_with_input(&[1]);
    let child_ids = storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&parent_ids, JobState::Running, JobState::BlockingOnChildren)
                .into_iter()
                .map(|update| JobStateUpdate {
                    outputs: Some(vec![vec![7]]),
                    ..update
                })
                .collect(),
            child_insertions: parent_ids
                .iter()
                .flat_map(|parent_id| {
                    let child_insertion = ChildJobInsertion {
                        parent_id: *parent_id,
                        root_id: *parent_id,
                        depth: 1,
                        resource_group_id,
                        compressed_job_submission: job_submission.compressed(),
                    };
                    [child_insertion.clone(), child_insertion]
                })
                .collect(),
        })
        .await?;
    let child_states = [
        JobState::Running,
        JobState::Running,
        JobState::Failed,
        JobState::Cancelled,
    ];
    let child_updates: Vec<JobStateUpdate> = child_ids
        .iter()
        .zip(child_states.iter().cycle())
        .filter(|(_, state)| **state != JobState::Running)
        .map(|(child_id, state)| JobStateUpdate::new(*child_id, JobState::Running, *state))
        .collect();
    storage
        .apply_tree_transition(TreeTransition {
            updates: child_updates,
            child_insertions: Vec::new(),
        })
        .await?;

    let mut expected_recoverable_jobs: Vec<_> = parent_ids
        .iter()
        .map(|parent_id| (*parent_id, JobState::BlockingOnChildren, None, 0))
        .collect();
    let mut expected_num_children: BTreeMap<(u64, &str), u64> = BTreeMap::new();
    for (index, child_id) in child_ids.iter().enumerate() {
        let parent_id = parent_ids[index / 2];
        let state = child_states[index % child_states.len()];
        if state == JobState::Running {
            let lineage = JobLineage {
                parent_id,
                root_id: parent_id,
            };
            expected_recoverable_jobs.push((*child_id, state, Some(lineage), 1));
        }
        *expected_num_children
            .entry((parent_id.get(), state.as_str()))
            .or_default() += 1;
    }
    assert_eq!(recoverable_jobs(&storage).await?, expected_recoverable_jobs);

    let mut child_state_counts: Vec<((u64, &str), u64)> = storage
        .count_children_by_state(&[parent_ids.as_slice(), &parent_ids[..1]].concat())
        .await?
        .into_iter()
        .flat_map(|(parent_id, counts)| counts.into_iter().map(move |count| (parent_id, count)))
        .map(|(parent_id, count)| ((parent_id.get(), count.state.as_str()), count.num_children))
        .collect();
    child_state_counts.sort_unstable();
    assert_eq!(
        child_state_counts,
        expected_num_children.into_iter().collect::<Vec<_>>()
    );
    assert_eq!(
        storage.count_children_by_state(&child_ids[..1]).await?,
        HashMap::new()
    );
    drop(storage);
    isolated_test_db.drop_database().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_grandchild_carries_its_parent_root_and_depth_and_a_childs_children_are_counted()
-> anyhow::Result<()> {
    let isolated_test_db = IsolatedTestDb::create().await;
    let config = isolated_test_db.config();
    let storage = MariaDbStorageConnector::connect(&config).await?;
    let resource_group_id = create_test_resource_group(&storage).await;
    let root_id = register_jobs(&storage, resource_group_id, 1).await[0];
    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&[root_id], JobState::Ready, JobState::Running),
            child_insertions: Vec::new(),
        })
        .await?;
    let blocking_updates = |job_ids: &[JobId]| {
        updates(job_ids, JobState::Running, JobState::BlockingOnChildren)
            .into_iter()
            .map(|update| JobStateUpdate {
                outputs: Some(vec![vec![7]]),
                ..update
            })
            .collect()
    };
    let job_submission = submission_with_input(&[1]);
    let child_insertion = |parent_id, depth| ChildJobInsertion {
        parent_id,
        root_id,
        depth,
        resource_group_id,
        compressed_job_submission: job_submission.compressed(),
    };
    let child_ids = storage
        .apply_tree_transition(TreeTransition {
            updates: blocking_updates(&[root_id]),
            child_insertions: vec![child_insertion(root_id, 1); 2],
        })
        .await?;
    let grandchild_ids = storage
        .apply_tree_transition(TreeTransition {
            updates: blocking_updates(&child_ids),
            child_insertions: [child_ids[0], child_ids[0], child_ids[0], child_ids[1]]
                .into_iter()
                .map(|parent_id| child_insertion(parent_id, 2))
                .collect(),
        })
        .await?;
    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&grandchild_ids[2..3], JobState::Running, JobState::Failed),
            child_insertions: Vec::new(),
        })
        .await?;

    let lineage = |parent_id| Some(JobLineage { parent_id, root_id });
    let (blocking, running) = (JobState::BlockingOnChildren, JobState::Running);
    assert_eq!(
        recoverable_jobs(&storage).await?,
        vec![
            (root_id, blocking, None, 0),
            (child_ids[0], blocking, lineage(root_id), 1),
            (child_ids[1], blocking, lineage(root_id), 1),
            (grandchild_ids[0], running, lineage(child_ids[0]), 2),
            (grandchild_ids[1], running, lineage(child_ids[0]), 2),
            (grandchild_ids[3], running, lineage(child_ids[1]), 2),
        ]
    );

    let mut child_state_counts: Vec<((u64, &str), u64)> = storage
        .count_children_by_state(&[&[root_id][..], &child_ids, &grandchild_ids].concat())
        .await?
        .into_iter()
        .flat_map(|(parent_id, counts)| counts.into_iter().map(move |count| (parent_id, count)))
        .map(|(parent_id, count)| ((parent_id.get(), count.state.as_str()), count.num_children))
        .collect();
    child_state_counts.sort_unstable();
    let expected_num_children = BTreeMap::from([
        ((root_id.get(), JobState::BlockingOnChildren.as_str()), 2),
        ((child_ids[0].get(), JobState::Running.as_str()), 2),
        ((child_ids[0].get(), JobState::Failed.as_str()), 1),
        ((child_ids[1].get(), JobState::Running.as_str()), 1),
    ]);
    assert_eq!(
        child_state_counts,
        expected_num_children.into_iter().collect::<Vec<_>>()
    );
    drop(storage);
    isolated_test_db.drop_database().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MariaDB"]
async fn a_child_insertion_over_the_row_payload_is_too_large_and_writes_nothing()
-> anyhow::Result<()> {
    let isolated_test_db = IsolatedTestDb::create().await;
    let config = isolated_test_db.config();
    let storage = MariaDbStorageConnector::connect(&config).await?;
    let pool = create_raw_pool(&config).await;
    let resource_group_id = create_test_resource_group(&storage).await;
    let job_ids = register_jobs(&storage, resource_group_id, 1).await;
    let parent_id = job_ids[0];
    storage
        .apply_tree_transition(TreeTransition {
            updates: updates(&job_ids, JobState::Ready, JobState::Running),
            child_insertions: Vec::new(),
        })
        .await?;
    let max_allowed_packet: u64 = sqlx::query_scalar("SELECT @@max_allowed_packet;")
        .fetch_one(&pool)
        .await?;
    let fitting = submission_with_input(b"fits");
    let oversized = submission_with_input(&incompressible(max_allowed_packet + 1));
    let oversized_size = oversized.compressed().size();
    assert!(
        oversized_size > max_allowed_packet,
        "the oversized child should not compress below the packet size"
    );

    let result = storage
        .apply_tree_transition(TreeTransition {
            updates: updates(
                &[parent_id],
                JobState::Running,
                JobState::BlockingOnChildren,
            ),
            child_insertions: [&fitting, &oversized]
                .into_iter()
                .map(|job_submission| ChildJobInsertion {
                    parent_id,
                    root_id: parent_id,
                    depth: 1,
                    resource_group_id,
                    compressed_job_submission: job_submission.compressed(),
                })
                .collect(),
        })
        .await;

    assert!(
        matches!(
            result,
            Err(DbError::ChildTooLarge { parent_id: reported_parent_id, size, limit })
                if reported_parent_id == parent_id
                    && size == oversized_size
                    && limit < max_allowed_packet
        ),
        "an oversized child insertion should be too large, got {result:?}"
    );
    assert_eq!(storage.get_state(parent_id).await?, JobState::Running);
    let num_jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM `jobs`;")
        .fetch_one(&pool)
        .await?;
    assert_eq!(num_jobs, 1);
    pool.close().await;
    drop(storage);
    isolated_test_db.drop_database().await;
    Ok(())
}

/// Registers `num_jobs` one-task jobs in `resource_group_id`.
///
/// # Returns
///
/// The registered job IDs in registration order.
///
/// # Panics
///
/// Panics if task graph creation or job registration fails.
async fn register_jobs(
    storage: &MariaDbStorageConnector,
    resource_group_id: ResourceGroupId,
    num_jobs: usize,
) -> Vec<JobId> {
    let (graph, inputs) = build_flat_task_graph(1, 16, false, false);
    let submission = create_validated_submission(graph, inputs);
    let mut job_ids = Vec::with_capacity(num_jobs);
    for _ in 0..num_jobs {
        job_ids.push(
            storage
                .register(resource_group_id, submission.compressed())
                .await
                .expect("register should succeed"),
        );
    }
    job_ids
}

/// # Returns
///
/// The ID, the state, the lineage and the depth of each recoverable job of `storage`, by ascending
/// ID, on success.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`InternalJobOrchestration::get_recoverable_jobs`]'s errors.
async fn recoverable_jobs(
    storage: &MariaDbStorageConnector,
) -> Result<Vec<(JobId, JobState, Option<JobLineage>, u32)>, DbError> {
    let mut recoverable_jobs: Vec<(JobId, JobState, Option<JobLineage>, u32)> = storage
        .get_recoverable_jobs()
        .await?
        .into_iter()
        .map(|context| {
            let RecoverableJobParts {
                id,
                state,
                lineage,
                depth,
                ..
            } = context.into_parts();
            (id, state.job_state(), lineage, depth)
        })
        .collect();
    recoverable_jobs.sort_by_key(|(job_id, ..)| job_id.get());
    Ok(recoverable_jobs)
}
