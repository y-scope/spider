# Storage

## MariaDB Storage Schema

Spider creates six tables in MariaDB. The `CREATE TABLE` statements in
[`schema.rs`][schema] define the schema. A dash in the **Default** column means the
statement omits the `DEFAULT` clause.

### resource_groups

Each row identifies a resource group by its internal ID and unique external ID and stores its
password.

| Column        | Type              | Nullable   | Default   | Keys and attributes                       |
|---------------|-------------------|------------|-----------|-------------------------------------------|
| `id`          | `BIGINT UNSIGNED` | No         | —         | Primary key, `AUTO_INCREMENT`             |
| `external_id` | `VARCHAR(256)`    | No         | —         | Unique index `external_resource_group_id` |
| `password`    | `VARBINARY(2048)` | No         | —         |                                           |

### jobs

Each row stores a job's inputs, execution state, retry counts and results. The compressed
[task graph][task-graph] stores the tasks, their dependencies and values. Storage tracks
live task state and values in its in-memory job cache.

| Column                             | Type                | Nullable   | Default             | Keys and attributes              |
|------------------------------------|---------------------|------------|---------------------|----------------------------------|
| `id`                               | `BIGINT UNSIGNED`   | No         | —                   | Primary key, `AUTO_INCREMENT`    |
| `resource_group_id`                | `BIGINT UNSIGNED`   | No         | —                   | Foreign key `job_resource_group` |
| `state`                            | `ENUM`              | No         | `'Ready'`           | Index `job_state`                |
| `compressed_serialized_task_graph` | `LONGBLOB`          | No         | —                   |                                  |
| `compressed_serialized_job_inputs` | `LONGBLOB`          | No         | —                   |                                  |
| `serialized_job_outputs`           | `LONGBLOB`          | Yes        | —                   |                                  |
| `error_message`                    | `LONGTEXT`          | Yes        | —                   |                                  |
| `created_at`                       | `TIMESTAMP`         | No         | `CURRENT_TIMESTAMP` |                                  |
| `updated_at`                       | `TIMESTAMP`         | No         | `CURRENT_TIMESTAMP` | `ON UPDATE CURRENT_TIMESTAMP`    |
| `ended_at`                         | `TIMESTAMP`         | Yes        | —                   |                                  |
| `max_num_retries`                  | `INT UNSIGNED`      | No         | `0`                 |                                  |
| `num_retries`                      | `INT UNSIGNED`      | No         | `0`                 |                                  |
| `parent_id`                        | `BIGINT UNSIGNED`   | Yes        | `NULL`              | Index `job_parent`               |
| `root_id`                          | `BIGINT UNSIGNED`   | Yes        | `NULL`              |                                  |
| `depth`                            | `SMALLINT UNSIGNED` | No         | `0`                 |                                  |

`JobState` defines the `state` values in order as `Ready`, `Running`, `CommitReady`, `CleanupReady`,
`Succeeded`, `Failed`, `Cancelled` and `BlockingOnChildren`.

The `job_resource_group` foreign key references `resource_groups(id)` with
`ON UPDATE RESTRICT ON DELETE RESTRICT`. Spider maintains the job tree without foreign keys on
`parent_id` or `root_id`. Both are `NULL` for a root job at depth zero. For a child job, they
identify its immediate parent and the root of its tree.

### execution_managers

Each row records an execution manager's address, optional resource group, last heartbeat
and time of confirmed death.

| Column               | Type              | Nullable   | Default             | Keys and attributes                            |
|----------------------|-------------------|------------|---------------------|------------------------------------------------|
| `id`                 | `BIGINT UNSIGNED` | No         | —                   | Primary key, `AUTO_INCREMENT`                  |
| `ip_address`         | `VARCHAR(45)`     | No         | —                   |                                                |
| `resource_group_id`  | `BIGINT UNSIGNED` | Yes        | —                   | Foreign key `execution_manager_resource_group` |
| `state`              | `ENUM`            | No         | `'Alive'`           |                                                |
| `last_heartbeat_at`  | `TIMESTAMP`       | No         | `CURRENT_TIMESTAMP` |                                                |
| `created_at`         | `TIMESTAMP`       | No         | `CURRENT_TIMESTAMP` |                                                |
| `death_confirmed_at` | `TIMESTAMP`       | Yes        | `NULL`              |                                                |

`ExecutionManagerState` defines the `state` values `Alive` and `Dead`. The composite index
`execution_manager_liveness` covers `(state, last_heartbeat_at)`. The foreign key
`execution_manager_resource_group` references `resource_groups(id)` with
`ON UPDATE RESTRICT ON DELETE RESTRICT`.

### schedulers

Each row records a scheduler's host, port and registration time.

| Column       | Type                | Nullable   | Default             | Keys and attributes           |
|--------------|---------------------|------------|---------------------|-------------------------------|
| `id`         | `BIGINT UNSIGNED`   | No         | —                   | Primary key, `AUTO_INCREMENT` |
| `host`       | `VARCHAR(255)`      | No         | —                   |                               |
| `port`       | `SMALLINT UNSIGNED` | No         | —                   |                               |
| `created_at` | `TIMESTAMP`         | No         | `CURRENT_TIMESTAMP` |                               |

### sessions

Each storage process inserts a row at startup to obtain a new session ID.

| Column       | Type              | Nullable   | Default   | Keys and attributes           |
|--------------|-------------------|------------|-----------|-------------------------------|
| `session_id` | `BIGINT UNSIGNED` | No         | —         | Primary key, `AUTO_INCREMENT` |

### storage_fence

Each fence ID maps to the current storage session. When a newer session takes over the same
fence, the previous process's session ID no longer matches the row. Fence checks then prevent
that process from committing protected writes.

| Column       | Type              | Nullable   | Default   | Keys and attributes   |
|--------------|-------------------|------------|-----------|-----------------------|
| `id`         | `BIGINT UNSIGNED` | No         | —         | Primary key           |
| `session_id` | `BIGINT UNSIGNED` | No         | —         |                       |

[schema]: https://github.com/y-scope/spider/blob/main/components/spider-storage/src/db/mariadb/schema.rs
[task-graph]: task-graph.md
