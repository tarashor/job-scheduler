package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.*
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.ResultSet
import javax.sql.DataSource


object PostgresDataSourceFactory {
    fun createDataSource(
        jdbcUrl: String,
        user: String? = null,
        password: String? = null,
        maxPoolSize: Int = 10,
        poolName: String = "PostgresSchedulerPool"
    ): HikariDataSource {
        val config = HikariConfig().apply {
            this.jdbcUrl = jdbcUrl
            if (!user.isNullOrBlank()) this.username = user
            if (!password.isNullOrBlank()) this.password = password
            this.maximumPoolSize = maxPoolSize
            this.minimumIdle = 2.coerceAtMost(maxPoolSize)
            this.connectionTimeout = 30000
            this.idleTimeout = 600000
            this.maxLifetime = 1800000
            this.poolName = poolName
        }
        return HikariDataSource(config)
    }
}

class PostgresJobMetadataStore(
    val dataSource: DataSource
) : JobMetadataStore, AutoCloseable {

    constructor(
        jdbcUrl: String,
        user: String? = null,
        password: String? = null,
        maxPoolSize: Int = 10
    ) : this(PostgresDataSourceFactory.createDataSource(jdbcUrl, user, password, maxPoolSize, "PostgresJobMetadataPool"))

    private val logger = LoggerFactory.getLogger(PostgresJobMetadataStore::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    init {
        initSchema()
    }

    private fun getConnection(): Connection = dataSource.connection

    private fun initSchema() {
        getConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS jobs (
                        job_id VARCHAR(255) PRIMARY KEY,
                        name VARCHAR(255) NOT NULL,
                        json_data TEXT NOT NULL,
                        created_at BIGINT NOT NULL
                    );
                    """.trimIndent()
                )
                stmt.execute("CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at DESC);")
            }
        }
        logger.info("Initialized PostgreSQL JobMetadataStore schema")
    }

    override fun saveJob(job: JobSpec) {
        val payload = json.encodeToString(job)
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO jobs(job_id, name, json_data, created_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(job_id) DO UPDATE SET name = EXCLUDED.name, json_data = EXCLUDED.json_data
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, job.jobId)
                stmt.setString(2, job.name)
                stmt.setString(3, payload)
                stmt.setLong(4, job.createdAtEpochMs)
                stmt.executeUpdate()
            }
        }
    }

    override fun getJob(jobId: String): JobSpec? {
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM jobs WHERE job_id = ?").use { stmt ->
                stmt.setString(1, jobId)
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return json.decodeFromString<JobSpec>(rs.getString("json_data"))
                }
            }
        }
        return null
    }

    override fun listJobs(): List<JobSpec> {
        val list = mutableListOf<JobSpec>()
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM jobs ORDER BY created_at DESC").use { stmt ->
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(json.decodeFromString<JobSpec>(rs.getString("json_data")))
                }
            }
        }
        return list
    }

    override fun deleteJob(jobId: String): Boolean {
        getConnection().use { conn ->
            conn.prepareStatement("DELETE FROM jobs WHERE job_id = ?").use { stmt ->
                stmt.setString(1, jobId)
                return stmt.executeUpdate() > 0
            }
        }
    }

    override fun close() {
        if (dataSource is HikariDataSource) {
            dataSource.close()
        }
    }
}

class PostgresRunHistoryStore(
    val dataSource: DataSource
) : RunHistoryStore, AutoCloseable {

    constructor(
        jdbcUrl: String,
        user: String? = null,
        password: String? = null,
        maxPoolSize: Int = 10
    ) : this(PostgresDataSourceFactory.createDataSource(jdbcUrl, user, password, maxPoolSize, "PostgresRunHistoryPool"))

    private val logger = LoggerFactory.getLogger(PostgresRunHistoryStore::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    init {
        initSchema()
    }

    private fun getConnection(): Connection = dataSource.connection

    private fun initSchema() {
        getConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS job_runs (
                        run_id VARCHAR(255) PRIMARY KEY,
                        job_id VARCHAR(255) NOT NULL,
                        status VARCHAR(50) NOT NULL,
                        triggered_at BIGINT NOT NULL,
                        json_data TEXT NOT NULL
                    );
                    """.trimIndent()
                )
                stmt.execute("CREATE INDEX IF NOT EXISTS idx_job_runs_job_id ON job_runs(job_id);")
                stmt.execute("CREATE INDEX IF NOT EXISTS idx_job_runs_triggered_at ON job_runs(triggered_at DESC);")

                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS task_instances (
                        instance_id VARCHAR(255) PRIMARY KEY,
                        run_id VARCHAR(255) NOT NULL,
                        job_id VARCHAR(255) NOT NULL,
                        task_id VARCHAR(255) NOT NULL,
                        status VARCHAR(50) NOT NULL,
                        scheduled_at BIGINT NOT NULL,
                        json_data TEXT NOT NULL
                    );
                    """.trimIndent()
                )
                stmt.execute("CREATE INDEX IF NOT EXISTS idx_task_instances_run_id ON task_instances(run_id);")
                stmt.execute("CREATE INDEX IF NOT EXISTS idx_task_instances_status ON task_instances(status);")
            }
        }
        logger.info("Initialized PostgreSQL RunHistoryStore schema")
    }

    override fun saveRun(run: JobRun) {
        val payload = json.encodeToString(run)
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO job_runs(run_id, job_id, status, triggered_at, json_data)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET status = EXCLUDED.status, json_data = EXCLUDED.json_data
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, run.runId)
                stmt.setString(2, run.jobId)
                stmt.setString(3, run.status.name)
                stmt.setLong(4, run.triggeredAtEpochMs)
                stmt.setString(5, payload)
                stmt.executeUpdate()
            }
        }
    }

    override fun getRun(runId: String): JobRun? {
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM job_runs WHERE run_id = ?").use { stmt ->
                stmt.setString(1, runId)
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return json.decodeFromString<JobRun>(rs.getString("json_data"))
                }
            }
        }
        return null
    }

    override fun listRuns(limit: Int): List<JobRun> {
        val list = mutableListOf<JobRun>()
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM job_runs ORDER BY triggered_at DESC LIMIT ?").use { stmt ->
                stmt.setInt(1, limit)
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(json.decodeFromString<JobRun>(rs.getString("json_data")))
                }
            }
        }
        return list
    }

    override fun saveTaskInstance(instance: TaskInstance) {
        val payload = json.encodeToString(instance)
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO task_instances(instance_id, run_id, job_id, task_id, status, scheduled_at, json_data)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instance_id) DO UPDATE SET status = EXCLUDED.status, json_data = EXCLUDED.json_data
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, instance.taskInstanceId)
                stmt.setString(2, instance.runId)
                stmt.setString(3, instance.jobId)
                stmt.setString(4, instance.taskId)
                stmt.setString(5, instance.status.name)
                stmt.setLong(6, instance.scheduledAtEpochMs)
                stmt.setString(7, payload)
                stmt.executeUpdate()
            }
        }
    }

    override fun getTaskInstance(taskInstanceId: String): TaskInstance? {
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM task_instances WHERE instance_id = ?").use { stmt ->
                stmt.setString(1, taskInstanceId)
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return json.decodeFromString<TaskInstance>(rs.getString("json_data"))
                }
            }
        }
        return null
    }

    override fun getTaskInstancesForRun(runId: String): List<TaskInstance> {
        val list = mutableListOf<TaskInstance>()
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM task_instances WHERE run_id = ? ORDER BY scheduled_at ASC").use { stmt ->
                stmt.setString(1, runId)
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(json.decodeFromString<TaskInstance>(rs.getString("json_data")))
                }
            }
        }
        return list
    }

    override fun findActiveTaskInstances(): List<TaskInstance> {
        val list = mutableListOf<TaskInstance>()
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM task_instances WHERE status IN ('QUEUED', 'RUNNING', 'RETRYING')").use { stmt ->
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(json.decodeFromString<TaskInstance>(rs.getString("json_data")))
                }
            }
        }
        return list
    }

    override fun close() {
        if (dataSource is HikariDataSource) {
            dataSource.close()
        }
    }
}

class PostgresOutboxStore(
    val dataSource: DataSource
) : OutboxStore, AutoCloseable {

    constructor(
        jdbcUrl: String,
        user: String? = null,
        password: String? = null,
        maxPoolSize: Int = 10
    ) : this(PostgresDataSourceFactory.createDataSource(jdbcUrl, user, password, maxPoolSize, "PostgresOutboxPool"))

    private val logger = LoggerFactory.getLogger(PostgresOutboxStore::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    init {
        initSchema()
    }

    private fun getConnection(): Connection = dataSource.connection

    private fun initSchema() {
        getConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS outbox_events (
                        event_id VARCHAR(255) PRIMARY KEY,
                        aggregate_id VARCHAR(255) NOT NULL,
                        status VARCHAR(50) NOT NULL,
                        created_at BIGINT NOT NULL,
                        dispatched_at BIGINT,
                        json_data TEXT NOT NULL
                    );
                    """.trimIndent()
                )
                stmt.execute("CREATE INDEX IF NOT EXISTS idx_outbox_events_status ON outbox_events(status, created_at ASC);")
            }
        }
        logger.info("Initialized PostgreSQL OutboxStore schema")
    }

    override fun saveOutboxEvent(event: OutboxEvent) {
        val payload = json.encodeToString(event)
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO outbox_events(event_id, aggregate_id, status, created_at, dispatched_at, json_data)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET status = EXCLUDED.status, dispatched_at = EXCLUDED.dispatched_at, json_data = EXCLUDED.json_data
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, event.eventId)
                stmt.setString(2, event.aggregateId)
                stmt.setString(3, event.status.name)
                stmt.setLong(4, event.createdAtEpochMs)
                val dispatchedAt = event.dispatchedAtEpochMs
                if (dispatchedAt != null) {
                    stmt.setLong(5, dispatchedAt)
                } else {
                    stmt.setNull(5, java.sql.Types.BIGINT)
                }
                stmt.setString(6, payload)
                stmt.executeUpdate()
            }
        }
    }

    override fun fetchPendingOutboxEvents(limit: Int): List<OutboxEvent> = fetchPendingEvents(limit, seriesOnly = false)

    override fun fetchPendingSeriesEvents(limit: Int): List<OutboxEvent> = fetchPendingEvents(limit, seriesOnly = true)

    private fun fetchPendingEvents(limit: Int, seriesOnly: Boolean): List<OutboxEvent> {
        val list = mutableListOf<OutboxEvent>()
        val filter = if (seriesOnly) "AND event_id LIKE 'task-series:%'" else ""
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM outbox_events WHERE status = 'PENDING' $filter ORDER BY created_at ASC LIMIT ?").use { stmt ->
                stmt.setInt(1, limit)
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(json.decodeFromString<OutboxEvent>(rs.getString("json_data")))
                }
            }
        }
        return list
    }

    override fun markOutboxDispatched(eventId: String, dispatchedAtEpochMs: Long) {
        getConnection().use { conn ->
            val current = conn.prepareStatement("SELECT json_data FROM outbox_events WHERE event_id = ? AND status = 'PENDING'").use { stmt ->
                stmt.setString(1, eventId)
                stmt.executeQuery().use { rows ->
                    if (rows.next()) json.decodeFromString<OutboxEvent>(rows.getString(1)) else return
                }
            }
            val updated = current.copy(status = OutboxStatus.DISPATCHED, dispatchedAtEpochMs = dispatchedAtEpochMs)
            conn.prepareStatement(
                "UPDATE outbox_events SET status = 'DISPATCHED', dispatched_at = ?, json_data = ? WHERE event_id = ? AND status = 'PENDING'"
            ).use { stmt ->
                stmt.setLong(1, dispatchedAtEpochMs)
                stmt.setString(2, json.encodeToString(updated))
                stmt.setString(3, eventId)
                stmt.executeUpdate()
            }
        }
    }

    override fun close() {
        if (dataSource is HikariDataSource) {
            dataSource.close()
        }
    }
}

internal fun initializePostgresCloudTaskSchema(dataSource: DataSource) {
    dataSource.connection.use { conn ->
        conn.autoCommit = false
        try {
            conn.createStatement().use { stmt ->
                // Multiple API and coordinator replicas can initialize the same database at startup.
                if (conn.metaData.databaseProductName.equals("PostgreSQL", ignoreCase = true)) {
                    stmt.execute("SELECT pg_advisory_xact_lock(hashtextextended('job-scheduler.cloud-task-schema', 0))")
                }
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS queues (
                        queue_id VARCHAR(255) PRIMARY KEY,
                        state VARCHAR(50) NOT NULL,
                        json_data TEXT NOT NULL,
                        created_at BIGINT NOT NULL
                    )
                    """.trimIndent()
                )
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS cloud_tasks (
                        task_id VARCHAR(255) PRIMARY KEY,
                        queue_id VARCHAR(255) NOT NULL,
                        status VARCHAR(50) NOT NULL,
                        schedule_time BIGINT NOT NULL,
                        created_at BIGINT NOT NULL,
                        json_data TEXT NOT NULL
                    )
                    """.trimIndent()
                )
                stmt.execute("CREATE INDEX IF NOT EXISTS idx_cloud_tasks_queue_sched ON cloud_tasks(queue_id, status, schedule_time ASC)")
                stmt.execute(
                    "CREATE TABLE IF NOT EXISTS cloud_task_series (series_id VARCHAR(64) PRIMARY KEY, json_data TEXT NOT NULL)"
                )
            }
            conn.commit()
        } catch (e: Exception) {
            conn.rollback()
            throw e
        }
    }
}

class PostgresQueueStore(
    val dataSource: DataSource
) : QueueStore {
    private val json = Json { ignoreUnknownKeys = true }
    private fun getConnection(): Connection = dataSource.connection

    override fun saveQueue(queue: QueueSpec) {
        val payload = json.encodeToString(queue)
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO queues (queue_id, state, json_data, created_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (queue_id) DO UPDATE SET
                    state = excluded.state,
                    json_data = excluded.json_data
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, queue.queueId)
                stmt.setString(2, queue.state.name)
                stmt.setString(3, payload)
                stmt.setLong(4, queue.createdAtEpochMs)
                stmt.executeUpdate()
            }
        }
    }

    override fun getQueue(queueId: String): QueueSpec? {
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM queues WHERE queue_id = ?").use { stmt ->
                stmt.setString(1, queueId)
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return json.decodeFromString<QueueSpec>(rs.getString("json_data"))
                }
            }
        }
        return null
    }

    override fun listQueues(): List<QueueSpec> {
        val list = mutableListOf<QueueSpec>()
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM queues ORDER BY queue_id ASC").use { stmt ->
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(json.decodeFromString<QueueSpec>(rs.getString("json_data")))
                }
            }
        }
        return list
    }

    override fun deleteQueue(queueId: String): Boolean {
        getConnection().use { conn ->
            conn.prepareStatement("DELETE FROM queues WHERE queue_id = ?").use { stmt ->
                stmt.setString(1, queueId)
                return stmt.executeUpdate() > 0
            }
        }
    }

    override fun updateQueueState(queueId: String, state: QueueState): Boolean {
        val existing = getQueue(queueId) ?: return false
        saveQueue(existing.copy(state = state))
        return true
    }
}

class PostgresTaskStore(
    val dataSource: DataSource
) : TaskStore {
    private val json = Json { ignoreUnknownKeys = true }
    private fun getConnection(): Connection = dataSource.connection
    private val executionJsonExpression = getConnection().use { conn ->
        if (conn.metaData.databaseProductName.equals("PostgreSQL", ignoreCase = true)) {
            "CAST(execution.json_data AS jsonb)"
        } else {
            "execution.json_data"
        }
    }
    private val taskWithExecution = """
        FROM cloud_tasks AS task
        LEFT JOIN task_instances AS execution
            ON execution.instance_id = task.task_id
            AND execution.run_id = task.task_id
            AND $executionJsonExpression ->> 'jobId' = task.queue_id
            AND $executionJsonExpression ->> 'triggerSource' = 'CLOUD_TASKS'
    """.trimIndent()

    private fun readTask(row: ResultSet): TaskSpec {
        val task = json.decodeFromString<TaskSpec>(row.getString("task_json"))
        val executionJson = row.getString("execution_json") ?: return task
        val execution = json.decodeFromString<TaskInstance>(executionJson)
        return task.copy(
            status = execution.status,
            attempt = execution.attempt,
            scheduledAtEpochMs = execution.scheduledAtEpochMs,
            dispatchedAtEpochMs = execution.startedAtEpochMs,
            completedAtEpochMs = execution.completedAtEpochMs,
            assignedWorkerId = execution.assignedWorkerId,
            responseOutput = execution.output,
            lastError = execution.error
        )
    }

    override fun saveTask(task: TaskSpec) {
        val payload = json.encodeToString(task)
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO cloud_tasks (task_id, queue_id, status, schedule_time, created_at, json_data)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (task_id) DO UPDATE SET
                    queue_id = excluded.queue_id,
                    status = excluded.status,
                    schedule_time = excluded.schedule_time,
                    json_data = excluded.json_data
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, task.taskId)
                stmt.setString(2, task.queueId)
                stmt.setString(3, task.status.name)
                stmt.setLong(4, task.scheduledAtEpochMs)
                stmt.setLong(5, task.createdAtEpochMs)
                stmt.setString(6, payload)
                stmt.executeUpdate()
            }
        }
    }

    override fun getTask(taskId: String): TaskSpec? {
        getConnection().use { conn ->
            conn.prepareStatement(
                "SELECT task.json_data AS task_json, execution.json_data AS execution_json $taskWithExecution WHERE task.task_id = ?"
            ).use { stmt ->
                stmt.setString(1, taskId)
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return readTask(rs)
                }
            }
        }
        return null
    }

    override fun listTasks(queueId: String?, status: TaskStatus?, limit: Int): List<TaskSpec> {
        val list = mutableListOf<TaskSpec>()
        val conditions = mutableListOf<String>()
        if (!queueId.isNullOrBlank()) conditions.add("task.queue_id = ?")
        if (status != null) conditions.add("COALESCE(execution.status, task.status) = ?")
        val whereClause = if (conditions.isNotEmpty()) "WHERE " + conditions.joinToString(" AND ") else ""
        val sql = """
            SELECT task.json_data AS task_json, execution.json_data AS execution_json
            $taskWithExecution $whereClause ORDER BY task.created_at DESC LIMIT ?
        """.trimIndent()

        getConnection().use { conn ->
            conn.prepareStatement(sql).use { stmt ->
                var paramIdx = 1
                if (!queueId.isNullOrBlank()) stmt.setString(paramIdx++, queueId)
                if (status != null) stmt.setString(paramIdx++, status.name)
                stmt.setInt(paramIdx, limit)
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(readTask(rs))
                }
            }
        }
        return list
    }

    override fun deleteTask(taskId: String): Boolean {
        getConnection().use { conn ->
            conn.prepareStatement("DELETE FROM cloud_tasks WHERE task_id = ?").use { stmt ->
                stmt.setString(1, taskId)
                return stmt.executeUpdate() > 0
            }
        }
    }

    override fun purgeQueue(queueId: String): Int {
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                DELETE FROM cloud_tasks WHERE task_id IN (
                    SELECT task.task_id $taskWithExecution
                    WHERE task.queue_id = ? AND COALESCE(execution.status, task.status) IN ('QUEUED', 'SCHEDULED', 'RETRYING')
                )
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, queueId)
                return stmt.executeUpdate()
            }
        }
    }
}
