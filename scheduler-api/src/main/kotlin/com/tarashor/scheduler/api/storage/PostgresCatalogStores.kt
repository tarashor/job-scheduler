package com.tarashor.scheduler.api.storage

import com.tarashor.scheduler.api.model.QueueSpec
import com.tarashor.scheduler.api.model.TaskSpec
import com.tarashor.scheduler.core.model.TaskExecution
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.storage.initializePostgresSchema
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.sql.Connection
import java.sql.ResultSet
import javax.sql.DataSource

internal fun initializeCatalogSchema(dataSource: DataSource) = initializePostgresSchema(dataSource) { stmt ->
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
        LEFT JOIN task_executions AS execution
            ON execution.execution_id = task.task_id
            AND execution.run_id = task.task_id
            AND $executionJsonExpression ->> 'queueId' = task.queue_id
            AND $executionJsonExpression ->> 'triggerSource' = 'CLOUD_TASKS'
    """.trimIndent()

    private fun readTask(row: ResultSet): TaskSpec {
        val task = json.decodeFromString<TaskSpec>(row.getString("task_json"))
        val executionJson = row.getString("execution_json") ?: return task
        val execution = json.decodeFromString<TaskExecution>(executionJson)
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
