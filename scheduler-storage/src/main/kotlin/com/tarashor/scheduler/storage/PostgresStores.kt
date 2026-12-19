package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.*
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.sql.Connection
import java.sql.Statement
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

class PostgresRunHistoryStore(
    private val dataSource: DataSource
) : RunHistoryStore {

    private val json = Json { ignoreUnknownKeys = true }

    private fun getConnection(): Connection = dataSource.connection

    override fun saveExecution(instance: TaskExecution) {
        val payload = json.encodeToString(instance)
        getConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO task_executions(execution_id, run_id, queue_id, task_id, status, scheduled_at, json_data)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(execution_id) DO UPDATE SET status = EXCLUDED.status, json_data = EXCLUDED.json_data
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, instance.executionId)
                stmt.setString(2, instance.runId)
                stmt.setString(3, instance.queueId)
                stmt.setString(4, instance.executionId)
                stmt.setString(5, instance.status.name)
                stmt.setLong(6, instance.scheduledAtEpochMs)
                stmt.setString(7, payload)
                stmt.executeUpdate()
            }
        }
    }

    override fun getExecution(executionId: String): TaskExecution? {
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM task_executions WHERE execution_id = ?").use { stmt ->
                stmt.setString(1, executionId)
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return json.decodeFromString<TaskExecution>(rs.getString("json_data"))
                }
            }
        }
        return null
    }

    override fun findActiveExecutions(): List<TaskExecution> {
        val list = mutableListOf<TaskExecution>()
        getConnection().use { conn ->
            conn.prepareStatement("SELECT json_data FROM task_executions WHERE status IN ('QUEUED', 'RUNNING', 'RETRYING')").use { stmt ->
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    list.add(json.decodeFromString<TaskExecution>(rs.getString("json_data")))
                }
            }
        }
        return list
    }
}

class PostgresOutboxStore(
    private val dataSource: DataSource
) : OutboxStore {

    private val json = Json { ignoreUnknownKeys = true }

    private fun getConnection(): Connection = dataSource.connection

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
}

fun initializePostgresSchema(dataSource: DataSource, createTables: (Statement) -> Unit) {
    dataSource.connection.use { conn ->
        conn.autoCommit = false
        try {
            conn.createStatement().use { stmt ->
                // Multiple API and coordinator replicas can initialize the same database at startup.
                if (conn.metaData.databaseProductName.equals("PostgreSQL", ignoreCase = true)) {
                    stmt.execute("SELECT pg_advisory_xact_lock(hashtextextended('job-scheduler.cloud-task-schema', 0))")
                }
                createTables(stmt)
            }
            conn.commit()
        } catch (e: Exception) {
            conn.rollback()
            throw e
        }
    }
}

fun initializeSharedSchema(dataSource: DataSource) = initializePostgresSchema(dataSource) { stmt ->
    renameTaskExecutionTable(stmt)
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
    stmt.execute(
        """
        CREATE TABLE IF NOT EXISTS task_executions (
            execution_id VARCHAR(255) PRIMARY KEY,
            run_id VARCHAR(255) NOT NULL,
            queue_id VARCHAR(255) NOT NULL,
            task_id VARCHAR(255) NOT NULL,
            status VARCHAR(50) NOT NULL,
            scheduled_at BIGINT NOT NULL,
            json_data TEXT NOT NULL
        );
        """.trimIndent()
    )
    stmt.execute("CREATE INDEX IF NOT EXISTS idx_task_executions_run_id ON task_executions(run_id);")
    stmt.execute("CREATE INDEX IF NOT EXISTS idx_task_executions_status ON task_executions(status);")
    migratePostgresExecutionJson(stmt)
}

private fun renameTaskExecutionTable(statement: Statement) {
    val connection = statement.connection
    val oldTableExists = connection.metaData.getTables(
        null, connection.schema, "task_instances", arrayOf("TABLE")
    ).use { tables ->
        generateSequence { if (tables.next()) tables.getString("TABLE_NAME") else null }
            .any { it == "task_instances" }
    }
    if (!oldTableExists) return

    val isPostgres = connection.metaData.databaseProductName == "PostgreSQL"
    if (isPostgres) {
        statement.execute("SET LOCAL lock_timeout = '2s'")
    }
    statement.execute("ALTER TABLE task_instances RENAME TO task_executions")
    statement.execute("ALTER TABLE task_executions RENAME COLUMN instance_id TO execution_id")
    statement.execute("ALTER TABLE task_executions RENAME COLUMN job_id TO queue_id")
    if (isPostgres) {
        statement.execute("ALTER INDEX IF EXISTS task_instances_pkey RENAME TO task_executions_pkey")
        statement.execute("ALTER INDEX IF EXISTS idx_task_instances_run_id RENAME TO idx_task_executions_run_id")
        statement.execute("ALTER INDEX IF EXISTS idx_task_instances_status RENAME TO idx_task_executions_status")
    }
}
