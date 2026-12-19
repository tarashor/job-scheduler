package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.*
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class PostgresStoresTest {

    private lateinit var dataSource: HikariDataSource
    private lateinit var runStore: PostgresRunHistoryStore
    private val dbName = "pgtest_${UUID.randomUUID().toString().replace("-", "")}"
    private val testJdbcUrl = "jdbc:sqlite:file:$dbName?mode=memory&cache=shared"

    @BeforeEach
    fun setup() {
        dataSource = PostgresDataSourceFactory.createDataSource(testJdbcUrl)
        initializeSharedSchema(dataSource)
        runStore = PostgresRunHistoryStore(dataSource)
    }

    @AfterEach
    fun teardown() {
        dataSource.close()
    }

    @Test
    fun `run history tracks active task executions`() {
        val task = TaskExecution(
            executionId = "ti-pg-1",
            runId = "run-pg-1",
            queueId = "job-pg-1",
            status = TaskStatus.RUNNING,
            action = TaskAction.Shell("echo task"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        runStore.saveExecution(task)

        val active = runStore.findActiveExecutions()
        assertEquals(1, active.size)
        assertEquals("ti-pg-1", active[0].executionId)

        assertEquals(task, runStore.getExecution(task.executionId))
    }

    @Test
    fun `startup renames the legacy table and migrates execution and outbox JSON`() {
        val payload = """{"executionId":"execution-1","jobId":"orders","action":{"type":"Simulate"}}"""
        dataSource.connection.use { connection ->
            connection.createStatement().use { statement ->
                statement.executeUpdate("DELETE FROM scheduler_migrations")
                statement.execute("ALTER TABLE task_executions RENAME COLUMN execution_id TO instance_id")
                statement.execute("ALTER TABLE task_executions RENAME COLUMN queue_id TO job_id")
                statement.execute("ALTER TABLE task_executions RENAME TO task_instances")
            }
            connection.prepareStatement(
                "INSERT INTO task_instances VALUES (?, 'execution-1', 'orders', 'execution-1', 'QUEUED', 0, ?)"
            ).use { insert ->
                for (id in 0..256) {
                    insert.setString(1, "execution-$id")
                    insert.setString(2, payload)
                    insert.addBatch()
                }
                insert.executeBatch()
            }
            connection.prepareStatement(
                "INSERT INTO outbox_events VALUES (?, 'execution-1', 'PENDING', 0, NULL, ?)"
            ).use { insert ->
                for (field in listOf("jobExecution", "taskInstance")) {
                    insert.setString(1, field)
                    insert.setString(2, """{"eventId":"$field","aggregateId":"execution-1","$field":$payload}""")
                    insert.executeUpdate()
                }
            }
        }

        repeat(2) { initializeSharedSchema(dataSource) }

        assertEquals(List(257) { "orders" }, runStore.findActiveExecutions().map { it.queueId })
        assertEquals(listOf("orders", "orders"), PostgresOutboxStore(dataSource).fetchPendingOutboxEvents().map { it.execution.queueId })
        dataSource.connection.use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT execution_id, queue_id FROM task_executions WHERE execution_id = 'execution-256'").use {
                    assertTrue(it.next())
                    assertEquals("execution-256", it.getString("execution_id"))
                    assertEquals("orders", it.getString("queue_id"))
                }
            }
        }
    }

    @Test
    fun `pending series outbox events survive reopening the database`(@TempDir tempDir: Path) {
        val task = TaskExecution(
            executionId = "ti-pg-outbox",
            runId = "run-pg-1",
            queueId = "job-pg-1",
            action = TaskAction.Shell("echo task"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        val event = OutboxEvent(
            eventId = "task-series:evt-pg-1",
            aggregateType = TASK_SERIES_EVENT,
            aggregateId = task.executionId,
            execution = task,
            createdAtEpochMs = 100L
        )

        val jdbcUrl = "jdbc:sqlite:${tempDir.resolve("outbox.db")}"
        PostgresDataSourceFactory.createDataSource(jdbcUrl).use { database ->
            initializeSharedSchema(database)
            PostgresOutboxStore(database).saveOutboxEvent(event)
        }

        PostgresDataSourceFactory.createDataSource(jdbcUrl).use { database ->
            val reopenedOutbox = PostgresOutboxStore(database)
            assertEquals(listOf(event), reopenedOutbox.fetchPendingSeriesEvents(10))
            reopenedOutbox.markOutboxDispatched(event.eventId)
            assertTrue(reopenedOutbox.fetchPendingOutboxEvents(10).isEmpty())
        }
    }
}
