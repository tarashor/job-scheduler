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
    fun `run history tracks active task instances`() {
        val task = TaskInstance(
            executionId = "ti-pg-1",
            runId = "run-pg-1",
            jobId = "job-pg-1",
            status = TaskStatus.RUNNING,
            action = TaskAction.Shell("echo task"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        runStore.saveTaskInstance(task)

        val active = runStore.findActiveTaskInstances()
        assertEquals(1, active.size)
        assertEquals("ti-pg-1", active[0].taskInstanceId)

        assertEquals(task, runStore.getTaskInstance(task.taskInstanceId))
    }

    @Test
    fun `pending series outbox events survive reopening the database`(@TempDir tempDir: Path) {
        val task = TaskInstance(
            executionId = "ti-pg-outbox",
            runId = "run-pg-1",
            jobId = "job-pg-1",
            action = TaskAction.Shell("echo task"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        val event = OutboxEvent(
            eventId = "task-series:evt-pg-1",
            aggregateType = TASK_SERIES_EVENT,
            aggregateId = task.executionId,
            jobExecution = task,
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
