package com.tarashor.scheduler.api.adapter.postgres

import com.tarashor.scheduler.api.application.port.TaskSeriesRun
import com.tarashor.scheduler.api.domain.*
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.storage.PostgresOutboxStore
import com.tarashor.scheduler.storage.PostgresRunHistoryStore
import com.tarashor.scheduler.storage.TASK_SERIES_EVENT
import com.tarashor.scheduler.storage.initializeSharedSchema
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.sqlite.SQLiteDataSource
import java.nio.file.Path
import java.sql.SQLException
import kotlin.test.*

class PostgresCatalogStoresTest {
    private lateinit var dataSource: SQLiteDataSource
    private lateinit var runStore: PostgresRunHistoryStore
    private lateinit var outboxStore: PostgresOutboxStore
    private lateinit var taskStore: PostgresTaskStore

    @BeforeEach
    fun setup(@TempDir tempDir: Path) {
        dataSource = SQLiteDataSource().apply { url = "jdbc:sqlite:${tempDir.resolve("catalog.db")}" }
        initializeSharedSchema(dataSource)
        initializeCatalogSchema(dataSource)
        runStore = PostgresRunHistoryStore(dataSource)
        outboxStore = PostgresOutboxStore(dataSource)
        taskStore = PostgresTaskStore(dataSource)
    }

    @Test
    fun `series persistence is atomic and request replay returns the original schedule`() = runBlocking {
        val store = JdbcTaskSeriesStore { dataSource.connection }
        val first = TaskSpec(taskId = "series-first", seriesId = "series", scheduleTimeEpochMs = 100L)
        val second = first.copy(taskId = "series-second", scheduleTimeEpochMs = 200L, scheduledAtEpochMs = 200L)
        val series = TaskSeries("series", listOf(first, second))
        val runs = series.runs.map { task ->
            TaskSeriesRun(task, OutboxEvent(
                eventId = "task-series:${task.taskId}",
                aggregateId = task.taskId,
                aggregateType = TASK_SERIES_EVENT,
                execution = task.toTaskExecution()
            ))
        }
        taskStore.saveTask(second)

        assertFailsWith<SQLException> { store.saveSeries(series.seriesId, runs) }
        assertNull(taskStore.getTask(first.taskId))
        assertNull(runStore.getExecution(first.taskId))
        assertEquals(emptyList(), outboxStore.fetchPendingSeriesEvents(10))

        taskStore.deleteTask(second.taskId)
        assertEquals(series, store.saveSeries(series.seriesId, runs))
        assertEquals(series, store.saveSeries(series.seriesId, runs.take(1)))
        assertEquals(series.runs.map { it.taskId }.toSet(), outboxStore.fetchPendingSeriesEvents(10).map { it.aggregateId }.toSet())
        assertEquals(2, taskStore.listTasks("default").size)
    }

    @Test
    fun `task catalog preserves named queue metadata and execution status`() {
        val task = TaskSpec(
            taskId = "order-task-1",
            queueId = "orders-q",
            target = TaskTarget.HttpRequest(url = "https://example.com/webhook", httpMethod = "POST")
        )
        taskStore.saveTask(task)

        val retrievedTask = taskStore.getTask("order-task-1")
        assertNotNull(retrievedTask)
        assertEquals("orders-q", retrievedTask.queueId)
        assertEquals(TaskStatus.QUEUED, retrievedTask.status)

        val taskList = taskStore.listTasks("orders-q")
        assertEquals(1, taskList.size)

        runStore.saveExecution(task.toTaskExecution().copy(status = TaskStatus.COMPLETED, output = "done"))
        assertEquals("done", taskStore.getTask(task.taskId)?.responseOutput)
        assertEquals(listOf(task.taskId), taskStore.listTasks("orders-q", TaskStatus.COMPLETED).map { it.taskId })
        assertTrue(taskStore.deleteTask(task.taskId))
        assertNull(taskStore.getTask(task.taskId))
    }

    @Test
    fun `catalog adapters read previously stored task and series JSON`() = runBlocking {
        val taskJson = """
            {"taskId":"legacy-1","scheduleTimeEpochMs":4000000000000,"seriesId":"legacy",
             "target":{"type":"HttpRequest","url":"https://example.com/target","headers":{"X-Task":"legacy"}}}
        """.trimIndent()
        dataSource.connection.use { connection ->
            connection.prepareStatement("INSERT INTO cloud_tasks VALUES ('legacy-1', 'default', 'QUEUED', 0, 0, ?)").use {
                it.setString(1, taskJson)
                it.executeUpdate()
            }
            connection.prepareStatement("INSERT INTO cloud_task_series VALUES ('legacy', ?)").use {
                it.setString(1, """{"seriesId":"legacy","runs":[$taskJson]}""")
                it.executeUpdate()
            }
        }

        val task = assertNotNull(taskStore.getTask("legacy-1"))
        val target = assertIs<TaskTarget.HttpRequest>(task.target)
        assertEquals("POST", target.httpMethod)
        assertEquals(mapOf("X-Task" to "legacy"), target.headers)
        assertEquals(4000000000000L, task.scheduledAtEpochMs)

        val replay = JdbcTaskSeriesStore { dataSource.connection }.saveSeries("legacy", emptyList())
        assertEquals("legacy-1", replay.runs.single().taskId)
        assertEquals(target, replay.runs.single().target)
    }
}
