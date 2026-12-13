package com.tarashor.scheduler.api.storage

import com.tarashor.scheduler.api.model.*
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.storage.PostgresOutboxStore
import com.tarashor.scheduler.storage.PostgresRunHistoryStore
import com.tarashor.scheduler.storage.initializeSharedSchema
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
    private lateinit var queueStore: PostgresQueueStore
    private lateinit var taskStore: PostgresTaskStore

    @BeforeEach
    fun setup(@TempDir tempDir: Path) {
        dataSource = SQLiteDataSource().apply { url = "jdbc:sqlite:${tempDir.resolve("catalog.db")}" }
        initializeSharedSchema(dataSource)
        initializeCatalogSchema(dataSource)
        runStore = PostgresRunHistoryStore(dataSource)
        outboxStore = PostgresOutboxStore(dataSource)
        queueStore = PostgresQueueStore(dataSource)
        taskStore = PostgresTaskStore(dataSource)
    }

    @Test
    fun `series persistence is atomic and request replay returns the original schedule`() {
        val store = JdbcTaskSeriesStore { dataSource.connection }
        val first = TaskSpec(taskId = "series-first", seriesId = "series", scheduleTimeEpochMs = 100L)
        val second = first.copy(taskId = "series-second", scheduleTimeEpochMs = 200L, scheduledAtEpochMs = 200L)
        val series = TaskSeries("series", listOf(first, second))
        taskStore.saveTask(second)

        assertFailsWith<SQLException> { store.saveSeries(series) }
        assertNull(taskStore.getTask(first.taskId))
        assertNull(runStore.getTaskInstance(first.taskId))
        assertEquals(emptyList(), outboxStore.fetchPendingSeriesEvents(10))

        taskStore.deleteTask(second.taskId)
        assertEquals(series, store.saveSeries(series))
        assertEquals(series, store.saveSeries(series.copy(runs = listOf(first))))
        assertEquals(series.runs.map { it.taskId }.toSet(), outboxStore.fetchPendingSeriesEvents(10).map { it.aggregateId }.toSet())
        assertEquals(2, taskStore.listTasks("default").size)
    }

    @Test
    fun `test Cloud Tasks queues and tasks persistence`() {
        val queue = QueueSpec(
            queueId = "orders-q",
            rateLimits = RateLimits(maxDispatchesPerSecond = 25.0, maxConcurrentDispatches = 4)
        )
        queueStore.saveQueue(queue)

        val retrievedQueue = queueStore.getQueue("orders-q")
        assertNotNull(retrievedQueue)
        assertEquals(25.0, retrievedQueue.rateLimits.maxDispatchesPerSecond)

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

        val purged = taskStore.purgeQueue("orders-q")
        assertEquals(1, purged)
        assertNull(taskStore.getTask("order-task-1"))

        taskStore.saveTask(task)
        runStore.saveTaskInstance(task.toJobExecution().copy(status = TaskStatus.COMPLETED, output = "done"))
        assertEquals("done", taskStore.getTask(task.taskId)?.responseOutput)
        assertEquals(listOf(task.taskId), taskStore.listTasks("orders-q", TaskStatus.COMPLETED).map { it.taskId })
        assertEquals(0, taskStore.purgeQueue("orders-q"))
    }
}
