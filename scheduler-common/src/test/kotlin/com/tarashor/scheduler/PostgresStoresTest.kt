package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.*
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class PostgresStoresTest {

    private lateinit var dataSource: HikariDataSource
    private lateinit var jobStore: PostgresJobMetadataStore
    private lateinit var runStore: PostgresRunHistoryStore
    private lateinit var outboxStore: PostgresOutboxStore
    private lateinit var queueStore: PostgresQueueStore
    private lateinit var taskStore: PostgresTaskStore
    private val dbName = "pgtest_${UUID.randomUUID().toString().replace("-", "")}"
    private val testJdbcUrl = "jdbc:sqlite:file:$dbName?mode=memory&cache=shared"

    @BeforeEach
    fun setup() {
        dataSource = PostgresDataSourceFactory.createDataSource(testJdbcUrl)
        initializePostgresCloudTaskSchema(dataSource)
        jobStore = PostgresJobMetadataStore(dataSource)
        runStore = PostgresRunHistoryStore(dataSource)
        outboxStore = PostgresOutboxStore(dataSource)
        queueStore = PostgresQueueStore(dataSource)
        taskStore = PostgresTaskStore(dataSource)
    }

    @AfterEach
    fun teardown() {
        dataSource.close()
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
    fun `test job metadata store CRUD and conflict upsert`() {
        val job = JobSpec(
            jobId = "job-pg-1",
            name = "Test Postgres Job",
            schedule = ScheduleSpec.Cron("0 0 * * *"),
            action = JobAction.Shell("echo test")
        )

        jobStore.saveJob(job)

        val retrieved = jobStore.getJob("job-pg-1")
        assertNotNull(retrieved)
        assertEquals("Test Postgres Job", retrieved.name)
        assertEquals("0 0 * * *", (retrieved.schedule as ScheduleSpec.Cron).cronExpression)

        // Upsert test
        val updated = job.copy(name = "Updated Postgres Job")
        jobStore.saveJob(updated)

        val retrievedUpdated = jobStore.getJob("job-pg-1")
        assertNotNull(retrievedUpdated)
        assertEquals("Updated Postgres Job", retrievedUpdated.name)

        // List
        val all = jobStore.listJobs()
        assertEquals(1, all.size)

        // Delete
        val deleted = jobStore.deleteJob("job-pg-1")
        assertTrue(deleted)
        assertNull(jobStore.getJob("job-pg-1"))
    }

    @Test
    fun `test run history store and task instances`() {
        val run = JobRun(
            runId = "run-pg-1",
            jobId = "job-pg-1",
            status = JobStatus.RUNNING,
            triggeredAtEpochMs = System.currentTimeMillis()
        )
        runStore.saveRun(run)

        val fetchedRun = runStore.getRun("run-pg-1")
        assertNotNull(fetchedRun)
        assertEquals(JobStatus.RUNNING, fetchedRun.status)

        // Update run status
        val completedRun = run.copy(status = JobStatus.COMPLETED)
        runStore.saveRun(completedRun)
        assertEquals(JobStatus.COMPLETED, runStore.getRun("run-pg-1")?.status)

        // Task instance
        val task = TaskInstance(
            taskInstanceId = "ti-pg-1",
            runId = "run-pg-1",
            jobId = "job-pg-1",
            taskId = "task-1",
            status = TaskStatus.RUNNING,
            action = TaskAction.Shell("echo task"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        runStore.saveTaskInstance(task)

        val active = runStore.findActiveTaskInstances()
        assertEquals(1, active.size)
        assertEquals("ti-pg-1", active[0].taskInstanceId)

        val runTasks = runStore.getTaskInstancesForRun("run-pg-1")
        assertEquals(1, runTasks.size)
    }

    @Test
    fun `test outbox store transactional lifecycle`() {
        val task = TaskInstance(
            taskInstanceId = "ti-pg-outbox",
            runId = "run-pg-1",
            jobId = "job-pg-1",
            taskId = "task-1",
            action = TaskAction.Shell("echo task"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        val event = OutboxEvent(
            eventId = "evt-pg-1",
            aggregateId = "run-pg-1",
            taskInstance = task
        )
        outboxStore.saveOutboxEvent(event)

        val pending = outboxStore.fetchPendingOutboxEvents(10)
        assertEquals(1, pending.size)
        assertEquals("evt-pg-1", pending[0].eventId)
        assertEquals(OutboxStatus.PENDING, pending[0].status)

        val now = System.currentTimeMillis()
        outboxStore.markOutboxDispatched("evt-pg-1", now)

        val pendingAfter = outboxStore.fetchPendingOutboxEvents(10)
        assertTrue(pendingAfter.isEmpty())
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
