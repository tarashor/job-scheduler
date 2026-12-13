package com.tarashor.scheduler

import com.tarashor.scheduler.cluster.InMemoryLeaseStore
import com.tarashor.scheduler.coordinator.SchedulerCoordinator
import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import com.tarashor.scheduler.service.DefaultCloudTaskService
import com.tarashor.scheduler.storage.*
import com.tarashor.scheduler.worker.WorkerNode
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class EndToEndSchedulerTest {

    @Test
    fun `test repeated tasks run end to end`() = runBlocking {
        val storage = InMemorySchedulerStorage()
        val leaseStore = InMemoryLeaseStore()
        val taskQueue = InMemoryTaskQueue()

        val coordinator = SchedulerCoordinator(
            coordinatorId = "master-test",
            leaseStore = leaseStore,
            storage = storage,
            taskQueue = taskQueue,
            tickIntervalMs = 200
        )
        coordinator.start()

        val worker = WorkerNode(
            workerId = "worker-1",
            capacity = 2,
            taskQueue = taskQueue,
            storage = storage,
            heartbeatIntervalMs = 500,
            onTaskCompleted = { task, result ->
                coordinator.handleTaskCompletion(task, result)
            }
        )
        worker.start()

        // Wait for leader election and worker registration
        delay(1000)
        assertTrue(coordinator.isLeader())

        val service = DefaultCloudTaskService(storage, storage, storage, storage, taskQueue)
        val task = TaskSpec(target = TaskTarget.Simulate(durationMs = 10))
        val series = service.scheduleSeries("default", TaskSeriesRequest("end-to-end", task, 3, 50))

        kotlinx.coroutines.withTimeout(5_000) {
            while (series.runs.any { storage.getTaskInstance(it.taskId)?.status != TaskStatus.COMPLETED }) {
                delay(50)
            }
        }
        assertEquals(3, series.runs.size)

        worker.stop()
        coordinator.stop()
    }

    @Test
    fun `test dead worker detection and task reclamation`() = runBlocking {
        val storage = InMemorySchedulerStorage()
        val leaseStore = InMemoryLeaseStore()
        val taskQueue = InMemoryTaskQueue()

        // Register a worker with a task, then simulate it crashing by stopping heartbeats
        val deadWorkerInfo = WorkerInfo(
            workerId = "crashed-worker",
            capacity = 1,
            currentLoad = 1,
            lastHeartbeatEpochMs = System.currentTimeMillis() - 2000, // 2s ago -> expired
            status = WorkerStatus.HEALTHY
        )
        storage.upsertWorker(deadWorkerInfo)

        val stuckTask = TaskInstance(
            taskInstanceId = "run-x-task-1-1",
            runId = "run-x",
            jobId = "job-x",
            taskId = "task-1",
            status = TaskStatus.RUNNING,
            assignedWorkerId = "crashed-worker",
            action = TaskAction.Shell("sleep 10"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        storage.saveTaskInstance(stuckTask)

        val coordinator = SchedulerCoordinator(
            coordinatorId = "master-reaper",
            leaseStore = leaseStore,
            storage = storage,
            taskQueue = taskQueue,
            tickIntervalMs = 200,
            workerHeartbeatTimeoutMs = 1000 // Short heartbeat timeout for test
        )
        coordinator.start()

        // Wait for coordinator tick to reap the dead worker and reclaim its tasks
        var taskReclaimed = false
        for (i in 1..40) {
            val w = storage.getWorker("crashed-worker")
            val t = storage.getTaskInstance("run-x-task-1-1")
            if (w?.status == WorkerStatus.DEAD && t?.status == TaskStatus.RETRYING) {
                taskReclaimed = true
                break
            }
            delay(100)
        }
        assertTrue(taskReclaimed, "Worker should be marked DEAD and task should have been reclaimed to RETRYING")

        val updatedWorker = storage.getWorker("crashed-worker")
        assertNotNull(updatedWorker)
        assertEquals(WorkerStatus.DEAD, updatedWorker.status)

        val updatedTask = storage.getTaskInstance("run-x-task-1-1")
        assertNotNull(updatedTask)
        assertEquals(TaskStatus.RETRYING, updatedTask.status)

        coordinator.stop()
    }

    @Test
    fun `test Database-per-Microservice decoupled orchestration`() = runBlocking {
        // 1. API owns its isolated JobMetadataStore (job specs only)
        val apiMetadataStore = InMemoryJobMetadataStore()

        // 2. History service owns its isolated RunHistoryStore (runs and execution logs)
        val historyStore = InMemoryRunHistoryStore()

        // 3. Coordinator/Queue layer owns LeaseStore, WorkerRegistry, and TaskQueue
        val leaseStore = InMemoryLeaseStore()
        val workerRegistry = InMemoryWorkerRegistry()
        val taskQueue = InMemoryTaskQueue()

        val coordinator = SchedulerCoordinator(
            coordinatorId = "coord-decoupled",
            leaseStore = leaseStore,
            jobMetadataStore = apiMetadataStore,
            runHistoryStore = historyStore,
            workerRegistry = workerRegistry,
            taskQueue = taskQueue,
            tickIntervalMs = 200
        )
        coordinator.start()

        // 4. Worker is Stateless: only has taskQueue, workerRegistry, and historyStore (NO access to apiMetadataStore!)
        val statelessWorker = WorkerNode(
            workerId = "stateless-worker-1",
            capacity = 2,
            taskQueue = taskQueue,
            workerRegistry = workerRegistry,
            runHistoryStore = historyStore,
            heartbeatIntervalMs = 300,
            onTaskCompleted = { task, result ->
                coordinator.handleTaskCompletion(task, result)
            }
        )
        statelessWorker.start()

        delay(600)
        assertTrue(coordinator.isLeader())

        val cloudStorage = InMemorySchedulerStorage()
        val service = DefaultCloudTaskService(cloudStorage, cloudStorage, historyStore, cloudStorage, taskQueue)
        val task = service.createTask("default", TaskSpec(target = TaskTarget.Simulate(durationMs = 10)))

        kotlinx.coroutines.withTimeout(5_000) {
            while (historyStore.getTaskInstance(task.taskId)?.status != TaskStatus.COMPLETED) delay(50)
        }
        val completed = assertNotNull(historyStore.getTaskInstance(task.taskId))
        assertEquals("stateless-worker-1", completed.assignedWorkerId)

        statelessWorker.stop()
        coordinator.stop()
    }

    @Test
    fun `stored legacy jobs do not start`() = runBlocking {
        val storage = InMemorySchedulerStorage()
        val taskQueue = InMemoryTaskQueue()
        val coordinator = SchedulerCoordinator(
            coordinatorId = "retired-schedules",
            leaseStore = InMemoryLeaseStore(),
            storage = storage,
            taskQueue = taskQueue,
            tickIntervalMs = 50
        )
        storage.saveJob(JobSpec(jobId = "historic", name = "Historical batch job"))
        coordinator.start()
        try {
            delay(300)
            assertEquals(0, taskQueue.queueSize())
            assertEquals(emptyList(), storage.listRuns())
            assertNotNull(storage.getJob("historic"))
        } finally {
            coordinator.stop()
        }
    }
}
