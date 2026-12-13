package com.tarashor.scheduler

import com.tarashor.scheduler.cluster.InMemoryLeaseStore
import com.tarashor.scheduler.coordinator.SchedulerCoordinator
import com.tarashor.scheduler.coordinator.service.DefaultWorkerReconciliationService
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
            outboxStore = storage,
            reconciliationService = DefaultWorkerReconciliationService(storage, storage, taskQueue),
            taskQueue = taskQueue,
            tickIntervalMs = 200
        )
        coordinator.start()

        val worker = WorkerNode(
            workerId = "worker-1",
            capacity = 2,
            taskQueue = taskQueue,
            workerRegistry = storage,
            runHistoryStore = storage,
            heartbeatIntervalMs = 500
        )
        worker.start()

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
            executionId = "run-x-task-1-1",
            runId = "run-x",
            jobId = "job-x",
            status = TaskStatus.RUNNING,
            assignedWorkerId = "crashed-worker",
            action = TaskAction.Shell("sleep 10"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        storage.saveTaskInstance(stuckTask)

        val coordinator = SchedulerCoordinator(
            coordinatorId = "master-reaper",
            leaseStore = leaseStore,
            outboxStore = storage,
            reconciliationService = DefaultWorkerReconciliationService(storage, storage, taskQueue),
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
        val historyStore = InMemoryRunHistoryStore()

        val leaseStore = InMemoryLeaseStore()
        val workerRegistry = InMemoryWorkerRegistry()
        val taskQueue = InMemoryTaskQueue()

        val coordinator = SchedulerCoordinator(
            coordinatorId = "coord-decoupled",
            leaseStore = leaseStore,
            outboxStore = InMemoryOutboxStore(),
            reconciliationService = DefaultWorkerReconciliationService(workerRegistry, historyStore, taskQueue),
            taskQueue = taskQueue,
            tickIntervalMs = 200
        )
        coordinator.start()

        val statelessWorker = WorkerNode(
            workerId = "stateless-worker-1",
            capacity = 2,
            taskQueue = taskQueue,
            workerRegistry = workerRegistry,
            runHistoryStore = historyStore,
            heartbeatIntervalMs = 300
        )
        statelessWorker.start()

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
}
