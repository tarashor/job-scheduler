package com.tarashor.scheduler

import com.tarashor.scheduler.coordinator.SchedulerCoordinator
import com.tarashor.scheduler.coordinator.service.DefaultWorkerReconciliationService
import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import com.tarashor.scheduler.storage.InMemorySchedulerStorage
import com.tarashor.scheduler.storage.TASK_SERIES_EVENT
import com.tarashor.scheduler.worker.WorkerNode
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class StatelessCoordinatorTest {

    @Test
    fun `test multiple active-active stateless coordinators schedule without duplicate executions`() = runBlocking {
        val sharedStorage = InMemorySchedulerStorage()
        val sharedTaskQueue = InMemoryTaskQueue()

        // 1. Launch two peer stateless coordinator pods concurrently
        val coordPod1 = SchedulerCoordinator(
            coordinatorId = "coord-pod-1",
            outboxStore = sharedStorage,
            reconciliationService = DefaultWorkerReconciliationService(sharedStorage, sharedStorage, sharedTaskQueue),
            taskQueue = sharedTaskQueue,
            tickIntervalMs = 100
        )
        val coordPod2 = SchedulerCoordinator(
            coordinatorId = "coord-pod-2",
            outboxStore = sharedStorage,
            reconciliationService = DefaultWorkerReconciliationService(sharedStorage, sharedStorage, sharedTaskQueue),
            taskQueue = sharedTaskQueue,
            tickIntervalMs = 100
        )

        coordPod1.start()
        coordPod2.start()

        // 2. Launch a stateless worker
        val worker = WorkerNode(
            workerId = "stateless-worker-test",
            capacity = 4,
            taskQueue = sharedTaskQueue,
            workerRegistry = sharedStorage,
            runHistoryStore = sharedStorage,
            heartbeatIntervalMs = 500
        )
        worker.start()

        val task = TaskInstance(executionId = "series-run", jobId = "default", action = TaskAction.Simulate(durationMs = 10))
        sharedStorage.saveOutboxEvent(OutboxEvent(
            eventId = "test-series-event",
            aggregateType = TASK_SERIES_EVENT,
            aggregateId = task.executionId,
            jobExecution = task
        ))

        kotlinx.coroutines.withTimeout(5_000) {
            while (sharedStorage.getTaskInstance(task.executionId)?.status != TaskStatus.COMPLETED) delay(50)
        }
        assertEquals(0, sharedTaskQueue.queueSize())
        assertEquals(emptyList(), sharedStorage.fetchPendingSeriesEvents(10))

        worker.stop()
        coordPod1.stop()
        coordPod2.stop()
    }

    @Test
    fun `active coordinator publishes series after its peer stops`() = runBlocking {
        val sharedStorage = InMemorySchedulerStorage()
        val sharedTaskQueue = InMemoryTaskQueue()

        val pod1 = SchedulerCoordinator(
            coordinatorId = "pod-1",
            outboxStore = sharedStorage,
            reconciliationService = DefaultWorkerReconciliationService(sharedStorage, sharedStorage, sharedTaskQueue),
            taskQueue = sharedTaskQueue,
            tickIntervalMs = 100
        )
        val pod2 = SchedulerCoordinator(
            coordinatorId = "pod-2",
            outboxStore = sharedStorage,
            reconciliationService = DefaultWorkerReconciliationService(sharedStorage, sharedStorage, sharedTaskQueue),
            taskQueue = sharedTaskQueue,
            tickIntervalMs = 100
        )

        pod1.start()
        pod2.start()

        pod1.stop()

        val task = TaskInstance(executionId = "failover-series-run", jobId = "default", action = TaskAction.Simulate(durationMs = 10))
        sharedStorage.saveOutboxEvent(OutboxEvent(
            eventId = "failover-series-event",
            aggregateType = TASK_SERIES_EVENT,
            aggregateId = task.executionId,
            jobExecution = task
        ))

        val queued = assertNotNull(sharedTaskQueue.poll(maxWaitMs = 3_000))
        assertEquals(task.executionId, queued.executionId)

        pod2.stop()
    }
}
