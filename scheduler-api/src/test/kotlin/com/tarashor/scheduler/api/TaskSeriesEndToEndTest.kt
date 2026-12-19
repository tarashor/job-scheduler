package com.tarashor.scheduler.api

import com.tarashor.scheduler.api.model.TaskSeriesRequest
import com.tarashor.scheduler.api.model.TaskSpec
import com.tarashor.scheduler.api.model.TaskTarget
import com.tarashor.scheduler.api.service.QueueService
import com.tarashor.scheduler.api.service.TaskSeriesService
import com.tarashor.scheduler.api.storage.inMemoryApiStorage
import com.tarashor.scheduler.coordinator.SchedulerCoordinator
import com.tarashor.scheduler.coordinator.service.DefaultWorkerReconciliationService
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.worker.WorkerNode
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class TaskSeriesEndToEndTest {
    @Test
    fun `test repeated tasks run end to end`() = runBlocking {
        val storage = inMemoryApiStorage()
        val shared = storage.shared
        val taskQueue = shared.taskQueue

        val coordinator = SchedulerCoordinator(
            coordinatorId = "master-test",
            outboxStore = shared.outboxStore,
            reconciliationService = DefaultWorkerReconciliationService(shared.workerRegistry, shared.runHistoryStore, taskQueue),
            taskQueue = taskQueue,
            tickIntervalMs = 200
        )
        coordinator.start()

        val worker = WorkerNode(
            workerId = "worker-1",
            capacity = 2,
            taskQueue = taskQueue,
            workerRegistry = shared.workerRegistry,
            runHistoryStore = shared.runHistoryStore,
            heartbeatIntervalMs = 500
        )
        worker.start()

        val queueService = QueueService(storage.queueStore, storage.taskStore)
        val service = TaskSeriesService(queueService, storage.taskSeriesStore)
        val task = TaskSpec(target = TaskTarget.Simulate(durationMs = 10))
        val series = service.scheduleSeries("default", TaskSeriesRequest("end-to-end", task, 3, 50))

        kotlinx.coroutines.withTimeout(5_000) {
            while (series.runs.any { shared.runHistoryStore.getTaskInstance(it.taskId)?.status != TaskStatus.COMPLETED }) {
                delay(50)
            }
        }
        assertEquals(3, series.runs.size)

        worker.stop()
        coordinator.stop()
    }
}
