package com.tarashor.scheduler

import com.tarashor.scheduler.core.model.TaskSpec
import com.tarashor.scheduler.core.model.WorkerInfo
import com.tarashor.scheduler.storage.CompositeSchedulerStorage
import com.tarashor.scheduler.storage.InMemoryRunHistoryStore
import com.tarashor.scheduler.storage.InMemoryWorkerRegistry
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class DatabasePerMicroserviceTest {

    @Test
    fun `composite delegates task history and worker state to their own stores`() {
        val historyStore = InMemoryRunHistoryStore()
        val workerRegistry = InMemoryWorkerRegistry()
        val composite = CompositeSchedulerStorage(historyStore, workerRegistry)
        val task = TaskSpec(taskId = "task-1").toJobExecution()
        val worker = WorkerInfo(workerId = "worker-1")

        composite.saveTaskInstance(task)
        composite.upsertWorker(worker)

        assertEquals(task, historyStore.getTaskInstance(task.taskInstanceId))
        assertEquals(worker, workerRegistry.getWorker(worker.workerId))
    }
}
