package com.tarashor.scheduler.worker

import com.tarashor.scheduler.storage.StorageBundle
import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskInstance
import com.tarashor.scheduler.core.model.TaskPriority
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import com.tarashor.scheduler.storage.InMemorySchedulerStorage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.bean.override.convention.TestBean
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration

@SpringBootTest
class WorkerApplicationTest {

    @TestBean(methodName = "com.tarashor.scheduler.storage.InMemoryStoresKt#inMemoryStorageBundle", enforceOverride = true)
    private lateinit var storageBundle: StorageBundle

    @Autowired
    private lateinit var workerNode: WorkerNode

    @Test
    fun `contextLoads and worker node bean is injected`() {
        assertNotNull(workerNode)
        assertNotNull(workerNode.workerId)
    }

    @Test
    fun `an urgent task runs while the shared slot is occupied`() = runBlocking {
        val queue = InMemoryTaskQueue()
        val bulkStarted = CompletableDeferred<Unit>()
        val secondBulkStarted = CompletableDeferred<Unit>()
        val finishBulk = CompletableDeferred<Unit>()
        val urgentRan = CompletableDeferred<Unit>()
        val worker = WorkerNode(
            workerId = "priority-test",
            capacity = 2,
            taskQueue = queue,
            workerRegistry = InMemorySchedulerStorage(),
            runHistoryStore = InMemorySchedulerStorage(),
            urgentReservedSlots = 1,
            taskRunner = object : TaskRunner {
                override suspend fun execute(instance: TaskInstance, timeout: Duration): TaskExecutionResult {
                    when (instance.priority) {
                        TaskPriority.BULK -> {
                            if (!bulkStarted.complete(Unit)) secondBulkStarted.complete(Unit)
                            finishBulk.await()
                        }
                        TaskPriority.URGENT -> urgentRan.complete(Unit)
                        TaskPriority.NORMAL -> error("Unexpected task priority")
                    }
                    return TaskExecutionResult(taskInstanceId = instance.taskInstanceId, success = true)
                }
            }
        )
        val bulk = TaskInstance(
            executionId = "bulk",
            jobId = "job",
            action = TaskAction.Shell("echo task"),
            priority = TaskPriority.BULK
        )
        queue.enqueue(bulk)
        queue.enqueue(bulk.copy(executionId = "second-bulk"))
        worker.start()
        try {
            withTimeout(3_000) { bulkStarted.await() }
            assertNull(withTimeoutOrNull(250) { secondBulkStarted.await() })
            queue.enqueue(bulk.copy(executionId = "urgent", priority = TaskPriority.URGENT))
            withTimeout(3_000) { urgentRan.await() }
            assertFalse(finishBulk.isCompleted)
        } finally {
            finishBulk.complete(Unit)
            worker.stop()
        }
    }
}
