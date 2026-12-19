package com.tarashor.scheduler

import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecution
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

class ShardedTaskQueueTest {

    @Test
    fun `polling claims only due tasks across shards`() = runBlocking {
        val queue = InMemoryTaskQueue(numShards = 4)
        val now = System.currentTimeMillis()

        // Task 1: ready now
        val taskNow = TaskExecution(
            executionId = "task-now",
            runId = "run-1",
            queueId = "job-1",
            action = TaskAction.Shell("echo now"),
            scheduledAtEpochMs = now
        )

        val taskSoon = taskNow.copy(executionId = "task-soon", scheduledAtEpochMs = now + 60_000)
        val taskFar = taskNow.copy(executionId = "task-far", scheduledAtEpochMs = now + 120_000)

        queue.enqueue(taskNow)
        queue.enqueue(taskSoon)
        queue.enqueue(taskFar)
        assertEquals(3, queue.queueSize())

        val polled = assertNotNull(queue.poll(maxWaitMs = 100))
        assertEquals(taskNow.executionId, polled.executionId)
        assertNull(queue.poll(maxWaitMs = 100))
        assertEquals(2, queue.queueSize())
    }
}
