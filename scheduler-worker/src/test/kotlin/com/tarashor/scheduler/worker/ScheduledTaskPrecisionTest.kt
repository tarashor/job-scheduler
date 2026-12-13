package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecutionResult
import com.tarashor.scheduler.core.model.TaskInstance
import com.tarashor.scheduler.core.model.TaskPriority
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.InMemorySchedulerStorage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ScheduledTaskPrecisionTest {

    @Test
    fun `all priorities start within two seconds of their schedule`() = runBlocking {
        val queue = InMemoryTaskQueue()
        val starts = Channel<ActionStart>(Channel.UNLIMITED)
        val worker = startRecordingWorker(queue, starts, capacity = 3)
        try {
            val firstScheduledAt = System.currentTimeMillis() + 3_000
            val expected = TaskPriority.entries.associate { priority ->
                val task = scheduledTask(priority.name, firstScheduledAt + priority.ordinal * 200, priority)
                queue.enqueue(task)
                task.executionId to task.scheduledAtEpochMs
            }

            val actual = withTimeout(8_000) { List(expected.size) { starts.receive() } }
            assertEquals(expected.keys, actual.map { it.taskId }.toSet())
            actual.forEach { start -> assertWithinWindow(start, expected.getValue(start.taskId)) }
        } finally {
            worker.stop()
        }
    }

    @Test
    fun `a later task does not block a newly scheduled task from starting on time`() = runBlocking {
        val queue = InMemoryTaskQueue()
        val firstPollFinished = CompletableDeferred<Unit>()
        val observedQueue = object : TaskQueue by queue {
            override suspend fun poll(maxWaitMs: Long, urgentOnly: Boolean): TaskInstance? {
                return queue.poll(maxWaitMs, urgentOnly).also { firstPollFinished.complete(Unit) }
            }
        }
        val starts = Channel<ActionStart>(Channel.UNLIMITED)
        queue.enqueue(scheduledTask("later", System.currentTimeMillis() + 4_800, TaskPriority.BULK))
        val worker = startRecordingWorker(observedQueue, starts, capacity = 1)
        try {
            withTimeout(3_000) { firstPollFinished.await() }
            val earlier = scheduledTask("earlier", System.currentTimeMillis() + 250, TaskPriority.URGENT)
            queue.enqueue(earlier)

            val earlierStart = withTimeout(8_000) { awaitStart(starts, earlier.executionId) }
            assertWithinWindow(earlierStart, earlier.scheduledAtEpochMs)
        } finally {
            worker.stop()
        }
    }

    private fun startRecordingWorker(queue: TaskQueue, starts: Channel<ActionStart>, capacity: Int): WorkerNode =
        WorkerNode(
            workerId = "precision-test",
            capacity = capacity,
            taskQueue = queue,
            workerRegistry = InMemorySchedulerStorage(),
            runHistoryStore = InMemorySchedulerStorage(),
            taskRunner = object : TaskRunner {
                override suspend fun execute(instance: TaskInstance, timeoutMs: Long): TaskExecutionResult {
                    starts.send(ActionStart(instance.executionId, System.currentTimeMillis()))
                    return TaskExecutionResult(taskInstanceId = instance.executionId, success = true)
                }
            }
        ).also { it.start() }

    private fun scheduledTask(id: String, scheduledAt: Long, priority: TaskPriority) = TaskInstance(
        executionId = id,
        jobId = "default",
        action = TaskAction.Simulate(durationMs = 0),
        scheduledAtEpochMs = scheduledAt,
        triggerSource = "CLOUD_TASKS",
        priority = priority
    )

    private suspend fun awaitStart(starts: Channel<ActionStart>, taskId: String): ActionStart {
        while (true) {
            val start = starts.receive()
            if (start.taskId == taskId) return start
        }
    }

    private fun assertWithinWindow(start: ActionStart, scheduledAt: Long) {
        val offsetMs = start.startedAt - scheduledAt
        assertTrue(offsetMs in -2_000L..2_000L, "Task '${start.taskId}' started ${offsetMs}ms from its scheduled time")
    }

    private data class ActionStart(val taskId: String, val startedAt: Long)
}
