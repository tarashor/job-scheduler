package com.tarashor.scheduler.queue

import com.tarashor.scheduler.core.model.DeadLetterEntry
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskInstance
import com.tarashor.scheduler.core.model.TaskPriority
import java.util.concurrent.atomic.AtomicInteger

interface TaskQueue {
    suspend fun enqueue(task: TaskInstance)
    suspend fun enqueueSeriesRun(event: OutboxEvent) = enqueue(event.taskInstance)
    suspend fun rescheduleSeriesRun(task: TaskInstance) = enqueue(task)
    suspend fun cancelSeriesRun(task: TaskInstance) = Unit
    suspend fun poll(maxWaitMs: Long = 1000L, urgentOnly: Boolean = false): TaskInstance?
    /** A claimed task is removed only after its state transition is durable. */
    suspend fun ack(task: TaskInstance): Boolean = true
    /** Requeues claims whose workers disappeared before acknowledging them. */
    suspend fun reapExpired(limit: Int = 100): Int = 0
    suspend fun requeueWithBackoff(task: TaskInstance, reason: String): TaskInstance
    suspend fun getDlqEntries(): List<DeadLetterEntry>
    suspend fun retryDlqEntry(dlqEntryId: String): TaskInstance?
    suspend fun queueSize(): Int
    suspend fun dlqSize(): Int
}

internal class DispatchOrder {
    private val sharedPolls = AtomicInteger()

    fun next(urgentOnly: Boolean): List<TaskPriority> {
        if (urgentOnly) return listOf(TaskPriority.URGENT)
        // Most shared polls prefer urgent work. Give lower priorities a turn under sustained load.
        return when (sharedPolls.getAndIncrement() and 7) {
            3 -> listOf(TaskPriority.NORMAL, TaskPriority.URGENT, TaskPriority.BULK)
            7 -> listOf(TaskPriority.BULK, TaskPriority.NORMAL, TaskPriority.URGENT)
            else -> TaskPriority.entries
        }
    }
}
