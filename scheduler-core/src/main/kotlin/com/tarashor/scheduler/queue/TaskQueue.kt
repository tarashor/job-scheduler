package com.tarashor.scheduler.queue

import com.tarashor.scheduler.core.model.DeadLetterEntry
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskInstance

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
