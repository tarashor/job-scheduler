package com.tarashor.scheduler.queue

import com.tarashor.scheduler.core.model.DeadLetterEntry
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskExecution

interface TaskQueue {
    suspend fun enqueue(task: TaskExecution)
    suspend fun enqueueSeriesRun(event: OutboxEvent) = enqueue(event.execution)
    suspend fun rescheduleSeriesRun(task: TaskExecution) = enqueue(task)
    suspend fun cancelSeriesRun(task: TaskExecution) = Unit
    suspend fun poll(maxWaitMs: Long = 1000L, urgentOnly: Boolean = false): TaskExecution?
    /** A claimed task is removed only after its state transition is durable. */
    suspend fun ack(task: TaskExecution): Boolean = true
    /** Requeues claims whose workers disappeared before acknowledging them. */
    suspend fun reapExpired(limit: Int = 100): Int = 0
    suspend fun requeueWithBackoff(task: TaskExecution, reason: String): TaskExecution
    suspend fun getDlqEntries(): List<DeadLetterEntry>
    suspend fun retryDlqEntry(dlqEntryId: String): TaskExecution?
    suspend fun queueSize(): Int
    suspend fun dlqSize(): Int
}
