package com.tarashor.scheduler.api.service

import com.tarashor.scheduler.api.model.TaskSpec
import com.tarashor.scheduler.api.storage.TaskStore
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.OutboxStore
import com.tarashor.scheduler.storage.RunHistoryStore
import org.slf4j.LoggerFactory
import java.util.UUID

class TaskService(
    private val queueService: QueueService,
    private val taskStore: TaskStore,
    private val runHistoryStore: RunHistoryStore,
    private val outboxStore: OutboxStore,
    private val taskQueue: TaskQueue
) {
    private val logger = LoggerFactory.getLogger(TaskService::class.java)

    suspend fun createTask(queueId: String, task: TaskSpec): TaskSpec {
        val queue = queueService.getOrCreateQueue(queueId)

        val taskId = if (task.taskId.isBlank()) UUID.randomUUID().toString() else task.taskId

        // Deduplication check: named tasks prevent duplicate execution
        val existing = taskStore.getTask(taskId)
        if (existing != null && existing.status in setOf(TaskStatus.QUEUED, TaskStatus.RUNNING, TaskStatus.SCHEDULED, TaskStatus.RETRYING)) {
            logger.warn("Deduplication: Task '$taskId' already exists in queue '${existing.queueId}' with status ${existing.status}")
            return existing
        }

        val now = System.currentTimeMillis()
        val scheduleTime = if (task.scheduleTimeEpochMs <= 0) now else task.scheduleTimeEpochMs
        val configuredMaxAttempts = if (task.maxAttempts > 0) task.maxAttempts else queue.retryConfig.maxAttempts

        val normalizedTask = task.copy(
            taskId = taskId,
            queueId = queueId,
            scheduleTimeEpochMs = scheduleTime,
            scheduledAtEpochMs = scheduleTime,
            status = TaskStatus.QUEUED,
            attempt = 1,
            maxAttempts = configuredMaxAttempts,
            createdAtEpochMs = now
        )

        taskStore.saveTask(normalizedTask)

        // Convert to TaskInstance for execution
        val execution = normalizedTask.toJobExecution()
        runHistoryStore.saveTaskInstance(execution)

        val outboxEvent = OutboxEvent(
            eventId = UUID.randomUUID().toString(),
            aggregateId = taskId,
            jobExecution = execution
        )
        outboxStore.saveOutboxEvent(outboxEvent)

        taskQueue.enqueue(execution)
        outboxStore.markOutboxDispatched(outboxEvent.eventId)

        logger.info("Created Cloud Task '$taskId' in queue '$queueId' (scheduled for $scheduleTime epoch ms, target=${task.target})")
        return normalizedTask
    }

    fun getTask(taskId: String): TaskSpec? = taskStore.getTask(taskId)

    fun listTasks(status: TaskStatus? = null, limit: Int = 100): List<TaskSpec> =
        taskStore.listTasks(status = status, limit = limit)

    suspend fun deleteTask(taskId: String): Boolean {
        val task = taskStore.getTask(taskId) ?: return false
        if (task.seriesId != null) taskQueue.cancelSeriesRun(task.toJobExecution())
        val deleted = taskStore.deleteTask(taskId)
        if (deleted) {
            val cancelled = task.copy(status = TaskStatus.CANCELLED)
            runHistoryStore.saveTaskInstance(cancelled.toJobExecution())
            logger.info("Cancelled/Deleted Cloud Task '$taskId' from queue '${task.queueId}'")
        }
        return deleted
    }

    suspend fun runTask(taskId: String): TaskSpec? {
        val task = taskStore.getTask(taskId) ?: return null
        val now = System.currentTimeMillis()
        val forced = task.copy(
            scheduleTimeEpochMs = now,
            scheduledAtEpochMs = now,
            status = TaskStatus.QUEUED,
            attempt = 1,
            dispatchedAtEpochMs = null,
            completedAtEpochMs = null,
            assignedWorkerId = null,
            responseCode = null,
            responseOutput = null,
            lastError = null
        )
        taskStore.saveTask(forced)
        val execution = forced.toJobExecution()
        runHistoryStore.saveTaskInstance(execution)
        if (forced.seriesId != null) taskQueue.rescheduleSeriesRun(execution) else taskQueue.enqueue(execution)
        logger.info("Force-run triggered for Cloud Task '$taskId' in queue '${task.queueId}' (dispatched immediately)")
        return forced
    }
}
