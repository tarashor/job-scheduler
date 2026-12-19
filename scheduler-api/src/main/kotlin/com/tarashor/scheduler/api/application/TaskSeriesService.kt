package com.tarashor.scheduler.api.application

import com.tarashor.scheduler.api.domain.DEFAULT_TASK_MAX_ATTEMPTS
import com.tarashor.scheduler.api.domain.DEFAULT_TASK_QUEUE
import com.tarashor.scheduler.api.domain.TaskSeries
import com.tarashor.scheduler.api.domain.TaskSpec
import com.tarashor.scheduler.api.application.port.TaskSeriesRun
import com.tarashor.scheduler.api.application.port.TaskSeriesStore
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.storage.TASK_SERIES_EVENT

data class ScheduleTaskSeriesCommand(
    val seriesId: String,
    val task: TaskSpec,
    val count: Int,
    val intervalMs: Long = 0
)

class TaskSeriesService(
    private val taskSeriesStore: TaskSeriesStore
) {
    suspend fun scheduleSeries(request: ScheduleTaskSeriesCommand): TaskSeries {
        require(request.seriesId.matches(Regex("[A-Za-z0-9_-]{1,64}"))) { "Invalid series ID" }
        require(request.count in 1..100) { "Number of runs must be between 1 and 100" }
        require(request.intervalMs >= 0 && (request.count == 1 || request.intervalMs > 0)) { "Repeat interval must be positive" }

        val now = System.currentTimeMillis()
        val firstRun = request.task.scheduleTimeEpochMs.takeIf { it > 0 } ?: now
        val lastRun = try {
            Math.addExact(firstRun, Math.multiplyExact((request.count - 1).toLong(), request.intervalMs))
        } catch (_: ArithmeticException) {
            throw IllegalArgumentException("Repeat schedule exceeds the supported date range")
        }
        require(lastRun <= 8_640_000_000_000_000L) { "Repeat schedule exceeds the supported date range" }
        val prefix = listOf(request.task.taskId.trim(), request.seriesId).filter { it.isNotEmpty() }.joinToString("-")
        require(prefix.length + 4 <= 255) { "Choose a shorter task ID" }

        val runs = List(request.count) { index ->
            val scheduledAt = firstRun + index * request.intervalMs
            val task = request.task.copy(
                taskId = "$prefix-${index + 1}",
                queueId = DEFAULT_TASK_QUEUE,
                scheduleTimeEpochMs = scheduledAt,
                scheduledAtEpochMs = scheduledAt,
                status = TaskStatus.QUEUED,
                attempt = 1,
                maxAttempts = request.task.maxAttempts.takeIf { it > 0 } ?: DEFAULT_TASK_MAX_ATTEMPTS,
                createdAtEpochMs = now,
                dispatchedAtEpochMs = null,
                completedAtEpochMs = null,
                assignedWorkerId = null,
                responseCode = null,
                responseOutput = null,
                lastError = null,
                seriesId = request.seriesId
            )
            val execution = task.toTaskExecution()
            val event = OutboxEvent(
                eventId = "task-series:${request.seriesId}:${index + 1}",
                aggregateType = TASK_SERIES_EVENT,
                aggregateId = execution.executionId,
                execution = execution
            )
            TaskSeriesRun(task, event)
        }
        return taskSeriesStore.saveSeries(request.seriesId, runs)
    }
}
