package com.tarashor.scheduler.api.adapter.serialization

import com.tarashor.scheduler.api.domain.DEFAULT_TASK_MAX_ATTEMPTS
import com.tarashor.scheduler.api.domain.DEFAULT_TASK_QUEUE
import com.tarashor.scheduler.api.domain.DEFAULT_TASK_TARGET_URL
import com.tarashor.scheduler.api.domain.TaskSeries
import com.tarashor.scheduler.api.domain.TaskSpec
import com.tarashor.scheduler.api.domain.TaskTarget
import com.tarashor.scheduler.core.model.TaskPriority
import com.tarashor.scheduler.core.model.TaskStatus
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
sealed interface TaskTargetData {
    @Serializable
    @SerialName("HttpRequest")
    data class HttpRequest(
        val url: String,
        val httpMethod: String = "POST",
        val body: String? = null,
        val headers: Map<String, String> = emptyMap()
    ) : TaskTargetData

    @Serializable
    @SerialName("Shell")
    data class Shell(val command: String) : TaskTargetData

    @Serializable
    @SerialName("Simulate")
    data class Simulate(
        val durationMs: Long = 500,
        val shouldFail: Boolean = false,
        val message: String = "Execution successful"
    ) : TaskTargetData
}

@Serializable
data class TaskData(
    val taskId: String = "",
    val queueId: String = DEFAULT_TASK_QUEUE,
    val scheduleTimeEpochMs: Long = System.currentTimeMillis(),
    val target: TaskTargetData = TaskTargetData.HttpRequest(url = DEFAULT_TASK_TARGET_URL),
    val status: TaskStatus = TaskStatus.QUEUED,
    val attempt: Int = 0,
    val maxAttempts: Int = DEFAULT_TASK_MAX_ATTEMPTS,
    val createdAtEpochMs: Long = System.currentTimeMillis(),
    val scheduledAtEpochMs: Long = scheduleTimeEpochMs,
    val dispatchedAtEpochMs: Long? = null,
    val completedAtEpochMs: Long? = null,
    val assignedWorkerId: String? = null,
    val responseCode: Int? = null,
    val responseOutput: String? = null,
    val lastError: String? = null,
    val priority: TaskPriority = TaskPriority.NORMAL,
    val seriesId: String? = null
)

@Serializable
data class TaskSeriesData(val seriesId: String, val runs: List<TaskData>)

internal fun TaskSeriesData.toDomain(): TaskSeries = TaskSeries(seriesId, runs.map(TaskData::toDomain))

internal fun TaskSeries.toData(): TaskSeriesData = TaskSeriesData(seriesId, runs.map(TaskSpec::toData))

internal fun TaskData.toDomain(): TaskSpec = TaskSpec(
    taskId = taskId,
    queueId = queueId,
    scheduleTimeEpochMs = scheduleTimeEpochMs,
    target = target.toDomain(),
    status = status,
    attempt = attempt,
    maxAttempts = maxAttempts,
    createdAtEpochMs = createdAtEpochMs,
    scheduledAtEpochMs = scheduledAtEpochMs,
    dispatchedAtEpochMs = dispatchedAtEpochMs,
    completedAtEpochMs = completedAtEpochMs,
    assignedWorkerId = assignedWorkerId,
    responseCode = responseCode,
    responseOutput = responseOutput,
    lastError = lastError,
    priority = priority,
    seriesId = seriesId
)

internal fun TaskSpec.toData(): TaskData = TaskData(
    taskId = taskId,
    queueId = queueId,
    scheduleTimeEpochMs = scheduleTimeEpochMs,
    target = target.toData(),
    status = status,
    attempt = attempt,
    maxAttempts = maxAttempts,
    createdAtEpochMs = createdAtEpochMs,
    scheduledAtEpochMs = scheduledAtEpochMs,
    dispatchedAtEpochMs = dispatchedAtEpochMs,
    completedAtEpochMs = completedAtEpochMs,
    assignedWorkerId = assignedWorkerId,
    responseCode = responseCode,
    responseOutput = responseOutput,
    lastError = lastError,
    priority = priority,
    seriesId = seriesId
)

private fun TaskTargetData.toDomain(): TaskTarget = when (this) {
    is TaskTargetData.HttpRequest -> TaskTarget.HttpRequest(url, httpMethod, body, headers)
    is TaskTargetData.Shell -> TaskTarget.Shell(command)
    is TaskTargetData.Simulate -> TaskTarget.Simulate(durationMs, shouldFail, message)
}

private fun TaskTarget.toData(): TaskTargetData = when (this) {
    is TaskTarget.HttpRequest -> TaskTargetData.HttpRequest(url, httpMethod, body, headers)
    is TaskTarget.Shell -> TaskTargetData.Shell(command)
    is TaskTarget.Simulate -> TaskTargetData.Simulate(durationMs, shouldFail, message)
}
