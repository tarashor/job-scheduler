package com.tarashor.scheduler.api.model

import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecution
import com.tarashor.scheduler.core.model.TaskPriority
import com.tarashor.scheduler.core.model.TaskStatus
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

internal const val DEFAULT_TASK_QUEUE = "default"
internal const val DEFAULT_TASK_MAX_ATTEMPTS = 5

@Serializable
sealed interface TaskTarget {
    @Serializable
    @SerialName("HttpRequest")
    data class HttpRequest(
        val url: String,
        val httpMethod: String = "POST",
        val body: String? = null,
        val headers: Map<String, String> = emptyMap()
    ) : TaskTarget

    @Serializable
    @SerialName("Shell")
    data class Shell(val command: String) : TaskTarget

    @Serializable
    @SerialName("Simulate")
    data class Simulate(
        val durationMs: Long = 500,
        val shouldFail: Boolean = false,
        val message: String = "Execution successful"
    ) : TaskTarget
}

private fun TaskTarget.toTaskAction(): TaskAction = when (this) {
    is TaskTarget.HttpRequest -> TaskAction.Http(url, httpMethod, body, headers)
    is TaskTarget.Shell -> TaskAction.Shell(command)
    is TaskTarget.Simulate -> TaskAction.Simulate(durationMs, shouldFail, message)
}

@Serializable
data class TaskSpec(
    val taskId: String = "",
    val queueId: String = DEFAULT_TASK_QUEUE,
    val scheduleTimeEpochMs: Long = System.currentTimeMillis(),
    val target: TaskTarget = TaskTarget.HttpRequest(url = "http://localhost:8080/api/mock/target"),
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
) {
    fun toTaskExecution(): TaskExecution = TaskExecution(
        executionId = taskId,
        queueId = queueId,
        runId = taskId,
        status = status,
        attempt = if (attempt == 0) 1 else attempt,
        maxRetries = maxAttempts,
        action = target.toTaskAction(),
        scheduledAtEpochMs = scheduledAtEpochMs,
        startedAtEpochMs = dispatchedAtEpochMs,
        completedAtEpochMs = completedAtEpochMs,
        assignedWorkerId = assignedWorkerId,
        output = responseOutput,
        error = lastError,
        triggerSource = "CLOUD_TASKS",
        priority = priority
    )
}

@Serializable
data class TaskSeriesRequest(
    val seriesId: String,
    val task: TaskSpec,
    val count: Int,
    val intervalMs: Long = 0
)

@Serializable
data class TaskSeries(val seriesId: String, val runs: List<TaskSpec>)
