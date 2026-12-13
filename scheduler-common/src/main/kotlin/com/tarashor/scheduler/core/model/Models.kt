package com.tarashor.scheduler.core.model

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonNames

@Serializable
sealed interface JobAction {
    @Serializable
    @SerialName("Shell")
    data class Shell(val command: String) : JobAction, TaskAction

    @Serializable
    @SerialName("Http")
    data class Http(
        val url: String,
        val method: String = "GET",
        val body: String? = null,
        val headers: Map<String, String> = emptyMap()
    ) : JobAction, TaskAction

    @Serializable
    @SerialName("Simulate")
    data class Simulate(
        val durationMs: Long = 500,
        val shouldFail: Boolean = false,
        val message: String = "Execution successful"
    ) : JobAction, TaskAction
}

// Alias for backwards compatibility
@Serializable
sealed interface TaskAction {
    typealias Shell = JobAction.Shell
    typealias Http = JobAction.Http
    typealias Simulate = JobAction.Simulate
}

@Serializable
enum class TaskPriority { URGENT, NORMAL, BULK }

@Serializable
enum class JobStatus {
    SCHEDULED,
    QUEUED,
    RUNNING,
    COMPLETED,
    FAILED,
    RETRYING,
    DEAD_LETTER,
    CANCELLED
}

// Alias for backwards compatibility
typealias TaskStatus = JobStatus

@Serializable
data class JobExecution(
    val executionId: String,
    val jobId: String,
    val runId: String = executionId,
    val status: JobStatus = JobStatus.QUEUED,
    val attempt: Int = 1,
    val maxRetries: Int = 3,
    val action: JobAction,
    @OptIn(ExperimentalSerializationApi::class)
    @EncodeDefault
    val scheduledAtEpochMs: Long = System.currentTimeMillis(),
    val startedAtEpochMs: Long? = null,
    val completedAtEpochMs: Long? = null,
    val assignedWorkerId: String? = null,
    val output: String? = null,
    val error: String? = null,
    val triggerSource: String = "SCHEDULED",
    val lastHeartbeatEpochMs: Long? = null,
    val claimToken: String? = null,
    val priority: TaskPriority = TaskPriority.NORMAL
) {
    // Compatibility accessors
    val taskInstanceId: String get() = executionId
    val taskId: String get() = jobId
}

// Alias for backwards compatibility
typealias TaskInstance = JobExecution

@Serializable
enum class WorkerStatus {
    HEALTHY,
    SUSPECT,
    DEAD,
    DRAINING
}

@Serializable
data class WorkerInfo(
    val workerId: String,
    val hostname: String = "localhost",
    val port: Int = 9001,
    val capacity: Int = 4,
    val currentLoad: Int = 0,
    val registeredAtEpochMs: Long = System.currentTimeMillis(),
    val lastHeartbeatEpochMs: Long = System.currentTimeMillis(),
    val status: WorkerStatus = WorkerStatus.HEALTHY,
    val activeTaskIds: Set<String> = emptySet()
)

@Serializable
data class DeadLetterEntry(
    val id: String,
    val taskInstance: JobExecution,
    val reason: String,
    val failedAtEpochMs: Long = System.currentTimeMillis()
)

@Serializable
enum class OutboxStatus {
    PENDING,
    DISPATCHED,
    FAILED
}

@Serializable
data class OutboxEvent(
    val eventId: String,
    val aggregateType: String = "JOB_EXECUTION",
    val aggregateId: String,
    @OptIn(ExperimentalSerializationApi::class)
    @JsonNames("taskInstance")
    val jobExecution: JobExecution,
    val status: OutboxStatus = OutboxStatus.PENDING,
    val createdAtEpochMs: Long = System.currentTimeMillis(),
    val dispatchedAtEpochMs: Long? = null
) {
    val taskInstance: JobExecution get() = jobExecution
}
