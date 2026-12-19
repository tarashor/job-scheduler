package com.tarashor.scheduler.core.model

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
sealed interface TaskAction {
    @Serializable
    @SerialName("Shell")
    data class Shell(val command: String) : TaskAction

    @Serializable
    @SerialName("Http")
    data class Http(
        val url: String,
        val method: String = "GET",
        val body: String? = null,
        val headers: Map<String, String> = emptyMap()
    ) : TaskAction

    @Serializable
    @SerialName("Simulate")
    data class Simulate(
        val durationMs: Long = 500,
        val shouldFail: Boolean = false,
        val message: String = "Execution successful"
    ) : TaskAction
}

@Serializable
enum class TaskPriority { URGENT, NORMAL, BULK }

@Serializable
enum class TaskStatus {
    SCHEDULED,
    QUEUED,
    RUNNING,
    COMPLETED,
    FAILED,
    RETRYING,
    DEAD_LETTER,
    CANCELLED
}

@Serializable
data class TaskExecution(
    val executionId: String,
    val queueId: String,
    val runId: String = executionId,
    val status: TaskStatus = TaskStatus.QUEUED,
    val attempt: Int = 1,
    val maxRetries: Int = 3,
    val action: TaskAction,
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
)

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
    val execution: TaskExecution,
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
    val execution: TaskExecution,
    val status: OutboxStatus = OutboxStatus.PENDING,
    val createdAtEpochMs: Long = System.currentTimeMillis(),
    val dispatchedAtEpochMs: Long? = null
)
