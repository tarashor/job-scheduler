package com.tarashor.scheduler.worker.service

import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.worker.TaskExecutionResult
import com.tarashor.scheduler.core.model.TaskInstance
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.RunHistoryStore
import org.slf4j.LoggerFactory

interface ExecutionCompletionService {
    suspend fun complete(taskInstance: TaskInstance, result: TaskExecutionResult)
}

class DefaultExecutionCompletionService(
    private val runHistoryStore: RunHistoryStore,
    private val taskQueue: TaskQueue
) : ExecutionCompletionService {
    private val logger = LoggerFactory.getLogger(DefaultExecutionCompletionService::class.java)

    override suspend fun complete(taskInstance: TaskInstance, result: TaskExecutionResult) {
        if (result.success) {
            val completed = taskInstance.copy(
                status = TaskStatus.COMPLETED,
                completedAtEpochMs = System.currentTimeMillis(),
                output = result.output,
                error = null
            )
            runHistoryStore.saveTaskInstance(completed)
            return
        }

        val requeued = taskQueue.requeueWithBackoff(
            taskInstance,
            result.error ?: "Execution failed"
        )
        runHistoryStore.saveTaskInstance(requeued)

        if (requeued.status == TaskStatus.DEAD_LETTER) {
            logger.warn("Execution '${taskInstance.executionId}' moved to DLQ")
        } else {
            logger.info("Execution '${taskInstance.executionId}' requeued as attempt ${requeued.attempt}")
        }
    }
}
