package com.tarashor.scheduler.worker.service

import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.worker.TaskExecutionResult
import com.tarashor.scheduler.core.model.TaskExecution
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.RunHistoryStore
import org.slf4j.LoggerFactory

interface ExecutionCompletionService {
    suspend fun complete(execution: TaskExecution, result: TaskExecutionResult)
}

class DefaultExecutionCompletionService(
    private val runHistoryStore: RunHistoryStore,
    private val taskQueue: TaskQueue
) : ExecutionCompletionService {
    private val logger = LoggerFactory.getLogger(DefaultExecutionCompletionService::class.java)

    override suspend fun complete(execution: TaskExecution, result: TaskExecutionResult) {
        if (result.success) {
            val completed = execution.copy(
                status = TaskStatus.COMPLETED,
                completedAtEpochMs = System.currentTimeMillis(),
                output = result.output,
                error = null
            )
            runHistoryStore.saveExecution(completed)
            return
        }

        val requeued = taskQueue.requeueWithBackoff(
            execution,
            result.error ?: "Execution failed"
        )
        runHistoryStore.saveExecution(requeued)

        if (requeued.status == TaskStatus.DEAD_LETTER) {
            logger.warn("Execution '${execution.executionId}' moved to DLQ")
        } else {
            logger.info("Execution '${execution.executionId}' requeued as attempt ${requeued.attempt}")
        }
    }
}
