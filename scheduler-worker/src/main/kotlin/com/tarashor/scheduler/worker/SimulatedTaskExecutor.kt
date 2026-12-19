package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecution
import kotlinx.coroutines.delay
import org.slf4j.LoggerFactory

internal class SimulatedTaskExecutor {
    private val logger = LoggerFactory.getLogger(SimulatedTaskExecutor::class.java)

    suspend fun execute(instance: TaskExecution, action: TaskAction.Simulate): TaskExecutionResult {
        logger.info("Simulating task '${instance.executionId}' for ${action.durationMs}ms")
        delay(action.durationMs)
        return if (action.shouldFail) {
            TaskExecutionResult(
                executionId = instance.executionId,
                success = false,
                error = "Simulated failure: ${action.message}"
            )
        } else {
            TaskExecutionResult(
                executionId = instance.executionId,
                success = true,
                output = "Simulated success: ${action.message}"
            )
        }
    }
}
