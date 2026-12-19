package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.JobAction
import com.tarashor.scheduler.core.model.TaskInstance
import kotlinx.coroutines.delay
import org.slf4j.LoggerFactory

internal class SimulatedTaskExecutor {
    private val logger = LoggerFactory.getLogger(SimulatedTaskExecutor::class.java)

    suspend fun execute(instance: TaskInstance, action: JobAction.Simulate): TaskExecutionResult {
        logger.info("Simulating task '${instance.taskInstanceId}' for ${action.durationMs}ms")
        delay(action.durationMs)
        return if (action.shouldFail) {
            TaskExecutionResult(
                taskInstanceId = instance.taskInstanceId,
                success = false,
                error = "Simulated failure: ${action.message}"
            )
        } else {
            TaskExecutionResult(
                taskInstanceId = instance.taskInstanceId,
                success = true,
                output = "Simulated success: ${action.message}"
            )
        }
    }
}
