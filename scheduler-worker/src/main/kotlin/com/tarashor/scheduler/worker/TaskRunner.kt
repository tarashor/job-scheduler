package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecution
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import kotlin.time.Duration

interface TaskRunner {
    suspend fun execute(instance: TaskExecution, timeout: Duration): TaskExecutionResult
}

class DefaultTaskRunner(mockTargetUrl: String? = null) : TaskRunner {
    private val logger = LoggerFactory.getLogger(DefaultTaskRunner::class.java)
    private val shellExecutor = ShellTaskExecutor()
    private val httpExecutor = HttpTaskExecutor(mockTargetUrl)
    private val simulatedExecutor = SimulatedTaskExecutor()

    override suspend fun execute(instance: TaskExecution, timeout: Duration): TaskExecutionResult {
        return try {
            withTimeout(timeout) {
                when (val action = instance.action) {
                    is TaskAction.Shell -> shellExecutor.execute(instance, action)
                    is TaskAction.Http -> httpExecutor.execute(instance, action, timeout)
                    is TaskAction.Simulate -> simulatedExecutor.execute(instance, action)
                }
            }
        } catch (e: TimeoutCancellationException) {
            logger.warn("Task '${instance.executionId}' timed out after $timeout")
            TaskExecutionResult(
                executionId = instance.executionId,
                success = false,
                error = "Task timed out after $timeout"
            )
        } catch (e: Exception) {
            logger.error("Error executing task '${instance.executionId}'", e)
            TaskExecutionResult(
                executionId = instance.executionId,
                success = false,
                error = e.message ?: e.javaClass.simpleName
            )
        }
    }
}
