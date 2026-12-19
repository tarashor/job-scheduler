package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.JobAction
import com.tarashor.scheduler.core.model.TaskInstance
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory

interface TaskRunner {
    suspend fun execute(instance: TaskInstance, timeoutMs: Long): TaskExecutionResult
}

class DefaultTaskRunner(mockTargetUrl: String? = null) : TaskRunner {
    private val logger = LoggerFactory.getLogger(DefaultTaskRunner::class.java)
    private val shellExecutor = ShellTaskExecutor()
    private val httpExecutor = HttpTaskExecutor(mockTargetUrl)
    private val simulatedExecutor = SimulatedTaskExecutor()

    override suspend fun execute(instance: TaskInstance, timeoutMs: Long): TaskExecutionResult {
        return try {
            withTimeout(timeoutMs) {
                when (val action = instance.action) {
                    is JobAction.Shell -> shellExecutor.execute(instance, action)
                    is JobAction.Http -> httpExecutor.execute(instance, action, timeoutMs)
                    is JobAction.Simulate -> simulatedExecutor.execute(instance, action)
                }
            }
        } catch (e: TimeoutCancellationException) {
            logger.warn("Task '${instance.taskInstanceId}' timed out after ${timeoutMs}ms")
            TaskExecutionResult(
                taskInstanceId = instance.taskInstanceId,
                success = false,
                error = "Task timed out after ${timeoutMs}ms"
            )
        } catch (e: Exception) {
            logger.error("Error executing task '${instance.taskInstanceId}'", e)
            TaskExecutionResult(
                taskInstanceId = instance.taskInstanceId,
                success = false,
                error = e.message ?: e.javaClass.simpleName
            )
        }
    }
}
