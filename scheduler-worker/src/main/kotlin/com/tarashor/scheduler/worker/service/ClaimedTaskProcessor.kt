package com.tarashor.scheduler.worker.service

import com.tarashor.scheduler.core.model.TaskInstance
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.RunHistoryStore
import com.tarashor.scheduler.worker.TaskExecutionResult
import com.tarashor.scheduler.worker.TaskRunner
import org.slf4j.LoggerFactory

internal class ClaimedTaskProcessor(
    private val workerId: String,
    private val taskQueue: TaskQueue,
    private val runHistoryStore: RunHistoryStore,
    private val taskRunner: TaskRunner,
    private val completionService: ExecutionCompletionService,
    private val cloudTasksOnly: Boolean
) {
    private val logger = LoggerFactory.getLogger("Worker-$workerId")

    suspend fun process(task: TaskInstance, onStarted: (String) -> Unit) {
        if (cloudTasksOnly && task.triggerSource != "CLOUD_TASKS") {
            runHistoryStore.saveTaskInstance(task.copy(status = TaskStatus.CANCELLED, completedAtEpochMs = System.currentTimeMillis()))
            taskQueue.ack(task)
            return
        }
        val runningTask = task.copy(
            status = TaskStatus.RUNNING,
            assignedWorkerId = workerId,
            startedAtEpochMs = System.currentTimeMillis(),
            lastHeartbeatEpochMs = System.currentTimeMillis()
        )
        onStarted(runningTask.taskInstanceId)
        runHistoryStore.saveTaskInstance(runningTask)
        logger.info("Worker '$workerId' executing task '${runningTask.taskInstanceId}' (Attempt ${runningTask.attempt})")

        val result = try {
            val timeoutMs = 30_000L // Default timeout, can be customized per task
            taskRunner.execute(runningTask, timeoutMs)
        } catch (e: Exception) {
            logger.error("Unexpected exception processing task '${runningTask.taskInstanceId}'", e)
            TaskExecutionResult(
                taskInstanceId = runningTask.taskInstanceId,
                success = false,
                error = e.message ?: e.javaClass.simpleName
            )
        }

        completionService.complete(runningTask, result)
        taskQueue.ack(runningTask)
    }
}
