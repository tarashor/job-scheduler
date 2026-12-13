package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.service.DefaultExecutionCompletionService
import com.tarashor.scheduler.service.ExecutionCompletionService
import com.tarashor.scheduler.storage.RunHistoryStore
import com.tarashor.scheduler.storage.SchedulerStorage
import com.tarashor.scheduler.storage.WorkerRegistry
import kotlinx.coroutines.*
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class WorkerNode(
    val workerId: String,
    val capacity: Int = 4,
    private val taskQueue: TaskQueue,
    private val workerRegistry: WorkerRegistry,
    private val runHistoryStore: RunHistoryStore? = null,
    private val taskRunner: TaskRunner = DefaultTaskRunner(),
    private val completionService: ExecutionCompletionService? = null,
    private val heartbeatIntervalMs: Long = 2_000,
    private val onTaskCompleted: (suspend (TaskInstance, TaskExecutionResult) -> Unit)? = null,
    private val urgentReservedSlots: Int = 0,
    private val cloudTasksOnly: Boolean = false
) {
    init {
        require(urgentReservedSlots == 0 || urgentReservedSlots in 1 until capacity) {
            "Urgent slots must be non-negative and leave at least one shared worker slot"
        }
    }

    // Backward-compatible constructor for monolithic/composite storage
    constructor(
        workerId: String,
        capacity: Int = 4,
        taskQueue: TaskQueue,
        storage: SchedulerStorage,
        taskRunner: TaskRunner = DefaultTaskRunner(),
        heartbeatIntervalMs: Long = 2_000,
        onTaskCompleted: (suspend (TaskInstance, TaskExecutionResult) -> Unit)? = null
    ) : this(
        workerId = workerId,
        capacity = capacity,
        taskQueue = taskQueue,
        workerRegistry = storage,
        runHistoryStore = storage,
        taskRunner = taskRunner,
        heartbeatIntervalMs = heartbeatIntervalMs,
        onTaskCompleted = onTaskCompleted
    )
    private val logger = LoggerFactory.getLogger("Worker-$workerId")
    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private val isRunning = AtomicBoolean(false)
    private val currentLoad = AtomicInteger(0)
    private val activeTasks = ConcurrentHashMap<String, TaskInstance>()
    private val effectiveCompletionService: ExecutionCompletionService? =
        runHistoryStore?.let {
            // A supplied callback is the legacy remote/coordinator completion
            // path. Do not also apply the local transition or failures would be
            // retried twice. In standalone workers, use the shared local service.
            completionService ?: if (onTaskCompleted == null) {
                DefaultExecutionCompletionService(it, taskQueue)
            } else {
                null
            }
        }

    fun start() {
        if (!isRunning.compareAndSet(false, true)) return
        logger.info("Worker '$workerId' starting with capacity $capacity")

        // 1. Heartbeat loop
        scope.launch {
            while (isRunning.get()) {
                try {
                    sendHeartbeat()
                } catch (e: CancellationException) {
                    break
                } catch (e: Exception) {
                    logger.error("Heartbeat error in worker '$workerId'", e)
                }
                delay(heartbeatIntervalMs)
            }
        }

        // 2. Worker execution loops up to capacity
        for (slot in 1..capacity) {
            scope.launch {
                workerLoop(slot)
            }
        }
    }

    private fun sendHeartbeat() {
        val info = WorkerInfo(
            workerId = workerId,
            capacity = capacity,
            currentLoad = currentLoad.get(),
            lastHeartbeatEpochMs = System.currentTimeMillis(),
            status = WorkerStatus.HEALTHY,
            activeTaskIds = activeTasks.keys.toSet()
        )
        workerRegistry.upsertWorker(info)
    }

    private suspend fun workerLoop(slot: Int) {
        val urgentOnly = slot <= urgentReservedSlots
        while (isRunning.get()) {
            try {
                val task = taskQueue.poll(maxWaitMs = 1000, urgentOnly = urgentOnly) ?: continue
                processTask(task)
            } catch (e: CancellationException) {
                break
            } catch (e: Exception) {
                logger.error("Worker slot $slot encountered error", e)
                delay(500)
            }
        }
    }

    private suspend fun processTask(task: TaskInstance) {
        currentLoad.incrementAndGet()
        try {
            executeTask(task)
        } finally {
            activeTasks.remove(task.taskInstanceId)
            currentLoad.decrementAndGet()
        }
    }

    private suspend fun executeTask(task: TaskInstance) {
        if (cloudTasksOnly && task.triggerSource != "CLOUD_TASKS") {
            runHistoryStore?.saveTaskInstance(task.copy(status = TaskStatus.CANCELLED, completedAtEpochMs = System.currentTimeMillis()))
            taskQueue.ack(task)
            return
        }
        val runningTask = task.copy(
            status = TaskStatus.RUNNING,
            assignedWorkerId = workerId,
            startedAtEpochMs = System.currentTimeMillis(),
            lastHeartbeatEpochMs = System.currentTimeMillis()
        )
        activeTasks[runningTask.taskInstanceId] = runningTask
        runHistoryStore?.saveTaskInstance(runningTask)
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

        // State transitions and retry policy have one owner. In a standalone
        // worker this is the shared local service; when a coordinator callback
        // is supplied, that callback is the owner instead.
        if (effectiveCompletionService != null) {
            effectiveCompletionService.complete(runningTask, result)
        } else {
            onTaskCompleted?.invoke(runningTask, result)
        }
        taskQueue.ack(runningTask)
    }

    fun stop() {
        if (isRunning.compareAndSet(true, false)) {
            logger.info("Stopping worker '$workerId'")
            val deadInfo = WorkerInfo(
                workerId = workerId,
                capacity = capacity,
                currentLoad = 0,
                lastHeartbeatEpochMs = System.currentTimeMillis(),
                status = WorkerStatus.DEAD,
                activeTaskIds = emptySet()
            )
            workerRegistry.upsertWorker(deadInfo)
            scope.cancel()
        }
    }
}
