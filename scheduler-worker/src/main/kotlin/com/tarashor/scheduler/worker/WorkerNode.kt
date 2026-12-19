package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.TaskInstance
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.RunHistoryStore
import com.tarashor.scheduler.storage.WorkerRegistry
import com.tarashor.scheduler.worker.service.ClaimedTaskProcessor
import com.tarashor.scheduler.worker.service.DefaultExecutionCompletionService
import com.tarashor.scheduler.worker.service.ExecutionCompletionService
import com.tarashor.scheduler.worker.service.WorkerHeartbeat
import kotlinx.coroutines.*
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class WorkerNode(
    val workerId: String,
    val capacity: Int = 4,
    private val taskQueue: TaskQueue,
    workerRegistry: WorkerRegistry,
    runHistoryStore: RunHistoryStore,
    taskRunner: TaskRunner = DefaultTaskRunner(),
    completionService: ExecutionCompletionService = DefaultExecutionCompletionService(runHistoryStore, taskQueue),
    private val heartbeatIntervalMs: Long = 2_000,
    private val urgentReservedSlots: Int = 0,
    cloudTasksOnly: Boolean = false
) {
    init {
        require(urgentReservedSlots == 0 || urgentReservedSlots in 1 until capacity) {
            "Urgent slots must be non-negative and leave at least one shared worker slot"
        }
    }

    private val logger = LoggerFactory.getLogger("Worker-$workerId")
    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private val isRunning = AtomicBoolean(false)
    private val currentLoad = AtomicInteger(0)
    private val activeTaskIds = ConcurrentHashMap.newKeySet<String>()
    private val heartbeat = WorkerHeartbeat(workerId, capacity, workerRegistry)
    private val taskProcessor = ClaimedTaskProcessor(
        workerId, taskQueue, runHistoryStore, taskRunner, completionService, cloudTasksOnly
    )

    fun start() {
        if (!isRunning.compareAndSet(false, true)) return
        logger.info("Worker '$workerId' starting with capacity $capacity")

        // 1. Heartbeat loop
        scope.launch {
            while (isRunning.get()) {
                try {
                    heartbeat.publish(currentLoad.get(), activeTaskIds.toSet())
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
            taskProcessor.process(task) { activeTaskIds.add(it) }
        } finally {
            activeTaskIds.remove(task.taskInstanceId)
            currentLoad.decrementAndGet()
        }
    }

    fun stop() {
        if (isRunning.compareAndSet(true, false)) {
            logger.info("Stopping worker '$workerId'")
            heartbeat.markDead()
            scope.cancel()
        }
    }
}
