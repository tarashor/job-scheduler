package com.tarashor.scheduler.coordinator

import com.tarashor.scheduler.coordinator.service.WorkerReconciliationService
import com.tarashor.scheduler.outbox.TransactionalOutboxDispatcher
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.OutboxStore
import kotlinx.coroutines.*
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicBoolean

class SchedulerCoordinator(
    val coordinatorId: String,
    private val taskQueue: TaskQueue,
    outboxStore: OutboxStore,
    private val reconciliationService: WorkerReconciliationService,
    private val tickIntervalMs: Long = 1_000,
    private val workerHeartbeatTimeoutMs: Long = 8_000
) {
    private val logger = LoggerFactory.getLogger("Coordinator-$coordinatorId")
    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private val isRunning = AtomicBoolean(false)

    private val outboxDispatcher = TransactionalOutboxDispatcher(outboxStore, taskQueue)

    fun start() {
        if (!isRunning.compareAndSet(false, true)) return
        logger.info("Starting SchedulerCoordinator '$coordinatorId'")
        outboxDispatcher.start(pollIntervalMs = 500L)

        // In stateless active-active mode, peers cooperate to recover expired task claims.
        scope.launch {
            while (isRunning.get()) {
                try {
                    val reclaimed = taskQueue.reapExpired()
                    if (reclaimed > 0) {
                        logger.warn("Reclaimed $reclaimed expired task claim(s)")
                    }
                    reconciliationService.reapDeadWorkers(workerHeartbeatTimeoutMs)
                } catch (e: CancellationException) {
                    break
                } catch (e: Exception) {
                    logger.error("Error during coordinator tick", e)
                }
                delay(tickIntervalMs)
            }
        }
    }

    fun stop() {
        if (isRunning.compareAndSet(true, false)) {
            logger.info("Stopping Coordinator '$coordinatorId'")
            outboxDispatcher.stop()
            scope.cancel()
        }
    }
}
