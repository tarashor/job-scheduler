package com.tarashor.scheduler.coordinator

import com.tarashor.scheduler.cluster.LeaderElector
import com.tarashor.scheduler.cluster.LeaseStore
import com.tarashor.scheduler.coordinator.service.WorkerReconciliationService
import com.tarashor.scheduler.outbox.TransactionalOutboxDispatcher
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.OutboxStore
import kotlinx.coroutines.*
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicBoolean

class SchedulerCoordinator(
    val coordinatorId: String,
    leaseStore: LeaseStore,
    private val taskQueue: TaskQueue,
    outboxStore: OutboxStore,
    private val reconciliationService: WorkerReconciliationService,
    private val tickIntervalMs: Long = 1_000,
    private val workerHeartbeatTimeoutMs: Long = 8_000,
    leaseDurationMs: Long = 6_000
) {
    private val logger = LoggerFactory.getLogger("Coordinator-$coordinatorId")
    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private val isRunning = AtomicBoolean(false)

    private val outboxDispatcher = TransactionalOutboxDispatcher(outboxStore, taskQueue)

    private val leaderElector = LeaderElector(
        nodeId = coordinatorId,
        leaseStore = leaseStore,
        leaseDurationMs = leaseDurationMs,
        heartbeatIntervalMs = 2_000,
        onElected = { lease ->
            logger.info("Coordinator '$coordinatorId' elected LEADER (FencingToken=${lease.fencingToken})")
        },
        onRevoked = {
            logger.warn("Coordinator '$coordinatorId' revoked from leadership")
        }
    )

    fun start() {
        if (!isRunning.compareAndSet(false, true)) return
        logger.info("Starting SchedulerCoordinator '$coordinatorId'")
        leaderElector.start()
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

    suspend fun stop() {
        if (isRunning.compareAndSet(true, false)) {
            logger.info("Stopping Coordinator '$coordinatorId'")
            leaderElector.stop()
            outboxDispatcher.stop()
            scope.cancel()
        }
    }
}
