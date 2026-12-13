package com.tarashor.scheduler.coordinator

import com.tarashor.scheduler.coordinator.service.DefaultWorkerReconciliationService
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.*
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.util.UUID

@Configuration
class CoordinatorConfig {

    @Bean
    fun storageBundle(): StorageBundle = StorageFactory.createFromEnv("CoordinatorPostgresPool", 10).shared

    @Bean
    fun runHistoryStore(storageBundle: StorageBundle): RunHistoryStore = storageBundle.runHistoryStore

    @Bean
    fun workerRegistry(storageBundle: StorageBundle): WorkerRegistry = storageBundle.workerRegistry

    @Bean
    fun taskQueue(storageBundle: StorageBundle): TaskQueue = storageBundle.taskQueue

    @Bean
    fun schedulerCoordinator(
        storageBundle: StorageBundle,
        @Value("\${COORDINATOR_ID:}") envCoordinatorId: String,
        runHistoryStore: RunHistoryStore,
        workerRegistry: WorkerRegistry,
        taskQueue: TaskQueue
    ): SchedulerCoordinator {
        val coordinatorId = if (envCoordinatorId.isNotBlank()) {
            envCoordinatorId
        } else {
            System.getenv("COORDINATOR_ID") ?: "coordinator-${UUID.randomUUID().toString().substring(0, 6)}"
        }
        return SchedulerCoordinator(
            coordinatorId = coordinatorId,
            taskQueue = taskQueue,
            outboxStore = storageBundle.outboxStore,
            reconciliationService = DefaultWorkerReconciliationService(workerRegistry, runHistoryStore, taskQueue)
        )
    }
}
