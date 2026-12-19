package com.tarashor.scheduler.worker.service

import com.tarashor.scheduler.core.model.WorkerInfo
import com.tarashor.scheduler.core.model.WorkerStatus
import com.tarashor.scheduler.storage.WorkerRegistry

internal class WorkerHeartbeat(
    private val workerId: String,
    private val capacity: Int,
    private val workerRegistry: WorkerRegistry
) {
    fun publish(currentLoad: Int, activeTaskIds: Set<String>) =
        publishStatus(WorkerStatus.HEALTHY, currentLoad, activeTaskIds)

    fun markDead() = publishStatus(WorkerStatus.DEAD, 0, emptySet())

    private fun publishStatus(status: WorkerStatus, currentLoad: Int, activeTaskIds: Set<String>) {
        workerRegistry.upsertWorker(
            WorkerInfo(
                workerId = workerId,
                capacity = capacity,
                currentLoad = currentLoad,
                lastHeartbeatEpochMs = System.currentTimeMillis(),
                status = status,
                activeTaskIds = activeTaskIds
            )
        )
    }
}
