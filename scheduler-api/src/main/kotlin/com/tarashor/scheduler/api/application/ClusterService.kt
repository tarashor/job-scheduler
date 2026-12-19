package com.tarashor.scheduler.api.application

import com.tarashor.scheduler.core.model.DeadLetterEntry
import com.tarashor.scheduler.core.model.TaskExecution
import com.tarashor.scheduler.core.model.WorkerInfo
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.RunHistoryStore
import com.tarashor.scheduler.storage.WorkerRegistry

data class ClusterHealth(val queueSize: Int, val dlqSize: Int)

class ClusterService(
    private val workerRegistry: WorkerRegistry,
    private val runHistoryStore: RunHistoryStore,
    private val taskQueue: TaskQueue
) {
    suspend fun health(): ClusterHealth = ClusterHealth(taskQueue.queueSize(), taskQueue.dlqSize())

    fun listWorkers(): List<WorkerInfo> = workerRegistry.listWorkers()

    suspend fun listDeadLetters(): List<DeadLetterEntry> = taskQueue.getDlqEntries()

    suspend fun retryDeadLetter(id: String): TaskExecution? {
        val retried = taskQueue.retryDlqEntry(id) ?: return null
        runHistoryStore.saveExecution(retried)
        return retried
    }
}
