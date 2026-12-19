package com.tarashor.scheduler.api.service

import com.tarashor.scheduler.api.model.QueueSpec
import com.tarashor.scheduler.api.model.QueueState
import com.tarashor.scheduler.api.model.QueueStats
import com.tarashor.scheduler.api.storage.QueueStore
import com.tarashor.scheduler.api.storage.TaskStore
import com.tarashor.scheduler.core.model.TaskStatus
import org.slf4j.LoggerFactory

class QueueService(
    private val queueStore: QueueStore,
    private val taskStore: TaskStore
) {
    private val logger = LoggerFactory.getLogger(QueueService::class.java)

    fun createQueue(queue: QueueSpec): QueueSpec {
        queueStore.saveQueue(queue)
        logger.info("Created Cloud Tasks queue '${queue.queueId}' (rate=${queue.rateLimits.maxDispatchesPerSecond}/s, maxConcurrent=${queue.rateLimits.maxConcurrentDispatches})")
        return queue
    }

    fun getQueue(queueId: String): QueueSpec? = queueStore.getQueue(queueId)

    fun listQueues(): List<QueueSpec> {
        val queues = queueStore.listQueues()
        return if (queues.isEmpty()) {
            val defaultQueue = QueueSpec(queueId = "default")
            queueStore.saveQueue(defaultQueue)
            listOf(defaultQueue)
        } else {
            queues
        }
    }

    fun deleteQueue(queueId: String): Boolean {
        taskStore.purgeQueue(queueId)
        return queueStore.deleteQueue(queueId)
    }

    fun pauseQueue(queueId: String): QueueSpec {
        val queue = queueStore.getQueue(queueId) ?: throw IllegalArgumentException("Queue '$queueId' not found")
        val paused = queue.copy(state = QueueState.PAUSED)
        queueStore.saveQueue(paused)
        logger.info("Queue '$queueId' PAUSED")
        return paused
    }

    fun resumeQueue(queueId: String): QueueSpec {
        val queue = queueStore.getQueue(queueId) ?: throw IllegalArgumentException("Queue '$queueId' not found")
        val running = queue.copy(state = QueueState.RUNNING)
        queueStore.saveQueue(running)
        logger.info("Queue '$queueId' RESUMED")
        return running
    }

    fun purgeQueue(queueId: String): Int {
        val count = taskStore.purgeQueue(queueId)
        logger.info("Purged $count tasks from queue '$queueId'")
        return count
    }

    fun getQueueStats(queueId: String): QueueStats {
        val queue = queueStore.getQueue(queueId) ?: QueueSpec(queueId = queueId)
        val allTasks = taskStore.listTasks(queueId = queueId, limit = 1000)
        val pending = allTasks.count { it.status in setOf(TaskStatus.QUEUED, TaskStatus.SCHEDULED, TaskStatus.RETRYING) }
        val running = allTasks.count { it.status == TaskStatus.RUNNING }
        val completed = allTasks.count { it.status == TaskStatus.COMPLETED }
        val failed = allTasks.count { it.status in setOf(TaskStatus.FAILED, TaskStatus.DEAD_LETTER) }

        return QueueStats(
            queueId = queueId,
            state = queue.state,
            pendingTaskCount = pending,
            runningTaskCount = running,
            completedTaskCount = completed,
            failedTaskCount = failed,
            rateLimits = queue.rateLimits,
            retryConfig = queue.retryConfig
        )
    }

    internal fun getOrCreateQueue(queueId: String): QueueSpec = queueStore.getQueue(queueId)
        ?: QueueSpec(queueId = queueId).also(queueStore::saveQueue)
}
