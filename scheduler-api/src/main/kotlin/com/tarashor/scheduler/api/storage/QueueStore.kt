package com.tarashor.scheduler.api.storage

import com.tarashor.scheduler.api.model.QueueSpec

/**
 * Domain Port for persisting and configuring Cloud Tasks Queues.
 */
interface QueueStore {
    fun saveQueue(queue: QueueSpec)
    fun getQueue(queueId: String): QueueSpec?
    fun listQueues(): List<QueueSpec>
    fun deleteQueue(queueId: String): Boolean
}
