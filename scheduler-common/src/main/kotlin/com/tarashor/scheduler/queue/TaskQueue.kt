package com.tarashor.scheduler.queue

import com.tarashor.scheduler.core.model.DeadLetterEntry
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskInstance
import com.tarashor.scheduler.core.model.TaskPriority
import com.tarashor.scheduler.core.model.TaskStatus
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.util.PriorityQueue
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.min
import kotlin.math.pow
import kotlin.random.Random

interface TaskQueue {
    suspend fun enqueue(task: TaskInstance)
    suspend fun enqueueSeriesRun(event: OutboxEvent) = enqueue(event.taskInstance)
    suspend fun rescheduleSeriesRun(task: TaskInstance) = enqueue(task)
    suspend fun cancelSeriesRun(task: TaskInstance) = Unit
    suspend fun poll(lookaheadMs: Long = 0L, maxWaitMs: Long = 1000L, urgentOnly: Boolean = false): TaskInstance?
    /** A claimed task is removed only after its state transition is durable. */
    suspend fun ack(task: TaskInstance): Boolean = true
    /** Requeues claims whose workers disappeared before acknowledging them. */
    suspend fun reapExpired(limit: Int = 100): Int = 0
    suspend fun requeueWithBackoff(task: TaskInstance, reason: String): TaskInstance
    suspend fun sendToDlq(task: TaskInstance, reason: String): DeadLetterEntry
    suspend fun getDlqEntries(): List<DeadLetterEntry>
    suspend fun retryDlqEntry(dlqEntryId: String): TaskInstance?
    suspend fun queueSize(): Int
    suspend fun dlqSize(): Int
}

internal class DispatchOrder {
    private val sharedPolls = AtomicInteger()

    fun next(urgentOnly: Boolean): List<TaskPriority> {
        if (urgentOnly) return listOf(TaskPriority.URGENT)
        // Most shared polls prefer urgent work. Give lower priorities a turn under sustained load.
        return when (sharedPolls.getAndIncrement() and 7) {
            3 -> listOf(TaskPriority.NORMAL, TaskPriority.URGENT, TaskPriority.BULK)
            7 -> listOf(TaskPriority.BULK, TaskPriority.NORMAL, TaskPriority.URGENT)
            else -> TaskPriority.entries
        }
    }
}

class InMemoryTaskQueue(
    val numShards: Int = 16,
    val claimLeaseMs: Long = 60_000L
) : TaskQueue {
    private val logger = LoggerFactory.getLogger(InMemoryTaskQueue::class.java)

    private class Shard {
        val mutex = Mutex()
        val readyQueues = TaskPriority.entries.associateWith {
            PriorityQueue<TaskInstance>(compareBy { it.scheduledAtEpochMs })
        }
    }

    private val shards = Array(numShards) { Shard() }
    private val roundRobinIndex = java.util.concurrent.atomic.AtomicInteger(0)
    private val dispatchOrder = DispatchOrder()
    private val dispatchedSeriesRuns = ConcurrentHashMap.newKeySet<String>()
    private val processing = ConcurrentHashMap<String, Pair<Long, TaskInstance>>()

    // Dead letter store
    private val dlq = ConcurrentHashMap<String, DeadLetterEntry>()

    private fun getShard(taskInstanceId: String): Shard {
        val shardId = (taskInstanceId.hashCode() and 0x7FFFFFFF) % numShards
        return shards[shardId]
    }

    override suspend fun enqueue(task: TaskInstance) {
        val queued = task.copy(status = TaskStatus.QUEUED)
        val shard = getShard(queued.taskInstanceId)
        shard.mutex.withLock {
            shard.readyQueues.getValue(queued.priority).add(queued)
            logger.info("Enqueued task instance '${task.taskInstanceId}' to shard for ${task.scheduledAtEpochMs} ms")
        }
    }

    override suspend fun enqueueSeriesRun(event: OutboxEvent) {
        val task = event.taskInstance
        val shard = getShard(task.taskInstanceId)
        shard.mutex.withLock {
            if (dispatchedSeriesRuns.add(task.taskInstanceId)) {
                shard.readyQueues.getValue(task.priority).add(task.copy(status = TaskStatus.QUEUED, claimToken = null))
            }
        }
    }

    override suspend fun rescheduleSeriesRun(task: TaskInstance) {
        updateSeriesRun(task, enqueue = true)
    }

    override suspend fun cancelSeriesRun(task: TaskInstance) {
        updateSeriesRun(task, enqueue = false)
    }

    private suspend fun updateSeriesRun(task: TaskInstance, enqueue: Boolean) {
        val shard = getShard(task.taskInstanceId)
        shard.mutex.withLock {
            dispatchedSeriesRuns.add(task.taskInstanceId)
            val queue = shard.readyQueues.getValue(task.priority)
            queue.removeIf { it.taskInstanceId == task.taskInstanceId }
            if (enqueue) queue.add(task.copy(status = TaskStatus.QUEUED, claimToken = null))
        }
    }

    override suspend fun poll(lookaheadMs: Long, maxWaitMs: Long, urgentOnly: Boolean): TaskInstance? {
        val deadline = System.currentTimeMillis() + maxWaitMs
        while (System.currentTimeMillis() <= deadline) {
            val now = System.currentTimeMillis()
            val threshold = now + lookaheadMs

            val startIdx = (roundRobinIndex.getAndIncrement() and 0x7FFFFFFF) % numShards
            for (priority in dispatchOrder.next(urgentOnly)) {
                for (i in 0 until numShards) {
                    val shard = shards[(startIdx + i) % numShards]
                    val taskToRun = shard.mutex.withLock {
                        val queue = shard.readyQueues.getValue(priority)
                        if ((queue.peek()?.scheduledAtEpochMs ?: Long.MAX_VALUE) <= threshold) queue.poll() else null
                    }
                    if (taskToRun != null) {
                        val claimed = taskToRun.copy(claimToken = UUID.randomUUID().toString())
                        processing[taskToRun.taskInstanceId] =
                            System.currentTimeMillis() + claimLeaseMs to claimed
                        return claimed
                    }
                }
            }

            kotlinx.coroutines.delay(min(50L, maxWaitMs))
        }
        return null
    }

    override suspend fun ack(task: TaskInstance): Boolean =
        processing[task.taskInstanceId]?.second?.claimToken == task.claimToken &&
            processing.remove(task.taskInstanceId) != null

    override suspend fun reapExpired(limit: Int): Int {
        val now = System.currentTimeMillis()
        val expired = processing.entries
            .filter { it.value.first <= now }
            .take(limit)
        for ((id, value) in expired) {
            if (processing.remove(id, value)) {
                enqueue(value.second.copy(status = TaskStatus.QUEUED, claimToken = null, scheduledAtEpochMs = now))
            }
        }
        return expired.size
    }

    override suspend fun requeueWithBackoff(task: TaskInstance, reason: String): TaskInstance {
        val nextAttempt = task.attempt + 1
        if (nextAttempt > task.maxRetries) {
            logger.warn("Task '${task.taskInstanceId}' exceeded max retries ($nextAttempt > ${task.maxRetries}). Sending to DLQ.")
            sendToDlq(task, "Exceeded max retries: $reason")
            return task.copy(status = TaskStatus.DEAD_LETTER, error = reason)
        }

        // Exponential backoff with jitter
        val baseMs = 1000L
        val maxBackoffMs = 60_000L
        val exponentialDelay = (baseMs * 2.0.pow((nextAttempt - 1).toDouble())).toLong()
        val cappedDelay = min(exponentialDelay, maxBackoffMs)
        val jitter = Random.nextLong(0, min(1000L, cappedDelay / 2 + 1))
        val totalDelay = cappedDelay + jitter

        val nextScheduledAt = System.currentTimeMillis() + totalDelay
        val retryingTask = task.copy(
            attempt = nextAttempt,
            status = TaskStatus.RETRYING,
            scheduledAtEpochMs = nextScheduledAt,
            assignedWorkerId = null,
            startedAtEpochMs = null,
            claimToken = null,
            error = reason
        )

        enqueue(retryingTask)
        logger.info("Requeued task '${task.taskInstanceId}' for attempt $nextAttempt in ${totalDelay}ms. Reason: $reason")
        return retryingTask
    }

    override suspend fun sendToDlq(task: TaskInstance, reason: String): DeadLetterEntry {
        val entry = DeadLetterEntry(
            id = UUID.randomUUID().toString(),
            taskInstance = task.copy(status = TaskStatus.DEAD_LETTER, error = reason),
            reason = reason,
            failedAtEpochMs = System.currentTimeMillis()
        )
        dlq[entry.id] = entry
        logger.error("Task '${task.taskInstanceId}' placed in DLQ. ID=${entry.id}, Reason: $reason")
        return entry
    }

    override suspend fun getDlqEntries(): List<DeadLetterEntry> {
        return dlq.values.sortedByDescending { it.failedAtEpochMs }
    }

    override suspend fun retryDlqEntry(dlqEntryId: String): TaskInstance? {
        val entry = dlq.remove(dlqEntryId) ?: return null
        val resetTask = entry.taskInstance.copy(
            status = TaskStatus.QUEUED,
            attempt = 1,
            error = null,
            claimToken = null,
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        enqueue(resetTask)
        logger.info("Re-enqueued DLQ task instance '${resetTask.taskInstanceId}' from DLQ entry '$dlqEntryId'")
        return resetTask
    }

    override suspend fun queueSize(): Int {
        var total = 0
        for (shard in shards) {
            total += shard.mutex.withLock { shard.readyQueues.values.sumOf { it.size } }
        }
        return total
    }
    override suspend fun dlqSize(): Int = dlq.size
}

typealias JobQueue = TaskQueue
typealias InMemoryJobQueue = InMemoryTaskQueue
