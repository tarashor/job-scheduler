package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.DispatchOrder
import com.tarashor.scheduler.queue.TaskQueue
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import redis.clients.jedis.JedisPool
import java.util.UUID
import kotlin.math.min
import kotlin.math.pow
import kotlin.random.Random

internal const val READY_PAYLOADS_KEY = "scheduler:queue:payloads"
internal const val PROCESSING_PAYLOADS_KEY = "scheduler:queue:processing"
internal const val DEAD_LETTER_KEY = "scheduler:queue:dlq"

class RedisTaskQueue(private val pool: JedisPool) : TaskQueue {
    private val logger = LoggerFactory.getLogger(RedisTaskQueue::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    // Keys
    private val numShards = 16
    private val normalQueueKeys = List(numShards) { "scheduler:queue:ready:$it" }
    private val urgentQueueKeys = listOf("scheduler:queue:ready:urgent")
    private val bulkQueueKeys = listOf("scheduler:queue:ready:bulk")
    private val dispatchOrder = DispatchOrder()
    private val keyQueueProcessingDeadlines = "scheduler:queue:processing:deadlines"
    private val keyQueueProcessingTokens = "scheduler:queue:processing:tokens"
    private val keyDispatchedSeriesRuns = "scheduler:queue:series-dispatches"
    private val leaseKeys = listOf(
        READY_PAYLOADS_KEY, PROCESSING_PAYLOADS_KEY, keyQueueProcessingDeadlines, keyQueueProcessingTokens
    )
    private val claimLeaseMs = 60_000L
    private val queueRoundRobin = java.util.concurrent.atomic.AtomicInteger(0)

    private fun getShardKey(executionId: String, priority: TaskPriority): String {
        val shardId = (executionId.hashCode() and 0x7FFFFFFF) % numShards
        return when (priority) {
            TaskPriority.URGENT -> urgentQueueKeys.single()
            TaskPriority.NORMAL -> normalQueueKeys[shardId]
            TaskPriority.BULK -> bulkQueueKeys.single()
        }
    }

    override suspend fun enqueue(task: TaskExecution) = updateReadyTask(task)

    override suspend fun enqueueSeriesRun(event: OutboxEvent) = updateReadyTask(event.execution, seriesOperation = "dispatch")

    override suspend fun rescheduleSeriesRun(task: TaskExecution) = updateReadyTask(task, seriesOperation = "reschedule")

    override suspend fun cancelSeriesRun(task: TaskExecution) = updateReadyTask(task, seriesOperation = "cancel")

    private suspend fun updateReadyTask(task: TaskExecution, seriesOperation: String = ""): Unit = withContext(Dispatchers.IO) {
        val queued = task.copy(status = TaskStatus.QUEUED, claimToken = null)
        val payload = json.encodeToString(queued)
        val shardKey = getShardKey(queued.executionId, queued.priority)
        val previousShards = TaskPriority.entries.filter { it != queued.priority }
            .map { getShardKey(queued.executionId, it) }
        pool.resource.use { jedis ->
            jedis.eval(
                """
                if ARGV[4] == 'dispatch' and redis.call('HEXISTS', KEYS[3], ARGV[1]) == 1 then return 0 end
                for index = 4, #KEYS do redis.call('ZREM', KEYS[index], ARGV[1]) end
                if ARGV[4] == 'cancel' then
                    redis.call('ZREM', KEYS[2], ARGV[1])
                    redis.call('HDEL', KEYS[1], ARGV[1])
                else
                    redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
                    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
                end
                if ARGV[4] ~= '' then redis.call('HSET', KEYS[3], ARGV[1], '1') end
                return 1
                """.trimIndent(),
                listOf(READY_PAYLOADS_KEY, shardKey, keyDispatchedSeriesRuns) + previousShards,
                listOf(queued.executionId, payload, queued.scheduledAtEpochMs.toString(), seriesOperation)
            )
        }
        logger.debug("Redis: Updated ready task '${task.executionId}' on shard '$shardKey'")
    }

    override suspend fun poll(maxWaitMs: Long, urgentOnly: Boolean): TaskExecution? = withContext(Dispatchers.IO) {
        val deadline = System.currentTimeMillis() + maxWaitMs
        while (System.currentTimeMillis() <= deadline) {
            val now = System.currentTimeMillis()
            val startIdx = (queueRoundRobin.getAndIncrement() and 0x7FFFFFFF) % numShards
            val claimToken = UUID.randomUUID().toString()
            val readyKeys = dispatchOrder.next(urgentOnly).flatMap { priority ->
                when (priority) {
                    TaskPriority.URGENT -> urgentQueueKeys
                    TaskPriority.NORMAL -> List(numShards) { normalQueueKeys[(startIdx + it) % numShards] }
                    TaskPriority.BULK -> bulkQueueKeys
                }
            }

            val payload = pool.resource.use { jedis ->
                jedis.eval(
                    """
                    for index = 5, #KEYS do
                        local shard = KEYS[index]
                        local ids = redis.call('ZRANGE', shard, '-inf', ARGV[1], 'BYSCORE', 'LIMIT', 0, 1)
                        if #ids > 0 then
                            local id = ids[1]
                            local payload = redis.call('HGET', KEYS[1], id)
                            redis.call('ZREM', shard, id)
                            if payload then
                                redis.call('HSET', KEYS[2], id, payload)
                                redis.call('ZADD', KEYS[3], ARGV[2], id)
                                redis.call('HSET', KEYS[4], id, ARGV[3])
                                redis.call('HDEL', KEYS[1], id)
                                return payload
                            end
                        end
                    end
                    return nil
                    """.trimIndent(),
                    leaseKeys + readyKeys,
                    listOf(now.toString(), (now + claimLeaseMs).toString(), claimToken)
                ) as? String
            }
            if (payload != null) {
                return@withContext json.decodeFromString<TaskExecution>(payload).copy(claimToken = claimToken)
            }
            kotlinx.coroutines.delay(min(100L, maxWaitMs))
        }
        return@withContext null
    }

    override suspend fun ack(task: TaskExecution): Boolean = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            val removed = jedis.eval(
                """
                if redis.call('HGET', KEYS[3], ARGV[1]) ~= ARGV[2] then return 0 end
                if redis.call('ZREM', KEYS[2], ARGV[1]) == 1 then
                    redis.call('HDEL', KEYS[1], ARGV[1])
                    redis.call('HDEL', KEYS[3], ARGV[1])
                    return 1
                end
                return 0
                """.trimIndent(),
                listOf(PROCESSING_PAYLOADS_KEY, keyQueueProcessingDeadlines, keyQueueProcessingTokens),
                listOf(task.executionId, task.claimToken ?: "")
            )
            removed == 1L
        }
    }

    override suspend fun reapExpired(limit: Int): Int = withContext(Dispatchers.IO) {
        var reclaimed = 0
        pool.resource.use { jedis ->
            val now = System.currentTimeMillis().toDouble()
            val ids = jedis.zrangeByScore(keyQueueProcessingDeadlines, 0.0, now, 0, limit)
            for (id in ids) {
                val removed = jedis.zrem(keyQueueProcessingDeadlines, id)
                if (removed == 1L) {
                    val payload = jedis.hget(PROCESSING_PAYLOADS_KEY, id)
                    jedis.hdel(PROCESSING_PAYLOADS_KEY, id)
                    jedis.hdel(keyQueueProcessingTokens, id)
                    if (payload != null) {
                        val task = json.decodeFromString<TaskExecution>(payload)
                        enqueue(task.copy(status = TaskStatus.QUEUED, claimToken = null, scheduledAtEpochMs = System.currentTimeMillis()))
                        reclaimed++
                    }
                }
            }
        }
        reclaimed
    }

    override suspend fun requeueWithBackoff(task: TaskExecution, reason: String): TaskExecution = withContext(Dispatchers.IO) {
        val nextAttempt = task.attempt + 1
        if (nextAttempt > task.maxRetries) {
            logger.warn("Task '${task.executionId}' exceeded max retries. Moving to Redis DLQ.")
            sendToDlq(task, "Exceeded max retries: $reason")
            return@withContext task.copy(status = TaskStatus.DEAD_LETTER, error = reason)
        }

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
        return@withContext retryingTask
    }

    private suspend fun sendToDlq(task: TaskExecution, reason: String): Unit = withContext(Dispatchers.IO) {
        val entry = DeadLetterEntry(
            id = UUID.randomUUID().toString(),
            execution = task.copy(status = TaskStatus.DEAD_LETTER, error = reason),
            reason = reason,
            failedAtEpochMs = System.currentTimeMillis()
        )
        pool.resource.use { jedis ->
            jedis.hset(DEAD_LETTER_KEY, entry.id, json.encodeToString(entry))
        }
    }

    override suspend fun getDlqEntries(): List<DeadLetterEntry> = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.hgetAll(DEAD_LETTER_KEY).values.map { json.decodeFromString<DeadLetterEntry>(it) }
                .sortedByDescending { it.failedAtEpochMs }
        }
    }

    override suspend fun retryDlqEntry(dlqEntryId: String): TaskExecution? = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            val raw = jedis.hget(DEAD_LETTER_KEY, dlqEntryId) ?: return@withContext null
            jedis.hdel(DEAD_LETTER_KEY, dlqEntryId)
            val entry = json.decodeFromString<DeadLetterEntry>(raw)
            val resetTask = entry.execution.copy(
                status = TaskStatus.QUEUED,
                attempt = 1,
                error = null,
                claimToken = null,
                scheduledAtEpochMs = System.currentTimeMillis()
            )
            enqueue(resetTask)
            return@withContext resetTask
        }
    }

    override suspend fun queueSize(): Int = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            (normalQueueKeys + urgentQueueKeys + bulkQueueKeys).sumOf { jedis.zcard(it) }.toInt()
        }
    }

    override suspend fun dlqSize(): Int = withContext(Dispatchers.IO) {
        pool.resource.use { it.hlen(DEAD_LETTER_KEY).toInt() }
    }
}
