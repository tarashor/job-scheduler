package com.tarashor.scheduler.storage

import com.tarashor.scheduler.cluster.LeaseStore
import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.DispatchOrder
import com.tarashor.scheduler.queue.TaskQueue
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import redis.clients.jedis.JedisPool
import redis.clients.jedis.params.SetParams
import java.util.UUID
import kotlin.math.min
import kotlin.math.pow
import kotlin.random.Random

class RedisStorage(private val pool: JedisPool) : SchedulerStorage, LeaseStore, TaskQueue {
    private val logger = LoggerFactory.getLogger(RedisStorage::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    // Keys
    private val keyLeaderLease = "scheduler:lease:leader"
    private val keyFencingSeq = "scheduler:lease:fencing_seq"
    private val keyJobs = "scheduler:jobs"
    private val keyRuns = "scheduler:runs"
    private val keyTaskInstances = "scheduler:instances"
    private val keyWorkers = "scheduler:workers"
    private val numShards = 16
    private val normalQueueKeys = List(numShards) { "scheduler:queue:ready:$it" }
    private val urgentQueueKeys = listOf("scheduler:queue:ready:urgent")
    private val bulkQueueKeys = listOf("scheduler:queue:ready:bulk")
    private val dispatchOrder = DispatchOrder()
    private val keyQueuePayloads = "scheduler:queue:payloads"
    private val keyQueueProcessing = "scheduler:queue:processing"
    private val keyQueueProcessingDeadlines = "scheduler:queue:processing:deadlines"
    private val keyQueueProcessingTokens = "scheduler:queue:processing:tokens"
    private val keyDispatchedSeriesRuns = "scheduler:queue:series-dispatches"
    private val leaseKeys = listOf(
        keyQueuePayloads, keyQueueProcessing, keyQueueProcessingDeadlines, keyQueueProcessingTokens
    )
    private val claimLeaseMs = 60_000L
    private val queueRoundRobin = java.util.concurrent.atomic.AtomicInteger(0)
    private val keyDlq = "scheduler:queue:dlq"
    private val keyOutbox = "scheduler:outbox"

    private fun getShardKey(taskInstanceId: String, priority: TaskPriority): String {
        val shardId = (taskInstanceId.hashCode() and 0x7FFFFFFF) % numShards
        return when (priority) {
            TaskPriority.URGENT -> urgentQueueKeys.single()
            TaskPriority.NORMAL -> normalQueueKeys[shardId]
            TaskPriority.BULK -> bulkQueueKeys.single()
        }
    }

    // --- LEASE STORE (Leader Election) ---
    override fun getCurrentLease(): LeaderLease? {
        pool.resource.use { jedis ->
            val data = jedis.get(keyLeaderLease) ?: return null
            return json.decodeFromString<LeaderLease>(data)
        }
    }

    override fun tryAcquire(nodeId: String, durationMs: Long): LeaderLease? {
        pool.resource.use { jedis ->
            val token = jedis.incr(keyFencingSeq)
            val now = System.currentTimeMillis()
            val lease = LeaderLease(
                leaderId = nodeId,
                fencingToken = token,
                acquiredAtEpochMs = now,
                expiresAtEpochMs = now + durationMs
            )
            val payload = json.encodeToString(lease)
            val params = redis.clients.jedis.params.SetParams().nx().px(durationMs)
            val res = jedis.set(keyLeaderLease, payload, params)
            return if (res == "OK") lease else null
        }
    }

    override fun tryRenew(nodeId: String, fencingToken: Long, durationMs: Long): LeaderLease? {
        pool.resource.use { jedis ->
            val current = getCurrentLease()
            if (current != null && current.leaderId == nodeId && current.fencingToken == fencingToken) {
                val now = System.currentTimeMillis()
                val renewed = current.copy(expiresAtEpochMs = now + durationMs)
                val params = redis.clients.jedis.params.SetParams().xx().px(durationMs)
                val res = jedis.set(keyLeaderLease, json.encodeToString(renewed), params)
                return if (res == "OK") renewed else null
            }
            return null
        }
    }

    override fun release(nodeId: String, fencingToken: Long): Boolean {
        pool.resource.use { jedis ->
            val current = getCurrentLease()
            if (current != null && current.leaderId == nodeId && current.fencingToken == fencingToken) {
                jedis.del(keyLeaderLease)
                return true
            }
            return false
        }
    }

    override fun tryAcquireLock(key: String, durationMs: Long): Boolean {
        return pool.resource.use { jedis ->
            val params = redis.clients.jedis.params.SetParams().nx().px(durationMs)
            val res = jedis.set("scheduler:lock:$key", "LOCKED", params)
            res == "OK"
        }
    }

    override fun releaseLock(key: String): Boolean {
        return pool.resource.use { jedis ->
            jedis.del("scheduler:lock:$key") > 0
        }
    }

    // --- TASK QUEUE ---
    override suspend fun enqueue(task: TaskInstance) = updateReadyTask(task)

    override suspend fun enqueueSeriesRun(event: OutboxEvent) = updateReadyTask(event.taskInstance, seriesOperation = "dispatch")

    override suspend fun rescheduleSeriesRun(task: TaskInstance) = updateReadyTask(task, seriesOperation = "reschedule")

    override suspend fun cancelSeriesRun(task: TaskInstance) = updateReadyTask(task, seriesOperation = "cancel")

    private suspend fun updateReadyTask(task: TaskInstance, seriesOperation: String = ""): Unit = withContext(Dispatchers.IO) {
        val queued = task.copy(status = TaskStatus.QUEUED, claimToken = null)
        val payload = json.encodeToString(queued)
        val shardKey = getShardKey(queued.taskInstanceId, queued.priority)
        val previousShards = TaskPriority.entries.filter { it != queued.priority }
            .map { getShardKey(queued.taskInstanceId, it) }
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
                listOf(keyQueuePayloads, shardKey, keyDispatchedSeriesRuns) + previousShards,
                listOf(queued.taskInstanceId, payload, queued.scheduledAtEpochMs.toString(), seriesOperation)
            )
        }
        logger.debug("Redis: Updated ready task '${task.taskInstanceId}' on shard '$shardKey'")
    }

    override suspend fun poll(lookaheadMs: Long, maxWaitMs: Long, urgentOnly: Boolean): TaskInstance? = withContext(Dispatchers.IO) {
        val deadline = System.currentTimeMillis() + maxWaitMs
        while (System.currentTimeMillis() <= deadline) {
            val now = System.currentTimeMillis()
            val threshold = now + lookaheadMs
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
                    listOf(threshold.toString(), (now + claimLeaseMs).toString(), claimToken)
                ) as? String
            }
            if (payload != null) {
                return@withContext json.decodeFromString<TaskInstance>(payload).copy(claimToken = claimToken)
            }
            kotlinx.coroutines.delay(min(100L, maxWaitMs))
        }
        return@withContext null
    }

    override suspend fun ack(task: TaskInstance): Boolean = withContext(Dispatchers.IO) {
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
                listOf(keyQueueProcessing, keyQueueProcessingDeadlines, keyQueueProcessingTokens),
                listOf(task.taskInstanceId, task.claimToken ?: "")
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
                    val payload = jedis.hget(keyQueueProcessing, id)
                    jedis.hdel(keyQueueProcessing, id)
                    jedis.hdel(keyQueueProcessingTokens, id)
                    if (payload != null) {
                        val task = json.decodeFromString<TaskInstance>(payload)
                        enqueue(task.copy(status = TaskStatus.QUEUED, claimToken = null, scheduledAtEpochMs = System.currentTimeMillis()))
                        reclaimed++
                    }
                }
            }
        }
        reclaimed
    }

    override suspend fun requeueWithBackoff(task: TaskInstance, reason: String): TaskInstance = withContext(Dispatchers.IO) {
        val nextAttempt = task.attempt + 1
        if (nextAttempt > task.maxRetries) {
            logger.warn("Task '${task.taskInstanceId}' exceeded max retries. Moving to Redis DLQ.")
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

    override suspend fun sendToDlq(task: TaskInstance, reason: String): DeadLetterEntry = withContext(Dispatchers.IO) {
        val entry = DeadLetterEntry(
            id = UUID.randomUUID().toString(),
            taskInstance = task.copy(status = TaskStatus.DEAD_LETTER, error = reason),
            reason = reason,
            failedAtEpochMs = System.currentTimeMillis()
        )
        pool.resource.use { jedis ->
            jedis.hset(keyDlq, entry.id, json.encodeToString(entry))
        }
        return@withContext entry
    }

    override suspend fun getDlqEntries(): List<DeadLetterEntry> = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.hgetAll(keyDlq).values.map { json.decodeFromString<DeadLetterEntry>(it) }
                .sortedByDescending { it.failedAtEpochMs }
        }
    }

    override suspend fun retryDlqEntry(dlqEntryId: String): TaskInstance? = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            val raw = jedis.hget(keyDlq, dlqEntryId) ?: return@withContext null
            jedis.hdel(keyDlq, dlqEntryId)
            val entry = json.decodeFromString<DeadLetterEntry>(raw)
            val resetTask = entry.taskInstance.copy(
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
        pool.resource.use { it.hlen(keyDlq).toInt() }
    }

    // --- SCHEDULER STORAGE (Metadata) ---
    override fun saveJob(job: JobSpec) {
        pool.resource.use { it.hset(keyJobs, job.jobId, json.encodeToString(job)) }
    }

    override fun getJob(jobId: String): JobSpec? {
        pool.resource.use {
            val raw = it.hget(keyJobs, jobId) ?: return null
            return json.decodeFromString(raw)
        }
    }

    override fun listJobs(): List<JobSpec> {
        pool.resource.use {
            return it.hgetAll(keyJobs).values.map { raw -> json.decodeFromString<JobSpec>(raw) }
                .sortedByDescending { j -> j.createdAtEpochMs }
        }
    }

    override fun deleteJob(jobId: String): Boolean {
        pool.resource.use { return it.hdel(keyJobs, jobId) > 0 }
    }

    override fun saveRun(run: JobRun) {
        pool.resource.use { it.hset(keyRuns, run.runId, json.encodeToString(run)) }
    }

    override fun getRun(runId: String): JobRun? {
        pool.resource.use {
            val raw = it.hget(keyRuns, runId) ?: return null
            return json.decodeFromString(raw)
        }
    }

    override fun listRuns(limit: Int): List<JobRun> {
        pool.resource.use {
            return it.hgetAll(keyRuns).values.map { raw -> json.decodeFromString<JobRun>(raw) }
                .sortedByDescending { r -> r.triggeredAtEpochMs }
                .take(limit)
        }
    }

    override fun saveTaskInstance(instance: TaskInstance) {
        pool.resource.use { it.hset(keyTaskInstances, instance.taskInstanceId, json.encodeToString(instance)) }
    }

    override fun getTaskInstance(taskInstanceId: String): TaskInstance? {
        pool.resource.use {
            val raw = it.hget(keyTaskInstances, taskInstanceId) ?: return null
            return json.decodeFromString(raw)
        }
    }

    override fun getTaskInstancesForRun(runId: String): List<TaskInstance> {
        pool.resource.use {
            return it.hgetAll(keyTaskInstances).values
                .map { raw -> json.decodeFromString<TaskInstance>(raw) }
                .filter { inst -> inst.runId == runId }
                .sortedBy { inst -> inst.scheduledAtEpochMs }
        }
    }

    override fun findActiveTaskInstances(): List<TaskInstance> {
        pool.resource.use {
            return it.hgetAll(keyTaskInstances).values
                .map { raw -> json.decodeFromString<TaskInstance>(raw) }
                .filter { inst -> inst.status in setOf(TaskStatus.QUEUED, TaskStatus.RUNNING, TaskStatus.RETRYING) }
        }
    }

    override fun upsertWorker(worker: WorkerInfo) {
        pool.resource.use { it.hset(keyWorkers, worker.workerId, json.encodeToString(worker)) }
    }

    override fun getWorker(workerId: String): WorkerInfo? {
        pool.resource.use {
            val raw = it.hget(keyWorkers, workerId) ?: return null
            return json.decodeFromString(raw)
        }
    }

    override fun listWorkers(): List<WorkerInfo> {
        pool.resource.use {
            return it.hgetAll(keyWorkers).values
                .map { raw -> json.decodeFromString<WorkerInfo>(raw) }
                .sortedBy { w -> w.workerId }
        }
    }

    // --- OUTBOX STORE ---
    override fun saveOutboxEvent(event: OutboxEvent) {
        pool.resource.use { it.hset(keyOutbox, event.eventId, json.encodeToString(event)) }
    }

    override fun fetchPendingOutboxEvents(limit: Int): List<OutboxEvent> {
        return pool.resource.use { jedis ->
            jedis.hgetAll(keyOutbox).values
                .map { json.decodeFromString<OutboxEvent>(it) }
                .filter { it.status == OutboxStatus.PENDING }
                .sortedBy { it.createdAtEpochMs }
                .take(limit)
        }
    }

    override fun markOutboxDispatched(eventId: String, dispatchedAtEpochMs: Long) {
        pool.resource.use { jedis ->
            val raw = jedis.hget(keyOutbox, eventId) ?: return
            val current = json.decodeFromString<OutboxEvent>(raw)
            val updated = current.copy(status = OutboxStatus.DISPATCHED, dispatchedAtEpochMs = dispatchedAtEpochMs)
            jedis.hset(keyOutbox, eventId, json.encodeToString(updated))
        }
    }

    // --- QUEUE STORE & TASK STORE ---
    private val queueStore = InMemoryQueueStore()
    private val taskStore = InMemoryTaskStore()

    override fun saveQueue(queue: QueueSpec) = queueStore.saveQueue(queue)
    override fun getQueue(queueId: String): QueueSpec? = queueStore.getQueue(queueId)
    override fun listQueues(): List<QueueSpec> = queueStore.listQueues()
    override fun deleteQueue(queueId: String): Boolean = queueStore.deleteQueue(queueId)
    override fun updateQueueState(queueId: String, state: QueueState): Boolean = queueStore.updateQueueState(queueId, state)

    override fun saveTask(task: TaskSpec) = taskStore.saveTask(task)
    override fun getTask(taskId: String): TaskSpec? = taskStore.getTask(taskId)
    override fun listTasks(queueId: String?, status: TaskStatus?, limit: Int): List<TaskSpec> = taskStore.listTasks(queueId, status, limit)
    override fun deleteTask(taskId: String): Boolean = taskStore.deleteTask(taskId)
    override fun purgeQueue(queueId: String): Int = taskStore.purgeQueue(queueId)
}
