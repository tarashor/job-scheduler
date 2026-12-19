package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.WorkerInfo
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import redis.clients.jedis.JedisPool

class RedisWorkerRegistry(private val pool: JedisPool) : WorkerRegistry {
    private val json = Json { ignoreUnknownKeys = true }
    private val keyWorkers = "scheduler:workers"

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
}
