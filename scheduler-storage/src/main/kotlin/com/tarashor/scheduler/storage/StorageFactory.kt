package com.tarashor.scheduler.storage

import com.tarashor.scheduler.queue.TaskQueue
import org.slf4j.LoggerFactory
import redis.clients.jedis.JedisPool
import javax.sql.DataSource

class StorageBundle(
    val taskQueue: TaskQueue,
    val runHistoryStore: RunHistoryStore,
    val workerRegistry: WorkerRegistry,
    val outboxStore: OutboxStore,
    private val closeResources: () -> Unit = {}
) : AutoCloseable {
    override fun close() = closeResources()
}

class RuntimeStorage(val shared: StorageBundle, val dataSource: DataSource) : AutoCloseable {
    override fun close() = shared.close()
}

object StorageFactory {
    private val logger = LoggerFactory.getLogger(StorageFactory::class.java)

    fun createFromEnv(poolName: String, defaultMaxPoolSize: Int): RuntimeStorage {
        val redisHost = requireNotNull(System.getenv("REDIS_HOST")?.takeIf { it.isNotBlank() }) {
            "REDIS_HOST must be set. Redis provides the task queue and worker registry."
        }
        val pgUrl = requireNotNull(getPostgresJdbcUrl()) {
            "Set POSTGRES_HOST, POSTGRES_JDBC_URL, or POSTGRES_URL. PostgreSQL stores task metadata and execution state."
        }
        require(pgUrl.startsWith("jdbc:postgresql:")) { "PostgreSQL requires a jdbc:postgresql: URL." }
        val redisPort = System.getenv("REDIS_PORT")?.toIntOrNull() ?: 6379
        val pgUser = System.getenv("POSTGRES_USER") ?: "postgres"
        val pgPass = System.getenv("POSTGRES_PASSWORD") ?: "postgres"
        val maxPoolSize = System.getenv("POSTGRES_MAX_POOL_SIZE")?.toIntOrNull() ?: defaultMaxPoolSize

        val redisPool = JedisPool(redisHost, redisPort)
        try {
            redisPool.resource.use { jedis ->
                check(jedis.ping() == "PONG") { "Redis did not respond to PING." }
            }
            val dataSource = PostgresDataSourceFactory.createDataSource(pgUrl, pgUser, pgPass, maxPoolSize, poolName)
            try {
                initializeSharedSchema(dataSource)
                redisPool.resource.use(::migrateRedisExecutionJson)
                logger.info("Initialized Redis task queue and PostgreSQL storage for $poolName")
                val shared = StorageBundle(
                    taskQueue = RedisTaskQueue(redisPool),
                    runHistoryStore = PostgresRunHistoryStore(dataSource),
                    workerRegistry = RedisWorkerRegistry(redisPool),
                    outboxStore = PostgresOutboxStore(dataSource)
                ) {
                    try {
                        dataSource.close()
                    } finally {
                        redisPool.close()
                    }
                }
                return RuntimeStorage(shared, dataSource)
            } catch (e: Exception) {
                dataSource.close()
                throw e
            }
        } catch (e: Exception) {
            redisPool.close()
            throw e
        }
    }

    private fun getPostgresJdbcUrl(): String? {
        val direct = System.getenv("POSTGRES_JDBC_URL")?.takeIf { it.isNotBlank() }
            ?: System.getenv("POSTGRES_URL")?.takeIf { it.isNotBlank() }
        if (direct != null) return direct
        val host = System.getenv("POSTGRES_HOST")?.takeIf { it.isNotBlank() } ?: return null
        val port = System.getenv("POSTGRES_PORT") ?: "5432"
        val database = System.getenv("POSTGRES_DB") ?: "scheduler"
        return "jdbc:postgresql://$host:$port/$database"
    }
}
