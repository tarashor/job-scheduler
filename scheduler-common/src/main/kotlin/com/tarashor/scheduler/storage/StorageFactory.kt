package com.tarashor.scheduler.storage

import com.tarashor.scheduler.cluster.InMemoryLeaseStore
import com.tarashor.scheduler.cluster.LeaseStore
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import com.tarashor.scheduler.queue.TaskQueue
import org.slf4j.LoggerFactory
import redis.clients.jedis.JedisPool

data class StorageBundle(
    val storage: SchedulerStorage,
    val leaseStore: LeaseStore,
    val taskQueue: TaskQueue,
    val runHistoryStore: RunHistoryStore = storage,
    val workerRegistry: WorkerRegistry = storage,
    val outboxStore: OutboxStore = storage,
    val taskSeriesStore: TaskSeriesStore? = null
)

object StorageFactory {
    private val logger = LoggerFactory.getLogger(StorageFactory::class.java)

    private fun getPostgresJdbcUrl(): String? {
        val direct = System.getenv("POSTGRES_JDBC_URL") ?: System.getenv("POSTGRES_URL")
        if (!direct.isNullOrBlank()) return direct
        val host = System.getenv("POSTGRES_HOST")
        if (!host.isNullOrBlank()) {
            val port = System.getenv("POSTGRES_PORT") ?: "5432"
            val db = System.getenv("POSTGRES_DB") ?: "scheduler"
            return "jdbc:postgresql://$host:$port/$db"
        }
        return null
    }

    /**
     * Creates storage tailored for the scheduler-api microservice.
     * Uses PostgreSQL for task metadata when configured.
     */
    fun createApiStorageFromEnv(): StorageBundle {
        val baseBundle = createFromEnv()
        val pgUrl = getPostgresJdbcUrl()

        if (!pgUrl.isNullOrBlank()) {
            val pgUser = System.getenv("POSTGRES_USER") ?: "postgres"
            val pgPass = System.getenv("POSTGRES_PASSWORD") ?: "postgres"
            val maxPool = System.getenv("POSTGRES_MAX_POOL_SIZE")?.toIntOrNull() ?: 15
            logger.info("API: using PostgreSQL task storage at $pgUrl (poolSize=$maxPool)")

            val ds = PostgresDataSourceFactory.createDataSource(pgUrl, pgUser, pgPass, maxPoolSize = maxPool, poolName = "ApiPostgresPool")
            initializePostgresCloudTaskSchema(ds)
            val runStore = PostgresRunHistoryStore(ds)
            val queueStore = PostgresQueueStore(ds)
            val taskStore = PostgresTaskStore(ds)

            val composite = CompositeSchedulerStorage(
                runHistoryStore = runStore,
                workerRegistry = baseBundle.workerRegistry,
                queueStore = queueStore,
                taskStore = taskStore
            )
            return StorageBundle(
                storage = composite,
                leaseStore = baseBundle.leaseStore,
                taskQueue = baseBundle.taskQueue,
                runHistoryStore = runStore,
                taskSeriesStore = JdbcTaskSeriesStore { ds.connection }
            )
        }

        return baseBundle
    }

    /**
     * Creates storage tailored for the stateless scheduler-worker microservice.
     * Shares PostgreSQL execution state with the API and coordinators.
     */
    fun createWorkerStorageFromEnv(): StorageBundle {
        val baseBundle = createFromEnv()
        val pgUrl = getPostgresJdbcUrl()

        if (!pgUrl.isNullOrBlank()) {
            val pgUser = System.getenv("POSTGRES_USER") ?: "postgres"
            val pgPass = System.getenv("POSTGRES_PASSWORD") ?: "postgres"
            val maxPool = System.getenv("POSTGRES_MAX_POOL_SIZE")?.toIntOrNull() ?: 10
            logger.info("Worker: sharing PostgreSQL RunHistoryStore at $pgUrl (poolSize=$maxPool)")

            val dataSource = PostgresDataSourceFactory.createDataSource(
                jdbcUrl = pgUrl,
                user = pgUser,
                password = pgPass,
                maxPoolSize = maxPool,
                poolName = "WorkerRunHistoryPool"
            )
            return baseBundle.copy(runHistoryStore = PostgresRunHistoryStore(dataSource))
        }

        return baseBundle
    }

    /**
     * Creates storage tailored for the scheduler-coordinator microservice.
     */
    fun createCoordinatorStorageFromEnv(): StorageBundle {
        val baseBundle = createFromEnv()
        val pgUrl = getPostgresJdbcUrl()

        if (!pgUrl.isNullOrBlank()) {
            val pgUser = System.getenv("POSTGRES_USER") ?: "postgres"
            val pgPass = System.getenv("POSTGRES_PASSWORD") ?: "postgres"
            val maxPool = System.getenv("POSTGRES_MAX_POOL_SIZE")?.toIntOrNull() ?: 10
            logger.info("Coordinator: using PostgreSQL task history and outbox at $pgUrl")

            val ds = PostgresDataSourceFactory.createDataSource(pgUrl, pgUser, pgPass, maxPoolSize = maxPool, poolName = "CoordinatorPostgresPool")
            initializePostgresCloudTaskSchema(ds)
            return baseBundle.copy(
                runHistoryStore = PostgresRunHistoryStore(ds),
                outboxStore = PostgresOutboxStore(ds)
            )
        }

        return baseBundle
    }

    private fun createFromEnv(): StorageBundle {
        val redisHost = System.getenv("REDIS_HOST")
        if (!redisHost.isNullOrBlank()) {
            val redisPort = System.getenv("REDIS_PORT")?.toIntOrNull() ?: 6379
            logger.info("Initializing Redis storage at $redisHost:$redisPort (16-Sharded ZSET Queue, Leases & WorkerRegistry)")
            val pool = JedisPool(redisHost, redisPort)
            val redisStorage = RedisStorage(pool)
            return StorageBundle(
                storage = redisStorage,
                leaseStore = redisStorage,
                taskQueue = redisStorage
            )
        }

        require(getPostgresJdbcUrl() == null) {
            "REDIS_HOST must be set when PostgreSQL is configured. Redis provides the task queue and worker coordination."
        }

        val sqliteDb = System.getenv("SQLITE_DB")
        if (!sqliteDb.isNullOrBlank()) {
            logger.info("Initializing SQLite storage at $sqliteDb")
            val sqliteStorage = SqliteSchedulerStorage(sqliteDb)
            return StorageBundle(
                storage = sqliteStorage,
                leaseStore = InMemoryLeaseStore(),
                taskQueue = InMemoryTaskQueue()
            )
        }

        logger.info("Initializing in-memory storage (default)")
        val inMemory = InMemorySchedulerStorage()
        return StorageBundle(
            storage = inMemory,
            leaseStore = InMemoryLeaseStore(),
            taskQueue = InMemoryTaskQueue()
        )
    }
}
