package com.tarashor.scheduler.api.storage

import com.tarashor.scheduler.storage.StorageBundle
import com.tarashor.scheduler.storage.StorageFactory

class ApiStorage(
    val shared: StorageBundle,
    val queueStore: QueueStore,
    val taskStore: TaskStore,
    val taskSeriesStore: TaskSeriesStore
) : AutoCloseable {
    override fun close() = shared.close()

    companion object {
        fun createFromEnv(): ApiStorage {
            val runtime = StorageFactory.createFromEnv("ApiPostgresPool", 15)
            try {
                val database = runtime.dataSource
                initializeCatalogSchema(database)
                return ApiStorage(
                    shared = runtime.shared,
                    queueStore = PostgresQueueStore(database),
                    taskStore = PostgresTaskStore(database),
                    taskSeriesStore = JdbcTaskSeriesStore { database.connection }
                )
            } catch (e: Exception) {
                runtime.close()
                throw e
            }
        }
    }
}
