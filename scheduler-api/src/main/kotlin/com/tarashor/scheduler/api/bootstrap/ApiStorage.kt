package com.tarashor.scheduler.api.bootstrap

import com.tarashor.scheduler.api.adapter.postgres.JdbcTaskSeriesStore
import com.tarashor.scheduler.api.adapter.postgres.PostgresTaskStore
import com.tarashor.scheduler.api.adapter.postgres.initializeCatalogSchema
import com.tarashor.scheduler.api.application.port.TaskSeriesStore
import com.tarashor.scheduler.api.application.port.TaskStore
import com.tarashor.scheduler.storage.StorageBundle
import com.tarashor.scheduler.storage.StorageFactory

class ApiStorage(
    val shared: StorageBundle,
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
