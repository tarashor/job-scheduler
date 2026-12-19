package com.tarashor.scheduler.api

import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.api.service.QueueService
import com.tarashor.scheduler.api.service.TaskSeriesService
import com.tarashor.scheduler.api.service.TaskService
import com.tarashor.scheduler.storage.RunHistoryStore
import com.tarashor.scheduler.api.storage.ApiStorage
import com.tarashor.scheduler.storage.WorkerRegistry
import kotlinx.serialization.json.Json
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.converter.HttpMessageConverter
import org.springframework.http.converter.json.KotlinSerializationJsonHttpMessageConverter
import org.springframework.web.servlet.config.annotation.CorsRegistry
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer

@Configuration
class ApiConfig : WebMvcConfigurer {

    @Bean
    fun apiStorage(): ApiStorage = ApiStorage.createFromEnv()

    @Bean
    fun runHistoryStore(apiStorage: ApiStorage): RunHistoryStore = apiStorage.shared.runHistoryStore

    @Bean
    fun workerRegistry(apiStorage: ApiStorage): WorkerRegistry = apiStorage.shared.workerRegistry

    @Bean
    fun taskQueue(apiStorage: ApiStorage): TaskQueue = apiStorage.shared.taskQueue

    @Bean
    fun queueService(apiStorage: ApiStorage): QueueService = QueueService(apiStorage.queueStore, apiStorage.taskStore)

    @Bean
    fun taskService(
        apiStorage: ApiStorage,
        queueService: QueueService,
        runHistoryStore: RunHistoryStore,
        taskQueue: TaskQueue
    ): TaskService = TaskService(
        queueService = queueService,
        taskStore = apiStorage.taskStore,
        runHistoryStore = runHistoryStore,
        outboxStore = apiStorage.shared.outboxStore,
        taskQueue = taskQueue
    )

    @Bean
    fun taskSeriesService(apiStorage: ApiStorage, queueService: QueueService): TaskSeriesService =
        TaskSeriesService(queueService, apiStorage.taskSeriesStore)

    override fun configureMessageConverters(converters: MutableList<HttpMessageConverter<*>>) {
        val json = Json {
            prettyPrint = true
            isLenient = true
            ignoreUnknownKeys = true
            encodeDefaults = true
        }
        converters.add(0, KotlinSerializationJsonHttpMessageConverter(json))
    }

    override fun addCorsMappings(registry: CorsRegistry) {
        registry.addMapping("/**")
            .allowedOriginPatterns("*")
            .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
            .allowedHeaders("*")
    }
}
