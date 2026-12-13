package com.tarashor.scheduler.api

import com.tarashor.scheduler.cluster.LeaseStore
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.service.CloudTaskService
import com.tarashor.scheduler.service.DefaultCloudTaskService
import com.tarashor.scheduler.storage.RunHistoryStore
import com.tarashor.scheduler.storage.StorageBundle
import com.tarashor.scheduler.storage.StorageFactory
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

    private val storageBundle: StorageBundle by lazy {
        StorageFactory.createApiStorageFromEnv()
    }

    @Bean
    fun runHistoryStore(): RunHistoryStore = storageBundle.runHistoryStore

    @Bean
    fun workerRegistry(): WorkerRegistry = storageBundle.workerRegistry

    @Bean
    fun taskQueue(): TaskQueue = storageBundle.taskQueue

    @Bean
    fun leaseStore(): LeaseStore = storageBundle.leaseStore

    @Bean
    fun cloudTaskService(
        runHistoryStore: RunHistoryStore,
        taskQueue: TaskQueue
    ): CloudTaskService = DefaultCloudTaskService(
        queueStore = storageBundle.storage,
        taskStore = storageBundle.storage,
        runHistoryStore = runHistoryStore,
        outboxStore = storageBundle.storage,
        taskQueue = taskQueue,
        taskSeriesStore = storageBundle.taskSeriesStore
    )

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
