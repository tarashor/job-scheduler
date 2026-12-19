package com.tarashor.scheduler.api.bootstrap

import com.tarashor.scheduler.api.application.ClusterService
import com.tarashor.scheduler.api.application.TaskSeriesService
import com.tarashor.scheduler.api.application.TaskService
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
    fun taskService(apiStorage: ApiStorage): TaskService = TaskService(
        taskStore = apiStorage.taskStore,
        runHistoryStore = apiStorage.shared.runHistoryStore,
        outboxStore = apiStorage.shared.outboxStore,
        taskQueue = apiStorage.shared.taskQueue
    )

    @Bean
    fun taskSeriesService(apiStorage: ApiStorage): TaskSeriesService = TaskSeriesService(apiStorage.taskSeriesStore)

    @Bean
    fun clusterService(apiStorage: ApiStorage): ClusterService = ClusterService(
        workerRegistry = apiStorage.shared.workerRegistry,
        runHistoryStore = apiStorage.shared.runHistoryStore,
        taskQueue = apiStorage.shared.taskQueue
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
