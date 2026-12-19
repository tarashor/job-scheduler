package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.JobAction
import com.tarashor.scheduler.core.model.TaskInstance
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

internal class HttpTaskExecutor(private val mockTargetUrl: String?) {
    private val logger = LoggerFactory.getLogger(HttpTaskExecutor::class.java)
    private val httpClient: HttpClient = HttpClient.newBuilder()
        .connectTimeout(10.seconds.toJavaDuration())
        .build()

    suspend fun execute(instance: TaskInstance, action: JobAction.Http, timeout: Duration): TaskExecutionResult =
        withContext(Dispatchers.IO) {
            // The dashboard's bundled mock target lives in the API container when using Compose.
            val url = if (mockTargetUrl != null && action.url == "http://localhost:8080/api/mock/target") {
                mockTargetUrl
            } else {
                action.url
            }
            logger.info("Executing HTTP ${action.method} request for '${instance.taskInstanceId}' to $url")
            try {
                val requestBuilder = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(timeout.toJavaDuration())

                action.headers.forEach { (k, v) -> requestBuilder.header(k, v) }

                val bodyPublisher = if (action.body != null) {
                    HttpRequest.BodyPublishers.ofString(action.body)
                } else {
                    HttpRequest.BodyPublishers.noBody()
                }

                requestBuilder.method(action.method, bodyPublisher)

                val response = httpClient.send(requestBuilder.build(), HttpResponse.BodyHandlers.ofString())
                val isSuccess = response.statusCode() in 200..299
                val body = response.body() ?: ""
                TaskExecutionResult(
                    taskInstanceId = instance.taskInstanceId,
                    success = isSuccess,
                    output = "HTTP ${response.statusCode()}: $body",
                    error = if (!isSuccess) "HTTP status ${response.statusCode()}" else null
                )
            } catch (e: Exception) {
                TaskExecutionResult(
                    taskInstanceId = instance.taskInstanceId,
                    success = false,
                    error = e.message ?: e.javaClass.simpleName
                )
            }
        }
}
