package com.tarashor.scheduler.api

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.tarashor.scheduler.api.model.*
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.api.service.CloudTaskService
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

@JsonIgnoreProperties(ignoreUnknown = true)
data class CreateQueueRequest(val queueId: String)

private const val DEFAULT_TASK_QUEUE = "default"

@RestController
@RequestMapping("/api")
class TaskController(
    private val cloudTaskService: CloudTaskService
) {
    private val logger = LoggerFactory.getLogger(TaskController::class.java)

    @GetMapping("/queues")
    fun listQueues(): List<QueueStats> {
        val queues = cloudTaskService.listQueues()
        return queues.map { cloudTaskService.getQueueStats(it.queueId) }
    }

    @PostMapping("/queues")
    fun createQueue(@RequestBody request: CreateQueueRequest): ResponseEntity<QueueSpec> {
        val queueId = request.queueId.trim()
        if (queueId.isEmpty()) return ResponseEntity.badRequest().build()
        val created = cloudTaskService.createQueue(QueueSpec(queueId = queueId))
        return ResponseEntity.status(HttpStatus.CREATED).body(created)
    }

    @GetMapping("/queues/{queueId}")
    fun getQueue(@PathVariable queueId: String): ResponseEntity<QueueStats> {
        if (cloudTaskService.getQueue(queueId) == null) return ResponseEntity.notFound().build()
        return ResponseEntity.ok(cloudTaskService.getQueueStats(queueId))
    }

    @DeleteMapping("/queues/{queueId}")
    fun deleteQueue(@PathVariable queueId: String): ResponseEntity<Void> {
        val deleted = cloudTaskService.deleteQueue(queueId)
        return if (deleted) ResponseEntity.ok().build() else ResponseEntity.notFound().build()
    }

    @PostMapping("/queues/{queueId}/pause")
    fun pauseQueue(@PathVariable queueId: String): ResponseEntity<QueueSpec> {
        return try {
            ResponseEntity.ok(cloudTaskService.pauseQueue(queueId))
        } catch (e: Exception) {
            ResponseEntity.notFound().build()
        }
    }

    @PostMapping("/queues/{queueId}/resume")
    fun resumeQueue(@PathVariable queueId: String): ResponseEntity<QueueSpec> {
        return try {
            ResponseEntity.ok(cloudTaskService.resumeQueue(queueId))
        } catch (e: Exception) {
            ResponseEntity.notFound().build()
        }
    }

    @PostMapping("/queues/{queueId}/purge")
    fun purgeQueue(@PathVariable queueId: String): ResponseEntity<Map<String, Any>> {
        val count = cloudTaskService.purgeQueue(queueId)
        return ResponseEntity.ok(mapOf("purgedTaskCount" to count, "queueId" to queueId))
    }

    @PostMapping("/tasks")
    fun createTask(@RequestBody task: TaskSpec): ResponseEntity<TaskSpec> = runBlocking {
        try {
            val created = cloudTaskService.createTask(DEFAULT_TASK_QUEUE, task)
            ResponseEntity.status(HttpStatus.CREATED).body(created)
        } catch (e: Exception) {
            logger.error("Error creating task", e)
            ResponseEntity.badRequest().build()
        }
    }

    @PostMapping("/tasks/series")
    fun createTaskSeries(@RequestBody request: TaskSeriesRequest): ResponseEntity<Any> = runBlocking {
        try {
            ResponseEntity.status(HttpStatus.CREATED).body(cloudTaskService.scheduleSeries(DEFAULT_TASK_QUEUE, request))
        } catch (e: IllegalArgumentException) {
            ResponseEntity.badRequest().body(mapOf("error" to (e.message ?: "Invalid repeat schedule")))
        }
    }

    @GetMapping("/tasks")
    fun listTasks(@RequestParam(required = false) status: TaskStatus?): List<TaskSpec> =
        cloudTaskService.listTasks(status)

    @GetMapping("/tasks/{taskId}")
    fun getTask(@PathVariable taskId: String): ResponseEntity<TaskSpec> =
        ResponseEntity.ofNullable(cloudTaskService.getTask(taskId))

    @PostMapping("/tasks/{taskId}/run")
    fun runTask(@PathVariable taskId: String): ResponseEntity<TaskSpec> = runBlocking {
        ResponseEntity.ofNullable(cloudTaskService.runTask(taskId))
    }

    @DeleteMapping("/tasks/{taskId}")
    fun deleteTask(@PathVariable taskId: String): ResponseEntity<Void> = runBlocking {
        if (cloudTaskService.deleteTask(taskId)) ResponseEntity.ok().build() else ResponseEntity.notFound().build()
    }

    @PostMapping("/mock/target")
    fun mockTargetPost(request: jakarta.servlet.http.HttpServletRequest): ResponseEntity<Map<String, Any>> {
        val body = request.reader.readText()
        logger.info("Mock Target received HTTP POST with body: $body")
        return ResponseEntity.ok(mapOf(
            "status" to "SUCCESS",
            "message" to "Cloud Task executed successfully by mock target",
            "echoPayload" to body,
            "timestampEpochMs" to System.currentTimeMillis()
        ))
    }

    @GetMapping("/mock/target")
    fun mockTargetGet(): ResponseEntity<Map<String, String>> {
        return ResponseEntity.ok(mapOf("status" to "OK", "service" to "CloudTasksMockTarget"))
    }
}
