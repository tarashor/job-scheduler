package com.tarashor.scheduler.api

import com.tarashor.scheduler.api.model.TaskSeriesRequest
import com.tarashor.scheduler.api.model.TaskSpec
import com.tarashor.scheduler.api.service.TaskSeriesService
import com.tarashor.scheduler.api.service.TaskService
import com.tarashor.scheduler.core.model.TaskStatus
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

private const val DEFAULT_TASK_QUEUE = "default"

@RestController
@RequestMapping("/api/tasks")
class TaskController(
    private val taskService: TaskService,
    private val taskSeriesService: TaskSeriesService
) {
    private val logger = LoggerFactory.getLogger(TaskController::class.java)

    @PostMapping
    fun createTask(@RequestBody task: TaskSpec): ResponseEntity<TaskSpec> = runBlocking {
        try {
            val created = taskService.createTask(DEFAULT_TASK_QUEUE, task)
            ResponseEntity.status(HttpStatus.CREATED).body(created)
        } catch (e: Exception) {
            logger.error("Error creating task", e)
            ResponseEntity.badRequest().build()
        }
    }

    @PostMapping("/series")
    fun createTaskSeries(@RequestBody request: TaskSeriesRequest): ResponseEntity<Any> = runBlocking {
        try {
            ResponseEntity.status(HttpStatus.CREATED).body(taskSeriesService.scheduleSeries(DEFAULT_TASK_QUEUE, request))
        } catch (e: IllegalArgumentException) {
            ResponseEntity.badRequest().body(mapOf("error" to (e.message ?: "Invalid repeat schedule")))
        }
    }

    @GetMapping
    fun listTasks(@RequestParam(required = false) status: TaskStatus?): List<TaskSpec> =
        taskService.listTasks(status)

    @GetMapping("/{taskId}")
    fun getTask(@PathVariable taskId: String): ResponseEntity<TaskSpec> =
        ResponseEntity.ofNullable(taskService.getTask(taskId))

    @PostMapping("/{taskId}/run")
    fun runTask(@PathVariable taskId: String): ResponseEntity<TaskSpec> = runBlocking {
        ResponseEntity.ofNullable(taskService.runTask(taskId))
    }

    @DeleteMapping("/{taskId}")
    fun deleteTask(@PathVariable taskId: String): ResponseEntity<Void> = runBlocking {
        if (taskService.deleteTask(taskId)) ResponseEntity.ok().build() else ResponseEntity.notFound().build()
    }
}
