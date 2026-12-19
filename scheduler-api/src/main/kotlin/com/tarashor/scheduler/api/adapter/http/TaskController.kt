package com.tarashor.scheduler.api.adapter.http

import com.tarashor.scheduler.api.adapter.serialization.TaskData
import com.tarashor.scheduler.api.adapter.serialization.toData
import com.tarashor.scheduler.api.adapter.serialization.toDomain
import com.tarashor.scheduler.api.application.ScheduleTaskSeriesCommand
import com.tarashor.scheduler.api.application.TaskSeriesService
import com.tarashor.scheduler.api.application.TaskService
import com.tarashor.scheduler.core.model.TaskStatus
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

@Serializable
data class TaskSeriesRequest(
    val seriesId: String,
    val task: TaskData,
    val count: Int,
    val intervalMs: Long = 0
)

@RestController
@RequestMapping("/api/tasks")
class TaskController(
    private val taskService: TaskService,
    private val taskSeriesService: TaskSeriesService
) {
    private val logger = LoggerFactory.getLogger(TaskController::class.java)

    @PostMapping
    fun createTask(@RequestBody task: TaskData): ResponseEntity<TaskData> = runBlocking {
        try {
            val created = taskService.createTask(task.toDomain())
            ResponseEntity.status(HttpStatus.CREATED).body(created.toData())
        } catch (e: Exception) {
            logger.error("Error creating task", e)
            ResponseEntity.badRequest().build()
        }
    }

    @PostMapping("/series")
    fun createTaskSeries(@RequestBody request: TaskSeriesRequest): ResponseEntity<Any> = runBlocking {
        try {
            val command = ScheduleTaskSeriesCommand(request.seriesId, request.task.toDomain(), request.count, request.intervalMs)
            ResponseEntity.status(HttpStatus.CREATED).body(taskSeriesService.scheduleSeries(command).toData())
        } catch (e: IllegalArgumentException) {
            ResponseEntity.badRequest().body(mapOf("error" to (e.message ?: "Invalid repeat schedule")))
        }
    }

    @GetMapping
    fun listTasks(@RequestParam(required = false) status: TaskStatus?): List<TaskData> =
        taskService.listTasks(status).map { it.toData() }

    @GetMapping("/{taskId}")
    fun getTask(@PathVariable taskId: String): ResponseEntity<TaskData> =
        ResponseEntity.ofNullable(taskService.getTask(taskId)?.toData())

    @PostMapping("/{taskId}/run")
    fun runTask(@PathVariable taskId: String): ResponseEntity<TaskData> = runBlocking {
        ResponseEntity.ofNullable(taskService.runTask(taskId)?.toData())
    }

    @DeleteMapping("/{taskId}")
    fun deleteTask(@PathVariable taskId: String): ResponseEntity<Void> = runBlocking {
        if (taskService.deleteTask(taskId)) ResponseEntity.ok().build() else ResponseEntity.notFound().build()
    }
}
