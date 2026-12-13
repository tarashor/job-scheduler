package com.tarashor.scheduler.api

import com.tarashor.scheduler.api.dto.ClusterHealthResponse
import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.RunHistoryStore
import com.tarashor.scheduler.storage.WorkerRegistry
import kotlinx.coroutines.runBlocking
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

/**
 * REST API Gateway Controller.
 * Adheres to Clean Architecture:
 * - Uses segregated storage repositories
 * - Provides stateless endpoints
 */
@RestController
@RequestMapping("/api")
class ApiController(
    private val workerRegistry: WorkerRegistry,
    private val runHistoryStore: RunHistoryStore,
    private val taskQueue: TaskQueue
) {

    @GetMapping("/health")
    fun health(): ClusterHealthResponse = runBlocking {
        ClusterHealthResponse(
            queueSize = taskQueue.queueSize(),
            dlqSize = taskQueue.dlqSize()
        )
    }

    @GetMapping("/workers")
    fun listWorkers(): List<WorkerInfo> = workerRegistry.listWorkers()

    @GetMapping("/dlq")
    fun getDlq(): List<DeadLetterEntry> = runBlocking { taskQueue.getDlqEntries() }

    @PostMapping("/dlq/{id}/retry")
    fun retryDlq(@PathVariable id: String): ResponseEntity<TaskInstance> = runBlocking {
        val retried = taskQueue.retryDlqEntry(id) ?: return@runBlocking ResponseEntity.notFound().build()
        runHistoryStore.saveTaskInstance(retried)
        ResponseEntity.ok(retried)
    }
}
