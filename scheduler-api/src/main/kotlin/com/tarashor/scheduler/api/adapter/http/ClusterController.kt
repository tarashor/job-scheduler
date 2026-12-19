package com.tarashor.scheduler.api.adapter.http

import com.tarashor.scheduler.api.application.ClusterService
import com.tarashor.scheduler.core.model.DeadLetterEntry
import com.tarashor.scheduler.core.model.TaskExecution
import com.tarashor.scheduler.core.model.WorkerInfo
import kotlinx.coroutines.runBlocking
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

@RestController
@RequestMapping("/api")
class ClusterController(private val clusterService: ClusterService) {

    @GetMapping("/health")
    fun health(): ClusterHealthResponse = runBlocking {
        val health = clusterService.health()
        ClusterHealthResponse(health.queueSize, health.dlqSize)
    }

    @GetMapping("/workers")
    fun listWorkers(): List<WorkerInfo> = clusterService.listWorkers()

    @GetMapping("/dlq")
    fun getDlq(): List<DeadLetterEntry> = runBlocking { clusterService.listDeadLetters() }

    @PostMapping("/dlq/{id}/retry")
    fun retryDlq(@PathVariable id: String): ResponseEntity<TaskExecution> = runBlocking {
        ResponseEntity.ofNullable(clusterService.retryDeadLetter(id))
    }
}
