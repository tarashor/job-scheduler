package com.tarashor.scheduler.api

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.tarashor.scheduler.api.model.QueueSpec
import com.tarashor.scheduler.api.model.QueueStats
import com.tarashor.scheduler.api.service.QueueService
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

@JsonIgnoreProperties(ignoreUnknown = true)
data class CreateQueueRequest(val queueId: String)

@RestController
@RequestMapping("/api/queues")
class QueueController(private val queueService: QueueService) {
    @GetMapping
    fun listQueues(): List<QueueStats> {
        val queues = queueService.listQueues()
        return queues.map { queueService.getQueueStats(it.queueId) }
    }

    @PostMapping
    fun createQueue(@RequestBody request: CreateQueueRequest): ResponseEntity<QueueSpec> {
        val queueId = request.queueId.trim()
        if (queueId.isEmpty()) return ResponseEntity.badRequest().build()
        val created = queueService.createQueue(QueueSpec(queueId = queueId))
        return ResponseEntity.status(HttpStatus.CREATED).body(created)
    }

    @GetMapping("/{queueId}")
    fun getQueue(@PathVariable queueId: String): ResponseEntity<QueueStats> {
        if (queueService.getQueue(queueId) == null) return ResponseEntity.notFound().build()
        return ResponseEntity.ok(queueService.getQueueStats(queueId))
    }

    @DeleteMapping("/{queueId}")
    fun deleteQueue(@PathVariable queueId: String): ResponseEntity<Void> {
        val deleted = queueService.deleteQueue(queueId)
        return if (deleted) ResponseEntity.ok().build() else ResponseEntity.notFound().build()
    }

    @PostMapping("/{queueId}/pause")
    fun pauseQueue(@PathVariable queueId: String): ResponseEntity<QueueSpec> {
        return try {
            ResponseEntity.ok(queueService.pauseQueue(queueId))
        } catch (e: Exception) {
            ResponseEntity.notFound().build()
        }
    }

    @PostMapping("/{queueId}/resume")
    fun resumeQueue(@PathVariable queueId: String): ResponseEntity<QueueSpec> {
        return try {
            ResponseEntity.ok(queueService.resumeQueue(queueId))
        } catch (e: Exception) {
            ResponseEntity.notFound().build()
        }
    }

    @PostMapping("/{queueId}/purge")
    fun purgeQueue(@PathVariable queueId: String): ResponseEntity<Map<String, Any>> {
        val count = queueService.purgeQueue(queueId)
        return ResponseEntity.ok(mapOf("purgedTaskCount" to count, "queueId" to queueId))
    }
}
