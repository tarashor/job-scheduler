package com.tarashor.scheduler.api

import com.tarashor.scheduler.api.dto.ClusterHealthResponse
import com.tarashor.scheduler.cluster.LeaseStore
import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.TaskQueue
import com.tarashor.scheduler.storage.SchedulerStorage
import kotlinx.coroutines.runBlocking
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

// Backward-compatible typealiases for callers importing from api package
typealias ClusterHealthResponse = com.tarashor.scheduler.api.dto.ClusterHealthResponse
typealias EnrichedJobRun = com.tarashor.scheduler.api.dto.EnrichedJobRun

/**
 * REST API Gateway Controller.
 * Adheres to Clean Architecture:
 * - Uses segregated storage repositories
 * - Provides stateless endpoints
 */
@RestController
@RequestMapping("/api")
class ApiController(
    private val storage: SchedulerStorage,
    private val taskQueue: TaskQueue,
    private val leaseStore: LeaseStore
) {

    @GetMapping("/health")
    fun health(): ClusterHealthResponse = runBlocking {
        val lease = leaseStore.getCurrentLease()
        ClusterHealthResponse(
            coordinatorId = lease?.leaderId ?: "stateless-active-node",
            isLeader = true,
            fencingToken = lease?.fencingToken ?: 0L,
            queueSize = taskQueue.queueSize(),
            dlqSize = taskQueue.dlqSize()
        )
    }

    @GetMapping("/workers")
    fun listWorkers(): List<WorkerInfo> = storage.listWorkers()

    @GetMapping("/dlq")
    fun getDlq(): List<DeadLetterEntry> = runBlocking { taskQueue.getDlqEntries() }

    @PostMapping("/dlq/{id}/retry")
    fun retryDlq(@PathVariable id: String): ResponseEntity<TaskInstance> = runBlocking {
        val retried = taskQueue.retryDlqEntry(id) ?: return@runBlocking ResponseEntity.notFound().build()
        storage.saveTaskInstance(retried)
        ResponseEntity.ok(retried)
    }

    @PostMapping("/cluster/stepdown")
    fun stepDown(): Map<String, String> {
        val lease = leaseStore.getCurrentLease()
        return if (lease != null) {
            leaseStore.release(lease.leaderId, lease.fencingToken)
            mapOf("status" to "Leader lease released for failover")
        } else {
            mapOf("status" to "Stateless coordinator active - no lock release required")
        }
    }
}
