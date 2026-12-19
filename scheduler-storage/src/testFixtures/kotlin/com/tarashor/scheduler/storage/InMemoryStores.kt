package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.*
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import java.util.concurrent.ConcurrentHashMap

class InMemoryOutboxStore : OutboxStore {
    private val events = ConcurrentHashMap<String, OutboxEvent>()

    override fun saveOutboxEvent(event: OutboxEvent) {
        events[event.eventId] = event
    }

    override fun fetchPendingOutboxEvents(limit: Int): List<OutboxEvent> {
        return events.values
            .filter { it.status == OutboxStatus.PENDING }
            .sortedBy { it.createdAtEpochMs }
            .take(limit)
    }

    override fun markOutboxDispatched(eventId: String, dispatchedAtEpochMs: Long) {
        val current = events[eventId] ?: return
        events[eventId] = current.copy(
            status = OutboxStatus.DISPATCHED,
            dispatchedAtEpochMs = dispatchedAtEpochMs
        )
    }
}

class InMemoryRunHistoryStore : RunHistoryStore {
    private val executions = ConcurrentHashMap<String, TaskExecution>()

    override fun saveExecution(instance: TaskExecution) { executions[instance.executionId] = instance }
    override fun getExecution(executionId: String): TaskExecution? = executions[executionId]
    override fun findActiveExecutions(): List<TaskExecution> =
        executions.values.filter { it.status in setOf(TaskStatus.QUEUED, TaskStatus.RUNNING, TaskStatus.RETRYING) }
}

class InMemoryWorkerRegistry : WorkerRegistry {
    private val workers = ConcurrentHashMap<String, WorkerInfo>()
    override fun upsertWorker(worker: WorkerInfo) { workers[worker.workerId] = worker }
    override fun getWorker(workerId: String): WorkerInfo? = workers[workerId]
    override fun listWorkers(): List<WorkerInfo> = workers.values.sortedBy { it.workerId }
}

class InMemorySchedulerStorage :
    RunHistoryStore by InMemoryRunHistoryStore(),
    WorkerRegistry by InMemoryWorkerRegistry(),
    OutboxStore by InMemoryOutboxStore()

fun inMemoryStorageBundle(): StorageBundle = StorageBundle(
    taskQueue = InMemoryTaskQueue(),
    runHistoryStore = InMemoryRunHistoryStore(),
    workerRegistry = InMemoryWorkerRegistry(),
    outboxStore = InMemoryOutboxStore()
)
