package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.*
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
    private val taskInstances = ConcurrentHashMap<String, TaskInstance>()

    override fun saveTaskInstance(instance: TaskInstance) { taskInstances[instance.taskInstanceId] = instance }
    override fun getTaskInstance(taskInstanceId: String): TaskInstance? = taskInstances[taskInstanceId]
    override fun findActiveTaskInstances(): List<TaskInstance> =
        taskInstances.values.filter { it.status in setOf(TaskStatus.QUEUED, TaskStatus.RUNNING, TaskStatus.RETRYING) }
}

class InMemoryWorkerRegistry : WorkerRegistry {
    private val workers = ConcurrentHashMap<String, WorkerInfo>()
    override fun upsertWorker(worker: WorkerInfo) { workers[worker.workerId] = worker }
    override fun getWorker(workerId: String): WorkerInfo? = workers[workerId]
    override fun listWorkers(): List<WorkerInfo> = workers.values.sortedBy { it.workerId }
}

class InMemoryQueueStore : QueueStore {
    private val queues = ConcurrentHashMap<String, QueueSpec>()
    init {
        queues["default"] = QueueSpec(queueId = "default")
    }
    override fun saveQueue(queue: QueueSpec) { queues[queue.queueId] = queue }
    override fun getQueue(queueId: String): QueueSpec? = queues[queueId]
    override fun listQueues(): List<QueueSpec> = queues.values.sortedBy { it.queueId }
    override fun deleteQueue(queueId: String): Boolean = queues.remove(queueId) != null
}

class InMemoryTaskStore : TaskStore {
    private val tasks = ConcurrentHashMap<String, TaskSpec>()
    override fun saveTask(task: TaskSpec) { tasks[task.taskId] = task }
    override fun getTask(taskId: String): TaskSpec? = tasks[taskId]
    override fun listTasks(queueId: String?, status: TaskStatus?, limit: Int): List<TaskSpec> {
        return tasks.values
            .filter { (queueId == null || it.queueId == queueId) && (status == null || it.status == status) }
            .sortedByDescending { it.createdAtEpochMs }
            .take(limit)
    }
    override fun deleteTask(taskId: String): Boolean = tasks.remove(taskId) != null
    override fun purgeQueue(queueId: String): Int {
        val toRemove = tasks.values.filter { it.queueId == queueId && it.status in setOf(TaskStatus.QUEUED, TaskStatus.SCHEDULED) }
        toRemove.forEach { tasks.remove(it.taskId) }
        return toRemove.size
    }
}

class InMemorySchedulerStorage : SchedulerStorage by CompositeSchedulerStorage(
    runHistoryStore = InMemoryRunHistoryStore(),
    workerRegistry = InMemoryWorkerRegistry()
)
