package com.tarashor.scheduler.api.storage

import com.tarashor.scheduler.api.model.TaskSeries
import com.tarashor.scheduler.api.model.TaskSpec
import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.storage.StorageBundle
import com.tarashor.scheduler.storage.TASK_SERIES_EVENT
import com.tarashor.scheduler.storage.inMemoryStorageBundle
import java.util.concurrent.ConcurrentHashMap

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
}

class InMemoryTaskSeriesStore(private val shared: StorageBundle, private val taskStore: TaskStore) : TaskSeriesStore {
    private val savedSeries = mutableMapOf<String, TaskSeries>()

    @Synchronized
    override fun saveSeries(series: TaskSeries): TaskSeries = savedSeries.getOrPut(series.seriesId) {
        series.runs.forEachIndexed { index, task ->
            val execution = task.toTaskExecution()
            taskStore.saveTask(task)
            shared.runHistoryStore.saveExecution(execution)
            shared.outboxStore.saveOutboxEvent(OutboxEvent(
                eventId = "task-series:${series.seriesId}:${index + 1}",
                aggregateType = TASK_SERIES_EVENT,
                aggregateId = task.taskId,
                execution = execution
            ))
        }
        series
    }
}

fun inMemoryApiStorage(): ApiStorage {
    val shared = inMemoryStorageBundle()
    val tasks = InMemoryTaskStore()
    return ApiStorage(shared, tasks, InMemoryTaskSeriesStore(shared, tasks))
}
