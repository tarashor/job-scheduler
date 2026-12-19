package com.tarashor.scheduler.api.fixture

import com.tarashor.scheduler.api.application.port.TaskSeriesRun
import com.tarashor.scheduler.api.application.port.TaskSeriesStore
import com.tarashor.scheduler.api.application.port.TaskStore
import com.tarashor.scheduler.api.bootstrap.ApiStorage
import com.tarashor.scheduler.api.domain.TaskSeries
import com.tarashor.scheduler.api.domain.TaskSpec
import com.tarashor.scheduler.core.model.TaskStatus
import com.tarashor.scheduler.storage.StorageBundle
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

    override suspend fun saveSeries(seriesId: String, runs: List<TaskSeriesRun>): TaskSeries = synchronized(savedSeries) {
        savedSeries.getOrPut(seriesId) {
            for ((task, event) in runs) {
                taskStore.saveTask(task)
                shared.runHistoryStore.saveExecution(event.execution)
                shared.outboxStore.saveOutboxEvent(event)
            }
            TaskSeries(seriesId, runs.map { it.task })
        }
    }
}

fun inMemoryApiStorage(): ApiStorage {
    val shared = inMemoryStorageBundle()
    val tasks = InMemoryTaskStore()
    return ApiStorage(shared, tasks, InMemoryTaskSeriesStore(shared, tasks))
}
