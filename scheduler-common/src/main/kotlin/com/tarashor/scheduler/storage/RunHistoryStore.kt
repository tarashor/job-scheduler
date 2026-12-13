package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.TaskInstance

/**
 * Stores execution state for individual task attempts.
 */
interface RunHistoryStore {
    fun saveTaskInstance(instance: TaskInstance)
    fun getTaskInstance(taskInstanceId: String): TaskInstance?
    fun findActiveTaskInstances(): List<TaskInstance>
}
