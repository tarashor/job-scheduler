package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.TaskExecution

/**
 * Stores execution state for individual task attempts.
 */
interface RunHistoryStore {
    fun saveExecution(instance: TaskExecution)
    fun getExecution(executionId: String): TaskExecution?
    fun findActiveExecutions(): List<TaskExecution>
}
