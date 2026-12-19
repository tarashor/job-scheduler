package com.tarashor.scheduler.api.application.port

import com.tarashor.scheduler.api.domain.TaskSeries
import com.tarashor.scheduler.api.domain.TaskSpec
import com.tarashor.scheduler.core.model.OutboxEvent

data class TaskSeriesRun(val task: TaskSpec, val event: OutboxEvent)

interface TaskSeriesStore {
    /** Saves the tasks, their executions, and outbox events atomically, or returns the original series on replay. */
    suspend fun saveSeries(seriesId: String, runs: List<TaskSeriesRun>): TaskSeries
}
