package com.tarashor.scheduler.api.storage

import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.api.model.TaskSeries
import com.tarashor.scheduler.storage.TASK_SERIES_EVENT
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.sql.Connection

interface TaskSeriesStore {
    fun saveSeries(series: TaskSeries): TaskSeries
}

internal class JdbcTaskSeriesStore(private val connect: () -> Connection) : TaskSeriesStore {
    private val json = Json { ignoreUnknownKeys = true }

    override fun saveSeries(series: TaskSeries): TaskSeries = connect().use { conn ->
        conn.autoCommit = false
        try {
            val inserted = conn.prepareStatement(
                "INSERT INTO cloud_task_series (series_id, json_data) VALUES (?, ?) ON CONFLICT (series_id) DO NOTHING"
            ).use { stmt ->
                stmt.setString(1, series.seriesId)
                stmt.setString(2, json.encodeToString(series))
                stmt.executeUpdate() == 1
            }
            val result = if (inserted) {
                saveRuns(conn, series)
                series
            } else {
                conn.prepareStatement("SELECT json_data FROM cloud_task_series WHERE series_id = ?").use { stmt ->
                    stmt.setString(1, series.seriesId)
                    stmt.executeQuery().use { rows ->
                        check(rows.next()) { "Saved series '${series.seriesId}' was not found" }
                        json.decodeFromString<TaskSeries>(rows.getString(1))
                    }
                }
            }
            conn.commit()
            result
        } catch (e: Exception) {
            conn.rollback()
            throw e
        }
    }

    private fun saveRuns(conn: Connection, series: TaskSeries) {
        conn.prepareStatement(
            "INSERT INTO cloud_tasks (task_id, queue_id, status, schedule_time, created_at, json_data) VALUES (?, ?, ?, ?, ?, ?)"
        ).use { tasks ->
            conn.prepareStatement(
                "INSERT INTO task_instances (instance_id, run_id, job_id, task_id, status, scheduled_at, json_data) VALUES (?, ?, ?, ?, ?, ?, ?)"
            ).use { executions ->
                conn.prepareStatement(
                    "INSERT INTO outbox_events (event_id, aggregate_id, status, created_at, json_data) VALUES (?, ?, ?, ?, ?)"
                ).use { outbox ->
                    for ((index, task) in series.runs.withIndex()) {
                        val execution = task.toJobExecution()
                        val event = OutboxEvent(
                            eventId = "task-series:${series.seriesId}:${index + 1}",
                            aggregateType = TASK_SERIES_EVENT,
                            aggregateId = task.taskId,
                            jobExecution = execution
                        )
                        tasks.setString(1, task.taskId)
                        tasks.setString(2, task.queueId)
                        tasks.setString(3, task.status.name)
                        tasks.setLong(4, task.scheduledAtEpochMs)
                        tasks.setLong(5, task.createdAtEpochMs)
                        tasks.setString(6, json.encodeToString(task))
                        tasks.addBatch()

                        executions.setString(1, execution.executionId)
                        executions.setString(2, execution.runId)
                        executions.setString(3, execution.jobId)
                        executions.setString(4, execution.taskId)
                        executions.setString(5, execution.status.name)
                        executions.setLong(6, execution.scheduledAtEpochMs)
                        executions.setString(7, json.encodeToString(execution))
                        executions.addBatch()

                        outbox.setString(1, event.eventId)
                        outbox.setString(2, event.aggregateId)
                        outbox.setString(3, event.status.name)
                        outbox.setLong(4, event.createdAtEpochMs)
                        outbox.setString(5, json.encodeToString(event))
                        outbox.addBatch()
                    }
                    tasks.executeBatch()
                    executions.executeBatch()
                    outbox.executeBatch()
                }
            }
        }
    }
}
