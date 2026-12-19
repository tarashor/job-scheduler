package com.tarashor.scheduler.api.adapter.postgres

import com.tarashor.scheduler.api.adapter.serialization.TaskSeriesData
import com.tarashor.scheduler.api.adapter.serialization.toData
import com.tarashor.scheduler.api.adapter.serialization.toDomain
import com.tarashor.scheduler.api.application.port.TaskSeriesRun
import com.tarashor.scheduler.api.application.port.TaskSeriesStore
import com.tarashor.scheduler.api.domain.TaskSeries
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.sql.Connection

internal class JdbcTaskSeriesStore(private val connect: () -> Connection) : TaskSeriesStore {
    private val json = Json { ignoreUnknownKeys = true }

    override suspend fun saveSeries(seriesId: String, runs: List<TaskSeriesRun>): TaskSeries = withContext(Dispatchers.IO) {
        connect().use { conn -> saveSeries(conn, seriesId, runs) }
    }

    private fun saveSeries(conn: Connection, seriesId: String, runs: List<TaskSeriesRun>): TaskSeries {
        conn.autoCommit = false
        val series = TaskSeries(seriesId, runs.map { it.task })
        try {
            val inserted = conn.prepareStatement(
                "INSERT INTO cloud_task_series (series_id, json_data) VALUES (?, ?) ON CONFLICT (series_id) DO NOTHING"
            ).use { stmt ->
                stmt.setString(1, series.seriesId)
                stmt.setString(2, json.encodeToString(series.toData()))
                stmt.executeUpdate() == 1
            }
            val result = if (inserted) {
                saveRuns(conn, runs)
                series
            } else {
                conn.prepareStatement("SELECT json_data FROM cloud_task_series WHERE series_id = ?").use { stmt ->
                    stmt.setString(1, series.seriesId)
                    stmt.executeQuery().use { rows ->
                        check(rows.next()) { "Saved series '${series.seriesId}' was not found" }
                        json.decodeFromString<TaskSeriesData>(rows.getString(1)).toDomain()
                    }
                }
            }
            conn.commit()
            return result
        } catch (e: Exception) {
            conn.rollback()
            throw e
        }
    }

    private fun saveRuns(conn: Connection, runs: List<TaskSeriesRun>) {
        conn.prepareStatement(
            "INSERT INTO cloud_tasks (task_id, queue_id, status, schedule_time, created_at, json_data) VALUES (?, ?, ?, ?, ?, ?)"
        ).use { tasks ->
            conn.prepareStatement(
                "INSERT INTO task_executions (execution_id, run_id, queue_id, task_id, status, scheduled_at, json_data) VALUES (?, ?, ?, ?, ?, ?, ?)"
            ).use { executions ->
                conn.prepareStatement(
                    "INSERT INTO outbox_events (event_id, aggregate_id, status, created_at, json_data) VALUES (?, ?, ?, ?, ?)"
                ).use { outbox ->
                    for ((task, event) in runs) {
                        val execution = event.execution
                        tasks.setString(1, task.taskId)
                        tasks.setString(2, task.queueId)
                        tasks.setString(3, task.status.name)
                        tasks.setLong(4, task.scheduledAtEpochMs)
                        tasks.setLong(5, task.createdAtEpochMs)
                        tasks.setString(6, json.encodeToString(task.toData()))
                        tasks.addBatch()

                        executions.setString(1, execution.executionId)
                        executions.setString(2, execution.runId)
                        executions.setString(3, execution.queueId)
                        executions.setString(4, task.taskId)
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
