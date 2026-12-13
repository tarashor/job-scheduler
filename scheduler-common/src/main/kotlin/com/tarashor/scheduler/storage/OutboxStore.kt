package com.tarashor.scheduler.storage

import com.tarashor.scheduler.core.model.OutboxEvent

const val TASK_SERIES_EVENT = "TASK_SERIES_RUN"

/**
 * Domain Port for transactional outbox event persistence and guaranteed at-least-once dispatch.
 */
interface OutboxStore {
    fun saveOutboxEvent(event: OutboxEvent)
    fun fetchPendingOutboxEvents(limit: Int = 100): List<OutboxEvent>
    fun fetchPendingSeriesEvents(limit: Int): List<OutboxEvent> =
        fetchPendingOutboxEvents(Int.MAX_VALUE).filter { it.aggregateType == TASK_SERIES_EVENT }.take(limit)
    fun markOutboxDispatched(eventId: String, dispatchedAtEpochMs: Long = System.currentTimeMillis())
}
