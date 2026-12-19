package com.tarashor.scheduler

import com.tarashor.scheduler.core.model.OutboxEvent
import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecution
import com.tarashor.scheduler.outbox.TransactionalOutboxDispatcher
import com.tarashor.scheduler.queue.InMemoryTaskQueue
import com.tarashor.scheduler.storage.InMemoryOutboxStore
import com.tarashor.scheduler.storage.TASK_SERIES_EVENT
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class TransactionalOutboxTest {

    @Test
    fun `test in-memory outbox dispatching drains pending events`() = runBlocking {
        val outboxStore = InMemoryOutboxStore()
        val queue = InMemoryTaskQueue()
        val dispatcher = TransactionalOutboxDispatcher(outboxStore, queue)

        val task1 = TaskExecution(
            executionId = "outbox-task-1",
            runId = "run-1",
            queueId = "job-1",
            action = TaskAction.Shell("echo outbox 1"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        val event1 = OutboxEvent(
            eventId = UUID.randomUUID().toString(),
            aggregateType = TASK_SERIES_EVENT,
            aggregateId = task1.executionId,
            execution = task1
        )
        outboxStore.saveOutboxEvent(event1)

        val task2 = TaskExecution(
            executionId = "outbox-task-2",
            runId = "run-1",
            queueId = "job-1",
            action = TaskAction.Shell("echo outbox 2"),
            scheduledAtEpochMs = System.currentTimeMillis()
        )
        val event2 = OutboxEvent(
            eventId = UUID.randomUUID().toString(),
            aggregateType = TASK_SERIES_EVENT,
            aggregateId = task2.executionId,
            execution = task2
        )
        outboxStore.saveOutboxEvent(event2)

        assertEquals(2, outboxStore.fetchPendingSeriesEvents(10).size)
        assertEquals(0, queue.queueSize())

        // Run outbox dispatcher batch
        val dispatched = dispatcher.dispatchPendingBatch()
        assertEquals(2, dispatched)

        // All pending events drained and present in task queue
        assertEquals(0, outboxStore.fetchPendingSeriesEvents(10).size)
        assertEquals(2, queue.queueSize())

        val polled = queue.poll(maxWaitMs = 100)
        assertNotNull(polled)
    }
}
