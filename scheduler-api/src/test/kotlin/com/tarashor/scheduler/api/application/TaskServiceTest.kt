package com.tarashor.scheduler.api.application

import com.tarashor.scheduler.api.domain.*
import com.tarashor.scheduler.api.fixture.inMemoryApiStorage
import com.tarashor.scheduler.core.model.TaskStatus
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.*

class TaskServiceTest {

    @Test
    fun `test task creation, deduplication, force-run, and cancellation`() = runBlocking {
        val storage = inMemoryApiStorage()
        val shared = storage.shared
        val taskService = TaskService(
            storage.taskStore, shared.runHistoryStore, shared.outboxStore, shared.taskQueue
        )

        val futureTime = System.currentTimeMillis() + 600_000L // 10 minutes in future

        // 1. Create delayed task
        val task = taskService.createTask(TaskSpec(
            taskId = "delayed-task-1",
            maxAttempts = 0,
            scheduleTimeEpochMs = futureTime,
            target = TaskTarget.HttpRequest(
                url = "https://internal.billing/v1/invoices",
                httpMethod = "POST",
                body = "{\"invoiceId\": \"INV-999\"}"
            )
        ))

        assertEquals("delayed-task-1", task.taskId)
        assertEquals(futureTime, task.scheduleTimeEpochMs)
        assertEquals(TaskStatus.QUEUED, task.status)
        assertEquals(5, task.maxAttempts)

        // 2. Deduplication check: submitting same taskId returns existing task
        val duplicate = taskService.createTask(TaskSpec(
            taskId = "delayed-task-1",
            scheduleTimeEpochMs = futureTime + 10000,
            target = TaskTarget.HttpRequest(url = "https://different.url")
        ))
        assertEquals(task.scheduleTimeEpochMs, duplicate.scheduleTimeEpochMs)

        // 3. Force-run task now (overrides schedule delay)
        val forced = assertNotNull(taskService.runTask("delayed-task-1"))
        assertTrue(forced.scheduleTimeEpochMs <= System.currentTimeMillis())

        // 4. Delete task
        taskService.createTask(TaskSpec(taskId = "to-delete"))
        assertTrue(taskService.deleteTask("to-delete"))
        assertNull(taskService.getTask("to-delete"))
    }
}
