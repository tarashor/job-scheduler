package com.tarashor.scheduler.queue

import com.tarashor.scheduler.core.model.TaskPriority
import java.util.concurrent.atomic.AtomicInteger

internal class DispatchOrder {
    private val sharedPolls = AtomicInteger()

    fun next(urgentOnly: Boolean): List<TaskPriority> {
        if (urgentOnly) return listOf(TaskPriority.URGENT)
        // Most shared polls prefer urgent work. Give lower priorities a turn under sustained load.
        return when (sharedPolls.getAndIncrement() and 7) {
            3 -> listOf(TaskPriority.NORMAL, TaskPriority.URGENT, TaskPriority.BULK)
            7 -> listOf(TaskPriority.BULK, TaskPriority.NORMAL, TaskPriority.URGENT)
            else -> TaskPriority.entries
        }
    }
}
