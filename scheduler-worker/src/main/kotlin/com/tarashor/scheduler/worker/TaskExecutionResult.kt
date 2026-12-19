package com.tarashor.scheduler.worker

data class TaskExecutionResult(
    val executionId: String,
    val success: Boolean,
    val output: String? = null,
    val error: String? = null
)
