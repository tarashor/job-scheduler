package com.tarashor.scheduler.worker

data class TaskExecutionResult(
    val taskInstanceId: String,
    val success: Boolean,
    val output: String? = null,
    val error: String? = null
)
