package com.tarashor.scheduler.api.dto

import kotlinx.serialization.Serializable

@Serializable
data class ClusterHealthResponse(
    val queueSize: Int,
    val dlqSize: Int
)
