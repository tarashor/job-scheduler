package com.tarashor.scheduler.api.adapter.http

import kotlinx.serialization.Serializable

@Serializable
data class ClusterHealthResponse(
    val queueSize: Int,
    val dlqSize: Int
)
