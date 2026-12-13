package com.tarashor.scheduler.api.dto

import kotlinx.serialization.Serializable

@Serializable
data class ClusterHealthResponse(
    val coordinatorId: String,
    val isLeader: Boolean,
    val fencingToken: Long,
    val queueSize: Int,
    val dlqSize: Int
)
