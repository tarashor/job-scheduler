package com.tarashor.scheduler.api.adapter.http

import jakarta.servlet.http.HttpServletRequest
import org.slf4j.LoggerFactory
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/mock/target")
class MockTargetController {
    private val logger = LoggerFactory.getLogger(MockTargetController::class.java)

    @PostMapping
    fun mockTargetPost(request: HttpServletRequest): ResponseEntity<Map<String, Any>> {
        val body = request.reader.readText()
        logger.info("Mock Target received HTTP POST with body: $body")
        return ResponseEntity.ok(mapOf(
            "status" to "SUCCESS",
            "message" to "Cloud Task executed successfully by mock target",
            "echoPayload" to body,
            "timestampEpochMs" to System.currentTimeMillis()
        ))
    }

    @GetMapping
    fun mockTargetGet(): ResponseEntity<Map<String, String>> {
        return ResponseEntity.ok(mapOf("status" to "OK", "service" to "CloudTasksMockTarget"))
    }
}
