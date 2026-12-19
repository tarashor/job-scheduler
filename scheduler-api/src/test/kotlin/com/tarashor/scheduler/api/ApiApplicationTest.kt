package com.tarashor.scheduler.api

import com.tarashor.scheduler.api.storage.ApiStorage
import com.tarashor.scheduler.api.model.TaskSpec
import com.tarashor.scheduler.api.service.TaskService
import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecution
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.bean.override.convention.TestBean
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.*

@SpringBootTest
@AutoConfigureMockMvc
class ApiApplicationTest {

    @TestBean(methodName = "com.tarashor.scheduler.api.storage.InMemoryCatalogStoresKt#inMemoryApiStorage", enforceOverride = true)
    private lateinit var apiStorage: ApiStorage

    @Autowired
    private lateinit var mockMvc: MockMvc

    @Autowired
    private lateinit var taskService: TaskService

    @Test
    fun `health reports queue metrics without leader state`() {
        mockMvc.perform(get("/api/health"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.queueSize").isNumber)
            .andExpect(jsonPath("$.dlqSize").isNumber)
            .andExpect(jsonPath("$.coordinatorId").doesNotExist())
            .andExpect(jsonPath("$.isLeader").doesNotExist())
            .andExpect(jsonPath("$.fencingToken").doesNotExist())
    }

    @Test
    fun `cluster stepdown endpoint is retired`() {
        mockMvc.perform(post("/api/cluster/stepdown")).andExpect(status().isNotFound)
    }

    @Test
    fun `dead letter entries expose the execution ID`() {
        val execution = TaskExecution(
            executionId = "failed-execution",
            queueId = "failed-tasks",
            action = TaskAction.Simulate(),
            maxRetries = 1
        )
        runBlocking {
            apiStorage.shared.taskQueue.requeueWithBackoff(execution, "Execution failed")
        }

        mockMvc.perform(get("/api/dlq"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$[?(@.execution.executionId == 'failed-execution')].execution.queueId").value("failed-tasks"))
    }

    @Test
    fun `test UI dashboard endpoint returns HTML`() {
        mockMvc.perform(get("/"))
            .andExpect(status().isOk)
            .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_HTML))
    }

    @Test
    fun `submit and manage a priority task without a queue ID`() {
        mockMvc.perform(
            post("/api/tasks")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""{"taskId":"urgent-api-task","priority":"URGENT"}""")
        )
            .andExpect(status().isCreated)
            .andExpect(jsonPath("$.priority").value("URGENT"))

        mockMvc.perform(post("/api/tasks/urgent-api-task/run"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.priority").value("URGENT"))

        mockMvc.perform(get("/api/tasks/urgent-api-task"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.priority").value("URGENT"))

        mockMvc.perform(get("/api/tasks").param("status", "QUEUED"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$[?(@.taskId == 'urgent-api-task')]").exists())

        mockMvc.perform(delete("/api/tasks/urgent-api-task")).andExpect(status().isOk)
    }

    @Test
    fun `existing tasks in named queues are accessible by task ID`() {
        val taskId = "existing-named-queue-task"
        val queueId = "existing-queue"
        runBlocking {
            taskService.createTask(queueId, TaskSpec(taskId = taskId))
        }

        mockMvc.perform(get("/api/tasks"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$[?(@.taskId == '$taskId')]").exists())

        mockMvc.perform(get("/api/tasks/{taskId}", taskId))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.queueId").value(queueId))

        mockMvc.perform(post("/api/tasks/{taskId}/run", taskId))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.queueId").value(queueId))

        mockMvc.perform(delete("/api/tasks/{taskId}", taskId)).andExpect(status().isOk)
        mockMvc.perform(get("/api/tasks/{taskId}", taskId)).andExpect(status().isNotFound)
        mockMvc.perform(post("/api/tasks/{taskId}/run", taskId)).andExpect(status().isNotFound)
        mockMvc.perform(delete("/api/tasks/{taskId}", taskId)).andExpect(status().isNotFound)
    }

    @Test
    fun `repeat schedule is planned by the API and retry keeps the original runs`() {
        val payload = """
            {
              "seriesId": "api-repeat-test",
              "task": { "scheduleTimeEpochMs": 4000000000000, "priority": "BULK" },
              "count": 3,
              "intervalMs": 60000
            }
        """.trimIndent()

        repeat(2) {
            mockMvc.perform(post("/api/tasks/series").contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isCreated)
                .andExpect(jsonPath("$.runs.length()").value(3))
                .andExpect(jsonPath("$.runs[0].taskId").value("api-repeat-test-1"))
                .andExpect(jsonPath("$.runs[1].scheduleTimeEpochMs").value(4000000060000L))
                .andExpect(jsonPath("$.runs[2].scheduleTimeEpochMs").value(4000000120000L))
                .andExpect(jsonPath("$.runs[2].priority").value("BULK"))
        }

        mockMvc.perform(post("/api/tasks/series").contentType(MediaType.APPLICATION_JSON)
            .content(payload.replace("60000", "0"))).andExpect(status().isBadRequest)
    }

    @Test
    fun `legacy job and batch API routes are retired`() {
        mockMvc.perform(get("/api/jobs")).andExpect(status().isNotFound)
        mockMvc.perform(post("/api/jobs").contentType(MediaType.APPLICATION_JSON).content("{}"))
            .andExpect(status().isNotFound)
        mockMvc.perform(get("/api/runs")).andExpect(status().isNotFound)
        mockMvc.perform(post("/api/samples/job")).andExpect(status().isNotFound)
    }

    @Test
    fun `queue catalog and HTTP target endpoints remain available`() {
        // 1. Create a queue by name and accept older payloads with server defaults.
        mockMvc.perform(
            post("/api/queues")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""{"queueId":"email-notifications"}""")
        )
            .andExpect(status().isCreated)
            .andExpect(jsonPath("$.queueId").value("email-notifications"))

        val legacyQueuePayload = """
            {
              "queueId": "legacy-client-queue",
              "rateLimits": {
                "maxDispatchesPerSecond": 15.0,
                "maxConcurrentDispatches": 3
              },
              "retryConfig": {
                "maxAttempts": 4
              }
            }
        """.trimIndent()

        mockMvc.perform(
            post("/api/queues")
                .contentType(MediaType.APPLICATION_JSON)
                .content(legacyQueuePayload)
        )
            .andExpect(status().isCreated)
            .andExpect(jsonPath("$.queueId").value("legacy-client-queue"))
            .andExpect(jsonPath("$.rateLimits.maxDispatchesPerSecond").value(50.0))
            .andExpect(jsonPath("$.retryConfig.maxAttempts").value(5))

        // 2. List queues
        mockMvc.perform(get("/api/queues"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$[?(@.queueId == 'email-notifications')]").exists())

        // 3. Create task with HTTP target
        val taskPayload = """
            {
              "taskId": "welcome-email-user-123",
              "target": {
                "type": "HttpRequest",
                "url": "http://localhost:8080/api/mock/target",
                "httpMethod": "POST",
                "body": "{\"userId\": 123, \"template\": \"welcome\"}"
              }
            }
        """.trimIndent()

        mockMvc.perform(
            post("/api/tasks")
                .contentType(MediaType.APPLICATION_JSON)
                .content(taskPayload)
        )
            .andExpect(status().isCreated)
            .andExpect(jsonPath("$.taskId").value("welcome-email-user-123"))
            .andExpect(jsonPath("$.queueId").value("default"))
            .andExpect(jsonPath("$.status").value("QUEUED"))

        // 4. Pause queue
        mockMvc.perform(post("/api/queues/email-notifications/pause"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.state").value("PAUSED"))

        // 5. Resume queue
        mockMvc.perform(post("/api/queues/email-notifications/resume"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.state").value("RUNNING"))

        // 6. Test Mock Target
        mockMvc.perform(
            post("/api/mock/target")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"event\": \"ping\"}")
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.status").value("SUCCESS"))
    }

    @Test
    fun `queue-specific task routes are retired`() {
        val tasks = "/api/queues/default/tasks"
        val task = "$tasks/retired-route-task"
        mockMvc.perform(get(tasks)).andExpect(status().isNotFound)
        mockMvc.perform(post(tasks).contentType(MediaType.APPLICATION_JSON).content("{}"))
            .andExpect(status().isNotFound)
        mockMvc.perform(get(task)).andExpect(status().isNotFound)
        mockMvc.perform(post("$task/run")).andExpect(status().isNotFound)
        mockMvc.perform(delete(task)).andExpect(status().isNotFound)
    }
}

