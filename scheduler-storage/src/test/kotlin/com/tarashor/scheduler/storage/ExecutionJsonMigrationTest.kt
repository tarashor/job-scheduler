package com.tarashor.scheduler.storage

import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class ExecutionJsonMigrationTest {
    @Test
    fun `migration preserves unrelated payload fields and only renames model fields`() {
        val original = """
            {"id":"dlq-1","taskInstance":{"jobId":"orders","action":{"type":"Http","headers":{"jobId":"header"}}},
            "metadata":{"jobId":"unrelated"},"failedAtEpochMs":9007199254740993}
        """.trimIndent()
        val expected = """
            {"id":"dlq-1","execution":{"queueId":"orders","action":{"type":"Http","headers":{"jobId":"header"}}},
            "metadata":{"jobId":"unrelated"},"failedAtEpochMs":9007199254740993}
        """.trimIndent()
        val migrated = checkNotNull(renameExecutionFields(original, wrapped = true))
        assertEquals(Json.parseToJsonElement(expected), Json.parseToJsonElement(migrated))
        assertNull(renameExecutionFields(migrated, wrapped = true))
    }

    @Test
    fun `migration retains canonical values when both names are present`() {
        val original = """
            {"execution":{"queueId":"current","jobId":"old"},"jobExecution":{"jobId":"older"},"taskInstance":{"jobId":"oldest"}}
        """.trimIndent()
        assertEquals("""{"execution":{"queueId":"current"}}""", renameExecutionFields(original, wrapped = true))
    }
}
