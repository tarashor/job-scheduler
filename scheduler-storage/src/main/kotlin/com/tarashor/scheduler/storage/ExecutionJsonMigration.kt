package com.tarashor.scheduler.storage

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import redis.clients.jedis.Jedis
import redis.clients.jedis.params.ScanParams
import java.sql.Statement

private const val MIGRATION_ID = "execution-json-field-names"
private const val BATCH_SIZE = 256

internal fun migratePostgresExecutionJson(statement: Statement) {
    statement.execute("CREATE TABLE IF NOT EXISTS scheduler_migrations (migration_id VARCHAR(255) PRIMARY KEY)")
    statement.executeQuery("SELECT migration_id FROM scheduler_migrations WHERE migration_id = '$MIGRATION_ID'").use {
        if (it.next()) return
    }

    migrateRows(statement, "task_executions", "execution_id", wrapped = false)
    migrateRows(statement, "outbox_events", "event_id", wrapped = true)
    statement.executeUpdate("INSERT INTO scheduler_migrations (migration_id) VALUES ('$MIGRATION_ID')")
}

private fun migrateRows(statement: Statement, table: String, idColumn: String, wrapped: Boolean) {
    val connection = statement.connection
    var lastId: String? = null
    connection.prepareStatement("UPDATE $table SET json_data = ? WHERE $idColumn = ?").use { update ->
        while (true) {
            val afterId = lastId
            val predicate = if (afterId == null) "" else "WHERE $idColumn > ?"
            val rows = connection.prepareStatement(
                "SELECT $idColumn, json_data FROM $table $predicate ORDER BY $idColumn LIMIT $BATCH_SIZE"
            ).use { select ->
                if (afterId != null) select.setString(1, afterId)
                select.executeQuery().use { result ->
                    buildList {
                        while (result.next()) add(result.getString(1) to result.getString(2))
                    }
                }
            }
            if (rows.isEmpty()) return

            for ((id, payload) in rows) {
                val migrated = renameExecutionFields(payload, wrapped) ?: continue
                update.setString(1, migrated)
                update.setString(2, id)
                update.addBatch()
            }
            update.executeBatch()
            lastId = rows.last().first
        }
    }
}

internal fun migrateRedisExecutionJson(jedis: Jedis) {
    val markerKey = "scheduler:migrations:$MIGRATION_ID"
    if (jedis.exists(markerKey)) return

    val scanParams = ScanParams().count(BATCH_SIZE)
    for (key in listOf(READY_PAYLOADS_KEY, PROCESSING_PAYLOADS_KEY, DEAD_LETTER_KEY)) {
        var cursor = ScanParams.SCAN_POINTER_START
        do {
            val page = jedis.hscan(key, cursor, scanParams)
            val updates = buildList {
                for ((id, payload) in page.result) {
                    val migrated = renameExecutionFields(payload, wrapped = key == DEAD_LETTER_KEY) ?: continue
                    add(id)
                    add(payload)
                    add(migrated)
                }
            }
            if (updates.isNotEmpty()) {
                // Another replica may have migrated these entries and started processing them.
                jedis.eval(
                    """
                    for i = 1, #ARGV, 3 do
                        if redis.call('HGET', KEYS[1], ARGV[i]) == ARGV[i + 1] then
                            redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 2])
                        end
                    end
                    """.trimIndent(),
                    listOf(key),
                    updates
                )
            }
            cursor = page.cursor
        } while (cursor != ScanParams.SCAN_POINTER_START)
    }
    jedis.set(markerKey, "1")
}

internal fun renameExecutionFields(payload: String, wrapped: Boolean): String? {
    val original = Json.parseToJsonElement(payload).jsonObject
    val fields = original.toMutableMap()
    if (wrapped) {
        val jobExecution = fields.remove("jobExecution")
        val taskInstance = fields.remove("taskInstance")
        val execution = fields["execution"] ?: jobExecution ?: taskInstance
        if (execution != null) fields["execution"] = renameQueueId(execution.jsonObject)
    } else {
        return renameQueueId(original).takeUnless { it == original }?.toString()
    }
    return JsonObject(fields).takeUnless { it == original }?.toString()
}

private fun renameQueueId(execution: JsonObject): JsonObject {
    if ("jobId" !in execution) return execution
    val fields = execution.toMutableMap()
    val jobId = fields.remove("jobId")
    if (jobId != null) fields.putIfAbsent("queueId", jobId)
    return JsonObject(fields)
}
