package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.TaskAction
import com.tarashor.scheduler.core.model.TaskExecution
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

internal class ShellTaskExecutor {
    private val logger = LoggerFactory.getLogger(ShellTaskExecutor::class.java)

    suspend fun execute(instance: TaskExecution, action: TaskAction.Shell): TaskExecutionResult =
        withContext(Dispatchers.IO) {
            logger.info("Executing shell command for '${instance.executionId}': ${action.command}")
            val process = ProcessBuilder("/bin/sh", "-c", action.command)
                .redirectErrorStream(true)
                .start()

            val output = process.inputStream.bufferedReader().readText()
            val finished = process.waitFor(60, TimeUnit.SECONDS)
            if (!finished) {
                process.destroyForcibly()
                return@withContext TaskExecutionResult(
                    executionId = instance.executionId,
                    success = false,
                    error = "Process forcibly terminated after 60s"
                )
            }

            val exitCode = process.exitValue()
            TaskExecutionResult(
                executionId = instance.executionId,
                success = exitCode == 0,
                output = output.trim(),
                error = if (exitCode != 0) "Process exited with code $exitCode" else null
            )
        }
}
