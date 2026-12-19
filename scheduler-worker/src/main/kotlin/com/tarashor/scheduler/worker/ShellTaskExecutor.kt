package com.tarashor.scheduler.worker

import com.tarashor.scheduler.core.model.JobAction
import com.tarashor.scheduler.core.model.TaskInstance
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

internal class ShellTaskExecutor {
    private val logger = LoggerFactory.getLogger(ShellTaskExecutor::class.java)

    suspend fun execute(instance: TaskInstance, action: JobAction.Shell): TaskExecutionResult =
        withContext(Dispatchers.IO) {
            logger.info("Executing shell command for '${instance.taskInstanceId}': ${action.command}")
            val process = ProcessBuilder("/bin/sh", "-c", action.command)
                .redirectErrorStream(true)
                .start()

            val output = process.inputStream.bufferedReader().readText()
            val finished = process.waitFor(60, TimeUnit.SECONDS)
            if (!finished) {
                process.destroyForcibly()
                return@withContext TaskExecutionResult(
                    taskInstanceId = instance.taskInstanceId,
                    success = false,
                    error = "Process forcibly terminated after 60s"
                )
            }

            val exitCode = process.exitValue()
            TaskExecutionResult(
                taskInstanceId = instance.taskInstanceId,
                success = exitCode == 0,
                output = output.trim(),
                error = if (exitCode != 0) "Process exited with code $exitCode" else null
            )
        }
}
