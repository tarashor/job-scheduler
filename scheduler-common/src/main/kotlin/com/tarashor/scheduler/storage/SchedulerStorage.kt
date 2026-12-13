package com.tarashor.scheduler.storage

/**
 * Composite Storage interface combining all domain storage ports.
 * Used when one adapter supplies several storage ports.
 */
interface SchedulerStorage : RunHistoryStore, WorkerRegistry, OutboxStore, QueueStore, TaskStore
