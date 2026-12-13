package com.tarashor.scheduler.storage

/**
 * Composite implementation of SchedulerStorage that delegates each domain concern
 * to its dedicated microservice store.
 */
class CompositeSchedulerStorage(
    runHistoryStore: RunHistoryStore,
    workerRegistry: WorkerRegistry,
    outboxStore: OutboxStore = InMemoryOutboxStore(),
    queueStore: QueueStore = InMemoryQueueStore(),
    taskStore: TaskStore = InMemoryTaskStore()
) : SchedulerStorage,
    RunHistoryStore by runHistoryStore,
    WorkerRegistry by workerRegistry,
    OutboxStore by outboxStore,
    QueueStore by queueStore,
    TaskStore by taskStore

