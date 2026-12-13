package com.tarashor.scheduler.coordinator

import com.tarashor.scheduler.storage.StorageBundle
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.bean.override.convention.TestBean
import kotlin.test.assertNotNull

@SpringBootTest
class CoordinatorApplicationTest {

    @TestBean(methodName = "com.tarashor.scheduler.storage.InMemoryStoresKt#inMemoryStorageBundle", enforceOverride = true)
    private lateinit var storageBundle: StorageBundle

    @Autowired
    private lateinit var coordinator: SchedulerCoordinator

    @Test
    fun `contextLoads and coordinator bean is injected`() {
        assertNotNull(coordinator)
        assertNotNull(coordinator.coordinatorId)
    }
}
