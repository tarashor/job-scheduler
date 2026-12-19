plugins {
    `java-library`
    `java-test-fixtures`
}

dependencies {
    api(project(":scheduler-core"))
    implementation("org.postgresql:postgresql:42.7.5")
    implementation("com.zaxxer:HikariCP:6.2.1")
    implementation("redis.clients:jedis:5.2.0")
    testFixturesImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")
    testFixturesImplementation("org.slf4j:slf4j-api:2.0.17")
    testRuntimeOnly("org.xerial:sqlite-jdbc:3.49.1.0")
}
