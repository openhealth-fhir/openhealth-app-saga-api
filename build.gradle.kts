plugins {
    alias(libs.plugins.kotlinJvm)
    alias(libs.plugins.kotlinSpring)
    alias(libs.plugins.springBoot)
    alias(libs.plugins.protobuf)
}
repositories { mavenCentral() }
kotlin { jvmToolchain(libs.versions.jdk.get().toInt()) }
dependencies {
    implementation(platform(libs.bootPlatform))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-oauth2-resource-server")
    implementation("org.springframework.kafka:spring-kafka")
    implementation("redis.clients:jedis")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    implementation(libs.protobufJava)
    runtimeOnly("org.postgresql:postgresql")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testImplementation("com.h2database:h2")
    testImplementation(libs.embeddedPg)
    if (System.getProperty("os.name").contains("Mac") && System.getProperty("os.arch") == "aarch64") {
        testRuntimeOnly("io.zonky.test.postgres:embedded-postgres-binaries-darwin-arm64v8:14.15.0")
    }
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
sourceSets.main { proto { setSrcDirs(listOf("../openhealth-grpc/proto")); include("saga.proto") } }
protobuf { protoc { artifact = "com.google.protobuf:protoc:${libs.versions.protobuf.get()}" } }
tasks.test {
    useJUnitPlatform()
    inputs.property("redisTest", providers.environmentVariable("REDIS_TEST_SERVER").orElse(""))
    inputs.property("pgmqTest", providers.environmentVariable("PGMQ_TEST_SQL").orElse(""))
}

// Exercise the exact participant used by the sibling services without adding a production dependency.
val participant = file("../openhealth-app-api")
val redisSource = participant.resolve("openhealth-infrastructure-redis/src/main/kotlin")
kotlin.sourceSets.main {
    kotlin.srcDir(redisSource)
    kotlin.include("us/myong/openhealth/saga/**", "**/RedisStreams.kt")
}
if (participant.isDirectory) {
    kotlin.sourceSets.test {
        kotlin.srcDir(participant.resolve("openhealth-infrastructure-events/src/main/kotlin"))
        kotlin.srcDir(participant.resolve("openhealth-infrastructure-kafka/src/main/kotlin"))
        kotlin.srcDir(participant.resolve("openhealth-infrastructure-pgmq/src/main/kotlin"))
        kotlin.srcDir(redisSource)
        kotlin.srcDir(participant.resolve("openhealth-infrastructure-redis/src/test/kotlin"))
        kotlin.include("**/RedisParticipant.kt", "**/TestRedis.kt", "**/SagaQueue.kt", "us/myong/openhealth/saga/**", "**/ReservationParticipant.kt", "**/SagaKafka.kt",
            "**/SagaReceiver.kt", "**/KafkaConfiguration.kt")
    }
    sourceSets.test { resources.srcDir(participant.resolve("openhealth-infrastructure-events/src/main/resources")) }
} else {
    kotlin.sourceSets.test { kotlin.exclude("**/SagaBrokerTest.kt", "**/SagaPgmqTest.kt") }
}

apply(from = "gradle/openhealth-saga.gradle.kts")
