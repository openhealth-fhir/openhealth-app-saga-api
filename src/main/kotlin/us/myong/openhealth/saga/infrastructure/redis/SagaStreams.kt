package us.myong.openhealth.saga.infrastructure.redis

import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import us.myong.openhealth.infrastructure.redis.RedisStreams
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.v1.SagaReply

@Component
@ConditionalOnProperty(name = ["openhealth.saga.redis", "openhealth.saga.transport"], havingValue = "true")
class SagaStreams(
    @Value("\${openhealth.streams.url}") url: String,
    @Value("\${openhealth.streams.prefix:openhealth}") prefix: String,
    private val engine: Orchestrator
) : AutoCloseable {
    private val streams = RedisStreams(url, prefix)

    fun send(context: String, command: ByteArray) = streams.send("saga:$context", command)

    @Scheduled(fixedDelay = 100)
    fun receive() {
        streams.drain("saga:replies") { engine.acknowledge(SagaReply.parseFrom(it)) }
    }

    override fun close() = streams.close()
}
