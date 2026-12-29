package us.myong.openhealth.saga.infrastructure.kafka

import java.util.concurrent.TimeUnit
import us.myong.openhealth.saga.infrastructure.redis.SagaStreams
import redis.clients.jedis.exceptions.JedisException
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import us.myong.openhealth.saga.infrastructure.jdbc.DeliveryStore
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.KafkaOperations
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.v1.*
import java.util.concurrent.atomic.AtomicLong

@Component
@ConditionalOnProperty(name = ["openhealth.saga.transport"], havingValue = "true", matchIfMissing = true)
class SagaTransport(private val delivery: DeliveryStore, private val kafka: KafkaTemplate<String, ByteArray>,
                    private val engine: Orchestrator,
                    @Value("\${openhealth.saga.pgmq:false}") private val fallback: Boolean,
                    private val streams: SagaStreams? = null) {
    private val log = LoggerFactory.getLogger(javaClass)

    private val resumeKafkaAt = AtomicLong()

    @Scheduled(fixedDelayString = "\${openhealth.saga.poll-ms:100}")
    fun deliver() {
        val item = delivery.claim(System.currentTimeMillis()) ?: return
        val cmd = SagaCommand.parseFrom(item.bytes)
        var pgmq: String? = null
        if (!publish(cmd, item.bytes)) {
            if (streams == null) {
                if (fallback) pgmq = cmd.participant
            } else try {
                streams.send(cmd.participant, item.bytes)
            } catch (redis: JedisException) {
                log.warn("Saga Redis deferred, cause={}", redis.javaClass.simpleName)
                if (fallback) pgmq = cmd.participant
            }
        }
        // Only a participant reply completes delivery. Fence stale attempts after lease expiry.
        val delay = 5000L shl (item.attempt - 1).coerceIn(0, 2)
        delivery.retry(item, System.currentTimeMillis() + delay, pgmq)
    }

    private fun publish(cmd: SagaCommand, bytes: ByteArray): Boolean {
        if (System.currentTimeMillis() < resumeKafkaAt.get()) return false
        return try {
            fun send(template: KafkaOperations<String, ByteArray>) =
                template.send("openhealth.saga.${cmd.participant}.v1", cmd.sagaId, bytes).get(18, TimeUnit.SECONDS)
            if (kafka.isTransactional) kafka.executeInTransaction { send(it) } else send(kafka)
            true
        } catch (failure: Exception) {
            if (failure is InterruptedException) {
                Thread.currentThread().interrupt()
                throw failure
            }
            if (fallback || streams != null) resumeKafkaAt.set(System.currentTimeMillis() + 5000)
            log.warn("Saga Kafka deferred, cause={}", failure.javaClass.simpleName)
            false
        }
    }

    @KafkaListener(topics = ["openhealth.saga.replies.v1"], groupId = "openhealth-orchestrator-v1")
    fun reply(bytes: ByteArray) = engine.acknowledge(SagaReply.parseFrom(bytes))

    @Scheduled(fixedDelay = 250)
    @Transactional
    fun drain() {
        if (fallback) delivery.drain(::reply)
    }

    @Scheduled(fixedDelay = 1000)
    fun expire() {
        repeat(100) { if (!engine.expire(System.currentTimeMillis())) return }
    }
}
