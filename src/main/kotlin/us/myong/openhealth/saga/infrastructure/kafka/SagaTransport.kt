package us.myong.openhealth.saga.infrastructure.kafka

import java.util.concurrent.TimeUnit
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import us.myong.openhealth.saga.infrastructure.jdbc.DeliveryStore
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.v1.*

@Component
@ConditionalOnProperty(name = ["openhealth.saga.transport"], havingValue = "true", matchIfMissing = true)
class SagaTransport(private val delivery: DeliveryStore, private val kafka: KafkaTemplate<String, ByteArray>,
                    private val engine: Orchestrator,
                    @Value("\${openhealth.saga.pgmq:false}") private val fallback: Boolean) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "\${openhealth.saga.poll-ms:100}")
    @Transactional
    fun deliver() {
        val bytes = delivery.claim(System.currentTimeMillis()) ?: return
        val cmd = SagaCommand.parseFrom(bytes)
        try {
            fun send(template: org.springframework.kafka.core.KafkaOperations<String, ByteArray>) =
                template.send("openhealth.saga.${cmd.participant}.v1", cmd.sagaId, bytes).get(15, TimeUnit.SECONDS)
            if (kafka.isTransactional) kafka.executeInTransaction { send(it) } else send(kafka)
        } catch (failure: Exception) {
            if (failure is InterruptedException) {
                Thread.currentThread().interrupt()
                throw failure
            }
            if (fallback) delivery.send(cmd.participant, bytes)
            log.warn("Saga transport failed, fallback={}, cause={}", fallback, failure.javaClass.simpleName)
        }
        // Wait for the participant, never equate a broker acknowledgement with a completed step.
        delivery.retry(cmd.commandId, System.currentTimeMillis() + 5000)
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
