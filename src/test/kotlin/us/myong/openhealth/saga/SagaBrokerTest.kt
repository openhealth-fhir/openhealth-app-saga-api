package us.myong.openhealth.saga

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import us.myong.openhealth.saga.application.query.SagaQuery
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.test.annotation.DirtiesContext
import us.myong.openhealth.infrastructure.events.ReservationParticipant
import us.myong.openhealth.infrastructure.kafka.SagaKafka
import us.myong.openhealth.infrastructure.kafka.SagaReceiver
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.domain.Phase

@EmbeddedKafka(partitions = 2, topics = ["openhealth.saga.records.v1", "openhealth.saga.imaging.v1",
    "openhealth.saga.personal.v1", "openhealth.saga.care.v1", "openhealth.saga.replies.v1"],
    bootstrapServersProperty = "spring.kafka.bootstrap-servers",
    brokerProperties = ["transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"])
@SpringBootTest(properties = [
    "spring.datasource.url=jdbc:h2:mem:sagas;MODE=PostgreSQL", "spring.sql.init.mode=always",
    "spring.sql.init.schema-locations=classpath:db/saga.sql,classpath:db/saga-participant.sql",
    "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid", "spring.security.oauth2.resourceserver.jwt.audiences=test",
    "openhealth.saga.poll-ms=10", "openhealth.saga.participant=true", "openhealth.saga.instance-id=test", "logging.level.root=WARN"
])
@Import(ReservationParticipant::class, SagaKafka::class, SagaReceiver::class)
@DirtiesContext
class SagaBrokerTest {
    @Autowired lateinit var query: SagaQuery
    @Autowired lateinit var engine: Orchestrator
    @Autowired lateinit var jdbc: JdbcTemplate

    private fun await(id: String, phase: Phase) {
        val until = System.nanoTime() + 40_000_000_000L
        while (System.nanoTime() < until && query.read("test", id).phase != phase) Thread.sleep(100)
        assertEquals(phase, query.read("test", id).phase)
    }

    @Test fun fortyStepsAndFortyReverseCommands() {
        val contexts = listOf("records", "imaging", "care", "personal")
        val plan = List(40) { contexts[it % 4] + ":multi_" + it }
        val id = engine.start("test", "many-kafka", plan).id.value
        await(id, Phase.COMPLETED)
        assertEquals(40, jdbc.queryForObject("select count(*) from oh_bc_claim where saga_id=?", Int::class.java, id))
        engine.cancel("test", id)
        await(id, Phase.COMPENSATED)
        assertEquals(0, jdbc.queryForObject("select count(*) from oh_bc_claim where saga_id=?", Int::class.java, id))
        assertEquals((39 downTo 0).toList(), jdbc.queryForList(
            "select position_no from oh_saga_event where saga_id=? and phase='COMPENSATING' order by revision",
            Int::class.java, id))
    }

    @Test fun conflictCompensatesOnlyItsOwnClaims() {
        val owner = engine.start("test", "first", listOf("records:a", "imaging:shared"))
        await(owner.id.value, Phase.COMPLETED)
        val conflict = engine.start("test", "second", List(39) { "records:conflict_$it" } + "imaging:shared")
        await(conflict.id.value, Phase.COMPENSATED)
        assertEquals(81, query.read("test", conflict.id.value).revision)
        assertEquals(listOf("a", "shared"), jdbc.queryForList("select resource_key from oh_bc_claim order by resource_key", String::class.java))
        engine.cancel("test", owner.id.value)
        await(owner.id.value, Phase.COMPENSATED)
        assertEquals(0, jdbc.queryForObject("select count(*) from oh_bc_claim", Int::class.java))
    }
}
