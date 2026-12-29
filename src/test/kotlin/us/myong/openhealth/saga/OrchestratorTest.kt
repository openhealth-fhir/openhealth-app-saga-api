package us.myong.openhealth.saga

import java.util.UUID
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import us.myong.openhealth.saga.application.query.SagaQuery
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.domain.*
import us.myong.openhealth.saga.infrastructure.jdbc.SagaStore
import us.myong.openhealth.saga.infrastructure.jdbc.JdbcSagaProjection
import us.myong.openhealth.saga.v1.*

class OrchestratorTest {
    private val source = DriverManagerDataSource("jdbc:h2:mem:${UUID.randomUUID()};MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
    private val db = JdbcTemplate(source)
    private val tx = TransactionTemplate(JdbcTransactionManager(source))
    private val query = SagaQuery(JdbcSagaProjection(db))
    private val engine = Orchestrator(SagaStore(db))
    private val plan = listOf("records:one", "imaging:two", "care:three")
    init { db.execute(javaClass.getResource("/db/saga.sql")!!.readText()) }

    private fun start() = tx.execute { engine.start("owner", "request", plan) }!!
    private fun respond(pass: Boolean): SagaReply {
        val cmd = SagaCommand.parseFrom(db.queryForObject("select payload from oh_saga_outbox where done=false", ByteArray::class.java))
        val reply = SagaReply.newBuilder().setSagaId(cmd.sagaId).setCommandId(cmd.commandId)
            .setStep(cmd.step).setParticipant(cmd.participant).setSuccess(pass).setCompensate(cmd.compensate).build()
        tx.executeWithoutResult { engine.acknowledge(reply) }
        return reply
    }

    @Test fun forwardAndReverse() {
        val first = start()
        assertEquals(first, start())
        assertThrows(RequestConflict::class.java) { engine.start("owner", "request", plan.reversed()) }
        assertThrows(UnknownSaga::class.java) { query.read("other", first.id.value) }
        val ack = respond(true)
        engine.acknowledge(ack)
        assertEquals(1, start().position)
        respond(true)
        respond(false)
        assertEquals(Phase.COMPENSATING, start().phase)
        assertEquals(listOf(2, 1, 0), List(3) { respond(true).step })
        assertEquals(Phase.COMPENSATED, start().phase)
        assertEquals(0, db.queryForObject("select count(*) from oh_saga_outbox where done=false", Int::class.java))
    }

    @Test fun timeoutsAndRecovery() {
        val first = start()
        engine.expire(System.currentTimeMillis() + 61000)
        assertTrue(start().undo)
        respond(false)
        assertEquals(Phase.REVIEW, start().phase)
        engine.cancel("owner", first.id.value)
        respond(true)
        assertEquals(Phase.COMPENSATED, start().phase)
    }

    @Test fun completedCanBeReleased() {
        val id = start().id.value
        repeat(3) { respond(true) }
        assertEquals(Phase.COMPLETED, start().phase)
        engine.cancel("owner", id)
        assertTrue(respond(true).compensate)
    }

    @Test fun failureAtStep64ReplaysAndRebuildsWithoutRepublishing() {
        val big = List(64) { "records:item_$it" }
        val id = tx.execute { engine.start("owner", "large", big) }!!.id.value
        repeat(63) { respond(true) }
        respond(false)
        val order = List(64) { respond(true).step }
        assertEquals((63 downTo 0).toList(), order)
        val expected = query.read("owner", id)
        assertEquals(Phase.COMPENSATED, expected.phase)
        assertEquals(129, expected.revision)
        assertEquals((101..129).toList(), query.events("owner", id, 100, 100).map { it.revision })
        assertThrows(UnknownSaga::class.java) { query.events("other", id, 0, 100) }
        db.update("UPDATE oh_saga SET revision=1,phase='RUNNING' WHERE id=?", id)
        tx.executeWithoutResult { SagaStore(db).rebuild(id) }
        assertEquals(expected, query.read("owner", id))
        assertEquals(128, db.queryForObject("select count(*) from oh_saga_outbox", Int::class.java))
        assertEquals(0, db.queryForObject("select count(*) from oh_saga_outbox where done=false", Int::class.java))
    }

    @Test fun rejectsDuplicateTargetsAndOversizePlan() {
        assertThrows(IllegalArgumentException::class.java) { engine.start("owner","dup",listOf("care:a","care:a")) }
        assertThrows(IllegalArgumentException::class.java) { engine.start("owner","large",List(129) { "care:item_$it" }) }
    }

    @Test fun inconsistentHistoryFailsClosed() {
        val id = start().id.value
        respond(true)
        db.update("UPDATE oh_saga_event SET phase='COMPLETED' WHERE revision=2")
        assertThrows(IllegalStateException::class.java) {
            tx.executeWithoutResult { engine.cancel("owner", id) }
        }
        assertEquals(2, query.read("owner", id).revision)
    }

    @Test fun atomicStart() {
        tx.executeWithoutResult { engine.start("owner", "request", plan); it.setRollbackOnly() }
        for (table in listOf("oh_saga_stream", "oh_saga", "oh_saga_event", "oh_saga_outbox"))
            assertEquals(0, db.queryForObject("select count(*) from $table", Int::class.java))
    }
}
