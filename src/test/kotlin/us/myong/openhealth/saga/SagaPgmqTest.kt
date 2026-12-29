package us.myong.openhealth.saga

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import java.io.File
import us.myong.openhealth.saga.infrastructure.jdbc.DeliveryStore
import java.security.MessageDigest
import java.util.HexFormat
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import us.myong.openhealth.saga.application.query.SagaQuery
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import org.mockito.Mockito
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.transaction.support.TransactionTemplate
import us.myong.openhealth.infrastructure.events.ReservationParticipant
import us.myong.openhealth.infrastructure.pgmq.SagaQueue
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.domain.Phase
import us.myong.openhealth.saga.infrastructure.jdbc.SagaStore
import us.myong.openhealth.saga.infrastructure.jdbc.JdbcSagaProjection
import us.myong.openhealth.saga.infrastructure.kafka.SagaTransport

class SagaPgmqTest {
    @Test
    @EnabledIfEnvironmentVariable(named = "PGMQ_TEST_SQL", matches = ".+")
    fun rollbackAndReplayOnPostgres() {
        val script = File(System.getenv("PGMQ_TEST_SQL")).readBytes()
        assertEquals("65b9302faa660539584769a572b57f2df76ccf1b3a2153c37cefc57b8db633e9",
            HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(script)))
        EmbeddedPostgres.start().use { pg ->
            val source = pg.postgresDatabase
            val db = JdbcTemplate(source)
            val tx = TransactionTemplate(JdbcTransactionManager(source))
            db.execute(script.decodeToString())
            for (queue in listOf("records", "imaging", "care", "personal", "replies"))
                db.execute("select pgmq.create('saga_$queue')")
            for (schema in listOf("saga", "saga-participant")) db.execute(javaClass.getResource("/db/$schema.sql")!!.readText())
            val query = SagaQuery(JdbcSagaProjection(db))
            val engine = Orchestrator(SagaStore(db))
            @Suppress("UNCHECKED_CAST")
            val kafka = Mockito.mock(KafkaTemplate::class.java) as KafkaTemplate<String, ByteArray>
            Mockito.doThrow(IllegalStateException("offline")).`when`(kafka)
                .send(Mockito.anyString(), Mockito.anyString(), Mockito.any(ByteArray::class.java))
            val relay = SagaTransport(DeliveryStore(db), kafka, engine, true)
            val receiver = SagaQueue(db, ReservationParticipant(db, "all"))
            val pool = java.util.concurrent.Executors.newFixedThreadPool(8)
            try {
                val distinct = (1..48).map { n -> pool.submit<String> {
                    tx.execute { status ->
                        val created = engine.start("parallel", "op_$n", listOf("personal:r_$n", "care:c_$n"))
                        if (n % 2 == 0) status.setRollbackOnly()
                        created.id.value
                    }!!
                } }.map { it.get(15, java.util.concurrent.TimeUnit.SECONDS) }
                for (table in listOf("oh_saga_stream", "oh_saga", "oh_saga_event", "oh_saga_outbox")) {
                    assertEquals(24, db.queryForObject("select count(*) from $table", Int::class.java))
                }
                val committed = distinct.filterIndexed { index, _ -> index % 2 == 0 }
                committed.map { id -> pool.submit { tx.executeWithoutResult { engine.cancel("parallel", id) } } }
                    .forEach { it.get(15, java.util.concurrent.TimeUnit.SECONDS) }
                repeat(24) {
                    tx.executeWithoutResult { relay.deliver() }
                    tx.executeWithoutResult { receiver.receive() }
                    tx.executeWithoutResult { relay.drain() }
                }
                assertTrue(committed.all { query.read("parallel", it).phase == Phase.COMPENSATED })
                val starts = (1..48).map { pool.submit<String> {
                    tx.execute { engine.start("owner", "concurrent", listOf("personal:unique", "care:unique")) }!!.id.value
                } }
                val id = starts.map { it.get(15, java.util.concurrent.TimeUnit.SECONDS) }.distinct().single()
                assertEquals(1, db.queryForObject("select count(*) from oh_saga_event where saga_id=?", Int::class.java, id))
                assertEquals(1, db.queryForObject("select count(*) from oh_saga_outbox where saga_id=?", Int::class.java, id))
                tx.executeWithoutResult { engine.cancel("owner", id) }
                tx.executeWithoutResult { relay.deliver() }
                tx.executeWithoutResult { receiver.receive() }
                tx.executeWithoutResult { relay.drain() }
                assertEquals(Phase.COMPENSATED, query.read("owner", id).phase)
            } finally { pool.shutdownNow() }
            val saga = tx.execute { engine.start("owner", "failover", List(48) { "care:resource_$it" }) }!!
            fun step() {
                tx.executeWithoutResult { relay.deliver() }
                tx.executeWithoutResult { receiver.receive() }
                tx.executeWithoutResult { relay.drain() }
            }
            tx.executeWithoutResult { relay.deliver(); it.setRollbackOnly() }
            assertEquals(0, db.queryForObject("select count(*) from pgmq.q_saga_care", Int::class.java))
            repeat(48) { step() }
            assertEquals(Phase.COMPLETED, query.read("owner", saga.id.value).phase)
            tx.executeWithoutResult { engine.cancel("owner", saga.id.value) }
            repeat(48) { step() }
            assertEquals(Phase.COMPENSATED, query.read("owner", saga.id.value).phase)
            assertEquals(0, db.queryForObject("select count(*) from oh_bc_claim", Int::class.java))
        }
    }
}
