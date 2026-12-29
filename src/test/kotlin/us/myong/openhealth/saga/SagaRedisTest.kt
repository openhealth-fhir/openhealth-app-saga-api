package us.myong.openhealth.saga

import java.io.File
import java.security.MessageDigest
import java.util.HexFormat
import us.myong.openhealth.infrastructure.pgmq.SagaQueue
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import org.mockito.Mockito
import org.springframework.aop.framework.ProxyFactory
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource
import org.springframework.transaction.interceptor.TransactionInterceptor
import org.springframework.transaction.support.TransactionTemplate
import us.myong.openhealth.infrastructure.events.ReservationParticipant
import us.myong.openhealth.infrastructure.redis.RedisParticipant
import us.myong.openhealth.infrastructure.redis.TestRedis
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.application.query.SagaQuery
import us.myong.openhealth.saga.domain.Phase
import us.myong.openhealth.saga.infrastructure.jdbc.*
import us.myong.openhealth.saga.infrastructure.kafka.SagaTransport
import us.myong.openhealth.saga.infrastructure.redis.SagaStreams

class SagaRedisTest {
    @Suppress("UNCHECKED_CAST")
    private fun <T : Any> transactional(db: JdbcTemplate, target: T): T {
        val advice = TransactionInterceptor().apply {
            transactionManager = JdbcTransactionManager(db.dataSource!!)
            setTransactionAttributeSource(AnnotationTransactionAttributeSource())
            afterPropertiesSet()
        }
        return ProxyFactory(target).apply { isProxyTargetClass = true; addAdvice(advice) }.proxy as T
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "REDIS_TEST_SERVER", matches = ".+")
    fun separateDatabasesAndDuplicateCommands() = TestRedis.run { url ->
        EmbeddedPostgres.start().use { pg ->
            val db = JdbcTemplate(pg.postgresDatabase)
            db.execute("CREATE DATABASE participant")
            val bc = JdbcTemplate(pg.getDatabase("postgres", "participant"))
            db.execute(javaClass.getResource("/db/saga.sql")!!.readText())
            bc.execute(javaClass.getResource("/db/saga-participant.sql")!!.readText())
            val engine = transactional(db, Orchestrator(SagaStore(db)))
            val participant = transactional(bc, ReservationParticipant(bc, "all"))
            val query = SagaQuery(JdbcSagaProjection(db))
            @Suppress("UNCHECKED_CAST")
            val kafka = Mockito.mock(KafkaTemplate::class.java) as KafkaTemplate<String, ByteArray>
            Mockito.doThrow(IllegalStateException("offline")).`when`(kafka)
                .send(Mockito.anyString(), Mockito.anyString(), Mockito.any(ByteArray::class.java))
            SagaStreams(url, "test", engine).use { replies ->
                val relay = SagaTransport(transactional(db, DeliveryStore(db)), kafka, engine, false, replies)
                RedisParticipant(url, "test", participant).use { receiver ->
                    val contexts = listOf("care", "records", "imaging", "personal")
                    val id = engine.start("owner", "redis", List(48) { contexts[it % 4] + ":r_$it" }).id.value
                    fun step() {
                        relay.deliver()
                        receiver.receive()
                        replies.receive()
                    }
                    relay.deliver()
                    db.update("UPDATE oh_saga_outbox SET due=0 WHERE NOT done")
                    step()
                    receiver.receive()
                    replies.receive()
                    assertEquals(1, bc.queryForObject("SELECT count(*) FROM oh_bc_claim", Int::class.java))
                    repeat(47) { step() }
                    assertEquals(Phase.COMPLETED, query.read("owner", id).phase)
                    assertEquals(48, bc.queryForObject("SELECT count(*) FROM oh_bc_claim", Int::class.java))
                    engine.cancel("owner", id)
                    repeat(48) { step() }
                    assertEquals(Phase.COMPENSATED, query.read("owner", id).phase)
                    assertEquals(0, bc.queryForObject("SELECT count(*) FROM oh_bc_claim", Int::class.java))
                    assertEquals(0, db.queryForObject("SELECT count(*) FROM oh_saga_outbox WHERE NOT done", Int::class.java))
                }
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "REDIS_TEST_SERVER", matches = ".+")
    @EnabledIfEnvironmentVariable(named = "PGMQ_TEST_SQL", matches = ".+")
    fun bothBrokersUnavailableAndStaleClaim() {
        var stopped = ""
        TestRedis.run { stopped = it }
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
            val store = transactional(db, DeliveryStore(db))
            val id = tx.execute { engine.start("owner", "cascade", listOf("care:first", "records:second")) }!!.id.value
            val now = System.currentTimeMillis() + 1000
            val old = store.claim(now)!!
            assertNull(store.claim(now + 29999))
            val current = store.claim(now + 30001)!!
            store.retry(old, 0, "care")
            assertEquals(0, db.queryForObject("select count(*) from pgmq.q_saga_care", Int::class.java))
            store.retry(current, 0, null)
            val receiver = SagaQueue(db, ReservationParticipant(db, "all"))
            SagaStreams(stopped, "test", engine).use { unavailable ->
                val relay = SagaTransport(store, kafka, engine, true, unavailable)
                fun step() {
                    relay.deliver()
                    tx.executeWithoutResult { receiver.receive() }
                    tx.executeWithoutResult { relay.drain() }
                }
                repeat(2) { step() }
                assertEquals(Phase.COMPLETED, query.read("owner", id).phase)
                tx.executeWithoutResult { engine.cancel("owner", id) }
                repeat(2) { step() }
                assertEquals(Phase.COMPENSATED, query.read("owner", id).phase)
                assertEquals(0, db.queryForObject("SELECT count(*) FROM oh_bc_claim", Int::class.java))
            }
        }
    }
}
