package us.myong.openhealth.saga.infrastructure.jdbc

import java.util.Base64
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository

@Repository
class DeliveryStore(private val db: JdbcTemplate) {
    fun claim(now: Long): ByteArray? = db.query("""SELECT payload FROM oh_saga_outbox
        WHERE done=false AND due<=? ORDER BY due LIMIT 1 FOR UPDATE SKIP LOCKED""",
        { rs, _ -> rs.getBytes(1) }, now).singleOrNull()

    fun retry(command: String, due: Long) {
        db.update("UPDATE oh_saga_outbox SET due=?,attempts=attempts+1 WHERE command_id=?", due, command)
    }

    fun send(participant: String, bytes: ByteArray) {
        db.queryForObject("SELECT * FROM pgmq.send(?::text,jsonb_build_object('proto',?::text))",
            Long::class.java, "saga_$participant", Base64.getEncoder().encodeToString(bytes))
    }

    fun drain(accept: (ByteArray) -> Unit) {
        val row = db.query("SELECT msg_id,message->>'proto' FROM pgmq.read('saga_replies',60,1)",
            { rs, _ -> rs.getLong(1) to rs.getString(2) }).singleOrNull() ?: return
        accept(Base64.getDecoder().decode(row.second))
        check(db.queryForObject("SELECT pgmq.delete('saga_replies',?::bigint)", Boolean::class.java, row.first) == true)
    }
}
