package us.myong.openhealth.saga.infrastructure.jdbc

import java.util.Base64
import org.springframework.transaction.annotation.Transactional
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository

@Repository
class DeliveryStore(private val db: JdbcTemplate) {
    data class Claim(val id: String, val bytes: ByteArray, val attempt: Int)

    @Transactional
    fun claim(now: Long): Claim? {
        val item = db.query("""SELECT command_id,payload,attempts FROM oh_saga_outbox
            WHERE done=false AND due<=? ORDER BY due LIMIT 1 FOR UPDATE SKIP LOCKED""",
            { rs, _ -> Claim(rs.getString(1), rs.getBytes(2), rs.getInt(3) + 1) }, now)
            .singleOrNull() ?: return null
        db.update("UPDATE oh_saga_outbox SET due=?,attempts=? WHERE command_id=?",
            now + 30000, item.attempt, item.id)
        return item
    }

    @Transactional
    fun retry(item: Claim, due: Long, pgmqParticipant: String?) {
        val current = db.update("""UPDATE oh_saga_outbox SET due=?
            WHERE command_id=? AND attempts=? AND done=false""", due, item.id, item.attempt)
        if (current == 0 || pgmqParticipant == null) return
        db.queryForObject("SELECT * FROM pgmq.send(?::text,jsonb_build_object('proto',?::text))",
            Long::class.java, "saga_$pgmqParticipant", Base64.getEncoder().encodeToString(item.bytes))
    }

    fun drain(accept: (ByteArray) -> Unit) {
        val row = db.query("SELECT msg_id,message->>'proto' FROM pgmq.read('saga_replies',60,1)",
            { rs, _ -> rs.getLong(1) to rs.getString(2) }).singleOrNull() ?: return
        accept(Base64.getDecoder().decode(row.second))
        check(db.queryForObject("SELECT pgmq.delete('saga_replies',?::bigint)", Boolean::class.java, row.first) == true)
    }
}
