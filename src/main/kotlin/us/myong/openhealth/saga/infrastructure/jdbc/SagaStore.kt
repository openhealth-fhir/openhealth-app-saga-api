package us.myong.openhealth.saga.infrastructure.jdbc

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import us.myong.openhealth.saga.application.port.SagaJournal
import us.myong.openhealth.saga.domain.*
import us.myong.openhealth.saga.v1.SagaCommand

@Repository
class SagaStore(private val db: JdbcTemplate) : SagaJournal {
    override fun create(actor: String, request: String, saga: Saga, now: Long): Saga {
        val added = db.update("""INSERT INTO oh_saga_stream(id,actor,request_id,plan)
            VALUES(?,?,?,?) ON CONFLICT DO NOTHING""", saga.id.value, actor, request, saga.plan.joinToString(","))
        if (added == 0) {
            val id = db.queryForObject("SELECT id FROM oh_saga_stream WHERE actor=? AND request_id=?",
                String::class.java, actor, request)
            return checkNotNull(lock(checkNotNull(id), actor))
        }
        append(saga, Cause.START, now)
        return saga
    }

    override fun lock(id: String, actor: String?): Saga? {
        val plan = db.queryForList("SELECT plan FROM oh_saga_stream WHERE id=?" +
            (if (actor != null) " AND actor=?" else "") + " FOR UPDATE", String::class.java,
            *listOfNotNull(id, actor).toTypedArray()).singleOrNull() ?: return null
        return replay(id, plan).first
    }

    private fun replay(id: String, plan: String): Pair<Saga, Long> {
        var state: Saga? = null
        var last = 0L
        db.query("SELECT * FROM oh_saga_event WHERE saga_id=? ORDER BY revision",
            org.springframework.jdbc.core.RowCallbackHandler { row ->
                val cause = Cause.valueOf(row.getString("cause"))
                val next = state?.apply(cause) ?: run {
                    check(cause == Cause.START)
                    Saga(SagaId(id), plan.split(','), Phase.RUNNING, 0, 1)
                }
                check(next.revision == row.getInt("revision") && next.position == row.getInt("position_no") &&
                    next.phase.name == row.getString("phase")) { "Inconsistent saga event sequence" }
                state = next
                last = row.getLong("occurred_at")
            }, id)
        return checkNotNull(state) to last
    }

    @Transactional
    fun rebuild(id: String) {
        val plan = checkNotNull(db.queryForObject("SELECT plan FROM oh_saga_stream WHERE id=? FOR UPDATE",
            String::class.java, id))
        val (state, last) = replay(id, plan)
        project(state, last)
    }

    override fun expired(now: Long): Saga? {
        val id = db.queryForList("""SELECT id FROM oh_saga_stream WHERE id IN
            (SELECT id FROM oh_saga WHERE phase IN ('RUNNING','COMPENSATING') AND deadline<=?)
            ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED""", String::class.java, now).singleOrNull() ?: return null
        val state = lock(id) ?: return null
        val deadline = db.queryForObject("SELECT deadline FROM oh_saga WHERE id=?", Long::class.java, id)
        return state.takeIf { it.active && checkNotNull(deadline) <= now }
    }

    override fun record(before: Saga, cause: Cause, now: Long): Saga {
        val next = before.apply(cause)
        if (before == next) return before
        db.update("UPDATE oh_saga_outbox SET done=true WHERE command_id=?", before.commandId)
        append(next, cause, now)
        return next
    }

    private fun project(state: Saga, now: Long) {
        if (db.update("UPDATE oh_saga SET phase=?,position_no=?,revision=?,deadline=? WHERE id=?",
                state.phase.name, state.position, state.revision, now + 60000, state.id.value) == 0)
            db.update("INSERT INTO oh_saga(id,phase,position_no,revision,deadline) VALUES(?,?,?,?,?)",
                state.id.value, state.phase.name, state.position, state.revision, now + 60000)
    }

    private fun append(state: Saga, cause: Cause, now: Long) {
        db.update("INSERT INTO oh_saga_event(saga_id,revision,phase,position_no,cause,occurred_at) VALUES(?,?,?,?,?,?)",
            state.id.value, state.revision, state.phase.name, state.position, cause.name, now)
        project(state, now)
        if (!state.active) return
        val command = SagaCommand.newBuilder().setSagaId(state.id.value).setCommandId(state.commandId)
            .setStep(state.position).setParticipant(state.participant).setResource(state.resource)
            .setCompensate(state.undo).build()
        db.update("INSERT INTO oh_saga_outbox(command_id,saga_id,payload,due) VALUES(?,?,?,?)",
            state.commandId, state.id.value, command.toByteArray(), now)
    }
}
