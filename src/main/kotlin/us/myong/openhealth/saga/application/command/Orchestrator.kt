package us.myong.openhealth.saga.application.command

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import us.myong.openhealth.saga.domain.*
import us.myong.openhealth.saga.application.port.SagaJournal
import us.myong.openhealth.saga.v1.SagaReply

@Service
@Transactional
class Orchestrator(private val store: SagaJournal) {
    fun start(actor: String, request: String, plan: List<String>): Saga {
        require(actor.isNotBlank() && actor.length <= 255 && request.matches(Regex("[A-Za-z0-9_-]{1,64}")))
        val existing = store.create(actor, request, Saga(SagaId.next(), plan, Phase.RUNNING, 0, 1), System.currentTimeMillis())
        if (existing.plan != plan) throw RequestConflict()
        return existing
    }

    fun cancel(actor: String, id: String): Saga {
        val before = store.lock(id, actor) ?: throw UnknownSaga()
        return store.record(before, Cause.CANCEL, System.currentTimeMillis())
    }

    fun acknowledge(reply: SagaReply) {
        val state = store.lock(reply.sagaId) ?: return
        if (!state.active || reply.commandId != state.commandId || reply.step != state.position ||
            reply.participant != state.participant || reply.compensate != state.undo) return
        store.record(state, if (reply.success) Cause.ACK else Cause.NACK, System.currentTimeMillis())
    }

    fun expire(now: Long): Boolean {
        val state = store.expired(now) ?: return false
        // Undo the uncertain step too. A participant must fence any late forward request.
        store.record(state, Cause.TIMEOUT, now)
        return true
    }
}
