package us.myong.openhealth.saga.application.query

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import us.myong.openhealth.saga.application.port.SagaProjection
import us.myong.openhealth.saga.application.readmodel.TransitionView
import us.myong.openhealth.saga.domain.UnknownSaga

@Service
@Transactional(readOnly = true)
class SagaQuery(private val projection: SagaProjection) {
    fun read(actor: String, id: String) = projection.find(actor, id) ?: throw UnknownSaga()

    fun events(actor: String, id: String, after: Int, limit: Int): List<TransitionView> {
        require(after >= 0 && limit in 1..256)
        read(actor, id)
        return projection.events(actor, id, after, limit)
    }
}
