package us.myong.openhealth.saga.application.port

import us.myong.openhealth.saga.application.readmodel.SagaView
import us.myong.openhealth.saga.application.readmodel.TransitionView

interface SagaProjection {
    fun find(actor: String, id: String): SagaView?
    fun events(actor: String, id: String, after: Int, limit: Int): List<TransitionView>
}
