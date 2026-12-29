package us.myong.openhealth.saga.application.readmodel

import us.myong.openhealth.saga.domain.Phase

data class SagaView(val id: String, val phase: Phase, val step: Int, val revision: Int)
