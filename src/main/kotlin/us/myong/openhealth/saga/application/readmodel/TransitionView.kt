package us.myong.openhealth.saga.application.readmodel

import us.myong.openhealth.saga.domain.Cause
import us.myong.openhealth.saga.domain.Phase

data class TransitionView(val revision: Int, val phase: Phase, val step: Int, val cause: Cause, val occurredAt: Long)
