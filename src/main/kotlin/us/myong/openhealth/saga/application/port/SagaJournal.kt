package us.myong.openhealth.saga.application.port

import us.myong.openhealth.saga.domain.*

interface SagaJournal {
    fun create(actor: String, request: String, saga: Saga, now: Long): Saga
    fun lock(id: String, actor: String? = null): Saga?
    fun expired(now: Long): Saga?
    fun record(before: Saga, cause: Cause, now: Long): Saga
}
