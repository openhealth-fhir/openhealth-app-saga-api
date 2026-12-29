package us.myong.openhealth.saga.domain

private val target = Regex("(records|imaging|personal|care):[A-Za-z0-9_-]{1,64}")

data class Saga(val id: SagaId, val plan: List<String>, val phase: Phase, val position: Int, val revision: Int) {
    init {
        require(plan.size in 2..128 && plan.distinct().size == plan.size)
        require(plan.all { it.matches(target) })
        require(position in plan.indices)
    }

    val undo get() = phase == Phase.COMPENSATING
    val active get() = undo || phase == Phase.RUNNING
    val participant get() = plan[position].substringBefore(':')
    val resource get() = plan[position].substringAfter(':')
    val commandId get() = "${id.value}-$position-$revision-" + if (undo) "undo" else "try"

    fun apply(cause: Cause): Saga = when (cause) {
        Cause.START -> error("Unexpected second start")
        Cause.ACK -> advance(true)
        Cause.NACK, Cause.TIMEOUT -> advance(false)
        Cause.CANCEL -> cancel()
    }

    private fun advance(success: Boolean): Saga {
        check(active)
        return when {
            undo && !success -> transition(Phase.REVIEW)
            undo && position == 0 -> transition(Phase.COMPENSATED)
            undo -> transition(phase, position - 1)
            !success -> transition(Phase.COMPENSATING)
            position == plan.lastIndex -> transition(Phase.COMPLETED)
            else -> transition(phase, position + 1)
        }
    }

    private fun cancel() = if (phase in setOf(Phase.RUNNING, Phase.COMPLETED, Phase.REVIEW))
        transition(Phase.COMPENSATING) else this

    private fun transition(state: Phase, index: Int = position) =
        copy(phase = state, position = index, revision = revision + 1)
}
