package us.myong.openhealth.saga.presentation

import org.springframework.http.HttpStatus
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException
import us.myong.openhealth.saga.application.command.Orchestrator
import us.myong.openhealth.saga.application.query.SagaQuery
import us.myong.openhealth.saga.domain.*

@RestController
@RequestMapping("/api/sagas")
class SagaController(private val engine: Orchestrator, private val query: SagaQuery) {
    private fun actor(jwt: Jwt): String = jwt.subject?.takeIf { it.isNotBlank() && jwt.expiresAt != null }
        ?: throw ResponseStatusException(HttpStatus.FORBIDDEN)

    private fun view(s: Saga) = mapOf("id" to s.id.value, "phase" to s.phase.name, "step" to s.position, "revision" to s.revision)

    @PostMapping
    fun start(@AuthenticationPrincipal jwt: Jwt, @RequestHeader("Idempotency-Key") key: String,
              @RequestBody steps: List<String>): Map<String, Any> {
        require(steps.size in 2..128)
        val grants = jwt.claims["saga_resources"] as? List<*> ?: throw ResponseStatusException(HttpStatus.FORBIDDEN)
        if (!grants.containsAll(steps)) throw ResponseStatusException(HttpStatus.FORBIDDEN)
        return view(engine.start(actor(jwt), key, steps))
    }

    @GetMapping("/{id}")
    fun read(@AuthenticationPrincipal jwt: Jwt, @PathVariable id: String) = query.read(actor(jwt), id)

    @GetMapping("/{id}/events")
    fun history(@AuthenticationPrincipal jwt: Jwt, @PathVariable id: String,
                @RequestParam(defaultValue = "0") after: Int, @RequestParam(defaultValue = "100") limit: Int) =
        query.events(actor(jwt), id, after, limit)

    @PostMapping("/{id}/cancel")
    fun cancel(@AuthenticationPrincipal jwt: Jwt, @PathVariable id: String) = view(engine.cancel(actor(jwt), id))

    @ExceptionHandler(UnknownSaga::class) @ResponseStatus(HttpStatus.NOT_FOUND) fun missing() = Unit
    @ExceptionHandler(RequestConflict::class) @ResponseStatus(HttpStatus.CONFLICT) fun conflict() = Unit
    @ExceptionHandler(IllegalArgumentException::class) @ResponseStatus(HttpStatus.BAD_REQUEST) fun invalid() = Unit
}
