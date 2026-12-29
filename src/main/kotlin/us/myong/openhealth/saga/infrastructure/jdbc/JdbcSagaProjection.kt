package us.myong.openhealth.saga.infrastructure.jdbc

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository
import us.myong.openhealth.saga.application.port.SagaProjection
import us.myong.openhealth.saga.application.readmodel.SagaView
import us.myong.openhealth.saga.application.readmodel.TransitionView
import us.myong.openhealth.saga.domain.*

@Repository
class JdbcSagaProjection(private val db: JdbcTemplate) : SagaProjection {
    override fun find(actor: String, id: String): SagaView? =
        db.query("""SELECT p.phase,p.position_no,p.revision FROM oh_saga p JOIN oh_saga_stream s ON p.id=s.id
            WHERE s.actor=? AND p.id=?""", { row, _ ->
            SagaView(id, Phase.valueOf(row.getString(1)), row.getInt(2), row.getInt(3))
        }, actor, id).singleOrNull()

    override fun events(actor: String, id: String, after: Int, limit: Int) =
        db.query("""SELECT e.revision,e.phase,e.position_no,e.cause,e.occurred_at FROM oh_saga_event e
            JOIN oh_saga_stream s ON e.saga_id=s.id WHERE s.actor=? AND e.saga_id=? AND e.revision>?
            ORDER BY e.revision LIMIT ?""", { row, _ ->
            TransitionView(row.getInt(1), Phase.valueOf(row.getString(2)), row.getInt(3),
                Cause.valueOf(row.getString(4)), row.getLong(5))
        }, actor, id, after, limit)
}
