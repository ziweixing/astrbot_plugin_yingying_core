"""Deterministic disturbance limits derived from scoped input and send ledgers."""

from datetime import datetime
from zoneinfo import ZoneInfo

from .contracts import ScopeKey
from .store import StoreError


class Attention:
    """Apply specification defaults without changing production configuration.

    Args:
        repository: Unified transactional state.
        clock: Injected UTC millisecond clock.
    """

    def __init__(self, repository, clock):
        self.repository, self.clock = repository, clock
        self.timezone = ZoneInfo("Asia/Shanghai")
        self.proactive_breaker_enabled = False

    def recover(self, conn) -> None:
        """Backfill conservative admission marks from pre-existing send attempts.

        Args:
            conn: Existing write transaction, including startup recovery.
        """
        rows = conn.execute(
            "SELECT s.id,s.scope,min(a.created_at) AS at FROM yy_speeches s JOIN yy_delivery_attempts a ON a.speech_id=s.id WHERE s.purpose!='direct' AND NOT EXISTS(SELECT 1 FROM yy_core_alerts n WHERE n.speech_id=s.id AND n.urgent=1) AND NOT EXISTS(SELECT 1 FROM yy_speech_admissions m WHERE m.speech_id=s.id) GROUP BY s.id"
        ).fetchall()
        for row in rows:
            sequence = conn.execute(
                "SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence WHERE occurred_at<=?",
                (row["at"],),
            ).fetchone()[0]
            self._mark(conn, row["id"], row["scope"], row["at"], sequence)

    def _mark(self, conn, speech_id, scope, at, sequence):
        """Persist one conservative admission per parent speech.

        Args:
            conn: Existing write transaction.
            speech_id: Application speech ID.
            scope: Exact target audience.
            at: Submission-window start, not a delivery assertion.
            sequence: Inputs already observed before the submission window.
        """
        day = datetime.fromtimestamp(at / 1000, self.timezone).date().isoformat()
        conn.execute(
            "INSERT OR IGNORE INTO yy_speech_admissions VALUES(?,?,?,?,?)",
            (speech_id, scope, at, sequence, day),
        )

    def reason(
        self,
        scope,
        purpose,
        *,
        speech_id=None,
        conn=None,
    ) -> str | None:
        """Return a local denial reason without invoking a model or transport.

        Args:
            scope: Exact configured audience.
            purpose: direct, proactive or service_notification.
            speech_id: Current speech, whose existing admission is reused.
            conn: Optional active transaction for atomic submission admission.

        Returns:
            Safe reason code, or None when eligible. Failed-only attempts free a slot.
        """
        parsed = ScopeKey.parse(scope)
        if conn is None:
            self.repository.require_ready()
        if purpose == "direct" or parsed.conversation_type != "group":
            return None
        conn = conn or self.repository.connection
        if (
            speech_id
            and conn.execute(
                "SELECT 1 FROM yy_speech_admissions WHERE speech_id=?", (speech_id,)
            ).fetchone()
        ):
            return None
        now = self.clock()
        if purpose == "service_notification":
            recent = conn.execute(
                "SELECT 1 FROM yy_speech_admissions m JOIN yy_speeches s ON s.id=m.speech_id "
                "WHERE m.scope=? AND s.purpose=? AND m.admitted_at>? AND EXISTS(SELECT 1 "
                "FROM yy_delivery_attempts a WHERE a.speech_id=s.id "
                "AND a.state IN ('prepared','submitted','confirmed','uncertain')) LIMIT 1",
                (scope, purpose, now - 60000),
            ).fetchone()
            return "SERVICE_RATE_LIMIT" if recent else None
        if purpose != "proactive":
            raise StoreError("INVALID_INPUT")
        if self.proactive_breaker_enabled and conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_proactive_circuit_breakers'"
        ).fetchone():
            cb_row = conn.execute(
                "SELECT suspended_until FROM yy_proactive_circuit_breakers WHERE scope=?",
                (scope,),
            ).fetchone()
            if cb_row is not None and int(cb_row["suspended_until"]) > now:
                return "PROACTIVE_CIRCUIT_OPEN"
        return None

    def admit(self, conn, *, speech_id, scope, purpose) -> str | None:
        """Recheck and mark the first submission window in its claim transaction.

        Args:
            conn: Existing write transaction.
            speech_id: Parent speech; segments share admission.
            scope: Trusted destination.
            purpose: Speech category.

        Returns:
            Denial reason or None; this never changes delivery confirmation state.
        """
        self.recover(conn)
        reason = self.reason(
            scope,
            purpose,
            speech_id=speech_id,
            conn=conn,
        )
        if reason is None and purpose != "direct":
            sequence = conn.execute(
                "SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence"
            ).fetchone()[0]
            self._mark(conn, speech_id, scope, self.clock(), sequence)
        return reason
