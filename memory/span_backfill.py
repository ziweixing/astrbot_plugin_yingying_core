"""Local capability-protected backfill for verified old direct claims."""

import json

from ..store import StoreError


class SpanBackfill:
    """Attach operator-verified source spans without rewriting claims or roots."""

    def __init__(self, repository, *, administrator_capability):
        if administrator_capability is None:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        self.repository = repository
        self._administrator_capability = administrator_capability

    def direct(self, *, claim_id, evidence_id, quote, capability):
        if capability is not self._administrator_capability:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        if not isinstance(quote, str) or not 1 <= len(quote) <= 512:
            raise StoreError("INVALID_SOURCE_SPAN")
        with self.repository.transaction() as conn:
            row = conn.execute(
                "SELECT c.subject_id,c.value_json,c.status,c.scope,e.revision,e.actor_id,p.text "
                "FROM yy_claims c JOIN yy_evidence_links l ON l.owner_kind='claim' AND l.owner_id=c.id AND l.relation='supports' "
                "JOIN yy_evidence e ON e.id=l.evidence_id AND e.scope=c.scope AND e.status='active' "
                "JOIN yy_payloads p ON p.id=e.payload_ref AND p.scope=e.scope AND p.owner_evidence_id=e.id AND p.status='active' "
                "WHERE c.id=? AND e.id=? AND c.status IN ('active','disputed')",
                (claim_id, evidence_id),
            ).fetchone()
            if not row or row["subject_id"] != row["actor_id"]:
                raise StoreError("SCOPE_DENIED")
            value = json.loads(row["value_json"])
            if (
                not isinstance(value, str)
                or value not in quote
                or row["text"].count(quote) != 1
            ):
                raise StoreError("INVALID_SOURCE_SPAN")
            conn.execute(
                "INSERT OR IGNORE INTO yy_claim_spans VALUES(?,?,?,-1,?,?)",
                (claim_id, evidence_id, row["revision"], row["actor_id"], quote),
            )
