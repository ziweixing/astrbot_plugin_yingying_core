"""Read and manage access to archived fiction versions."""
from uuid import NAMESPACE_URL, uuid4, uuid5

from .contracts import ScopeKey
from .store import StoreError


def story_id(desire_id):
    return str(uuid5(NAMESPACE_URL, "yingying:story:" + desire_id))


class Works:
    def __init__(self, runtime):
        self.runtime = runtime

    def get(self, *, scope, work_id, version=None):
        """Read the current or a particular version in its original audience."""
        row = self.runtime.repository.connection.execute(
            "SELECT w.* FROM yy_work_versions w JOIN yy_evidence e ON e.id=w.evidence_id "
            "WHERE w.scope=? AND w.work_id=? AND w.version=COALESCE(?,(SELECT max(v.version) "
            "FROM yy_work_versions v WHERE v.work_id=w.work_id)) AND e.status='active' "
            "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)",
            (scope, work_id, version),
        ).fetchone()
        return dict(row) if row else None

    def base(self, *, scope, work_id):
        """Only a new work can start without a previous version."""
        previous = self.get(scope=scope, work_id=work_id)
        if (
            previous is None
            and self.runtime.repository.connection.execute(
                "SELECT 1 FROM yy_work_versions WHERE work_id=? AND scope=?",
                (work_id, scope),
            ).fetchone()
        ):
            raise StoreError("WORK_SOURCE_INVALIDATED")
        return previous

    def for_result(self, *, scope, evidence_id):
        row = self.runtime.repository.connection.execute(
            "SELECT work_id,version FROM yy_work_versions WHERE scope=? AND evidence_id=?",
            (scope, evidence_id),
        ).fetchone()
        return self.get(scope=scope, **dict(row)) if row else None

    def recent(self, *, limit=3):
        """List her latest work versions across scopes, for chat context."""
        rows = self.runtime.repository.connection.execute(
            "SELECT w.work_id,w.version,w.scope,w.title,w.body,w.progress,w.created_at "
            "FROM yy_work_versions w JOIN yy_evidence e ON e.id=w.evidence_id "
            "WHERE e.status='active' "
            "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0) "
            "AND w.version=(SELECT max(v.version) FROM yy_work_versions v WHERE v.work_id=w.work_id) "
            "ORDER BY w.created_at DESC,w.work_id LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(row) for row in rows]

    @staticmethod
    def _has_publications_table(conn) -> bool:
        return bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_work_publications'"
            ).fetchone()
        )

    def publish(self, *, work_id: str, version: int, target_scope: str) -> dict:
        """Explicitly authorize a specific work version to be visible in target_scope."""
        self.runtime.require_ready()
        ScopeKey.parse(target_scope)
        if type(version) is not int or version < 1:
            raise StoreError("INVALID_INPUT")
        conn = self.runtime.repository.connection
        if not self._has_publications_table(conn):
            raise StoreError("SCHEMA_NOT_READY")
        row = conn.execute(
            "SELECT w.work_id,w.version,w.scope,e.id AS evidence_id "
            "FROM yy_work_versions w JOIN yy_evidence e ON e.id=w.evidence_id "
            "WHERE w.work_id=? AND w.version=? AND e.status='active' "
            "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)",
            (work_id, version),
        ).fetchone()
        if row is None:
            raise StoreError("WORK_NOT_FOUND")
        now = self.runtime.clock()
        with self.runtime.repository.transaction() as tx:
            tx.execute(
                "INSERT INTO yy_work_publications("
                "work_id,version,target_scope,status,published_at,revoked_at,revision"
                ") VALUES(?,?,?,'published',?,NULL,1) "
                "ON CONFLICT(work_id,version,target_scope) DO UPDATE SET "
                "status='published',published_at=excluded.published_at,revoked_at=NULL,"
                "revision=yy_work_publications.revision+1",
                (work_id, version, target_scope, now),
            )
            pub = tx.execute(
                "SELECT revision FROM yy_work_publications WHERE work_id=? AND version=? AND target_scope=?",
                (work_id, version, target_scope),
            ).fetchone()
            rev = pub["revision"] if pub else 1
            tx.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"work-publish:{work_id}:{version}:{target_scope}",
                    "work_publication",
                    f"{work_id}:{version}",
                    None,
                    "published",
                    "WORK_PUBLISHED",
                    "runtime",
                    now,
                    f"{target_scope}#rev={rev}",
                ),
            )
        return {
            "work_id": work_id,
            "version": version,
            "target_scope": target_scope,
            "status": "published",
            "revision": rev,
        }

    def revoke_publication(self, *, work_id: str, version: int, target_scope: str) -> dict:
        """Revoke target_scope publication and immediately block pending/queued speeches."""
        self.runtime.require_ready()
        ScopeKey.parse(target_scope)
        conn = self.runtime.repository.connection
        if not self._has_publications_table(conn):
            raise StoreError("SCHEMA_NOT_READY")
        now = self.runtime.clock()
        with self.runtime.repository.transaction() as tx:
            existing = tx.execute(
                "SELECT status,revision FROM yy_work_publications WHERE work_id=? AND version=? AND target_scope=?",
                (work_id, version, target_scope),
            ).fetchone()
            if existing is None:
                raise StoreError("PUBLICATION_NOT_FOUND")
            if existing["status"] == "published":
                tx.execute(
                    "UPDATE yy_work_publications SET status='revoked',revoked_at=?,revision=revision+1 "
                    "WHERE work_id=? AND version=? AND target_scope=?",
                    (now, work_id, version, target_scope),
                )
            rev = tx.execute(
                "SELECT revision FROM yy_work_publications WHERE work_id=? AND version=? AND target_scope=?",
                (work_id, version, target_scope),
            ).fetchone()["revision"]
            if tx.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_speech_work_dependencies'"
            ).fetchone():
                deps = tx.execute(
                    "SELECT speech_id FROM yy_speech_work_dependencies WHERE scope=? AND work_id=? AND version=?",
                    (target_scope, work_id, version),
                ).fetchall()
                for dep in deps:
                    sid = dep["speech_id"]
                    tx.execute(
                        "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? "
                        "WHERE kind='speech' AND payload_ref=? AND state='prepared'",
                        (now, sid),
                    )
                    tx.execute(
                        "UPDATE yy_speech_segments SET state='failed' "
                        "WHERE speech_id=? AND state='queued' "
                        "AND EXISTS(SELECT 1 FROM yy_speeches s WHERE s.id=? AND s.state='submitted')",
                        (sid, sid),
                    )
                    tx.execute(
                        "UPDATE yy_speeches SET state=CASE WHEN state='queued' THEN 'stale' "
                        "WHEN state='submitted' THEN 'uncertain' ELSE state END,revision=revision+1,updated_at=? "
                        "WHERE id=? AND state IN ('queued','submitted')",
                        (now, sid),
                    )
            tx.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"work-revoke:{work_id}:{version}:{target_scope}",
                    "work_publication",
                    f"{work_id}:{version}",
                    existing["status"],
                    "revoked",
                    "WORK_PUBLICATION_REVOKED",
                    "runtime",
                    now,
                    f"{target_scope}#rev={rev}",
                ),
            )
        return {
            "work_id": work_id,
            "version": version,
            "target_scope": target_scope,
            "status": "revoked",
            "revision": rev,
        }

    def visible_for_scope(self, *, scope: str, limit: int = 3) -> list[dict]:
        """Single unified visibility query across works, listing, and full-text sending."""
        conn = self.runtime.repository.connection
        if not self._has_publications_table(conn):
            rows = conn.execute(
                "SELECT w.work_id,w.version,w.scope,w.title,w.body,w.progress,w.created_at,"
                "NULL AS publication_revision "
                "FROM yy_work_versions w JOIN yy_evidence e ON e.id=w.evidence_id "
                "WHERE e.status='active' AND w.scope=? "
                "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0) "
                "AND w.version=(SELECT max(v.version) FROM yy_work_versions v "
                "JOIN yy_evidence ev ON ev.id=v.evidence_id "
                "WHERE v.work_id=w.work_id AND ev.status='active' AND v.scope=? "
                "AND ev.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)) "
                "ORDER BY w.created_at DESC,w.work_id LIMIT ?",
                (scope, scope, limit),
            ).fetchall()
            return [dict(row) for row in rows]
        rows = conn.execute(
            "SELECT w.work_id,w.version,w.scope,w.title,w.body,w.progress,w.created_at,"
            "CASE WHEN w.scope=? THEN NULL ELSE p.revision END AS publication_revision "
            "FROM yy_work_versions w "
            "JOIN yy_evidence e ON e.id=w.evidence_id "
            "LEFT JOIN yy_work_publications p "
            "ON p.work_id=w.work_id AND p.version=w.version AND p.target_scope=? AND p.status='published' "
            "WHERE e.status='active' "
            "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0) "
            "AND (w.scope=? OR p.status='published') "
            "AND w.version=("
            "SELECT max(w2.version) FROM yy_work_versions w2 "
            "JOIN yy_evidence e2 ON e2.id=w2.evidence_id "
            "LEFT JOIN yy_work_publications p2 "
            "ON p2.work_id=w2.work_id AND p2.version=w2.version AND p2.target_scope=? AND p2.status='published' "
            "WHERE w2.work_id=w.work_id AND e2.status='active' "
            "AND e2.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0) "
            "AND (w2.scope=? OR p2.status='published')"
            ") "
            "ORDER BY w.created_at DESC,w.work_id LIMIT ?",
            (scope, scope, scope, scope, scope, limit),
        ).fetchall()
        return [dict(row) for row in rows]

    def is_visible_version(
        self,
        conn,
        *,
        scope: str,
        work_id: str,
        version: int,
        publication_revision: int | None = None,
    ) -> bool:
        """Verify that (work_id, version) is active and currently visible to scope."""
        row = conn.execute(
            "SELECT w.scope FROM yy_work_versions w JOIN yy_evidence e ON e.id=w.evidence_id "
            "WHERE w.work_id=? AND w.version=? AND e.status='active' "
            "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)",
            (work_id, version),
        ).fetchone()
        if row is None:
            return False
        if row["scope"] == scope:
            return True
        if not self._has_publications_table(conn):
            return False
        pub = conn.execute(
            "SELECT status,revision FROM yy_work_publications WHERE work_id=? AND version=? AND target_scope=?",
            (work_id, version, scope),
        ).fetchone()
        if pub is None or pub["status"] != "published":
            return False
        if publication_revision is not None and pub["revision"] != publication_revision:
            return False
        return True

    def validate_work_delivery(self, conn, speech_id: str, scope: str) -> None:
        """Block queued/in-flight delivery if underlying work publication was revoked or deleted."""
        if (
            self.runtime.release_profile is None
            or not self.runtime.release_profile.audience_isolation_enabled
        ):
            return
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_speech_work_dependencies'"
        ).fetchone():
            return
        dep = conn.execute(
            "SELECT work_id,version,publication_revision FROM yy_speech_work_dependencies WHERE speech_id=?",
            (speech_id,),
        ).fetchone()
        if dep is None:
            return
        if not self.is_visible_version(
            conn,
            scope=scope,
            work_id=dep["work_id"],
            version=dep["version"],
            publication_revision=dep["publication_revision"],
        ):
            raise StoreError("WORK_PUBLICATION_REVOKED")
