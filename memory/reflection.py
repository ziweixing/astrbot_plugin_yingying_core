"""Validate source-backed interpretations of the one subject across scenes."""

from ..store import StoreError


def reflection_roots(conn, refs, *, now, historical=False):
    roots = {}
    for ref in refs or ():
        row = conn.execute(
            "SELECT p.id,p.status,p.revision,d.expires_at FROM yy_projections p JOIN yy_reflection_details d ON d.projection_id=p.id WHERE p.id=? AND p.subject_id='yingying:reflection'",
            (ref.id,),
        ).fetchone()
        if (
            row is None
            or not (
                (row["status"] == "active" and row["revision"] == ref.revision)
                or (
                    historical
                    and row["status"] == "stale"
                    and row["revision"] == ref.revision + 1
                )
            )
            or (
                not historical
                and row["expires_at"] is not None
                and row["expires_at"] <= now
            )
        ):
            raise StoreError("STALE_CONTEXT")
        sources = conn.execute(
            "SELECT d.source_id,d.source_revision,e.revision,e.status,w.evidence_id AS fiction "
            "FROM yy_projection_dependencies d LEFT JOIN yy_evidence e ON e.id=d.source_id "
            "LEFT JOIN yy_work_versions w ON w.evidence_id=e.id "
            "WHERE d.projection_id=? AND d.source_kind='evidence'",
            (ref.id,),
        ).fetchall()
        if not sources:
            raise StoreError("STALE_CONTEXT")
        for source in sources:
            if (
                source["status"] != "active"
                or source["fiction"] is not None
                or source["revision"] != source["source_revision"]
            ):
                raise StoreError("STALE_CONTEXT")
            roots[source["source_id"]] = source["revision"]
    return roots
