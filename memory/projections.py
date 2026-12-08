"""Invalidate derived projections transitively without treating them as roots."""

import sqlite3


def invalidate(
    conn: sqlite3.Connection,
    roots: tuple[tuple[str, str], ...],
    *,
    now: int,
    redacted: bool = False,
) -> None:
    """Clear all dependent projection text inside an existing transaction.

    Args:
        conn: Current transaction connection.
        roots: Changed evidence, claim, or projection identities.
        now: Injected UTC epoch-millisecond timestamp.
        redacted: Use deletion semantics instead of ordinary stale status.
    """
    if not roots:
        return
    predicates = " OR ".join("(source_kind=? AND source_id=?)" for _ in roots)
    values = tuple(value for root in roots for value in root)
    conn.execute(
        "WITH RECURSIVE affected(id) AS (SELECT projection_id FROM yy_projection_dependencies WHERE "
        + predicates
        + " UNION SELECT d.projection_id FROM yy_projection_dependencies d JOIN affected a "
        "ON d.source_kind='projection' AND d.source_id=a.id) "
        "UPDATE yy_projections SET text='',status=?,revision=revision+1,updated_at=? "
        "WHERE id IN (SELECT id FROM affected)",
        (*values, "redacted" if redacted else "stale", now),
    )
