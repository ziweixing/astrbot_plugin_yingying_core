"""Scoped local search artifacts; no embedding or rerank provider is invoked."""

import hashlib
import json
import math
import sqlite3
import struct
from collections.abc import Callable
from uuid import uuid4

from ..contracts import ScopeKey
from ..store import Repository, StoreError


class MemoryIndex:
    """Own derived vectors and a connection-local, audience-filtered FTS cache.

    Args:
        repository: Unified state.
        clock: Injected epoch-millisecond clock.
    """

    def __init__(self, repository: Repository, clock: Callable[[], int]):
        self.repository, self.clock = repository, clock
        self.fts_rebuild_count = 0
        self._fts_cache_sigs: dict[int, tuple] = {}
        self._decoded_vectors: dict[tuple[str, int, str, str], tuple[tuple[float, ...], float]] = {}

    def invalidate_caches(self, conn: sqlite3.Connection | None = None) -> None:
        """Clear connection FTS signatures and decoded vector cache."""
        if conn is None:
            self._fts_cache_sigs.clear()
        else:
            self._fts_cache_sigs.pop(id(conn), None)
        self._decoded_vectors.clear()

    @staticmethod
    def claim_text_for_embedding(claim_row, spans: list[str] | tuple[str, ...] = ()) -> str:
        """Build canonical concise claim text for Embedding computation."""
        value = json.loads(claim_row["value_json"])
        cond = claim_row["condition_key"] or ""
        head = f"{claim_row['aspect']}({cond})：{value}" if cond else f"{claim_row['aspect']}：{value}"
        tail = " ".join(s.strip() for s in spans[:2] if isinstance(s, str) and s.strip())
        return (f"{head} | {tail}" if tail else head)[:512]

    def put_vector(
        self,
        *,
        command_id: str,
        expected_revision: int,
        scope: str,
        claim_id: str,
        claim_revision: int,
        model_version: str,
        vector: tuple[float, ...],
    ) -> dict:
        """Store externally supplied vectors after source and revision validation.

        Args:
            command_id: Idempotent index command.
            expected_revision: Existing vector row revision, or zero for creation.
            scope: Authorized source scope.
            claim_id: Owning claim, which must remain active or disputed.
            claim_revision: Revision actually embedded by the caller.
            model_version: Explicit embedding provider/model revision identifier.
            vector: Finite, nonzero vector of at most 4096 dimensions.

        Returns:
            Vector artifact identity and revision.

        Raises:
            StoreError: Source visibility, vector shape or revision is invalid.
        """
        self.repository.require_ready()
        ScopeKey.parse(scope)
        if (
            type(expected_revision) is not int
            or expected_revision < 0
            or not model_version
            or not 1 <= len(vector) <= 4096
            or any(
                type(value) not in (int, float)
                or not math.isfinite(value)
                or abs(value) > 1e30
                for value in vector
            )
            or not any(vector)
        ):
            raise StoreError("INVALID_INPUT")
        payload = {
            "scope": scope,
            "claim_id": claim_id,
            "claim_revision": claim_revision,
            "model_version": model_version,
            "vector": vector,
            "expected_revision": expected_revision,
        }

        def apply(conn):
            claim = conn.execute(
                "SELECT * FROM yy_claims WHERE id=? AND scope=? AND status IN ('active','disputed')",
                (claim_id, scope),
            ).fetchone()
            if claim is None:
                raise StoreError("SCOPE_DENIED")
            if claim["revision"] != claim_revision:
                raise StoreError("REVISION_CONFLICT")
            if (
                not conn.execute(
                    "SELECT 1 FROM yy_evidence_links WHERE owner_kind='claim' AND owner_id=?",
                    (claim_id,),
                ).fetchone()
                or conn.execute(
                    "SELECT 1 FROM yy_evidence_links l LEFT JOIN yy_evidence e ON e.id=l.evidence_id WHERE l.owner_kind='claim' AND l.owner_id=? AND (e.id IS NULL OR e.scope!=? OR e.status!='active')",
                    (claim_id, scope),
                ).fetchone()
            ):
                raise StoreError("SCOPE_DENIED")
            previous = conn.execute(
                "SELECT * FROM yy_embeddings WHERE claim_id=? AND model_version=?",
                (claim_id, model_version),
            ).fetchone()
            if (previous["revision"] if previous else 0) != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            now = self.clock()
            digest = hashlib.sha256(
                (claim["aspect"] + claim["value_json"]).encode()
            ).hexdigest()
            packed = struct.pack(f"<{len(vector)}f", *vector)
            if not any(struct.unpack(f"<{len(vector)}f", packed)):
                raise StoreError("INVALID_INPUT")
            if previous:
                revision = Repository.compare_and_swap(
                    conn,
                    table="yy_embeddings",
                    entity_id=previous["id"],
                    expected_revision=expected_revision,
                    changes={
                        "claim_revision": claim_revision,
                        "content_digest": digest,
                        "dim": len(vector),
                        "vector": packed,
                    },
                    now_ms=now,
                )
                identity = previous["id"]
            else:
                identity, revision = str(uuid4()), 1
                conn.execute(
                    "INSERT INTO yy_embeddings VALUES(?,1,?,?,?,?,?,?,?,?,?)",
                    (
                        identity,
                        now,
                        now,
                        scope,
                        claim_id,
                        claim_revision,
                        model_version,
                        digest,
                        len(vector),
                        packed,
                    ),
                )
            return {"id": identity, "revision": revision}

        return self.repository.command(command_id, payload, apply)

    def fts_candidates(
        self, rows: list, terms: list[str], bodies=None
    ) -> tuple[list[str], str]:
        """Build a temporary FTS index from already authorized rows only.

        Args:
            rows: Caller-filtered source claims, with live scoped roots.
            terms: Literal query terms, never raw FTS syntax.

        Returns:
            At most 20 IDs and backend status. Missing FTS falls back locally.

        Raises:
            sqlite3.Error: Storage errors other than unavailable FTS/tokenizer.
        """
        self.repository.require_ready()
        conn = self.repository.connection
        try:
            conn.execute(
                "CREATE VIRTUAL TABLE IF NOT EXISTS temp.yy_claim_fts USING fts5(claim_id UNINDEXED,body,tokenize='trigram')"
            )
        except sqlite3.OperationalError as error:
            if not any(
                message in str(error).lower()
                for message in (
                    "no such module",
                    "no such tokenizer",
                    "error in tokenizer constructor",
                )
            ):
                raise
            return [], "unavailable"
        # Reuse temp.yy_claim_fts on the same connection when authorized claim IDs,
        # revisions, and bodies match the cached digest.
        rows_and_bodies = []
        sig_items = []
        for row in rows:
            body = (
                bodies[row["id"]]
                if bodies is not None
                else row["aspect"] + " " + json.loads(row["value_json"])
            )
            rows_and_bodies.append((row["id"], body))
            sig_items.append(
                (
                    row["id"],
                    int(row["revision"]),
                    hashlib.blake2b(body.encode("utf-8"), digest_size=8).digest(),
                )
            )
        signature = tuple(sig_items)
        conn_key = id(conn)
        has_rows = conn.execute(
            "SELECT COUNT(*) FROM temp.yy_claim_fts"
        ).fetchone()[0]
        if self._fts_cache_sigs.get(conn_key) != signature or (signature and has_rows == 0):
            conn.execute("DELETE FROM temp.yy_claim_fts")
            conn.executemany(
                "INSERT INTO temp.yy_claim_fts VALUES(?,?)",
                rows_and_bodies,
            )
            self._fts_cache_sigs[conn_key] = signature
            self.fts_rebuild_count += 1
        useful = [term for term in terms if len(term) >= 3][:16]
        if not useful:
            return [], "short_query"
        match = " OR ".join('"' + term.replace('"', '""') + '"' for term in useful)
        return [
            row[0]
            for row in conn.execute(
                "SELECT claim_id FROM temp.yy_claim_fts WHERE yy_claim_fts MATCH ? ORDER BY bm25(yy_claim_fts),claim_id LIMIT 20",
                (match,),
            )
        ], "fts5"

    def vector_candidates(
        self,
        *,
        scope: str,
        allowed_ids: set[str],
        vector: tuple[float, ...],
        model_version: str,
        threshold: float,
    ) -> list[tuple[float, str]]:
        """Score only authorized, revision-matching vectors above an explicit gate.

        Args:
            scope: Authorized scope applied in SQL before reading vector data.
            allowed_ids: Live source IDs from the caller's audience filter.
            vector: Query embedding, supplied by an explicitly managed caller.
            model_version: Exact matching embedding model version.
            threshold: Explicit similarity gate; no near-miss fallback is used.

        Returns:
            At most 20 scoped claim IDs with cosine scores.
        """
        self.repository.require_ready()
        if (
            not 1 <= len(vector) <= 4096
            or not model_version
            or not -1 <= threshold <= 1
            or any(
                type(value) not in (int, float)
                or not math.isfinite(value)
                or abs(value) > 1e30
                for value in vector
            )
            or not any(vector)
        ):
            raise StoreError("INVALID_INPUT")
        norm = math.sqrt(sum(value * value for value in vector))
        dim = len(vector)
        result = []
        for row in self.repository.connection.execute(
            "SELECT e.* FROM yy_embeddings e JOIN yy_claims c ON c.id=e.claim_id "
            "WHERE e.scope=? AND c.scope=? AND e.model_version=? AND e.claim_revision=c.revision "
            "AND c.status IN ('active','disputed') AND e.dim=?",
            (scope, scope, model_version, dim),
        ):
            if row["claim_id"] not in allowed_ids:
                continue
            cache_key = (row["claim_id"], int(row["claim_revision"]), model_version, row["content_digest"])
            cached = self._decoded_vectors.get(cache_key)
            if cached is None:
                blob = row["vector"]
                if len(blob) == dim * 4:
                    stored = struct.unpack(f"<{dim}f", blob)
                elif len(blob) == dim * 2:
                    stored = struct.unpack(f"<{dim}e", blob)
                else:
                    continue
                stored_norm = math.sqrt(sum(value * value for value in stored))
                if len(self._decoded_vectors) >= 2048:
                    self._decoded_vectors.clear()
                self._decoded_vectors[cache_key] = (stored, stored_norm)
            else:
                stored, stored_norm = cached
            denominator = norm * stored_norm
            score = (
                sum(left * right for left, right in zip(vector, stored)) / denominator
                if denominator
                else -1
            )
            if score >= threshold:
                result.append((score, row["claim_id"]))
        return sorted(result, key=lambda entry: (-entry[0], entry[1]))[:20]
