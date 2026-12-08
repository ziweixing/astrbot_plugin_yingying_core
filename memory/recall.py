"""Conservative scope-first lexical recall with no forced near-match filling."""

import json
import math
import re
from uuid import uuid4

from ..contracts import ScopeKey, SharedMemoryRef
from ..store import Repository, StoreError
from .index import MemoryIndex


class Recall:
    """Read only authorized claim candidates before relevance processing.

    Args:
        repository: Unified state.
        count_tokens: Conservative counter for returned content, supplied by runtime.
        clock: Injected millisecond clock for local freshness ranking.
        scan_limit: Explicit bounded local-index corpus limit.
    """

    def __init__(
        self,
        repository: Repository,
        count_tokens=lambda text: len(text.encode("utf-8")),
        clock=lambda: 0,
        scan_limit: int = 4000,
    ):
        self.repository, self.count_tokens = repository, count_tokens
        if type(scan_limit) is not int or scan_limit <= 0:
            raise StoreError("INVALID_INPUT")
        self.clock, self.scan_limit = clock, scan_limit
        self.index = MemoryIndex(repository, clock)

    def recall(
        self,
        *,
        scope: str,
        subject_ids: tuple[str, ...],
        query: str,
        max_tokens: int | None = 1200,
        query_vector: tuple[float, ...] | None = None,
        model_version: str | None = None,
        min_similarity: float | None = None,
        target_identity: dict | None = None,
        time_start_ms: int | None = None,
        time_end_ms: int | None = None,
        default_window_ms: int | None = None,
        allow_time_relaxation: bool = False,
        person_decay_factor: float = 1.0,
        use_lifecycle_v2: bool = False,
        include_expired_open_loops: bool = False,
    ) -> dict:
        """Retrieve scoped claims and root references, allowing an empty result.

        Args:
            scope: Trusted audience scope.
            subject_ids: At most eight adapter-resolved identities.
            query: Up to 512 characters.
            max_tokens: Explicit content budget, excluding packet framing.
            query_vector: Optional caller-supplied, already budgeted embedding.
            model_version: Required exact embedding version when using vectors.
            min_similarity: Explicit gate; production calibration remains V09.
            target_identity: Optional verified target person authorization metadata.
            time_start_ms: Explicit inclusive lower timestamp bound (ms). Disables relaxation.
            time_end_ms: Explicit inclusive upper timestamp bound (ms). Disables relaxation.
            default_window_ms: Optional default lookback window when no explicit bounds exist.
            allow_time_relaxation: Allow at most one wider retry when default_window_ms misses.

        Returns:
            Relevant scoped items, root references, relaxation status, and diagnostic trace ID.

        Raises:
            StoreError: Query or identity constraints are invalid.
        """
        if time_start_ms is not None and time_end_ms is not None and time_start_ms > time_end_ms:
            raise StoreError("INVALID_INPUT")
        if time_start_ms is not None or time_end_ms is not None:
            return self._recall_once(
                scope=scope,
                subject_ids=subject_ids,
                query=query,
                max_tokens=max_tokens,
                query_vector=query_vector,
                model_version=model_version,
                min_similarity=min_similarity,
                target_identity=target_identity,
                time_start_ms=time_start_ms,
                time_end_ms=time_end_ms,
                time_window_relaxed=False,
                person_decay_factor=person_decay_factor,
                use_lifecycle_v2=use_lifecycle_v2,
                include_expired_open_loops=include_expired_open_loops,
            )
        if default_window_ms is not None:
            now_ms = self.clock()
            primary = self._recall_once(
                scope=scope,
                subject_ids=subject_ids,
                query=query,
                max_tokens=max_tokens,
                query_vector=query_vector,
                model_version=model_version,
                min_similarity=min_similarity,
                target_identity=target_identity,
                time_start_ms=now_ms - default_window_ms,
                time_end_ms=now_ms,
                time_window_relaxed=False,
                person_decay_factor=person_decay_factor,
                use_lifecycle_v2=use_lifecycle_v2,
                include_expired_open_loops=include_expired_open_loops,
            )
            if primary["items"] or not allow_time_relaxation:
                return primary
            return self._recall_once(
                scope=scope,
                subject_ids=subject_ids,
                query=query,
                max_tokens=max_tokens,
                query_vector=query_vector,
                model_version=model_version,
                min_similarity=min_similarity,
                target_identity=target_identity,
                time_start_ms=None,
                time_end_ms=None,
                time_window_relaxed=True,
                person_decay_factor=person_decay_factor,
                use_lifecycle_v2=use_lifecycle_v2,
                include_expired_open_loops=include_expired_open_loops,
            )
        return self._recall_once(
            scope=scope,
            subject_ids=subject_ids,
            query=query,
            max_tokens=max_tokens,
            query_vector=query_vector,
            model_version=model_version,
            min_similarity=min_similarity,
            target_identity=target_identity,
            time_start_ms=None,
            time_end_ms=None,
            time_window_relaxed=False,
            person_decay_factor=person_decay_factor,
            use_lifecycle_v2=use_lifecycle_v2,
            include_expired_open_loops=include_expired_open_loops,
        )

    def _recall_once(
        self,
        *,
        scope: str,
        subject_ids: tuple[str, ...],
        query: str,
        max_tokens: int | None = 1200,
        query_vector: tuple[float, ...] | None = None,
        model_version: str | None = None,
        min_similarity: float | None = None,
        target_identity: dict | None = None,
        time_start_ms: int | None = None,
        time_end_ms: int | None = None,
        time_window_relaxed: bool = False,
        person_decay_factor: float = 1.0,
        use_lifecycle_v2: bool = False,
        include_expired_open_loops: bool = False,
    ) -> dict:
        self.repository.require_ready()
        if scope != "internal/yingying":
            ScopeKey.parse(scope)
        if (
            len(query) > 512
            or len(subject_ids) > 8
            or (
                max_tokens is not None
                and (type(max_tokens) is not int or max_tokens < 0)
            )
        ):
            raise StoreError("INVALID_INPUT")
        result = {
            "items": [],
            "root_evidence_refs": [],
            "trace_id": str(uuid4()),
            "token_estimate": 0,
            "backend": "local",
            "time_window_relaxed": time_window_relaxed,
        }
        terms = re.findall(r"[\w]+", query.lower())
        for phrase in re.findall(r"[\u3400-\u9fff]+", query):
            terms.extend(phrase[n : n + 3] for n in range(len(phrase) - 2))
            terms.extend(phrase[n : n + 2] for n in range(len(phrase) - 1))
        generic = {
            "我喜欢",
            "你喜欢",
            "他喜欢",
            "她喜欢",
            "喜欢",
            "什么",
            "我想",
            "你想",
            "我的",
            "你的",
        }
        terms = [term for term in dict.fromkeys(terms) if term not in generic][:96]
        if (not terms and query_vector is None) or max_tokens == 0:
            return result
        params = [scope]
        sql = (
            "SELECT c.* FROM yy_claims c WHERE c.scope=? AND c.visibility='scope' AND c.status IN ('active','disputed') "
            "AND EXISTS(SELECT 1 FROM yy_evidence_links l WHERE l.owner_kind='claim' AND l.owner_id=c.id) "
            "AND NOT EXISTS(SELECT 1 FROM yy_evidence_links l LEFT JOIN yy_evidence e ON e.id=l.evidence_id "
            "LEFT JOIN yy_work_versions w ON w.evidence_id=e.id "
            "WHERE l.owner_kind='claim' AND l.owner_id=c.id "
            "AND (e.id IS NULL OR e.scope!=c.scope OR e.status!='active' OR w.evidence_id IS NOT NULL))"
        )
        if subject_ids:
            sql += (
                " AND (c.subject_id IN ("
                + ",".join("?" for _ in subject_ids)
                + ") OR EXISTS(SELECT 1 FROM yy_claim_audiences a WHERE a.claim_id=c.id AND a.kind='group' AND a.active=1))"
            )
            params.extend(subject_ids)
        if time_start_ms is not None:
            sql += " AND c.last_cue_at>=?"
            params.append(time_start_ms)
        if time_end_ms is not None:
            sql += " AND c.last_cue_at<=?"
            params.append(time_end_ms)
        # SQL audience, subject, and optional time filters precede all text access and ranking.
        rows = self.repository.connection.execute(
            sql + " ORDER BY c.last_cue_at DESC,c.id LIMIT ?",
            (*params, self.scan_limit + 1),
        ).fetchall()
        grants = {}
        if target_identity:
            from .audience import validate_memory_grant

            grant_sql = (
                "SELECT a.claim_id,a.revision,c.revision FROM yy_claim_audiences a "
                "JOIN yy_claims c ON c.id=a.claim_id WHERE a.active=1 AND (a.kind IN ('self','group') OR (a.kind='person' AND a.person_id=?)) "
                "AND c.scope!=? AND c.status='active'"
            )
            grant_params: list[object] = [target_identity["person_id"], scope]
            if time_start_ms is not None:
                grant_sql += " AND c.last_cue_at>=?"
                grant_params.append(time_start_ms)
            if time_end_ms is not None:
                grant_sql += " AND c.last_cue_at<=?"
                grant_params.append(time_end_ms)
            ids = self.repository.connection.execute(
                grant_sql + " LIMIT ?",
                (*grant_params, self.scan_limit + 1),
            ).fetchall()
            if len(ids) > self.scan_limit:
                raise StoreError("LOCAL_INDEX_CAPACITY")
            for identity, audience_revision, claim_revision in ids:
                grant = SharedMemoryRef(
                    claim_id=identity,
                    claim_revision=claim_revision,
                    audience_revision=audience_revision,
                    target_evidence_id=target_identity["evidence_id"],
                    target_account_id=target_identity["account_id"],
                    target_account_revision=target_identity["account_revision"],
                    person_id=target_identity["person_id"],
                )
                try:
                    validate_memory_grant(
                        self.repository.connection,
                        grant,
                        scope=scope,
                        actor_id=target_identity["actor_id"],
                    )
                except StoreError:
                    continue
                row = self.repository.connection.execute(
                    "SELECT * FROM yy_claims WHERE id=?", (identity,)
                ).fetchone()
                if row is not None:
                    rows.append(row)
                    grants[identity] = grant
        if len(rows) > self.scan_limit:
            raise StoreError("LOCAL_INDEX_CAPACITY")
        bodies = {}
        for row in rows:
            spans = self.repository.connection.execute(
                "SELECT s.span FROM yy_claim_spans s JOIN yy_evidence e ON e.id=s.evidence_id "
                "WHERE s.claim_id=? AND e.scope=? AND e.status='active' AND e.revision=s.evidence_revision "
                "AND EXISTS(SELECT 1 FROM yy_evidence_links l WHERE l.owner_kind='claim' AND l.owner_id=s.claim_id AND l.evidence_id=e.id)",
                (row["id"], row["scope"]),
            ).fetchall()
            bodies[row["id"]] = (
                row["aspect"]
                + " "
                + json.loads(row["value_json"])
                + " "
                + " ".join(x[0] for x in spans)
            )
        fts, backend = self.index.fts_candidates(rows, terms, bodies)
        result["backend"] = backend
        vectors = {}
        if query_vector is not None:
            if model_version is None or min_similarity is None:
                raise StoreError("INVALID_INPUT")
            vectors = {
                identity: score
                for score, identity in self.index.vector_candidates(
                    scope=scope,
                    allowed_ids={row["id"] for row in rows},
                    vector=query_vector,
                    model_version=model_version,
                    threshold=min_similarity,
                )
            }
        lexical = sorted(
            (
                (
                    sum(term in bodies[row["id"]].lower() for term in terms),
                    row["id"],
                )
                for row in rows
            ),
            reverse=True,
        )
        candidate_ids = (
            set(fts)
            | {identity for score, identity in lexical[:20] if score}
            | set(vectors)
        )
        ranked = []
        for row in rows:
            if row["id"] not in candidate_ids:
                continue
            value = json.loads(row["value_json"])
            body = bodies[row["id"]].lower()
            matches = [term for term in terms if term in body]
            score = sum(len(term) >= 3 for term in matches) + int(
                sum(len(term) == 2 for term in matches) >= 2
                or (len(query.strip()) <= 2 and query.strip().lower() in matches)
            )
            if not score and row["id"] not in vectors:
                continue
            refs = self.repository.connection.execute(
                "SELECT e.id FROM yy_evidence_links l JOIN yy_evidence e ON e.id=l.evidence_id "
                "WHERE l.owner_kind='claim' AND l.owner_id=? AND e.scope=? AND e.status='active'",
                (row["id"], row["scope"]),
            ).fetchall()
            if not refs:
                continue
            support = self.repository.connection.execute(
                "SELECT s.evidence_id,s.author_id,s.quote_index,s.span,e.occurred_at FROM yy_claim_spans s JOIN yy_evidence e ON e.id=s.evidence_id WHERE s.claim_id=? AND e.status='active' AND e.revision=s.evidence_revision ORDER BY e.occurred_at DESC LIMIT 2",
                (row["id"],),
            ).fetchall()
            excerpts = []
            for part in support:
                excerpt = dict(part)
                # Keep the original full span in storage; a correction's old
                # value must not be presented as a currently supported value.
                if (
                    re.search(
                        r"更正|纠正|之前.{0,40}现在|以前.{0,40}现在", excerpt["span"]
                    )
                    and value in excerpt["span"]
                ):
                    excerpt["span"] = value
                excerpts.append(excerpt)
            item = {
                "claim_id": row["id"],
                "revision": row["revision"],
                "subject_id": row["subject_id"],
                "source_subject_id": row["subject_id"],
                "aspect": row["aspect"],
                "condition": row["condition_key"],
                "occurred_at": row["valid_from"],
                "support": excerpts,
                "value": value,
                "status": row["status"],
                "epistemic": row["epistemic"],
                "root_evidence_refs": [ref[0] for ref in refs],
                "source_scope": row["scope"],
                "audience_decision": (
                    self.repository.connection.execute(
                        "SELECT kind FROM yy_claim_audiences WHERE claim_id=? AND active=1",
                        (row["id"],),
                    ).fetchone()[0]
                    if row["id"] in grants
                    else "same_scope"
                ),
            }
            if item["audience_decision"] == "group":
                item["subject_id"] = "group_fact"
            if row["id"] in grants:
                item["authorization"] = grants[row["id"]].model_dump()
            relevance = max(vectors.get(row["id"], 0), score / max(1, len(terms)))
            dynamics = self.repository.connection.execute(
                "SELECT memory_kind,strength FROM yy_claim_dynamics WHERE claim_id=?",
                (row["id"],),
            ).fetchone()
            kind = dynamics["memory_kind"] if dynamics else "ordinary"
            strength = dynamics["strength"] if dynamics else 0
            now_ms = self.clock()
            age_ms = max(0, now_ms - row["last_cue_at"])
            if use_lifecycle_v2:
                from .lifecycle import classify_clarity, effective_retention

                has_lc = self.repository.connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_claim_lifecycle'"
                ).fetchone()
                lc_row = (
                    self.repository.connection.execute(
                        "SELECT durability_tier,open_loop,expires_at,resolved_at FROM yy_claim_lifecycle WHERE claim_id=?",
                        (row["id"],),
                    ).fetchone()
                    if has_lc
                    else None
                )
                tier = (
                    lc_row["durability_tier"]
                    if lc_row
                    else (
                        "pinned"
                        if (row["salience"] or 0) >= 90
                        else "durable"
                        if kind == "important"
                        else "short"
                        if kind == "trivial"
                        else "normal"
                    )
                )
                is_open_loop = bool(lc_row["open_loop"]) if lc_row else False
                expires_at = lc_row["expires_at"] if lc_row else None
                resolved_at = lc_row["resolved_at"] if lc_row else None
                retention = effective_retention(
                    age_ms=age_ms,
                    tier=tier,
                    person_decay_factor=person_decay_factor,
                    open_loop=is_open_loop,
                    expires_at=expires_at,
                    resolved_at=resolved_at,
                    now_ms=now_ms,
                )
                if not include_expired_open_loops and retention <= 0.0:
                    continue
                clarity = classify_clarity(retention)
                if clarity == "faded" and row["id"] not in vectors:
                    continue
                item["clarity"] = clarity
                freshness = retention
            else:
                days = {"trivial": 7, "ordinary": 45, "important": 240}[kind]
                days *= (0.5 + row["salience"] / 100) * (1 + 0.2 * strength)
                freshness = math.exp(-age_ms / (days * 86400000))
            rank = (
                0.65 * relevance
                + 0.20 * int(row["subject_id"] in subject_ids)
                + 0.10 * freshness
                + 0.05 * row["salience"] / 100
            )
            ranked.append((rank, row["last_cue_at"], row["id"], item))
        for _, _, _, item in sorted(ranked, key=lambda entry: entry[:3], reverse=True):
            cost = self.count_tokens(json.dumps(item, ensure_ascii=False))
            if max_tokens is not None and result["token_estimate"] + cost > max_tokens:
                continue
            result["items"].append(item)
            result["token_estimate"] += cost
            result["root_evidence_refs"].extend(item["root_evidence_refs"])
            if len(result["items"]) == 5:
                break
        result["root_evidence_refs"] = sorted(set(result["root_evidence_refs"]))
        return result

    def associate(
        self,
        *,
        scope,
        subject_ids,
        cues,
        max_tokens=1200,
        target_identity=None,
        time_start_ms: int | None = None,
        time_end_ms: int | None = None,
        default_window_ms: int | None = None,
        allow_time_relaxation: bool = False,
    ):
        """Try supplied person/topic/time cues in order until evidence is found."""
        last = None
        for cue in cues:
            last = self.recall(
                scope=scope,
                subject_ids=subject_ids,
                query=cue,
                max_tokens=max_tokens,
                target_identity=target_identity,
                time_start_ms=time_start_ms,
                time_end_ms=time_end_ms,
                default_window_ms=default_window_ms,
                allow_time_relaxation=allow_time_relaxation,
            )
            if last["items"]:
                return last
        return last or self.recall(
            scope=scope,
            subject_ids=subject_ids,
            query="",
            max_tokens=max_tokens,
            target_identity=target_identity,
            time_start_ms=time_start_ms,
            time_end_ms=time_end_ms,
            default_window_ms=default_window_ms,
            allow_time_relaxation=allow_time_relaxation,
        )
