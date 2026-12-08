"""Consolidate validated, single-scope source spans in one short transaction."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable
from typing import Literal
from uuid import uuid4

from pydantic import Field, StrictBool, StrictInt, StrictStr

from ..contracts import EvidenceRef, ScopeKey, StrictContract
from ..store import Repository, StoreError
from .links import link_evidence
from .projections import invalidate


class Support(StrictContract):
    """Reference an exact span and its author, including independent quotations."""

    evidence_id: StrictStr = Field(min_length=1, max_length=128)
    quote_index: StrictInt | None = Field(default=None, ge=0, le=15)
    quote: StrictStr = Field(min_length=1, max_length=512)


class ClaimCandidate(StrictContract):
    """Model-proposed content; subject IDs must resolve to batch adapter authors."""

    subject_id: StrictStr = Field(min_length=1, max_length=1024)
    aspect: StrictStr = Field(min_length=1, max_length=64)
    condition_key: StrictStr = Field(default="", max_length=128)
    value: StrictStr = Field(min_length=1, max_length=512)
    support: tuple[Support, ...] = Field(min_length=1, max_length=8)
    importance: StrictInt = Field(
        default=50, ge=0, le=100, exclude_if=lambda value: value == 50
    )
    memory_kind: Literal["ordinary", "important", "trivial"] = Field(
        default="ordinary", exclude_if=lambda value: value == "ordinary"
    )
    audience: (
        Literal["ordinary_group", "ordinary_group_general", "restricted"] | None
    ) = Field(default=None, exclude_if=lambda value: value is None)
    durability_tier: (
        Literal["ephemeral", "short", "normal", "durable", "pinned"] | None
    ) = Field(default=None, exclude_if=lambda value: value is None)
    open_loop: bool | None = Field(default=None, exclude_if=lambda value: value is None)


class DerivedCandidate(StrictContract):
    """Keep extracted episodes/desires as derived proposals, not root evidence."""

    text: StrictStr = Field(min_length=1, max_length=512)
    support: tuple[Support, ...] = Field(min_length=1, max_length=8)


class ReflectionCandidate(StrictContract):
    """A revisable interpretation supported by source spans, never a fact."""

    category: Literal["mood", "view"]
    topic: StrictStr = Field(min_length=1, max_length=128)
    text: StrictStr = Field(min_length=1, max_length=512)
    support: tuple[Support, ...] = Field(min_length=1, max_length=8)


class SelfExperienceCandidate(StrictContract):
    """Cross-scene de-identified self-experience supported by active source spans."""

    topic: StrictStr = Field(min_length=1, max_length=64)
    text: StrictStr = Field(min_length=8, max_length=160)
    support: tuple[Support, ...] = Field(min_length=1, max_length=6)
    cross_scope: StrictBool = Field(default=False, exclude_if=lambda value: not value)


class FragmentSpan(StrictContract):
    """Application-owned character cursor; component -1 is the original author."""

    evidence_id: StrictStr
    expected_revision: StrictInt = Field(ge=0)
    component: StrictInt = Field(ge=-1, le=15)
    start: StrictInt = Field(ge=0)
    end: StrictInt = Field(gt=0)
    total_chars: StrictInt = Field(gt=0)


class ConsolidationBatch(StrictContract):
    """Application-owned evidence window plus strictly validated extraction."""

    command_id: StrictStr = Field(min_length=1, max_length=128)
    expected_revision: StrictInt = Field(ge=0)
    scope: StrictStr
    evidence_ids: tuple[StrictStr, ...] = Field(min_length=1, max_length=48)
    claims: tuple[ClaimCandidate, ...] = Field(default=(), max_length=8)
    episodes: tuple[DerivedCandidate, ...] = Field(default=(), max_length=4)
    desire_candidates: tuple[DerivedCandidate, ...] = Field(default=(), max_length=3)
    reflections: tuple[ReflectionCandidate, ...] = Field(
        default=(), max_length=4, exclude_if=lambda value: not value
    )
    reflection_versions: tuple[EvidenceRef, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )
    self_experiences: tuple[SelfExperienceCandidate, ...] = Field(
        default=(), max_length=2, exclude_if=lambda value: not value
    )
    fragment: FragmentSpan | None = None


class Claims:
    """Own claim updates and atomic watermarks, never permissions or sending.

    Args:
        repository: Unified SQLite state.
        clock: Injected epoch-millisecond clock.
        read_payload: Trusted local evidence reader; called after scope filtering.
    """

    def __init__(
        self,
        repository: Repository,
        clock: Callable[[], int],
        read_payload: Callable[..., str],
        *,
        emit_proposal_jobs: bool = True,
    ):
        self.repository, self.clock, self.read_payload = repository, clock, read_payload
        self.emit_proposal_jobs = emit_proposal_jobs

    async def consolidate(self, batch: ConsolidationBatch) -> dict:
        """Persist supported claims and advance the batch watermark atomically.

        Args:
            batch: One authorized scope; unknown/foreign evidence is rejected.

        Returns:
            Accepted claim IDs, rejected reasons and committed watermark revision.

        Raises:
            StoreError: Batch identity, scope, evidence status or revision is invalid.
            sqlite3.Error: No mutations or watermark survive storage failure.
        """
        self.repository.require_ready()
        ScopeKey.parse(batch.scope)
        if len(set(batch.evidence_ids)) != len(batch.evidence_ids):
            raise StoreError("INVALID_INPUT")
        command_payload = batch.model_dump(mode="json")
        previous = self.repository.connection.execute(
            "SELECT payload_hash,result_json FROM yy_commands WHERE command_id=?",
            (batch.command_id,),
        ).fetchone()
        if previous:
            digest = hashlib.sha256(
                json.dumps(
                    command_payload,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode()
            ).hexdigest()
            if previous["payload_hash"] != digest:
                raise StoreError("IDEMPOTENCY_CONFLICT")
            return json.loads(previous["result_json"])
        # Snapshot protected payloads before taking the SQLite write lock.
        sources = {}
        authors = set()
        for evidence_id in batch.evidence_ids:
            row = self.repository.connection.execute(
                "SELECT e.* FROM yy_evidence e WHERE e.id=? AND e.scope=? AND e.status='active' "
                "AND NOT EXISTS (SELECT 1 FROM yy_work_versions v WHERE v.evidence_id=e.id)",
                (evidence_id, batch.scope),
            ).fetchone()
            if not row:
                raise StoreError("SCOPE_DENIED")
            reset = self.repository.connection.execute(
                "SELECT cutoff_seq FROM yy_memory_reset WHERE id=1"
            ).fetchone()
            if reset and row["ingest_seq"] <= reset[0]:
                raise StoreError("MEMORY_RESET_OLD_SOURCE")
            record = dict(row)
            authors.add(record["actor_id"])
            record["text"] = self.read_payload(record["payload_ref"], scope=batch.scope)
            quotes = json.loads(record["quoted_sources_json"])
            for quote in quotes:
                from ..contracts import Actor

                actor = Actor.model_validate(quote["actor"])
                quote["actor_key"] = actor.key
                authors.add(actor.key)
                quote["text"] = self.read_payload(
                    quote["payload_ref"], scope=batch.scope
                )
            record["quotes"] = quotes
            sources[evidence_id] = record

        def apply(conn):
            watermark = conn.execute(
                "SELECT * FROM yy_memory_watermarks WHERE scope=?", (batch.scope,)
            ).fetchone()
            if (watermark["revision"] if watermark else 0) != batch.expected_revision:
                raise StoreError("REVISION_CONFLICT")
            through_seq = max(source["ingest_seq"] for source in sources.values())
            pending = {
                row[0]
                for row in conn.execute(
                    "SELECT e.id FROM yy_evidence e WHERE e.scope=? AND e.status='active' AND e.ingest_seq>? AND e.ingest_seq<=? "
                    "AND NOT EXISTS (SELECT 1 FROM yy_work_versions v WHERE v.evidence_id=e.id)",
                    (
                        batch.scope,
                        watermark["through_seq"] if watermark else 0,
                        through_seq,
                    ),
                )
            }
            if not pending <= set(batch.evidence_ids):
                raise StoreError("INCOMPLETE_BATCH")
            # Revalidate snapshots after acquiring the write lock, including deletion.
            for evidence_id, snapshot in sources.items():
                live = conn.execute(
                    "SELECT revision,status FROM yy_evidence WHERE id=?", (evidence_id,)
                ).fetchone()
                if (
                    not live
                    or live["status"] != "active"
                    or live["revision"] != snapshot["revision"]
                ):
                    raise StoreError("STALE_CONTEXT")
            for ref in batch.reflection_versions:
                if not conn.execute(
                    "SELECT 1 FROM yy_projections WHERE id=? AND revision=? AND status='active'",
                    (ref.id, ref.revision),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
            now = self.clock()
            fragment_done = True
            if batch.fragment:
                part = batch.fragment
                if batch.evidence_ids != (part.evidence_id,):
                    raise StoreError("INVALID_INPUT")
                source = sources[part.evidence_id]
                cursor = conn.execute(
                    "SELECT * FROM yy_fragment_progress WHERE evidence_id=?",
                    (part.evidence_id,),
                ).fetchone()
                if (cursor["revision"] if cursor else 0) != part.expected_revision:
                    raise StoreError("REVISION_CONFLICT")
                if cursor and (
                    cursor["source_revision"] != source["revision"]
                    or cursor["complete"]
                ):
                    raise StoreError("STALE_CONTEXT")
                component, offset = (
                    (cursor["component"], cursor["offset"]) if cursor else (-1, 0)
                )
                components = [
                    source["text"],
                    *[quote["text"] for quote in source["quotes"]],
                ]
                while component + 1 < len(components) and offset == len(
                    components[component + 1]
                ):
                    component, offset = component + 1, 0
                if (part.component, part.start, part.total_chars) != (
                    component,
                    offset,
                    len(components[component + 1]),
                ) or not part.start < part.end <= part.total_chars:
                    raise StoreError("INVALID_FRAGMENT")
                selected = components[component + 1][max(0, part.start - 64) : part.end]
                source["text"] = selected if component == -1 else ""
                for number, quote in enumerate(source["quotes"]):
                    quote["text"] = selected if component == number else ""
                next_component, next_offset = component, part.end
                while next_component + 1 < len(components) and next_offset == len(
                    components[next_component + 1]
                ):
                    next_component, next_offset = next_component + 1, 0
                fragment_done = next_component + 1 >= len(components)
                conn.execute(
                    "INSERT INTO yy_fragment_progress VALUES(?,?,?,1,?,?,?) ON CONFLICT(evidence_id) DO UPDATE SET revision=revision+1,component=excluded.component,offset=excluded.offset,complete=excluded.complete",
                    (
                        part.evidence_id,
                        batch.scope,
                        source["revision"],
                        next_component,
                        next_offset,
                        int(fragment_done),
                    ),
                )
            elif conn.execute(
                "SELECT 1 FROM yy_fragment_progress WHERE complete=0 AND evidence_id IN ("
                + ",".join("?" for _ in batch.evidence_ids)
                + ")",
                batch.evidence_ids,
            ).fetchone():
                raise StoreError("FRAGMENT_REQUIRED")
            accepted, rejected = [], []
            for index, candidate in enumerate(batch.claims):
                reason, author_keys, correction, occurred = None, set(), False, 0
                roots = set()
                direct_roots = set()
                for support in candidate.support:
                    source = sources.get(support.evidence_id)
                    if source is None:
                        reason = "UNPROVIDED_EVIDENCE"
                        break
                    text, author = source["text"], source["actor_id"]
                    if support.quote_index is not None:
                        if support.quote_index >= len(source["quotes"]):
                            reason = "INVALID_QUOTE_INDEX"
                            break
                        quoted = source["quotes"][support.quote_index]
                        text, author = quoted["text"], quoted["actor_key"]
                    if support.quote not in text:
                        reason = "INVALID_SOURCE_SPAN"
                        break
                    actor_kind = (
                        json.loads(source["actor_json"])["kind"]
                        if support.quote_index is None
                        else source["quotes"][support.quote_index]["actor"]["kind"]
                    )
                    if actor_kind == "bot":
                        reason = "DERIVED_NOT_ROOT"
                        break
                    if candidate.value not in support.quote:
                        reason = "UNSUPPORTED_VALUE"
                        break
                    if re.search(
                        r"(?:别记|不要记|不用记|别存|不要存|忘掉这|别写进记忆|不要记住|别记住|不许记)",
                        text if support.quote_index is None else support.quote,
                    ):
                        reason = "DO_NOT_REMEMBER"
                        break
                    if any(
                        marker in support.quote
                        and marker not in candidate.value + candidate.condition_key
                        for marker in (
                            "不",
                            "没",
                            "如果",
                            "除非",
                            "可能",
                            "才",
                            "想",
                            "考虑",
                            "打算",
                            "暂定",
                            "临时",
                        )
                    ):
                        reason = "QUALIFIER_LOST"
                        break
                    author_keys.add(author)
                    roots.add(support.evidence_id)
                    if (
                        support.quote_index is None
                        and source["kind"] == "message"
                        and actor_kind == "member"
                    ):
                        direct_roots.add(support.evidence_id)
                    occurred = max(occurred, source["occurred_at"])
                    correction |= support.quote_index is None and bool(
                        re.search(
                            r"更正|纠正|之前.{0,40}现在|以前.{0,40}现在", support.quote
                        )
                    )
                if candidate.subject_id not in authors:
                    reason = "UNKNOWN_SUBJECT"
                if reason:
                    rejected.append({"index": index, "reason_code": reason})
                    conn.execute(
                        "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (
                            str(uuid4()),
                            batch.command_id,
                            "consolidation",
                            batch.command_id,
                            None,
                            None,
                            reason,
                            "application",
                            now,
                            hashlib.sha256(
                                candidate.model_dump_json().encode()
                            ).hexdigest(),
                        ),
                    )
                    continue
                own = author_keys == {candidate.subject_id}
                value = json.dumps(candidate.value, ensure_ascii=False)
                current = conn.execute(
                    "SELECT * FROM yy_claims WHERE scope=? AND subject_id=? AND aspect=? "
                    "AND condition_key=? AND status IN ('active','disputed')",
                    (
                        batch.scope,
                        candidate.subject_id,
                        candidate.aspect,
                        candidate.condition_key,
                    ),
                ).fetchall()
                same = next(
                    (row for row in current if row["value_json"] == value), None
                )
                if same:
                    claim_id = same["id"]
                    known = {
                        row[0]
                        for row in conn.execute(
                            "SELECT evidence_id FROM yy_evidence_links WHERE owner_kind='claim' AND owner_id=?",
                            (claim_id,),
                        )
                    }
                    new_roots = roots - known
                    if new_roots:
                        conn.execute(
                            "UPDATE yy_claim_audiences SET active=0,revision=revision+1 WHERE claim_id=? AND active=1",
                            (claim_id,),
                        )
                        direct_new = new_roots & direct_roots
                        cue_at = max(
                            (sources[root]["occurred_at"] for root in direct_new),
                            default=same["last_cue_at"],
                        )
                        importance = (
                            candidate.importance if direct_new else same["salience"]
                        )
                        conn.execute(
                            "UPDATE yy_claims SET last_cue_at=max(last_cue_at,?),salience=max(salience,?),revision=revision+1,updated_at=? WHERE id=?",
                            (cue_at, importance, now, claim_id),
                        )
                        conn.execute(
                            "INSERT INTO yy_claim_dynamics VALUES(?,?,?) ON CONFLICT(claim_id) DO UPDATE SET strength=min(20,strength+excluded.strength)",
                            (
                                claim_id,
                                candidate.memory_kind,
                                len(new_roots & direct_roots),
                            ),
                        )
                        invalidate(conn, (("claim", claim_id),), now=now)
                else:
                    claim_id = str(uuid4())
                    supersedes = (
                        current[0]["id"]
                        if own
                        and correction
                        and len(current) == 1
                        and occurred > current[0]["valid_from"]
                        else None
                    )
                    state = (
                        "active" if own and (not current or supersedes) else "disputed"
                    )
                    conn.execute(
                        "INSERT INTO yy_claims VALUES(?,1,?,?,?,'scope',?,?,?,?, 'reported',?,?,NULL,?,0,?,50)",
                        (
                            claim_id,
                            now,
                            now,
                            batch.scope,
                            candidate.subject_id,
                            candidate.aspect,
                            candidate.condition_key,
                            value,
                            state,
                            occurred,
                            supersedes,
                            occurred,
                        ),
                    )
                    conn.execute(
                        "UPDATE yy_claims SET salience=? WHERE id=?",
                        (candidate.importance, claim_id),
                    )
                    conn.execute(
                        "INSERT INTO yy_claim_dynamics VALUES(?,?,0)",
                        (claim_id, candidate.memory_kind),
                    )
                    for previous in current:
                        if supersedes:
                            conn.execute(
                                "UPDATE yy_claims SET status='superseded',valid_to=?,revision=revision+1,updated_at=? WHERE id=?",
                                (occurred, now, previous["id"]),
                            )
                        else:
                            conn.execute(
                                "UPDATE yy_claims SET status='disputed',revision=revision+1,updated_at=? WHERE id=?",
                                (now, previous["id"]),
                            )
                        conn.execute(
                            "INSERT INTO yy_claim_links VALUES(?,?,?)",
                            (
                                claim_id,
                                previous["id"],
                                "supersedes" if supersedes else "contradicts",
                            ),
                        )
                        invalidate(conn, (("claim", previous["id"]),), now=now)
                for root in roots:
                    link_evidence(
                        conn,
                        owner_kind="claim",
                        owner_id=claim_id,
                        evidence_id=root,
                        relation="supports" if root in direct_roots else "quoted",
                    )
                for support in candidate.support:
                    source = sources[support.evidence_id]
                    author = (
                        source["actor_id"]
                        if support.quote_index is None
                        else source["quotes"][support.quote_index]["actor_key"]
                    )
                    conn.execute(
                        "INSERT OR IGNORE INTO yy_claim_spans VALUES(?,?,?,?,?,?)",
                        (
                            claim_id,
                            support.evidence_id,
                            source["revision"],
                            -1 if support.quote_index is None else support.quote_index,
                            author,
                            support.quote,
                        ),
                    )
                conn.execute(
                    "UPDATE yy_claims SET root_support_count=(SELECT count(*) FROM yy_evidence_links WHERE owner_kind='claim' AND owner_id=? AND relation='supports') WHERE id=?",
                    (claim_id, claim_id),
                )
                correction_confirmed = False
                if (
                    correction
                    and own
                    and candidate.audience == "ordinary_group"
                    and direct_roots == roots
                    and ScopeKey.parse(batch.scope).conversation_type == "group"
                ):
                    from .audience import (
                        safe_ordinary_person,
                        safe_person_correction,
                        correction_previous_value,
                    )

                    if safe_ordinary_person(candidate) and all(
                        support.quote_index is None
                        and safe_person_correction(
                            candidate, sources[support.evidence_id]["text"]
                        )
                        for support in candidate.support
                    ):
                        account_rows = conn.execute(
                            "SELECT DISTINCT a.person_id FROM yy_m3x_routes r JOIN yy_person_accounts a ON a.id=r.account_id "
                            "WHERE r.evidence_id IN ("
                            + ",".join("?" for _ in roots)
                            + ") AND a.person_id IS NOT NULL",
                            tuple(roots),
                        ).fetchall()
                        route_count = conn.execute(
                            "SELECT count(*) FROM yy_m3x_routes r JOIN yy_person_accounts a ON a.id=r.account_id "
                            "WHERE r.evidence_id IN ("
                            + ",".join("?" for _ in roots)
                            + ") AND a.person_id IS NOT NULL",
                            tuple(roots),
                        ).fetchone()[0]
                        previous_values = {
                            correction_previous_value(
                                candidate, sources[support.evidence_id]["text"]
                            )
                            for support in candidate.support
                        }
                        if len(previous_values) == 1:
                            former = json.dumps(
                                next(iter(previous_values)), ensure_ascii=False
                            )
                            correction_confirmed = any(
                                old["status"] == "active"
                                and old["value_json"] == former
                                and occurred > old["valid_from"]
                                for old in current
                            )
                        if (
                            len(account_rows) == 1
                            and route_count == len(roots)
                            and len(previous_values) == 1
                        ):
                            previous_shared = conn.execute(
                                "SELECT c.id,c.valid_from FROM yy_claims c JOIN yy_claim_audiences a ON a.claim_id=c.id "
                                "JOIN yy_person_accounts pa ON pa.id=a.source_account_id AND pa.person_id=a.person_id AND pa.revision=a.source_account_revision "
                                "WHERE a.kind='person' AND a.active=1 AND a.person_id=? AND c.scope!=? AND c.aspect=? AND c.condition_key=? "
                                "AND c.status='active' AND c.value_json=?",
                                (
                                    account_rows[0][0],
                                    batch.scope,
                                    candidate.aspect,
                                    candidate.condition_key,
                                    json.dumps(
                                        next(iter(previous_values)), ensure_ascii=False
                                    ),
                                ),
                            ).fetchall()
                            for prior in previous_shared:
                                if occurred <= prior["valid_from"]:
                                    continue
                                conn.execute(
                                    "UPDATE yy_claims SET status='superseded',valid_to=?,revision=revision+1,updated_at=? WHERE id=?",
                                    (occurred, now, prior["id"]),
                                )
                                conn.execute(
                                    "UPDATE yy_claim_audiences SET active=0,revision=revision+1 WHERE claim_id=?",
                                    (prior["id"],),
                                )
                                conn.execute(
                                    "INSERT OR IGNORE INTO yy_claim_links VALUES(?,?,'supersedes')",
                                    (claim_id, prior["id"]),
                                )
                                correction_confirmed = True
                                invalidate(conn, (("claim", prior["id"]),), now=now)
                from .audience import _RESTRICTED

                if (
                    correction
                    and own
                    and candidate.audience == "ordinary_group"
                    and ScopeKey.parse(batch.scope).conversation_type == "group"
                    and direct_roots == roots
                    and not correction_confirmed
                    and all(
                        not _RESTRICTED.search(sources[root]["text"])
                        and not sources[root]["quotes"]
                        for root in roots
                    )
                ):
                    # A named old value and a verified person connect a correction
                    # across accounts without merging identities by resemblance.
                    people = conn.execute(
                        "SELECT DISTINCT a.person_id FROM yy_m3x_routes r JOIN yy_person_accounts a ON a.id=r.account_id WHERE r.evidence_id IN ("
                        + ",".join("?" for _ in roots)
                        + ") AND a.person_id IS NOT NULL",
                        tuple(roots),
                    ).fetchall()
                    if len(people) == 1 and conn.execute(
                        "SELECT count(*) FROM yy_m3x_routes r JOIN yy_person_accounts a ON a.id=r.account_id WHERE r.evidence_id IN ("
                        + ",".join("?" for _ in roots)
                        + ") AND a.person_id=?",
                        (*roots, people[0][0]),
                    ).fetchone()[0] == len(roots):
                        previous = conn.execute(
                            "SELECT c.id,c.value_json,c.valid_from FROM yy_claims c JOIN yy_claim_audiences a ON a.claim_id=c.id JOIN yy_person_accounts sa ON sa.id=a.source_account_id AND sa.person_id=a.person_id AND sa.revision=a.source_account_revision WHERE a.kind='person' AND a.active=1 AND a.person_id=? AND c.scope!=? AND c.aspect=? AND c.condition_key=? AND c.status='active'",
                            (
                                people[0][0],
                                batch.scope,
                                candidate.aspect,
                                candidate.condition_key,
                            ),
                        ).fetchall()
                        for prior in previous:
                            old_value = json.loads(prior["value_json"])
                            if (
                                old_value == candidate.value
                                or occurred <= prior["valid_from"]
                            ):
                                continue
                            if not all(
                                old_value in sources[identity]["text"]
                                and sources[identity]["text"].find(old_value)
                                < sources[identity]["text"].rfind(candidate.value)
                                for identity in roots
                            ):
                                continue
                            conn.execute(
                                "UPDATE yy_claims SET status='superseded',valid_to=?,revision=revision+1,updated_at=? WHERE id=?",
                                (occurred, now, prior["id"]),
                            )
                            conn.execute(
                                "UPDATE yy_claim_audiences SET active=0,revision=revision+1 WHERE claim_id=?",
                                (prior["id"],),
                            )
                            conn.execute(
                                "INSERT OR IGNORE INTO yy_claim_links VALUES(?,?,'supersedes')",
                                (claim_id, prior["id"]),
                            )
                            invalidate(conn, (("claim", prior["id"]),), now=now)
                            correction_confirmed = True
                if (
                    correction
                    and own
                    and candidate.audience == "ordinary_group_general"
                    and ScopeKey.parse(batch.scope).conversation_type == "group"
                    and direct_roots == roots
                    and all(
                        not _RESTRICTED.search(sources[root]["text"])
                        and not sources[root]["quotes"]
                        for root in roots
                    )
                ):
                    # The aspect must identify the same topic in both roots;
                    # a generic label like "地点" alone cannot merge events.
                    topic = re.sub(
                        r"(?:地点|场所|位置|时间)$", "", candidate.aspect
                    ).strip()
                    previous = conn.execute(
                        "SELECT c.id,c.value_json,c.valid_from FROM yy_claims c JOIN yy_claim_audiences a ON a.claim_id=c.id WHERE a.kind='group' AND a.active=1 AND c.id!=? AND c.aspect=? AND c.condition_key=? AND c.status='active'",
                        (claim_id, candidate.aspect, candidate.condition_key),
                    ).fetchall()
                    for prior in previous:
                        old_value = json.loads(prior["value_json"])
                        old_spans = conn.execute(
                            "SELECT span FROM yy_claim_spans WHERE claim_id=?",
                            (prior["id"],),
                        ).fetchall()
                        if (
                            not topic
                            or not any(topic in span[0] for span in old_spans)
                            or not all(topic in sources[root]["text"] for root in roots)
                            or old_value == candidate.value
                            or occurred <= prior["valid_from"]
                        ):
                            continue
                        if not all(
                            old_value in sources[root]["text"]
                            and sources[root]["text"].find(old_value)
                            < sources[root]["text"].rfind(candidate.value)
                            for root in roots
                        ):
                            continue
                        conn.execute(
                            "UPDATE yy_claims SET status='superseded',valid_to=?,revision=revision+1,updated_at=? WHERE id=?",
                            (occurred, now, prior["id"]),
                        )
                        conn.execute(
                            "UPDATE yy_claim_audiences SET active=0,revision=revision+1 WHERE claim_id=?",
                            (prior["id"],),
                        )
                        conn.execute(
                            "INSERT OR IGNORE INTO yy_claim_links VALUES(?,?,'supersedes')",
                            (claim_id, prior["id"]),
                        )
                        invalidate(conn, (("claim", prior["id"]),), now=now)
                        correction_confirmed = True
                if (
                    candidate.audience == "ordinary_group"
                    and own
                    and direct_roots == roots
                    and (not correction or correction_confirmed)
                ):
                    from .audience import Audience

                    try:
                        Audience(
                            self.repository, administrator_capability=self
                        )._approve_person(conn, claim_id)
                    except StoreError:
                        # Unknown identity or a restricted source remains in its original scene.
                        pass
                if (
                    candidate.audience in ("ordinary_group_general", "ordinary_group")
                    and own
                ):
                    from .audience import Audience

                    try:
                        Audience(
                            self.repository, administrator_capability=self
                        )._approve_group(
                            conn,
                            claim_id,
                            general=candidate.audience == "ordinary_group_general",
                        )
                    except StoreError:
                        pass
                # Projection is a derived note tied to the exact claim revision.
                claim_row = conn.execute(
                    "SELECT rowid AS sequence,revision,status FROM yy_claims WHERE id=?",
                    (claim_id,),
                ).fetchone()
                if (
                    own
                    and direct_roots
                    and claim_row["status"] == "active"
                    and (not same or new_roots)
                ):
                    notes = (
                        (
                            "relationship",
                            candidate.subject_id,
                            candidate.aspect + "：" + candidate.value,
                        ),
                        (
                            "self",
                            "yingying",
                            "近期接触过关于" + candidate.aspect + "的信息",
                        ),
                    )
                    for kind, subject, note in notes:
                        if (
                            kind == "relationship"
                            and candidate.audience == "ordinary_group_general"
                        ):
                            continue
                        conn.execute(
                            "UPDATE yy_projections SET status='stale',text='',revision=revision+1,updated_at=? WHERE kind=? AND scope=? AND subject_id=? AND source_revision<0 AND status='active'",
                            (now, kind, batch.scope, subject),
                        )
                        projection_id = str(uuid4())
                        conn.execute(
                            "INSERT OR IGNORE INTO yy_projections VALUES(?,1,?,?,?,?, 'scope',?,?,?,?,?,'active')",
                            (
                                projection_id,
                                now,
                                now,
                                kind,
                                batch.scope,
                                subject,
                                note,
                                str(through_seq),
                                hashlib.sha256(note.encode()).hexdigest(),
                                -(
                                    claim_row["sequence"] * 1000000
                                    + claim_row["revision"]
                                ),
                            ),
                        )
                        if conn.execute(
                            "SELECT 1 FROM yy_projections WHERE id=?", (projection_id,)
                        ).fetchone():
                            conn.execute(
                                "INSERT INTO yy_projection_dependencies VALUES(?, 'claim', ?, ?)",
                                (projection_id, claim_id, claim_row["revision"]),
                            )
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_claim_lifecycle'"
                ).fetchone():
                    from .lifecycle import infer_lifecycle

                    lc = infer_lifecycle(candidate, occurred_at=occurred, now_ms=now)
                    conn.execute(
                        "INSERT INTO yy_claim_lifecycle VALUES(?,?,?,?,NULL,?) "
                        "ON CONFLICT(claim_id) DO UPDATE SET durability_tier=excluded.durability_tier, "
                        "open_loop=max(yy_claim_lifecycle.open_loop, excluded.open_loop), "
                        "expires_at=COALESCE(excluded.expires_at, yy_claim_lifecycle.expires_at), "
                        "updated_at=excluded.updated_at",
                        (
                            claim_id,
                            lc["durability_tier"],
                            lc["open_loop"],
                            lc["expires_at"],
                            lc["updated_at"],
                        ),
                    )
                accepted.append(claim_id)
            proposal_ids = []
            for kind, candidates in (
                ("episode", batch.episodes),
                ("desire", batch.desire_candidates),
            ):
                for ordinal, candidate in enumerate(candidates):
                    roots, actors, reason = set(), set(), None
                    for support in candidate.support:
                        source = sources.get(support.evidence_id)
                        if source is None:
                            reason = "UNPROVIDED_EVIDENCE"
                            break
                        text, actor = source["text"], source["actor_id"]
                        if support.quote_index is not None:
                            if support.quote_index >= len(source["quotes"]):
                                reason = "INVALID_QUOTE_INDEX"
                                break
                            quoted = source["quotes"][support.quote_index]
                            text, actor = quoted["text"], quoted["actor_key"]
                        if support.quote not in text:
                            reason = "INVALID_SOURCE_SPAN"
                            break
                        roots.add(source["id"])
                        actors.add(actor)
                    if reason:
                        rejected.append(
                            {"kind": kind, "index": ordinal, "reason_code": reason}
                        )
                        continue
                    previous_proposal = conn.execute(
                        "SELECT id FROM yy_memory_proposals WHERE scope=? AND kind=? AND text=? AND source_refs_json=? AND state!='redacted'",
                        (batch.scope, kind, candidate.text, json.dumps(sorted(roots))),
                    ).fetchone()
                    if previous_proposal:
                        proposal_ids.append(previous_proposal["id"])
                        continue
                    identity = str(uuid4())
                    conn.execute(
                        "INSERT INTO yy_memory_proposals VALUES(?,1,?,?,?,?,?,?,?,'candidate',?,?)",
                        (
                            identity,
                            now,
                            now,
                            batch.scope,
                            kind,
                            candidate.text,
                            json.dumps(sorted(actors)),
                            json.dumps(sorted(roots)),
                            batch.command_id,
                            ordinal,
                        ),
                    )
                    for root in roots:
                        link_evidence(
                            conn,
                            owner_kind="memory_proposal",
                            owner_id=identity,
                            evidence_id=root,
                            relation="source",
                        )
                    if self.emit_proposal_jobs:
                        conn.execute(
                            "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at) VALUES(?,1,?,?,?,?,?,?,40,'pending',?)",
                            (
                                str(uuid4()),
                                now,
                                now,
                                kind + "_candidate",
                                batch.scope,
                                "memory-proposal:" + identity,
                                identity,
                                now,
                            ),
                        )
                    proposal_ids.append(identity)
            for ordinal, candidate in enumerate(batch.reflections):
                roots, reason = set(), None
                for support in candidate.support:
                    source = sources.get(support.evidence_id)
                    if source is None:
                        reason = "UNPROVIDED_EVIDENCE"
                        break
                    text = source["text"]
                    if support.quote_index is not None:
                        if support.quote_index >= len(source["quotes"]):
                            reason = "INVALID_QUOTE_INDEX"
                            break
                        text = source["quotes"][support.quote_index]["text"]
                    if support.quote not in text:
                        reason = "INVALID_SOURCE_SPAN"
                        break
                    roots.add(source["id"])
                if reason:
                    rejected.append(
                        {"kind": "reflection", "index": ordinal, "reason_code": reason}
                    )
                    continue
                topic_key = re.sub(r"\s+", " ", candidate.topic.strip().casefold())
                previous = conn.execute(
                    "SELECT p.id FROM yy_projections p JOIN yy_reflection_details d ON d.projection_id=p.id WHERE p.status='active' AND d.category=? AND (d.topic_key=? OR d.category='mood') ORDER BY p.updated_at DESC,p.rowid DESC LIMIT 1",
                    (candidate.category, topic_key),
                ).fetchone()
                if previous:
                    if candidate.category == "view" and previous[0] in {
                        ref.id for ref in batch.reflection_versions
                    }:
                        roots.update(
                            r[0]
                            for r in conn.execute(
                                "SELECT source_id FROM yy_projection_dependencies WHERE projection_id=? AND source_kind='evidence'",
                                (previous[0],),
                            )
                        )
                    conn.execute(
                        "UPDATE yy_projections SET status='stale',revision=revision+1,updated_at=? WHERE status='active' AND id IN (SELECT projection_id FROM yy_reflection_details WHERE category=? AND (topic_key=? OR category='mood'))",
                        (now, candidate.category, topic_key),
                    )
                identity = str(uuid4())
                revision = conn.execute(
                    "SELECT COALESCE(max(source_revision),0)+1 FROM yy_projections WHERE kind='self' AND scope=? AND subject_id='yingying:reflection'",
                    (batch.scope,),
                ).fetchone()[0]
                conn.execute(
                    "INSERT INTO yy_projections VALUES(?,1,?,?,'self',?,'scope','yingying:reflection',?,?,?,?, 'active')",
                    (
                        identity,
                        now,
                        now,
                        batch.scope,
                        candidate.text,
                        str(through_seq),
                        hashlib.sha256(candidate.text.encode()).hexdigest(),
                        revision,
                    ),
                )
                expires = (
                    max(
                        sources[s.evidence_id]["occurred_at"] for s in candidate.support
                    )
                    + 21600000
                    if candidate.category == "mood"
                    else None
                )
                conn.execute(
                    "INSERT INTO yy_reflection_details VALUES(?,?,?,?)",
                    (identity, candidate.category, topic_key, expires),
                )
                for root in roots:
                    source_revision = conn.execute(
                        "SELECT revision FROM yy_evidence WHERE id=? AND status='active'",
                        (root,),
                    ).fetchone()
                    if source_revision is None:
                        raise StoreError("STALE_CONTEXT")
                    conn.execute(
                        "INSERT INTO yy_projection_dependencies VALUES(?,'evidence',?,?)",
                        (identity, root, source_revision[0]),
                    )
            self_experience_ids = []
            if batch.self_experiences and conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_self_experiences'"
            ).fetchone():
                from .self_experience import has_private_source, is_portable_insight, validate_self_experience_text

                forbidden_tokens = set(authors)
                for ev_id in batch.evidence_ids:
                    obs = conn.execute(
                        "SELECT display_name FROM yy_message_observations WHERE evidence_id=?",
                        (ev_id,),
                    ).fetchone()
                    if obs and obs["display_name"]:
                        forbidden_tokens.add(obs["display_name"])
                    src = sources.get(ev_id)
                    if src:
                        actor_obj = json.loads(src["actor_json"])
                        if actor_obj.get("account_id"):
                            forbidden_tokens.add(actor_obj["account_id"])
                for ordinal, candidate in enumerate(batch.self_experiences):
                    roots, reason = set(), None
                    for support in candidate.support:
                        source = sources.get(support.evidence_id)
                        if source is None:
                            reason = "UNPROVIDED_EVIDENCE"
                            break
                        text = source["text"]
                        if support.quote_index is not None:
                            if support.quote_index >= len(source["quotes"]):
                                reason = "INVALID_QUOTE_INDEX"
                                break
                            text = source["quotes"][support.quote_index]["text"]
                        if support.quote not in text:
                            reason = "INVALID_SOURCE_SPAN"
                            break
                        roots.add(source["id"])
                    if reason is None:
                        reason = validate_self_experience_text(
                            candidate.text, forbidden_tokens=forbidden_tokens
                        )
                    if reason:
                        rejected.append(
                            {
                                "kind": "self_experience",
                                "index": ordinal,
                                "reason_code": reason,
                            }
                        )
                        continue
                    topic_key = re.sub(r"\s+", " ", candidate.topic.strip().casefold())
                    clean_text = re.sub(r"\s+", " ", candidate.text).strip()
                    cross_scope = (
                        candidate.cross_scope
                        and ScopeKey.parse(batch.scope).conversation_type == "group"
                        and is_portable_insight(clean_text, topic=topic_key)
                        and all(
                            sources[root]["kind"] == "message"
                            and not sources[root]["quotes"]
                            and not has_private_source(sources[root]["text"])
                            and clean_text not in sources[root]["text"]
                            for root in roots
                        )
                    )
                    conn.execute(
                        "UPDATE yy_self_experiences SET status='stale', revision=revision+1, updated_at=? "
                        "WHERE scope=? AND topic_key=? AND status='active'",
                        (now, batch.scope, topic_key),
                    )
                    exp_id = str(uuid4())
                    conn.execute(
                        "INSERT INTO yy_self_experiences(id,revision,created_at,updated_at,scope,topic_key,text,status,source_evidence_ids_json,cross_scope) "
                        "VALUES(?,1,?,?,?,?,?,'active',?,?)",
                        (
                            exp_id,
                            now,
                            now,
                            batch.scope,
                            topic_key,
                            clean_text,
                            json.dumps(sorted(roots)),
                            int(cross_scope),
                        ),
                    )
                    for root in sorted(roots):
                        source_revision = conn.execute(
                            "SELECT revision FROM yy_evidence WHERE id=? AND status='active'",
                            (root,),
                        ).fetchone()
                        if source_revision is None:
                            raise StoreError("STALE_CONTEXT")
                        conn.execute(
                            "INSERT INTO yy_self_experience_deps VALUES(?,?,?)",
                            (exp_id, root, source_revision[0]),
                        )
                        link_evidence(
                            conn,
                            owner_kind="self_experience",
                            owner_id=exp_id,
                            evidence_id=root,
                            relation="source",
                        )
                    self_experience_ids.append(exp_id)
            through = max(sources.values(), key=lambda record: record["ingest_seq"])
            if watermark and through["ingest_seq"] < watermark["through_seq"]:
                raise StoreError("STALE_CONTEXT")
            if not fragment_done:
                revision = watermark["revision"] if watermark else 0
            elif watermark:
                revision = Repository.compare_and_swap(
                    conn,
                    table="yy_memory_watermarks",
                    entity_id=watermark["id"],
                    expected_revision=batch.expected_revision,
                    changes={
                        "through_at": through["occurred_at"],
                        "through_id": through["id"],
                        "through_seq": through["ingest_seq"],
                    },
                    now_ms=now,
                )
            else:
                revision = 1
                conn.execute(
                    "INSERT INTO yy_memory_watermarks VALUES(?,1,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        now,
                        now,
                        batch.scope,
                        through["occurred_at"],
                        through["id"],
                        through["ingest_seq"],
                    ),
                )
            fair = conn.execute(
                "SELECT * FROM yy_consolidation_state WHERE scope=?", (batch.scope,)
            ).fetchone()
            if fair:
                Repository.compare_and_swap(
                    conn,
                    table="yy_consolidation_state",
                    entity_id=fair["id"],
                    expected_revision=fair["revision"],
                    changes={"last_processed_at": now},
                    now_ms=now,
                )
            else:
                conn.execute(
                    "INSERT INTO yy_consolidation_state VALUES(?,1,?,?,?,?)",
                    (str(uuid4()), now, now, batch.scope, now),
                )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    batch.command_id,
                    "consolidation",
                    batch.command_id,
                    None,
                    "committed",
                    "CONSOLIDATED",
                    "application",
                    now,
                    hashlib.sha256(
                        json.dumps(
                            command_payload, sort_keys=True, ensure_ascii=False
                        ).encode()
                    ).hexdigest(),
                ),
            )
            payload_result = {
                "claim_ids": accepted,
                "proposal_ids": proposal_ids,
                "rejected": rejected,
                "watermark_revision": revision,
                "fragment_complete": fragment_done,
            }
            if self_experience_ids:
                payload_result["self_experience_ids"] = self_experience_ids
            return payload_result

        return self.repository.command(batch.command_id, command_payload, apply)
