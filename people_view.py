"""A bounded memory-and-people projection with audited manual associations."""

import json
from uuid import uuid4

from .contracts import ScopeKey

from .memory_management import (
    correct_claim,
    preview_duplicate_memories,
    read_managed_memories,
    revoke_claim,
)
from .person import PersonService
from .memory.person_card import build_person_card
from .memory.person_impressions import (
    extract_group_observation,
    read_person_impressions,
    revoke_person_impression,
)
from .memory.person_weight import calibrate_person_weight, classify_band, compute_person_weight
from .store import StoreError

PERSON_LIMIT = 200
AUDIT_LIMIT = 30
CLAIM_LIMIT = 40
PROJECTION_LIMIT = 30
TEXT_LIMIT = 600
OPERATIONS = (
    "create_person",
    "bind",
    "merge_persons",
    "approve_link_candidate",
    "reject_link_candidate",
    "revoke_link_candidate",
    "set_private_handoff_route",
    "correct_claim",
    "revoke_claim",
    "upsert_group_expression",
    "revoke_group_expression",
    "approve_group_expression_candidate",
    "reject_group_expression_candidate",
    "calibrate_person_weight",
    "revoke_person_impression",
)


def _identity(value):
    return isinstance(value, str) and 0 < len(value.strip()) <= 256


def _build_person_profile(conn, *, payloads, person: dict, cutoff_seq: int, now_ms: int) -> dict:
    """Assemble familiarity, facts, group observations, tentative views, and experience sources."""
    account_ids = [acc["id"] for acc in person.get("accounts") or ()]
    if not account_ids:
        return {
            "familiarity": {
                "band": "stranger",
                "band_label": "初次接触",
                "score": 0.0,
                "interaction_mode": "none",
                "overheard_messages": 0,
                "overheard_days": 0,
                "direct_messages": 0,
                "direct_days": 0,
                "last_seen_at": None,
            },
            "facts": [],
            "group_observations": [],
            "views": [],
            "experiences": [],
        }

    placeholders = ",".join("?" for _ in account_ids)
    scope_actors = conn.execute(
        f"SELECT DISTINCT r.scope, e.actor_id FROM yy_m3x_routes r "
        f"JOIN yy_evidence e ON e.id=r.evidence_id AND e.status='active' "
        f"WHERE r.account_id IN ({placeholders}) AND e.kind='message' AND e.ingest_seq>?",
        (*account_ids, cutoff_seq),
    ).fetchall()

    max_score = 0.0
    overheard_messages = 0
    overheard_days = 0
    direct_messages = 0
    direct_days = 0
    last_seen_at: int | None = None
    group_obs_by_key: dict[tuple[str, str], dict] = {}
    views: list[dict] = []
    seen_view_ids: set[str] = set()

    for sa in scope_actors:
        sc = sa["scope"]
        actor_id = sa["actor_id"]
        w = compute_person_weight(
            conn,
            scope=sc,
            subject_id=actor_id,
            person_id=person["id"],
            now_ms=now_ms,
            persist=False,
        )
        stats = w["stats"]
        if float(w["score"]) > max_score:
            max_score = float(w["score"])
        overheard_messages += int(stats.get("overheard_messages") or 0)
        overheard_days += int(stats.get("overheard_days") or 0)
        direct_messages += int(stats.get("direct_messages") or 0)
        direct_days += int(stats.get("direct_days") or 0)
        lseen = stats.get("last_seen_at")
        if lseen is not None and (last_seen_at is None or int(lseen) > last_seen_at):
            last_seen_at = int(lseen)

        for imp in read_person_impressions(
            conn, scope=sc, subject_id=actor_id, include_inactive=False, limit=10
        ):
            if imp["category"] == "group_observation":
                group_obs_by_key[(sc, actor_id)] = {
                    "id": imp["id"],
                    "revision": imp["revision"],
                    "scope": imp["scope"],
                    "summary": imp["summary"],
                    "topics": list(imp["topics"]),
                    "updated_at": imp["updated_at"],
                    "source_evidence_ids": list(imp["source_evidence_ids"]),
                }
            elif imp["id"] not in seen_view_ids:
                seen_view_ids.add(imp["id"])
                views.append(
                    {
                        "id": imp["id"],
                        "revision": imp["revision"],
                        "kind": "impression",
                        "summary": imp["summary"],
                        "scope": imp["scope"],
                        "updated_at": imp["updated_at"],
                        "source_evidence_ids": list(imp["source_evidence_ids"]),
                        "tentative": True,
                        "revocable": True,
                    }
                )
        if (sc, actor_id) not in group_obs_by_key:
            try:
                is_group = ScopeKey.parse(sc).conversation_type == "group"
            except ValueError:
                is_group = False
            if is_group:
                live_obs = extract_group_observation(
                    conn, scope=sc, subject_id=actor_id, now_ms=now_ms, persist=False
                )
                if live_obs is not None:
                    group_obs_by_key[(sc, actor_id)] = {
                        "id": None,
                        "revision": None,
                        "scope": live_obs["scope"],
                        "summary": live_obs["summary"],
                        "topics": list(live_obs["topics"]),
                        "updated_at": live_obs["last_seen_at"],
                        "source_evidence_ids": list(live_obs["source_evidence_ids"]),
                    }

    # Also include person-linked tentative impressions across verified accounts
    for imp in read_person_impressions(
        conn, person_id=person["id"], category="impression", include_inactive=False, limit=10
    ):
        if imp["id"] not in seen_view_ids:
            seen_view_ids.add(imp["id"])
            views.append(
                {
                    "id": imp["id"],
                    "revision": imp["revision"],
                    "kind": "impression",
                    "summary": imp["summary"],
                    "scope": imp["scope"],
                    "updated_at": imp["updated_at"],
                    "source_evidence_ids": list(imp["source_evidence_ids"]),
                    "tentative": True,
                    "revocable": True,
                }
            )

    band, _, band_label = classify_band(max_score)
    interaction_mode = (
        "direct" if direct_messages > 0 else ("overheard_only" if overheard_messages > 0 else "none")
    )

    facts: list[dict] = []
    seen_claims: set[str] = set()
    for sa in scope_actors:
        for crow in conn.execute(
            "SELECT id, scope, aspect, value_json, epistemic, updated_at FROM yy_claims "
            "WHERE scope=? AND subject_id=? AND status='active' ORDER BY salience DESC, updated_at DESC LIMIT 20",
            (sa["scope"], sa["actor_id"]),
        ).fetchall():
            if crow["id"] in seen_claims:
                continue
            seen_claims.add(crow["id"])
            try:
                val = json.loads(crow["value_json"])
                if isinstance(val, dict) and "value" in val:
                    val = val["value"]
            except ValueError:
                val = crow["value_json"]
            sources = [
                r[0]
                for r in conn.execute(
                    "SELECT e.id FROM yy_evidence_links l JOIN yy_evidence e ON e.id=l.evidence_id "
                    "WHERE l.owner_kind='claim' AND l.owner_id=? AND e.status='active'",
                    (crow["id"],),
                ).fetchall()
            ]
            if crow["epistemic"] in ("inferred", "derived"):
                views.append(
                    {
                        "id": crow["id"],
                        "revision": None,
                        "kind": "claim_inferred",
                        "summary": f"{crow['aspect']}：{val}",
                        "scope": crow["scope"],
                        "updated_at": crow["updated_at"],
                        "source_evidence_ids": sources,
                        "tentative": True,
                        "revocable": False,
                    }
                )
            else:
                facts.append(
                    {
                        "claim_id": crow["id"],
                        "aspect": crow["aspect"],
                        "value": str(val),
                        "epistemic": crow["epistemic"],
                        "scope": crow["scope"],
                        "updated_at": crow["updated_at"],
                        "source_evidence_ids": sources,
                    }
                )

    for sa in scope_actors:
        for prow in conn.execute(
            "SELECT id, scope, text, updated_at FROM yy_projections "
            "WHERE kind='relationship' AND scope=? AND subject_id=? AND status='active' AND text!='' "
            "ORDER BY updated_at DESC LIMIT 3",
            (sa["scope"], sa["actor_id"]),
        ).fetchall():
            views.append(
                {
                    "id": prow["id"],
                    "revision": None,
                    "kind": "relationship_projection",
                    "summary": prow["text"],
                    "scope": prow["scope"],
                    "updated_at": prow["updated_at"],
                    "source_evidence_ids": [],
                    "tentative": True,
                    "revocable": False,
                }
            )

    exp_rows = conn.execute(
        f"SELECT e.id, e.scope, e.occurred_at, e.payload_ref, mo.display_name, mo.reply_to_self, ir.directed "
        f"FROM yy_m3x_routes r "
        f"JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope AND e.status='active' "
        f"LEFT JOIN yy_message_observations mo ON mo.evidence_id=e.id "
        f"LEFT JOIN yy_input_routes ir ON ir.evidence_id=e.id "
        f"WHERE r.account_id IN ({placeholders}) AND e.kind='message' AND e.ingest_seq>? "
        f"ORDER BY e.occurred_at DESC, e.ingest_seq DESC LIMIT 12",
        (*account_ids, cutoff_seq),
    ).fetchall()
    experiences: list[dict] = []
    for erow in exp_rows:
        try:
            is_priv = ScopeKey.parse(erow["scope"]).conversation_type == "private"
        except ValueError:
            is_priv = False
        is_dir = bool(is_priv or erow["directed"] or erow["reply_to_self"])
        snippet = ""
        if payloads is not None and erow["payload_ref"]:
            try:
                snippet = str(payloads.read(erow["payload_ref"], scope=erow["scope"]) or "")[:120]
            except Exception:
                snippet = ""
        experiences.append(
            {
                "evidence_id": erow["id"],
                "scope": erow["scope"],
                "occurred_at": erow["occurred_at"],
                "display_name": erow["display_name"],
                "interaction_kind": "direct" if is_dir else "overheard",
                "snippet": snippet,
            }
        )

    return {
        "familiarity": {
            "band": band,
            "band_label": band_label,
            "score": round(max_score, 2),
            "interaction_mode": interaction_mode,
            "overheard_messages": overheard_messages,
            "overheard_days": overheard_days,
            "direct_messages": direct_messages,
            "direct_days": direct_days,
            "last_seen_at": last_seen_at,
        },
        "facts": facts,
        "group_observations": list(group_obs_by_key.values()),
        "views": sorted(views, key=lambda v: -int(v.get("updated_at") or 0)),
        "experiences": experiences,
    }


def read_people(runtime):
    conn = runtime.repository.connection
    now = runtime.clock()
    latest = {}
    for row in conn.execute(
        "SELECT r.account_id, e.occurred_at, o.display_name FROM yy_m3x_routes r "
        "JOIN yy_evidence e ON e.id=r.evidence_id AND e.kind='message' AND e.status='active' "
        "LEFT JOIN yy_message_observations o ON o.evidence_id=e.id "
        "ORDER BY e.occurred_at ASC"
    ):
        latest[row["account_id"]] = {
            "last_seen_at": row["occurred_at"],
            "display_name": row["display_name"],
        }

    accounts = [
        dict(row)
        for row in conn.execute(
            "SELECT id,platform_type,platform_instance,application_id,subject_type,"
            "subject_scope,external_id,revision,person_id "
            "FROM yy_person_accounts ORDER BY id LIMIT ?",
            (PERSON_LIMIT + 1,),
        )
    ]
    truncated = len(accounts) > PERSON_LIMIT
    if truncated:
        accounts = accounts[:PERSON_LIMIT]
    for account in accounts:
        account.update(latest.pop(account["id"], {"last_seen_at": None, "display_name": None}))
        account["scope_nicknames"] = PersonService.account_scope_nicknames(conn, account["id"])

    persons = {}
    for row in conn.execute("SELECT id,created_at FROM yy_persons ORDER BY created_at"):
        persons[row["id"]] = {"id": row["id"], "created_at": row["created_at"], "accounts": []}
    unbound = []
    for account in accounts:
        owner = persons.get(account["person_id"])
        if owner is None:
            if account["person_id"] is not None:
                continue
            unbound.append(account)
        else:
            owner["accounts"].append(account)

    cutoff = "COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)"
    claims = [
        dict(row)
        for row in conn.execute(
            "SELECT id,scope,subject_id,aspect,condition_key,value_json,epistemic,"
            "salience,updated_at FROM yy_claims WHERE status='active' "
            "ORDER BY updated_at DESC,salience DESC LIMIT ?",
            (CLAIM_LIMIT,),
        )
    ]
    projections = [
        dict(row)
        for row in conn.execute(
            "SELECT id,kind,scope,subject_id,status,updated_at,substr(text,1,?) AS text "
            "FROM yy_projections WHERE text!='' AND status IN ('active','stale') "
            "ORDER BY updated_at DESC,id DESC LIMIT ?",
            (TEXT_LIMIT, PROJECTION_LIMIT),
        )
    ]
    audit = [
        dict(row)
        for row in conn.execute(
            "SELECT account_id,revision,old_person_id,new_person_id,operator,source,"
            "verification_ref,at FROM yy_person_binding_audit "
            "ORDER BY at DESC,revision DESC LIMIT ?",
            (AUDIT_LIMIT,),
        )
    ]
    watermarks = [
        dict(row)
        for row in conn.execute(
            "SELECT scope,through_at,updated_at FROM yy_memory_watermarks ORDER BY scope"
        )
    ]
    counts = {
        "accounts": conn.execute("SELECT COUNT(*) FROM yy_person_accounts").fetchone()[0],
        "unbound": conn.execute(
            "SELECT COUNT(*) FROM yy_person_accounts WHERE person_id IS NULL"
        ).fetchone()[0],
        "persons": conn.execute("SELECT COUNT(*) FROM yy_persons").fetchone()[0],
        "active_claims": conn.execute(
            "SELECT COUNT(*) FROM yy_claims WHERE status='active'"
        ).fetchone()[0],
        "projections": conn.execute(
            "SELECT COUNT(*) FROM yy_projections WHERE text!='' AND status IN ('active','stale')"
        ).fetchone()[0],
        "messages": conn.execute(
            f"SELECT COUNT(*) FROM yy_evidence WHERE status='active' AND ingest_seq>{cutoff}"
        ).fetchone()[0],
    }
    persons_service = getattr(runtime, "persons", None)
    profile = getattr(runtime, "release_profile", None)
    mgmt_enabled = bool(
        profile is not None
        and profile.version == "mvp0-plugin-qq-v1"
        and profile.memory_management_view_enabled
    )
    if mgmt_enabled:
        has_mgmt_audit = bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_memory_management_audit'"
            ).fetchone()
        )
        mgmt_audit = (
            [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM yy_memory_management_audit ORDER BY at DESC, id DESC LIMIT ?",
                    (AUDIT_LIMIT,),
                ).fetchall()
            ]
            if has_mgmt_audit
            else []
        )
        memory_management = {
            "enabled": True,
            "memories": read_managed_memories(
                runtime, viewer_role="admin", include_inactive=True, limit=CLAIM_LIMIT
            ),
            "duplicate_previews": preview_duplicate_memories(runtime),
            "management_audit": mgmt_audit,
        }
    else:
        memory_management = {"enabled": False}
    group_expr_enabled = bool(
        profile is not None
        and profile.version == "mvp0-plugin-qq-v1"
        and profile.group_expression_enabled
    )
    if group_expr_enabled and hasattr(runtime, "group_expressions") and runtime.group_expressions._has_table(conn):
        group_expressions = [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM yy_group_expressions ORDER BY updated_at DESC, id LIMIT 50"
            ).fetchall()
        ]
    else:
        group_expressions = []
    batch_rows = conn.execute(
        "SELECT state, COUNT(*) FROM yy_jobs WHERE kind='consolidate' GROUP BY state"
    ).fetchall()
    batch_counts = {row[0]: row[1] for row in batch_rows}
    consolidation_batches = {
        "queued": batch_counts.get("pending", 0) + batch_counts.get("claimed", 0),
        "failed_repair": batch_counts.get("failed", 0),
        "completed": batch_counts.get("completed", 0),
    }
    person_weights = []
    seen_subjects = set()
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_weights'"
    ).fetchone():
        for wrow in conn.execute(
            "SELECT * FROM yy_person_weights ORDER BY score DESC, updated_at DESC LIMIT 50"
        ).fetchall():
            item = dict(wrow)
            seen_subjects.add(wrow["subject_key"])
            person_weights.append(item)
    import json

    for crow in conn.execute(
        "SELECT DISTINCT scope, subject_id FROM yy_claims WHERE status='active' ORDER BY updated_at DESC LIMIT 30"
    ).fetchall():
        computed = compute_person_weight(
            conn,
            scope=crow["scope"],
            subject_id=crow["subject_id"],
            now_ms=now,
            persist=False,
        )
        if computed["subject_key"] in seen_subjects:
            continue
        seen_subjects.add(computed["subject_key"])
        sample_claims = [
            {
                "aspect": r["aspect"],
                "value": json.loads(r["value_json"]),
                "root_evidence_refs": [],
            }
            for r in conn.execute(
                "SELECT aspect, value_json FROM yy_claims WHERE scope=? AND subject_id=? AND status='active' ORDER BY salience DESC, last_cue_at DESC LIMIT 3",
                (crow["scope"], crow["subject_id"]),
            ).fetchall()
        ]
        preview, _, _ = build_person_card(
            speaker_label=crow["subject_id"],
            band_label=computed["band_label"],
            claims=sample_claims,
        )
        computed["card_preview"] = preview
        person_weights.append(computed)
    self_experiences = []
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_self_experiences'"
    ).fetchone():
        self_experiences = [
            dict(r)
            for r in conn.execute(
                "SELECT id, revision, scope, topic_key, text, status, updated_at "
                "FROM yy_self_experiences ORDER BY updated_at DESC, id DESC LIMIT 20"
            ).fetchall()
        ]
    group_expression_candidates = (
        runtime.group_expressions.list_candidates(status="pending_review", limit=30)
        if hasattr(runtime, "group_expressions")
        else []
    )
    joke_boundaries = []
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_joke_boundaries'"
    ).fetchone():
        from .social_affect import read_joke_boundary

        for brow in conn.execute(
            "SELECT scope, subject_id FROM yy_joke_boundaries ORDER BY sensitivity DESC, updated_at DESC LIMIT 30"
        ).fetchall():
            live = read_joke_boundary(
                conn, scope=brow["scope"], subject_id=brow["subject_id"], now_ms=now
            )
            if live.sensitivity > 0.0:
                joke_boundaries.append(
                    {
                        "scope": live.scope,
                        "subject_id": live.subject_id,
                        "sensitivity": live.sensitivity,
                        "do_not_joke": live.do_not_joke,
                        "recall_events": live.recall_events,
                        "pushback_events": live.pushback_events,
                        "last_event_at": live.last_event_at,
                    }
                )
    capability = getattr(runtime, "person_admin_capability", None)
    admin_available = isinstance(persons_service, PersonService) and capability is not None
    links_available = admin_available and persons_service.links_enabled
    handoff = getattr(runtime, "channel_handoff", None) if admin_available else None
    has_outreach_table = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_verification_outreach'"
        ).fetchone()
    )
    has_reset_row = conn.execute("SELECT cutoff_seq FROM yy_memory_reset WHERE id=1").fetchone()
    cutoff_seq = int(has_reset_row[0]) if has_reset_row else 0
    for person in persons.values():
        person_id = person["id"]
        if handoff is not None and person["accounts"]:
            allowed = runtime.release_profile.allows_scope
            saved = handoff.private_routes(person_id)
            options = handoff.private_route_options(person_id)
            person["handoff_routes"] = [route for route in saved if allowed(route["scope"])]
            person["handoff_options"] = [route for route in options if allowed(route["scope"])]
        person["profile"] = _build_person_profile(
            conn,
            payloads=getattr(runtime, "payloads", None),
            person=person,
            cutoff_seq=cutoff_seq,
            now_ms=now,
        )

    link_candidates = (
        persons_service.list_link_candidates(capability=capability) if links_available else []
    )
    if link_candidates and has_outreach_table:
        for cand in link_candidates:
            orow = conn.execute(
                "SELECT recipient_kind, recipient_scope, status, created_at, updated_at, challenge_id "
                "FROM yy_person_verification_outreach WHERE candidate_id=? "
                "ORDER BY created_at DESC LIMIT 1",
                (cand["id"],),
            ).fetchone()
            cand["outreach"] = dict(orow) if orow is not None else None
    return {
        "observed_at": now,
        "admin_available": admin_available,
        "links_available": links_available,
        "link_candidates": link_candidates,
        "accounts_truncated": truncated,
        "persons": list(persons.values()),
        "unbound": unbound,
        "audit": audit,
        "claims": claims,
        "projections": projections,
        "watermarks": watermarks,
        "counts": counts,
        "memory_management": memory_management,
        "group_expressions": group_expressions,
        "group_expression_candidates": group_expression_candidates,
        "joke_boundaries": joke_boundaries,
        "person_weights": person_weights,
        "consolidation_batches": consolidation_batches,
        "self_experiences": self_experiences,
    }


def apply_people_operation(runtime, data):
    persons = getattr(runtime, "persons", None)
    capability = getattr(runtime, "person_admin_capability", None)
    if not isinstance(persons, PersonService) or capability is None:
        raise StoreError("ADMIN_CAPABILITY_REQUIRED")
    if not isinstance(data, dict):
        raise StoreError("INVALID_INPUT")
    op = data.get("op")
    if op not in OPERATIONS:
        raise StoreError("INVALID_INPUT")
    operator = "dashboard"
    source = "yingying-memory-people-view"
    verification = data.get("verification_ref")
    if not isinstance(verification, str) or not verification.strip() or len(verification) > 512:
        raise StoreError("VERIFICATION_REQUIRED")
    command_id = "people-view:" + str(uuid4())
    if op == "create_person":
        return persons.create_person(
            capability=capability,
            command_id=command_id,
            operator=operator,
            source=source,
            verification_ref=verification,
        )
    if op == "bind":
        account_id = data.get("account_id")
        person_id = data.get("person_id")
        expected_revision = data.get("expected_revision")
        expected_person_id = data.get("expected_person_id")
        if not _identity(account_id):
            raise StoreError("INVALID_INPUT")
        if person_id is not None and not _identity(person_id):
            raise StoreError("INVALID_INPUT")
        if expected_person_id is not None and not _identity(expected_person_id):
            raise StoreError("INVALID_INPUT")
        if type(expected_revision) is not int or expected_revision < 1:
            raise StoreError("INVALID_INPUT")
        return persons.bind(
            capability=capability,
            command_id=command_id,
            account_id=account_id,
            person_id=person_id,
            expected_revision=expected_revision,
            operator=operator,
            source=source,
            verification_ref=verification,
            expected_person_id=expected_person_id,
        )
    if op in ("approve_link_candidate", "reject_link_candidate", "revoke_link_candidate"):
        if not persons.links_enabled:
            raise StoreError("SCOPE_DENIED")
        details = {
            "capability": capability,
            "command_id": command_id,
            "candidate_id": data.get("candidate_id"),
            "expected_revision": data.get("expected_revision"),
            "operator": operator,
            "source": source,
            "verification_ref": verification,
        }
        if op == "revoke_link_candidate":
            return persons.revoke_link_candidate(**details, account_id=data.get("account_id"))
        return persons.review_link_candidate(**details, approve=op == "approve_link_candidate")
    if op == "set_private_handoff_route":
        handoff = getattr(runtime, "channel_handoff", None)
        person_id, scope = data.get("person_id"), data.get("scope")
        if handoff is None or not _identity(person_id) or not isinstance(scope, str):
            raise StoreError("INVALID_INPUT")
        runtime.require_writer()
        if not runtime.release_profile.allows_scope(scope):
            raise StoreError("SCOPE_DENIED")
        return handoff.set_private_route(
            person_id, scope, priority=data.get("priority"),
            expected_revision=data.get("expected_revision", 0), enabled=data.get("enabled"),
            verification_ref=verification.strip(),
        )
    if op == "correct_claim":
        claim_id = data.get("claim_id")
        expected_revision = data.get("expected_revision")
        new_value = data.get("new_value")
        return correct_claim(
            runtime,
            claim_id=claim_id,
            expected_revision=expected_revision,
            new_value=new_value,
            operator=operator,
            source=source,
            verification_ref=verification,
        )
    if op == "revoke_claim":
        claim_id = data.get("claim_id")
        expected_revision = data.get("expected_revision")
        return revoke_claim(
            runtime,
            claim_id=claim_id,
            expected_revision=expected_revision,
            operator=operator,
            source=source,
            verification_ref=verification,
        )
    if op == "upsert_group_expression":
        group_expressions = getattr(runtime, "group_expressions", None)
        if group_expressions is None:
            raise StoreError("CORE_NOT_READY")
        return group_expressions.upsert(
            scope=data.get("scope"),
            kind=data.get("kind"),
            term=data.get("term"),
            meaning=data.get("meaning"),
            scene=data.get("scene", "general"),
            source_evidence_id=data.get("source_evidence_id"),
            curated_by=operator,
            is_personal_nickname=bool(data.get("is_personal_nickname", False)),
            expression_id=data.get("expression_id"),
            expected_revision=data.get("expected_revision"),
            verification_ref=verification,
        )
    if op == "revoke_group_expression":
        group_expressions = getattr(runtime, "group_expressions", None)
        if group_expressions is None:
            raise StoreError("CORE_NOT_READY")
        scope = data.get("scope")
        expression_id = data.get("expression_id")
        if not _identity(scope) or not _identity(expression_id):
            raise StoreError("INVALID_INPUT")
        expected_revision = data.get("expected_revision")
        if expected_revision is not None and (
            type(expected_revision) is not int or expected_revision < 1
        ):
            raise StoreError("INVALID_INPUT")
        return group_expressions.revoke(
            scope=scope,
            expression_id=expression_id,
            expected_revision=expected_revision,
            operator=operator,
            verification_ref=verification,
        )
    if op == "approve_group_expression_candidate":
        group_expressions = getattr(runtime, "group_expressions", None)
        if group_expressions is None:
            raise StoreError("CORE_NOT_READY")
        scope = data.get("scope")
        candidate_id = data.get("candidate_id")
        if not _identity(scope) or not _identity(candidate_id):
            raise StoreError("INVALID_INPUT")
        expected_revision = data.get("expected_revision")
        if expected_revision is not None and (
            type(expected_revision) is not int or expected_revision < 1
        ):
            raise StoreError("INVALID_INPUT")
        return group_expressions.approve_candidate(
            scope=scope,
            candidate_id=candidate_id,
            expected_revision=expected_revision,
            operator=operator,
            verification_ref=verification,
            meaning=data.get("meaning"),
            scene=data.get("scene"),
        )
    if op == "reject_group_expression_candidate":
        group_expressions = getattr(runtime, "group_expressions", None)
        if group_expressions is None:
            raise StoreError("CORE_NOT_READY")
        scope = data.get("scope")
        candidate_id = data.get("candidate_id")
        if not _identity(scope) or not _identity(candidate_id):
            raise StoreError("INVALID_INPUT")
        expected_revision = data.get("expected_revision")
        if expected_revision is not None and (
            type(expected_revision) is not int or expected_revision < 1
        ):
            raise StoreError("INVALID_INPUT")
        return group_expressions.reject_candidate(
            scope=scope,
            candidate_id=candidate_id,
            expected_revision=expected_revision,
            operator=operator,
            verification_ref=verification,
        )
    if op == "calibrate_person_weight":
        return calibrate_person_weight(
            runtime.repository,
            runtime.clock,
            subject_key=data.get("subject_key"),
            manual_score=data.get("manual_score"),
            reason=data.get("reason"),
            operator=operator,
            source=source,
            verification_ref=verification,
            person_id=data.get("person_id"),
        )
    if op == "revoke_person_impression":
        return revoke_person_impression(
            runtime.repository,
            runtime.clock,
            impression_id=data.get("impression_id"),
            expected_revision=data.get("expected_revision"),
            operator=operator,
            source=source,
            verification_ref=verification,
        )
    source_person_id = data.get("source_person_id")
    target_person_id = data.get("target_person_id")
    if not _identity(source_person_id) or not _identity(target_person_id):
        raise StoreError("INVALID_INPUT")
    return persons.merge_persons(
        capability=capability,
        command_id=command_id,
        source_person_id=source_person_id,
        target_person_id=target_person_id,
        operator=operator,
        source=source,
        verification_ref=verification,
    )
