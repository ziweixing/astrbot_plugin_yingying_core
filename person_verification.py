"""Controlled private outreach for person-account linking and verification."""

from __future__ import annotations

from datetime import datetime
import json
import re
from uuid import uuid4
from zoneinfo import ZoneInfo

from .account_commands import COMMAND as ACCOUNT_COMMAND
from .contracts import ContextPacket, EvidenceRef, ModelParameters, ModelRequest, ScopeKey
from .delivery import SpeechRequest
from .model_gateway import DECISION_PROFILE
from .person import AccountKey, PersonService
from .store import StoreError

SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
DAILY_GLOBAL_OUTREACH_LIMIT = 3
RECIPIENT_COOLDOWN_MS = 7 * 86_400_000
CANDIDATE_COOLDOWN_MS = 7 * 86_400_000
OUTREACH_TTL_MS = 10 * 60 * 1000
VERIFICATION_DECISION_JOB_KIND = "person_verification_decision"
VERIFICATION_DEFER_MS = 6 * 3600 * 1000
VERIFICATION_JOB_TTL_MS = 7 * 86_400_000
COUNTED_OUTREACH_STATUSES = (
    "queued",
    "submitted",
    "confirmed",
    "uncertain",
    "failed",
    "expired",
)


def _has_outreach_table(conn) -> bool:
    return bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_verification_outreach'"
        ).fetchone()
    )


def _day_key(now_ms: int) -> str:
    return datetime.fromtimestamp(int(now_ms) / 1000, SHANGHAI_TZ).date().isoformat()


def has_reliable_private_route(runtime, scope: str) -> bool:
    """Return True only if `scope` is an authorized private DM with active reliable delivery."""
    try:
        parsed = ScopeKey.parse(scope)
    except ValueError:
        return False
    if parsed.conversation_type != "private":
        return False
    profile = getattr(runtime, "release_profile", None)
    if profile is not None and not profile.allows_scope(scope):
        return False

    conn = runtime.repository.connection
    active_route = conn.execute(
        "SELECT 1 FROM yy_m3x_routes r JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope "
        "WHERE r.scope=? AND e.kind='message' AND e.status='active' "
        "AND json_extract(e.actor_json,'$.kind')='member' LIMIT 1",
        (scope,),
    ).fetchone()
    if active_route is None:
        return False

    transport = getattr(runtime, "transport", None)
    if transport is None:
        return False
    binding = getattr(transport, "binding", None)
    if binding is not None and hasattr(binding, "for_scope"):
        try:
            selected = binding.for_scope(scope)
            caps = selected.capabilities() if callable(getattr(selected, "capabilities", None)) else {}
        except StoreError:
            return False
        if not (caps.get("active_send") is True and caps.get("reliable_receipt") is True):
            return False
        if callable(getattr(transport, "can_send_observed", None)):
            return bool(transport.can_send_observed(scope))
        return not getattr(transport, "blocked", False)
    return bool(getattr(transport, "reliable_private", False))


def eligible_admin_private_scopes(runtime) -> list[dict]:
    """Resolve currently valid, reliably reachable private scopes for configured admins."""
    profile = getattr(runtime, "release_profile", None)
    if profile is None or getattr(profile, "version", None) != "mvp0-plugin-qq-v1":
        return []
    conn = runtime.repository.connection
    persons = getattr(runtime, "persons", None)
    candidates: list[dict] = []
    seen_scopes: set[str] = set()

    for identity in getattr(profile, "admin_identities", ()) or ():
        scope = str(
            ScopeKey(
                identity.platform_instance,
                identity.bot_account,
                "private",
                identity.external_user_id,
            )
        )
        if scope in seen_scopes:
            continue
        seen_scopes.add(scope)
        row = conn.execute(
            "SELECT id, external_id FROM yy_person_accounts "
            "WHERE platform_instance=? AND application_id=? AND external_id=? "
            "AND subject_scope='' AND subject_type IN ('user','user_openid') "
            "ORDER BY revision DESC LIMIT 1",
            (identity.platform_instance, identity.bot_account, identity.external_user_id),
        ).fetchone()
        candidates.append(
            {
                "scope": scope,
                "account_id": row["id"] if row else None,
                "recipient_key": (
                    f"person:{row['id']}"
                    if row
                    else f"admin:{identity.platform_instance}/{identity.bot_account}/{identity.external_user_id}"
                ),
            }
        )

    admin_person_ids = getattr(profile, "admin_person_ids", ()) or ()
    if admin_person_ids and isinstance(persons, PersonService):
        placeholders = ",".join("?" for _ in admin_person_ids)
        rows = conn.execute(
            f"SELECT id, revision, person_id, platform_instance, application_id, external_id "
            f"FROM yy_person_accounts WHERE person_id IN ({placeholders}) "
            f"AND subject_scope='' AND subject_type IN ('user','user_openid') "
            f"ORDER BY id",
            tuple(admin_person_ids),
        ).fetchall()
        for row in rows:
            try:
                persons.validate(row["id"], row["revision"], row["person_id"])
            except StoreError:
                continue
            scope = str(
                ScopeKey(
                    row["platform_instance"],
                    row["application_id"],
                    "private",
                    row["external_id"],
                )
            )
            if scope in seen_scopes:
                continue
            seen_scopes.add(scope)
            candidates.append(
                {
                    "scope": scope,
                    "account_id": row["id"],
                    "recipient_key": f"person:{row['person_id']}",
                }
            )

    return [item for item in candidates if has_reliable_private_route(runtime, item["scope"])]


def _account_key_from_row(account: dict) -> AccountKey:
    return AccountKey(
        account["platform_type"],
        account["platform_instance"],
        account["application_id"],
        account["subject_type"],
        account["subject_scope"],
        account["external_id"],
    )


def _anchor_evidence_ref(conn, scope: str) -> EvidenceRef | None:
    row = conn.execute(
        "SELECT e.id, e.revision FROM yy_m3x_routes r "
        "JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope "
        "WHERE r.scope=? AND e.kind='message' AND e.status='active' "
        "AND json_extract(e.actor_json,'$.kind')='member' "
        "ORDER BY e.ingest_seq DESC LIMIT 1",
        (scope,),
    ).fetchone()
    if row is None:
        return None
    return EvidenceRef(id=row["id"], revision=row["revision"])


def _check_outreach_guards(
    conn,
    *,
    candidate_id: str,
    candidate_revision: int,
    recipient_scope: str,
    recipient_key: str,
    now_ms: int,
) -> str | None:
    day = _day_key(now_ms)
    placeholders = ",".join("?" for _ in COUNTED_OUTREACH_STATUSES)
    day_count = conn.execute(
        f"SELECT COUNT(*) FROM yy_person_verification_outreach WHERE day_key=? AND status IN ({placeholders})",
        (day, *COUNTED_OUTREACH_STATUSES),
    ).fetchone()[0]
    if day_count >= DAILY_GLOBAL_OUTREACH_LIMIT:
        return "DAILY_QUOTA_EXCEEDED"

    dup = conn.execute(
        "SELECT status FROM yy_person_verification_outreach "
        "WHERE candidate_id=? AND candidate_revision=? AND recipient_scope=?",
        (candidate_id, candidate_revision, recipient_scope),
    ).fetchone()
    if dup is not None:
        return "ALREADY_OUTREACHED"

    last_cand = conn.execute(
        f"SELECT MAX(created_at) FROM yy_person_verification_outreach "
        f"WHERE candidate_id=? AND status IN ({placeholders})",
        (candidate_id, *COUNTED_OUTREACH_STATUSES),
    ).fetchone()[0]
    if last_cand is not None and (now_ms - int(last_cand)) < CANDIDATE_COOLDOWN_MS:
        return "CANDIDATE_COOLDOWN"

    last_rec = conn.execute(
        f"SELECT MAX(created_at) FROM yy_person_verification_outreach "
        f"WHERE recipient_key=? AND status IN ({placeholders})",
        (recipient_key, *COUNTED_OUTREACH_STATUSES),
    ).fetchone()[0]
    if last_rec is not None and (now_ms - int(last_rec)) < RECIPIENT_COOLDOWN_MS:
        return "RECIPIENT_COOLDOWN"
    return None


def _build_admin_review_text(candidate: dict) -> str:
    accounts = candidate.get("accounts") or []
    lines = [
        f"发现一对同名跨账号关联候选，需要你抽空核实（候选 {candidate['id']}，版本 r{candidate['revision']}）：",
    ]
    if candidate.get("binding_conflict"):
        lines.append("注意：两个账号当前已分别归属不同人物，存在归属冲突。")
    for acc in accounts:
        name = acc.get("display_name") or "未命名"
        lines.append(
            f"- {name}（{acc['platform_type']} / {acc['platform_instance']} / {acc['application_id']} / {acc['external_id']}）"
        )
    lines.append("（单侧口头确认只作线索，请按以下管理员指令记账或忽略）")
    lines.append(f"确认同人：/{ACCOUNT_COMMAND} 通过 {candidate['id']} {candidate['revision']}")
    lines.append(f"不是同人：/{ACCOUNT_COMMAND} 拒绝 {candidate['id']} {candidate['revision']}")
    return "\n".join(lines)


def _decision_dedup_key(
    candidate_id: str, candidate_revision: int, recipient_scope: str
) -> str:
    return f"person-verify-decide:{candidate_id}:r{int(candidate_revision)}:{recipient_scope}"


def _has_decision_job(conn, dedup_key: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM yy_jobs WHERE kind=? AND dedup_key=? LIMIT 1",
            (VERIFICATION_DECISION_JOB_KIND, dedup_key),
        ).fetchone()
        is not None
    )


def _select_candidate_route(
    runtime,
    conn,
    target: dict,
    *,
    now_ms: int,
    expected_recipient_kind: str | None = None,
    expected_recipient_scope: str | None = None,
) -> tuple[dict | None, str]:
    cid = target["id"]
    crev = int(target["revision"])
    left_acc, right_acc = target["accounts"]
    last_reason = "NO_RELIABLE_PRIVATE_ROUTE"

    # Priority 1: Self dual-account verification when both private routes are known & no conflict.
    if (
        expected_recipient_kind in (None, "self")
        and not target.get("binding_conflict")
    ):
        for initiator, peer in ((left_acc, right_acc), (right_acc, left_acc)):
            if (
                initiator["subject_scope"] != ""
                or initiator["subject_type"] not in {"user", "user_openid"}
                or peer["subject_scope"] != ""
                or peer["subject_type"] not in {"user", "user_openid"}
            ):
                continue
            init_key = _account_key_from_row(initiator)
            peer_key = _account_key_from_row(peer)
            init_scope = str(
                ScopeKey(
                    init_key.platform_instance,
                    init_key.application_id,
                    "private",
                    init_key.external_id,
                )
            )
            if (
                expected_recipient_scope is not None
                and init_scope != expected_recipient_scope
            ):
                continue
            peer_scope = str(
                ScopeKey(
                    peer_key.platform_instance,
                    peer_key.application_id,
                    "private",
                    peer_key.external_id,
                )
            )
            if not (
                runtime.release_profile.allows_scope(init_scope)
                and runtime.release_profile.allows_scope(peer_scope)
                and PersonService._private_route_exists(conn, initiator["id"], init_scope)
                and PersonService._private_route_exists(conn, peer["id"], peer_scope)
            ):
                continue
            if not has_reliable_private_route(runtime, init_scope):
                continue
            if _anchor_evidence_ref(conn, init_scope) is None:
                continue
            recipient_key = (
                f"person:{initiator['person_id']}"
                if initiator.get("person_id")
                else f"account:{initiator['id']}"
            )
            guard_err = _check_outreach_guards(
                conn,
                candidate_id=cid,
                candidate_revision=crev,
                recipient_scope=init_scope,
                recipient_key=recipient_key,
                now_ms=now_ms,
            )
            if guard_err is not None:
                last_reason = guard_err
                if guard_err == "DAILY_QUOTA_EXCEEDED":
                    return None, guard_err
                continue
            return (
                {
                    "recipient_kind": "self",
                    "recipient_scope": init_scope,
                    "recipient_account_id": initiator["id"],
                    "recipient_key": recipient_key,
                    "init_key": init_key,
                    "peer_key": peer_key,
                    "peer": peer,
                },
                "OK",
            )

    # Priority 2: Administrator private notification with minimal review metadata only.
    if expected_recipient_kind in (None, "administrator"):
        for admin in eligible_admin_private_scopes(runtime):
            if (
                expected_recipient_scope is not None
                and admin["scope"] != expected_recipient_scope
            ):
                continue
            if _anchor_evidence_ref(conn, admin["scope"]) is None:
                continue
            guard_err = _check_outreach_guards(
                conn,
                candidate_id=cid,
                candidate_revision=crev,
                recipient_scope=admin["scope"],
                recipient_key=admin["recipient_key"],
                now_ms=now_ms,
            )
            if guard_err is not None:
                last_reason = guard_err
                if guard_err == "DAILY_QUOTA_EXCEEDED":
                    return None, guard_err
                continue
            return (
                {
                    "recipient_kind": "administrator",
                    "recipient_scope": admin["scope"],
                    "recipient_account_id": admin["account_id"],
                    "recipient_key": admin["recipient_key"],
                    "init_key": None,
                    "peer_key": None,
                    "peer": None,
                },
                "OK",
            )

    return None, last_reason


def discover_verification_opportunity(
    runtime,
    *,
    candidate_id: str | None = None,
    now_ms: int | None = None,
    skip_existing_jobs: bool = True,
) -> dict | None:
    """Scan pending candidates for one eligible private-verification opportunity without calling any model."""
    persons = getattr(runtime, "persons", None)
    capability = getattr(runtime, "person_admin_capability", None)
    if (
        not isinstance(persons, PersonService)
        or capability is None
        or not persons.links_enabled
        or getattr(runtime.release_profile, "read_only", False)
    ):
        return None
    conn = runtime.repository.connection
    if not _has_outreach_table(conn):
        return None

    now = runtime.clock() if now_ms is None else int(now_ms)
    pending = [
        item
        for item in persons.list_link_candidates(capability=capability, limit=30)
        if item["status"] == "pending"
        and (candidate_id is None or item["id"] == candidate_id)
    ]
    for target in pending:
        cid = target["id"]
        crev = int(target["revision"])
        raw_cand = conn.execute(
            "SELECT * FROM yy_person_link_candidates WHERE id=? AND status='pending'",
            (cid,),
        ).fetchone()
        if raw_cand is None or not persons._candidate_valid(conn, raw_cand, now):
            continue
        route, reason = _select_candidate_route(runtime, conn, target, now_ms=now)
        if reason == "DAILY_QUOTA_EXCEEDED":
            return None
        if route is None:
            continue
        dedup_key = _decision_dedup_key(cid, crev, route["recipient_scope"])
        if skip_existing_jobs and _has_decision_job(conn, dedup_key):
            continue
        return {
            "candidate": target,
            "candidate_id": cid,
            "candidate_revision": crev,
            "recipient_kind": route["recipient_kind"],
            "recipient_scope": route["recipient_scope"],
            "recipient_account_id": route["recipient_account_id"],
            "recipient_key": route["recipient_key"],
            "dedup_key": dedup_key,
        }
    return None


def initiate_verification_outreach(
    runtime,
    *,
    candidate_id: str | None = None,
    now_ms: int | None = None,
    expected_candidate_revision: int | None = None,
    expected_recipient_scope: str | None = None,
    expected_recipient_kind: str | None = None,
) -> dict:
    """Queue at most one bounded, private-only verification prompt for a pending candidate."""
    persons = getattr(runtime, "persons", None)
    capability = getattr(runtime, "person_admin_capability", None)
    if not isinstance(persons, PersonService) or capability is None or not persons.links_enabled:
        return {"ok": False, "reason": "ADMIN_CAPABILITY_REQUIRED"}
    conn = runtime.repository.connection
    if not _has_outreach_table(conn):
        return {"ok": False, "reason": "SCHEMA_NOT_READY"}

    now = runtime.clock() if now_ms is None else int(now_ms)
    pending = [
        item
        for item in persons.list_link_candidates(capability=capability, limit=30)
        if item["status"] == "pending" and (candidate_id is None or item["id"] == candidate_id)
    ]
    if not pending:
        return {"ok": False, "reason": "NO_PENDING_CANDIDATE"}

    selected_target: dict | None = None
    selected_plan: dict | None = None
    last_reason = "NO_RELIABLE_PRIVATE_ROUTE"
    last_candidate_id = pending[0]["id"]

    for target in pending:
        cid = target["id"]
        crev = int(target["revision"])
        last_candidate_id = cid
        if (
            expected_candidate_revision is not None
            and crev != int(expected_candidate_revision)
        ):
            last_reason = "CANDIDATE_STALE"
            continue
        raw_cand = conn.execute(
            "SELECT * FROM yy_person_link_candidates WHERE id=? AND status='pending'",
            (cid,),
        ).fetchone()
        if raw_cand is None or not persons._candidate_valid(conn, raw_cand, now):
            last_reason = "CANDIDATE_STALE"
            continue

        route, route_reason = _select_candidate_route(
            runtime,
            conn,
            target,
            now_ms=now,
            expected_recipient_kind=expected_recipient_kind,
            expected_recipient_scope=expected_recipient_scope,
        )
        if route is None:
            if route_reason == "DAILY_QUOTA_EXCEEDED":
                return {"ok": False, "reason": route_reason, "candidate_id": cid}
            last_reason = route_reason
            continue

        if route["recipient_kind"] == "self":
            init_key = route["init_key"]
            peer_key = route["peer_key"]
            peer = route["peer"]
            try:
                challenge = persons.begin_account_link(
                    key=init_key, scope=route["recipient_scope"], target_key=peer_key
                )
            except StoreError as err:
                last_reason = err.code
                continue
            peer_label = peer.get("display_name") or peer["external_id"]
            text = (
                f"我注意到你在另一个账号「{peer_label}」（{peer['platform_instance']}）上的昵称很像同一位朋友。"
                f"为了严谨区分，这里需要你在两个私聊账号完成双端自证（仅在当前账号口头回答只作线索，不会直接合并）：\n"
                f"1. 请在另一端私聊向我发送：\n/{ACCOUNT_COMMAND} 提交 {challenge['challenge_id']} {challenge['code']}\n"
                f"2. 提交后，再回到本私聊发送：\n/{ACCOUNT_COMMAND} 确认 {challenge['challenge_id']}"
            )
            selected_target = target
            selected_plan = {
                "recipient_kind": "self",
                "recipient_scope": route["recipient_scope"],
                "recipient_account_id": route["recipient_account_id"],
                "recipient_key": route["recipient_key"],
                "challenge_id": challenge["challenge_id"],
                "text": text,
            }
            break

        selected_target = target
        selected_plan = {
            "recipient_kind": "administrator",
            "recipient_scope": route["recipient_scope"],
            "recipient_account_id": route["recipient_account_id"],
            "recipient_key": route["recipient_key"],
            "challenge_id": None,
            "text": _build_admin_review_text(target),
        }
        break

    if selected_plan is None or selected_target is None:
        return {"ok": False, "reason": last_reason, "candidate_id": last_candidate_id}

    cid = selected_target["id"]
    crev = int(selected_target["revision"])

    parsed = ScopeKey.parse(selected_plan["recipient_scope"])
    if parsed.conversation_type != "private":
        raise StoreError("ACCOUNT_COMMAND_PRIVATE_ONLY")

    anchor = _anchor_evidence_ref(conn, selected_plan["recipient_scope"])
    if anchor is None:
        return {"ok": False, "reason": "NO_RELIABLE_PRIVATE_ROUTE", "candidate_id": cid}

    conv_row = conn.execute(
        "SELECT revision FROM yy_conversations WHERE scope=?",
        (selected_plan["recipient_scope"],),
    ).fetchone()
    conv_rev = int(conv_row[0]) if conv_row else 0
    outreach_id = str(uuid4())
    day = _day_key(now)

    with runtime.repository.transaction() as tx:
        guard_err = _check_outreach_guards(
            tx,
            candidate_id=cid,
            candidate_revision=crev,
            recipient_scope=selected_plan["recipient_scope"],
            recipient_key=selected_plan["recipient_key"],
            now_ms=now,
        )
        if guard_err is not None:
            return {"ok": False, "reason": guard_err, "candidate_id": cid}
        tx.execute(
            "INSERT INTO yy_person_verification_outreach "
            "(id, candidate_id, candidate_revision, recipient_kind, recipient_scope, "
            "recipient_account_id, recipient_key, speech_id, challenge_id, day_key, status, created_at, updated_at) "
            "VALUES (?,?,?,?,?,?,?,NULL,?,?,'queued',?,?)",
            (
                outreach_id,
                cid,
                crev,
                selected_plan["recipient_kind"],
                selected_plan["recipient_scope"],
                selected_plan["recipient_account_id"],
                selected_plan["recipient_key"],
                selected_plan["challenge_id"],
                day,
                now,
                now,
            ),
        )

    speech_res = runtime.delivery.enqueue(
        SpeechRequest(
            command_id=f"person-verify:{outreach_id}",
            scope=selected_plan["recipient_scope"],
            cause_id=f"person-verify:{outreach_id}",
            purpose="proactive",
            text=selected_plan["text"],
            expected_conversation_revision=conv_rev,
            expires_at=now + OUTREACH_TTL_MS,
            evidence_refs=(anchor,),
        ),
        _person_verification=(outreach_id,),
    )
    return {
        "ok": True,
        "outreach_id": outreach_id,
        "candidate_id": cid,
        "candidate_revision": crev,
        "recipient_kind": selected_plan["recipient_kind"],
        "recipient_scope": selected_plan["recipient_scope"],
        "speech_id": speech_res["id"],
        "challenge_id": selected_plan["challenge_id"],
    }


def sync_verification_outreach_status(
    conn,
    *,
    speech_id: str,
    speech_state: str,
    now_ms: int,
) -> int:
    """Propagate delivery state transitions onto yy_person_verification_outreach."""
    if not speech_id or not _has_outreach_table(conn):
        return 0
    mapped = {
        "queued": "queued",
        "submitted": "submitted",
        "confirmed": "confirmed",
        "uncertain": "uncertain",
        "failed": "failed",
        "stale": "expired",
    }.get(speech_state)
    if mapped is None:
        return 0
    return conn.execute(
        "UPDATE yy_person_verification_outreach SET status=?, updated_at=? WHERE speech_id=?",
        (mapped, int(now_ms), speech_id),
    ).rowcount


_FENCE_RE = re.compile(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", re.DOTALL | re.IGNORECASE)


def _parse_verification_decision(content: str) -> tuple[str, str]:
    raw = (content or "").strip()
    m = _FENCE_RE.match(raw)
    if m:
        raw = m.group(1).strip()
    try:
        parsed = json.loads(raw)
    except Exception:
        return "skip", "NON_EXPLICIT_DECISION"
    if not isinstance(parsed, dict):
        return "skip", "NON_EXPLICIT_DECISION"
    action = str(parsed.get("action") or "").strip().lower()
    reason = str(parsed.get("reason") or "").strip()[:200]
    if action in {"initiate", "defer", "skip"}:
        return action, reason
    return "skip", "NON_EXPLICIT_DECISION"


class PersonVerificationCoordinator:
    """Discover eligible account-link verification opportunities and let Yingying decide before private outreach."""

    def __init__(self, runtime) -> None:
        self.runtime = runtime

    def offer_next(self) -> bool:
        """Register at most one bounded verification-decision job without calling the model."""
        rt = self.runtime
        persons = getattr(rt, "persons", None)
        capability = getattr(rt, "person_admin_capability", None)
        if (
            not isinstance(persons, PersonService)
            or capability is None
            or not persons.links_enabled
            or getattr(rt, "delivery", None) is None
            or getattr(rt.release_profile, "read_only", False)
        ):
            return False
        conn = rt.repository.connection
        if not (
            rt._has_table(conn, "yy_person_link_candidates")
            and rt._has_table(conn, "yy_person_verification_outreach")
            and rt._has_table(conn, "yy_jobs")
        ):
            return False
        has_pending = conn.execute(
            "SELECT 1 FROM yy_person_link_candidates WHERE status='pending' LIMIT 1"
        ).fetchone()
        if has_pending is None:
            return False
        opp = discover_verification_opportunity(rt, skip_existing_jobs=True)
        if opp is None:
            return False
        now = rt.clock()
        payload_json = json.dumps(
            {
                "candidate_id": opp["candidate_id"],
                "candidate_revision": opp["candidate_revision"],
                "recipient_kind": opp["recipient_kind"],
                "recipient_scope": opp["recipient_scope"],
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        rt.scheduler.offer(
            command_id=opp["dedup_key"],
            scope=opp["recipient_scope"],
            kind=VERIFICATION_DECISION_JOB_KIND,
            dedup_key=opp["dedup_key"],
            payload_ref=payload_json,
            priority=40,
            due_at=now,
            expires_at=now + VERIFICATION_JOB_TTL_MS,
        )
        return True

    async def run_next(self) -> bool:
        """Claim one due verification-decision job, ask Yingying, and re-verify before queueing outreach."""
        rt = self.runtime
        conn = rt.repository.connection
        if not rt._has_table(conn, "yy_jobs"):
            return False
        job = rt.scheduler.claim(
            rt.owner, kinds=(VERIFICATION_DECISION_JOB_KIND,), ttl_ms=45_000
        )
        if job is None:
            return False
        try:
            payload = json.loads(job["payload_ref"])
            cid = str(payload["candidate_id"])
            crev = int(payload["candidate_revision"])
            recipient_kind = str(payload["recipient_kind"])
            recipient_scope = str(payload["recipient_scope"])
        except Exception:
            rt.scheduler.end(job, state="failed", reason="INVALID_VERIFICATION_JOB")
            return False

        opp = discover_verification_opportunity(
            rt, candidate_id=cid, skip_existing_jobs=False
        )
        if (
            opp is None
            or int(opp["candidate_revision"]) != crev
            or opp["recipient_kind"] != recipient_kind
            or opp["recipient_scope"] != recipient_scope
        ):
            rt.scheduler.end(
                job, state="completed", reason="VERIFICATION_STALE_BEFORE_DECISION"
            )
            return False

        adapter = getattr(getattr(rt, "gateway", None), "adapter", None)
        if getattr(rt, "gateway", None) is None or not callable(
            getattr(adapter, "complete", None)
        ):
            rt.scheduler.end(
                job, state="failed", reason="VERIFICATION_DECISION_UNAVAILABLE"
            )
            return False

        try:
            action = await self._decide_outreach(job, opp)
            if action == "defer":
                rt.scheduler.defer(job, delay_ms=VERIFICATION_DEFER_MS)
                return False
            if action != "initiate":
                rt.scheduler.end(job, state="completed", reason="VERIFICATION_SKIPPED")
                return False
            res = initiate_verification_outreach(
                rt,
                candidate_id=cid,
                expected_candidate_revision=crev,
                expected_recipient_scope=recipient_scope,
                expected_recipient_kind=recipient_kind,
            )
            if res.get("ok"):
                rt.scheduler.end(
                    job, state="completed", reason="VERIFICATION_INITIATED"
                )
                return True
            rt.scheduler.end(
                job,
                state="completed",
                reason=f"VERIFICATION_ABORTED:{res.get('reason', 'STALE')}",
            )
            return False
        except StoreError as error:
            rt.scheduler.end(job, state="failed", reason=error.code)
            return False
        except Exception:
            rt.scheduler.end(
                job, state="failed", reason="VERIFICATION_DECISION_UNAVAILABLE"
            )
            return False

    async def _decide_outreach(self, job: dict, opp: dict) -> str:
        rt = self.runtime
        conn = rt.repository.connection
        anchor = _anchor_evidence_ref(conn, opp["recipient_scope"])
        if anchor is None:
            return "skip"
        conv_row = conn.execute(
            "SELECT revision FROM yy_conversations WHERE scope=?",
            (opp["recipient_scope"],),
        ).fetchone()
        state_rev = int(conv_row["revision"]) if conv_row else 0
        persona = rt.current_persona()
        persona_text = getattr(persona, "text", None) or "你是盈盈。"
        persona_ver = getattr(persona, "version", None) or "verification-decision-v1"
        system = (
            f"{persona_text}\n"
            "你现在要做一次内部决定：是否趁这个机会发一条轻量的私聊账号核实消息。\n"
            "规则：\n"
            "1. 这只是内部决策，不能在群聊泄露另一平台线索、账号标识或关联猜测。\n"
            "2. 只有当线索自然可信、且现在合适温和确认时才选 initiate。\n"
            "3. 想先缓一缓晚点再判断时选 defer；当前不想打扰或不必核实时选 skip。\n"
            '只输出严格 JSON 对象：{"action":"initiate|defer|skip","reason":"简短理由"}。'
        )
        candidate = opp["candidate"]
        parsed_rec = ScopeKey.parse(opp["recipient_scope"])
        accounts_summary = [
            {
                "display_name": acc.get("display_name") or "未命名",
                "platform_type": acc.get("platform_type"),
                "platform_instance": acc.get("platform_instance"),
            }
            for acc in (candidate.get("accounts") or ())
        ]
        body = json.dumps(
            {
                "candidate_id": opp["candidate_id"],
                "candidate_revision": opp["candidate_revision"],
                "reason": candidate.get("reason") or "same_nickname",
                "binding_conflict": bool(candidate.get("binding_conflict")),
                "recipient_kind": opp["recipient_kind"],
                "recipient_platform": parsed_rec.platform_instance,
                "accounts": accounts_summary,
            },
            ensure_ascii=False,
        )
        deadline = min(job["lease_until"] - 1000, job["expires_at"])
        if deadline <= rt.clock():
            deadline = rt.clock() + 30_000
        request = ModelRequest(
            command_id=f"person-verify-decide:{job['id']}:{job['fence']}",
            purpose="chat",
            profile=DECISION_PROFILE,
            provider_id=rt.provider_id,
            model=rt.model,
            packet=ContextPacket(
                scope=opp["recipient_scope"],
                actor_id="yingying",
                persona_version=persona_ver,
                state_revision=state_rev,
                kb_revision="none",
                evidence_refs=(anchor,),
                messages=(
                    {"role": "system", "content": system},
                    {"role": "user", "content": body},
                ),
                token_estimate=rt.context.count_tokens(system + body) + 64,
            ),
            output_cap=192,
            parameters=ModelParameters(),
            deadline=deadline,
            root_task=job["id"],
        )

        def check():
            rt.require_writer()
            live = rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE id=? AND state='claimed' AND fence=? AND lease_owner=? AND lease_until>?",
                (job["id"], job["fence"], job["lease_owner"], rt.clock()),
            ).fetchone()
            if live is None:
                raise StoreError("STALE_EXECUTOR")

        if rt.daily_limit is not None:
            day = datetime.fromtimestamp(
                rt.clock() / 1000, rt.gateway.timezone
            ).date().isoformat()
            if rt.token_limits_disabled:
                for category in ("total", "purpose:chat"):
                    rt.gateway.configure_bucket(period=day, category=category, limit=None)
            rt.gateway.configure_bucket(
                period=job["id"],
                category="task",
                limit=None if rt.token_limits_disabled else rt.daily_limit,
            )

        result = await rt.gateway.invoke(request, admission_check=check)
        if result.tool_calls:
            return "skip"
        action, _ = _parse_verification_decision(result.content)
        return action
