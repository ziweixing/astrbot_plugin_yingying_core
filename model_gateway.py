"""Per-HTTP-attempt admission and accounting; no implicit provider fallback."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Callable
from datetime import datetime
from uuid import uuid4
from zoneinfo import ZoneInfo

from .contracts import ModelRequest, ModelResult
from .images import VISION_PROFILE
from .temporal_media import AUDIO_BINDINGS, VIDEO_PROFILE
from .memory.links import link_evidence
from .store import Repository, StoreError

MAX_VIDEO_CLIP_BASE64_CHARS = 12 * 1024 * 1024
DECISION_PROFILE = "conversation-decision-v1"
EXPRESSION_PROFILE = "expression-v1"
EXPRESSION_FALLBACK_PROFILE = "expression-fallback-v1"

PROFILE_LIMITS = {
    "gate": (1000, 96, 1),
    "chat": (4500, 1024, 2),
    "consolidate": (4000, 600, 2),
    "reflect": (2500, 384, 1),
    "explore": (2500, 384, 1),
    "deliberate": (10000, 2048, 6),
}


class ModelGateway:
    """Create calls and perform conservative atomic budget accounting.

    Args:
        repository: Unified state repository.
        clock: UTC epoch milliseconds.
        max_pending_tokens: Explicit global ceiling on unresolved reservations.
        adapter: Explicit provider adapter; absent adapters cannot invoke models.
        result_ttl_ms: Scoped idempotency-result retention, not long-term memory.
    """

    def __init__(
        self,
        repository: Repository,
        clock: Callable[[], int],
        *,
        max_pending_tokens: int | None,
        adapter=None,
        result_ttl_ms: int = 300000,
    ):
        if max_pending_tokens is not None and (
            type(max_pending_tokens) is not int or max_pending_tokens < 0
        ):
            raise ValueError("INVALID_PENDING_LIMIT")
        self.repository, self.clock = repository, clock
        self.max_pending_tokens = max_pending_tokens
        self.timezone = ZoneInfo("Asia/Shanghai")
        if type(result_ttl_ms) is not int or result_ttl_ms < 0:
            raise ValueError("INVALID_RESULT_TTL")
        self.adapter, self.result_ttl_ms = adapter, result_ttl_ms

    def configure_bucket(
        self, *, period: str, category: str, limit: int | None
    ) -> None:
        """Configure an explicit limit without resetting accumulated charges.

        Args:
            period: Local date for total/purpose or stable task identity.
            category: total, purpose:<name>, or task.
            limit: Integer tokens; zero forbids, None is explicitly unlimited.

        Raises:
            ValueError: Limit has an invalid type or sign.
        """
        if limit is not None and (type(limit) is not int or limit < 0):
            raise ValueError("INVALID_LIMIT")
        with self.repository.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_budget_buckets(period_key,category,unit,limit_value) "
                "VALUES(?,?,'tokens',?) ON CONFLICT(period_key,category,unit) "
                "DO UPDATE SET limit_value=excluded.limit_value",
                (period, category, limit),
            )

    def open_call(
        self,
        *,
        command_id: str,
        root_task: str,
        purpose: str,
        profile: str,
        provider_id: str,
        model: str,
        scope: str = "internal/yingying",
        request_digest: str | None = None,
    ) -> str:
        """Persist one logical request without making network calls.

        Args:
            command_id: Stable idempotency key.
            root_task: Parent task identity, also used for task-budget lookup.
            purpose: Controlled purpose name.
            profile: Deployment-validated model profile.
            provider_id: Explicit configured provider identity.
            model: Actual requested API model identifier.
            scope: Authorized context audience, never inferred from model output.
            request_digest: Complete invocation fingerprint for idempotency.

        Returns:
            Logical call UUID.
        """
        self.repository.require_ready()
        fields = {
            "root_task": root_task,
            "purpose": purpose,
            "profile": profile,
            "provider_id": provider_id,
            "model": model,
            "expected_revision": 0,
            "scope": scope,
            "request_digest": request_digest,
        }
        if (
            not all(
                isinstance(value, str) and value
                for value in (root_task, purpose, profile, provider_id, model)
            )
            or purpose not in PROFILE_LIMITS
        ):
            raise ValueError("INVALID_CALL")

        def apply(conn):
            call_id, now = str(uuid4()), self.clock()
            conn.execute(
                "INSERT INTO yy_model_calls(id,revision,created_at,updated_at,root_task_id,"
                "purpose,profile,provider_id,model_requested,state,usage_json,started_at,scope,request_digest) "
                "VALUES(?,1,?,?,?,?,?,?,?,'open','{}',?,?,?)",
                (
                    call_id,
                    now,
                    now,
                    root_task,
                    purpose,
                    profile,
                    provider_id,
                    model,
                    now,
                    scope,
                    request_digest,
                ),
            )
            return {"call_id": call_id}

        return self.repository.command(command_id, fields, apply)["call_id"]

    async def invoke(
        self, request: ModelRequest, *, admission_check=None
    ) -> ModelResult:
        """Invoke an explicit adapter with bounded retries and durable call state.

        Args:
            request: Validated application request with a complete scoped packet.
            admission_check: Optional synchronous task authorization check before every HTTP.

        Returns:
            Output and attempt usage. Replays return the same bounded-lived result.

        Raises:
            StoreError: Admission, source visibility, replay, or storage fails.
            Exception: Provider errors propagate after safe accounting/finalization.
        """
        self.repository.require_ready()
        if self.adapter is None:
            raise StoreError("CAPABILITY_UNAVAILABLE")
        # Freeze nested dictionaries before awaiting user or provider code.
        request = ModelRequest.model_validate_json(request.model_dump_json())
        now = self.clock()
        input_limit, output_limit, max_attempts = PROFILE_LIMITS[request.purpose]
        if request.purpose == "chat" and getattr(
            self.adapter, "continuous_release", False
        ):
            input_limit = 100000
        if request.purpose == "consolidate" and getattr(
            self.adapter, "disable_maintenance_thinking", False
        ):
            output_limit = 4096
        if getattr(self.adapter, "single_attempt", False):
            max_attempts = 1
        unlimited = bool(getattr(self.adapter, "unlimited_tokens", False))
        if request.output_cap is None and not unlimited:
            raise StoreError("PROFILE_LIMIT")
        if not unlimited and (
            request.packet.token_estimate > input_limit
            or request.output_cap > output_limit
        ):
            raise StoreError("PROFILE_LIMIT")
        if now >= request.deadline:
            raise StoreError("STALE_CONTEXT")
        from .memory.audience import validate_shared_evidence
        from .memory.self_experience import validate_self_experiences

        def check_audience():
            validate_self_experiences(
                self.repository.connection, request.packet.self_experience_refs,
                scope=request.packet.scope,
            )
            authorized = validate_shared_evidence(
                self.repository.connection,
                request.packet.shared_memory,
                request.packet.evidence_refs,
                scope=request.packet.scope,
                actor_id=request.packet.actor_id,
            )
            from .memory.reflection import reflection_roots

            reflection = reflection_roots(
                self.repository.connection,
                request.packet.reflection_refs,
                now=self.clock(),
            )
            reflection.update(
                reflection_roots(
                    self.repository.connection,
                    request.packet.history_reflection_refs,
                    now=self.clock(),
                    historical=True,
                )
            )
            if not set(reflection).issubset(
                {ref.id for ref in request.packet.evidence_refs}
            ):
                raise StoreError("STALE_CONTEXT")
            authorized.update(reflection)
            return authorized

        def check_admission():
            check_audience()
            if admission_check is not None:
                admission_check()

        shared_roots = check_audience()
        for ref in request.packet.evidence_refs:
            source = self.repository.connection.execute(
                "SELECT revision FROM yy_evidence WHERE id=? AND status='active' AND (scope=? OR id=?)",
                (
                    ref.id,
                    request.packet.scope,
                    ref.id if ref.id in shared_roots else "",
                ),
            ).fetchone()
            if source is None:
                raise StoreError("SCOPE_DENIED")
            if source["revision"] != ref.revision:
                raise StoreError("STALE_CONTEXT")
        digest = hashlib.sha256(request.model_dump_json().encode()).hexdigest()
        call_id = self.open_call(
            command_id=request.command_id,
            root_task=request.root_task,
            purpose=request.purpose,
            profile=request.profile,
            provider_id=request.provider_id,
            model=request.model,
            scope=request.packet.scope,
            request_digest=digest,
        )
        owner = str(uuid4())
        total_timeout = 10000 if request.purpose == "gate" else 60000
        deadline = min(request.deadline, now + total_timeout)
        with self.repository.transaction() as conn:
            shared_roots = check_audience()
            call = conn.execute(
                "SELECT * FROM yy_model_calls WHERE id=?", (call_id,)
            ).fetchone()
            for ref in request.packet.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND (scope=? OR id=?) AND status='active' AND revision=?",
                    (
                        ref.id,
                        request.packet.scope,
                        ref.id if ref.id in shared_roots else "",
                        ref.revision,
                    ),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
                if ref.id in shared_roots:
                    continue
                link_evidence(
                    conn,
                    owner_kind="model_call",
                    owner_id=call_id,
                    evidence_id=ref.id,
                    relation="source",
                )
            for grant in request.packet.shared_memory or ():
                conn.execute(
                    "INSERT OR IGNORE INTO yy_model_memory_grants VALUES(?,?,?)",
                    (call_id, grant.claim_id, grant.model_dump_json()),
                )
            for ref in (request.packet.reflection_refs or ()) + (
                request.packet.history_reflection_refs or ()
            ):
                conn.execute(
                    "INSERT OR IGNORE INTO yy_model_reflections VALUES(?,?,?)",
                    (call_id, ref.id, ref.revision),
                )
            for ref in request.packet.self_experience_refs or ():
                conn.execute(
                    "INSERT OR IGNORE INTO yy_model_self_experiences VALUES(?,?,?)",
                    (call_id, ref.id, ref.revision),
                )
            if call["result_redacted"]:
                raise StoreError("SCOPE_DENIED")
            if call["result_json"] is not None:
                if now >= call["result_expires_at"]:
                    raise StoreError("STALE_CONTEXT")
                return ModelResult.model_validate_json(call["result_json"])
            if call["state"] != "open":
                raise StoreError(
                    call["failure_code"]
                    or (
                        "STALE_CONTEXT"
                        if call["state"] == "completed"
                        else "TIMEOUT_UNKNOWN"
                    )
                )
            if call["invocation_owner"] is not None:
                raise StoreError("INVOCATION_IN_PROGRESS")
            Repository.compare_and_swap(
                conn,
                table="yy_model_calls",
                entity_id=call_id,
                expected_revision=call["revision"],
                now_ms=now,
                changes={"invocation_owner": owner, "invocation_deadline": deadline},
            )
        attempt_timeout_ms = 60000 if request.purpose == "deliberate" else 30000
        if request.profile in ("m1-vision-v1", "m2-media-asr-v1", "m2-media-audio-v1"):
            attempt_timeout_ms = 60000
        elif deadline - now > 30000:
            binding_attr = (
                "expression_binding" if request.profile == EXPRESSION_PROFILE else "binding"
            )
            binding_obj = getattr(self.adapter, binding_attr, None)
            if binding_obj is not None and getattr(binding_obj, "timeout_seconds", 30) > 30:
                attempt_timeout_ms = min(60000, int(binding_obj.timeout_seconds) * 1000)
        session = AttemptSession(
            self,
            call_id=call_id,
            input_est=request.packet.token_estimate,
            output_cap=request.output_cap,
            max_attempts=max_attempts,
            deadline=deadline,
            attempt_timeout_ms=attempt_timeout_ms,
            admission_check=check_admission,
        )
        try:
            for attempt in range(max_attempts):
                session.attempt_started = False
                try:
                    response = await asyncio.wait_for(
                        self.adapter.complete(request, session),
                        timeout=max(0, (deadline - self.clock()) / 1000),
                    )
                    if not session.attempt_started:
                        raise StoreError("UNMANAGED_PROVIDER")
                    break
                except Exception as error:
                    if (
                        not session.attempt_started
                        or isinstance(error, StoreError)
                        or not self.adapter.is_transport_error(error)
                        or attempt + 1 >= max_attempts
                        or self.clock() >= deadline
                    ):
                        raise
            with self.repository.transaction() as conn:
                check_audience()
                live = conn.execute(
                    "SELECT * FROM yy_model_calls WHERE id=?", (call_id,)
                ).fetchone()
                if live["invocation_owner"] != owner or live["state"] != "open":
                    raise StoreError("REVISION_CONFLICT")
                if live["result_redacted"]:
                    raise StoreError("SCOPE_DENIED")
                attempts = conn.execute(
                    "SELECT * FROM yy_call_attempts WHERE call_id=? ORDER BY attempt_no",
                    (call_id,),
                ).fetchall()
                unknown = sum(row["state"] != "settled" for row in attempts)
                known_tokens = sum(
                    json.loads(row["actual_usage_json"] or "{}").get("total_tokens", 0)
                    for row in attempts
                    if row["state"] == "settled"
                )
                usage = {
                    "total_tokens": None if unknown else known_tokens,
                    "known_tokens": known_tokens,
                    "unknown_attempts": unknown,
                }
                result = ModelResult(
                    call_id=call_id,
                    content=response["content"],
                    tool_calls=tuple(response.get("tool_calls", ())),
                    usage=usage,
                    attempt_ids=tuple(row["id"] for row in attempts),
                )
                diagnostic = response.get("diagnostics")
                if request.purpose == "consolidate" and isinstance(diagnostic, dict):
                    finish = diagnostic.get("finish_reason")
                    if not isinstance(finish, str) or finish not in {
                        "stop",
                        "length",
                        "content_filter",
                        "tool_calls",
                    }:
                        finish = None
                    reasoning = diagnostic.get("reasoning_tokens")
                    if type(reasoning) is not int or reasoning < 0:
                        reasoning = None
                    conn.execute(
                        "INSERT INTO yy_maintenance_diagnostics VALUES(?,?,?,?,?)",
                        (
                            call_id,
                            finish,
                            int(not result.content.strip()),
                            reasoning,
                            request.output_cap,
                        ),
                    )
                Repository.compare_and_swap(
                    conn,
                    table="yy_model_calls",
                    entity_id=call_id,
                    expected_revision=live["revision"],
                    now_ms=self.clock(),
                    changes={
                        "state": "completed",
                        "usage_json": json.dumps(usage),
                        "ended_at": self.clock(),
                        "result_json": result.model_dump_json(),
                        "result_expires_at": self.clock() + self.result_ttl_ms,
                    },
                )
            return result
        except BaseException as error:
            # Unknown/failed attempts retain all conservative reservations.
            with self.repository.transaction() as conn:
                live = conn.execute(
                    "SELECT * FROM yy_model_calls WHERE id=?", (call_id,)
                ).fetchone()
                if live["state"] == "open" and live["invocation_owner"] == owner:
                    pending = conn.execute(
                        "SELECT 1 FROM yy_call_attempts WHERE call_id=? AND state!='settled' LIMIT 1",
                        (call_id,),
                    ).fetchone()
                    Repository.compare_and_swap(
                        conn,
                        table="yy_model_calls",
                        entity_id=call_id,
                        expected_revision=live["revision"],
                        now_ms=self.clock(),
                        changes={
                            "state": "unknown" if pending else "failed",
                            "ended_at": self.clock(),
                            "failure_code": error.code
                            if isinstance(error, StoreError)
                            else "MODEL_REQUEST_FAILED",
                        },
                    )
            raise

    def recover_invocations(self, *, abandoned: bool = False) -> int:
        """Close abandoned invocations without resubmitting or releasing fees.

        Returns:
            Number of expired owned invocations transitioned out of open state.
        """
        now = self.clock()
        with self.repository.transaction() as conn:
            calls = conn.execute(
                "SELECT * FROM yy_model_calls WHERE state='open' AND invocation_owner IS NOT NULL AND (? OR invocation_deadline<=?)",
                (int(abandoned), now),
            ).fetchall()
            for call in calls:
                count = conn.execute(
                    "SELECT count(*) FROM yy_call_attempts WHERE call_id=?",
                    (call["id"],),
                ).fetchone()[0]
                conn.execute(
                    "UPDATE yy_reservations SET state='unknown',revision=revision+1,updated_at=? WHERE state='reserved' AND id IN (SELECT reservation_id FROM yy_call_attempts WHERE call_id=?)",
                    (now, call["id"]),
                )
                conn.execute(
                    "UPDATE yy_call_attempts SET state='unknown',revision=revision+1,updated_at=? WHERE call_id=? AND state='reserved'",
                    (now, call["id"]),
                )
                Repository.compare_and_swap(
                    conn,
                    table="yy_model_calls",
                    entity_id=call["id"],
                    expected_revision=call["revision"],
                    now_ms=now,
                    changes={
                        "state": "unknown" if count else "failed",
                        "failure_code": "TIMEOUT_UNKNOWN" if count else "STALE_CONTEXT",
                        "ended_at": now,
                    },
                )
            conn.execute(
                "UPDATE yy_model_calls SET result_json=NULL,revision=revision+1,updated_at=? WHERE result_json IS NOT NULL AND result_expires_at<=?",
                (now, now),
            )
            return len(calls)

    def remaining_http_attempts(self, *, conn=None, now=None) -> int | None:
        """Read capacity using the same accounting as actual HTTP admission."""
        limit = getattr(self.adapter, "global_attempt_limit", None)
        if limit is None:
            return None
        conn = self.repository.connection if conn is None else conn
        now = self.clock() if now is None else now
        profiles = getattr(self.adapter, "attempt_profiles", None)
        window = getattr(self.adapter, "attempt_window_ms", None)
        since = now - window if window is not None else None
        if profiles:
            count = conn.execute(
                "SELECT count(*) FROM yy_call_attempts a JOIN yy_model_calls c ON c.id=a.call_id "
                "WHERE c.profile IN (" + ",".join("?" for _ in profiles) + ") "
                "AND (? IS NULL OR a.created_at>=?)", (*profiles, since, since),
            ).fetchone()[0]
        else:
            count = conn.execute(
                "SELECT count(*) FROM yy_call_attempts WHERE (? IS NULL OR created_at>=?)",
                (since, since),
            ).fetchone()[0]
        return max(0, limit - count)

    def reserve(
        self,
        *,
        call_id: str,
        provider_id: str,
        payload: dict,
        input_est: int,
        output_cap: int | None,
        max_attempts: int,
        deadline: int,
    ) -> str:
        """Reserve total, purpose and task budgets before the HTTP request.

        Args:
            call_id: Logical call UUID.
            provider_id: Actual bound provider instance.
            payload: Effective SDK payload; only its digest is persisted.
            input_est: Calibrated estimate including system, tools and media.
            output_cap: Enforced provider output limit.
            max_attempts: Per-call actual HTTP attempt ceiling.
            deadline: Absolute UTC deadline.

        Returns:
            Attempt UUID.

        Raises:
            StoreError: Admission fails; caller must not issue HTTP.
        """
        self.repository.require_ready()
        if (
            any(type(v) is not int for v in (input_est, max_attempts, deadline))
            or input_est < 0
            or (
                output_cap is not None
                and (type(output_cap) is not int or output_cap <= 0)
            )
            or max_attempts < 1
        ):
            raise StoreError("INVALID_INPUT")
        unlimited = bool(getattr(self.adapter, "unlimited_tokens", False))
        if output_cap is None and not unlimited:
            raise StoreError("PROFILE_LIMIT")
        now = self.clock()
        if now >= deadline:
            raise StoreError("STALE_CONTEXT")
        effective = {**payload, **payload.get("extra_body", {})}
        # Media bytes are wire data. The observation packet estimates their cost;
        # settlement uses actual provider usage.
        text_parts = [
            effective[key]
            for key in ("messages", "tools", "response_format")
            if key in effective
        ]
        media_types = set()
        counted_messages = []
        for message in effective.get("messages", []):
            content = message.get("content")
            if isinstance(content, list):
                parts = []
                for part in content:
                    kind = part.get("type") if isinstance(part, dict) else None
                    if kind == "input_image":
                        raise StoreError("CAPABILITY_UNAVAILABLE")
                    if kind == "video_url":
                        video = part.get("video_url")
                        url = video.get("url") if isinstance(video, dict) else None
                        if (
                            message.get("role") != "user"
                            or not isinstance(url, str)
                            or not url.startswith("data:video/mp4;base64,")
                            or len(url) > MAX_VIDEO_CLIP_BASE64_CHARS
                        ):
                            raise StoreError("CAPABILITY_UNAVAILABLE")
                        media_types.add(kind)
                        part = {"type": "video_url"}
                    if kind == "input_audio":
                        audio = part.get("input_audio")
                        if (
                            message.get("role") != "user"
                            or not isinstance(audio, dict)
                            or set(audio) != {"data", "format"}
                            or audio["format"] != "wav"
                            or not isinstance(audio["data"], str)
                            or not audio["data"].startswith("UklGR")
                        ):
                            raise StoreError("CAPABILITY_UNAVAILABLE")
                        media_types.add(kind)
                        part = {"type": kind}
                    if kind == "image_url":
                        image = part.get("image_url")
                        url = image.get("url") if isinstance(image, dict) else None
                        if (
                            message.get("role") != "user"
                            or not isinstance(url, str)
                            or not url.startswith(
                                (
                                    "data:image/png;base64,",
                                    "data:image/jpeg;base64,",
                                    "data:image/webp;base64,",
                                )
                            )
                        ):
                            raise StoreError("CAPABILITY_UNAVAILABLE")
                        media_types.add(kind)
                        part = {"type": "image_url"}
                    parts.append(part)
                message = {**message, "content": parts}
            counted_messages.append(message)
        if media_types:
            text_parts[0] = counted_messages
        serialized_parts = json.dumps(text_parts, ensure_ascii=False)
        if text_parts:
            input_est = max(input_est, len(serialized_parts.encode("utf-8")) + 16)
        if (
            output_cap is None
            and (
                effective.get("max_tokens") is not None
                or effective.get("max_completion_tokens") is not None
            )
        ) or (
            output_cap is not None
            and (
                effective.get("max_tokens") != output_cap
                or effective.get("max_completion_tokens", output_cap) != output_cap
            )
        ):
            raise StoreError("OUTPUT_CAP_MISMATCH")
        digest = hashlib.sha256(
            json.dumps(
                payload, sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()
        ).hexdigest()
        with self.repository.transaction() as conn:
            call = conn.execute(
                "SELECT * FROM yy_model_calls WHERE id=?", (call_id,)
            ).fetchone()
            if (
                not call
                or call["state"] != "open"
                or call["result_redacted"]
                or call["provider_id"] != provider_id
                or call["model_requested"] != effective.get("model")
            ):
                raise StoreError("POLICY_DENIED")
            if media_types:
                profile = call["profile"]
                binding_name = (
                    "vision_binding"
                    if media_types == {"image_url"} and profile == VISION_PROFILE
                    else "video_binding"
                    if media_types in ({"video_url"}, {"video_url", "input_audio"})
                    and profile == VIDEO_PROFILE
                    else AUDIO_BINDINGS.get(profile)
                    if media_types == {"input_audio"}
                    else None
                )
                binding = (
                    getattr(self.adapter, binding_name, None) if binding_name else None
                )
                if binding is None or (provider_id, effective["model"]) != (
                    binding.provider_id,
                    binding.model,
                ):
                    raise StoreError("CAPABILITY_UNAVAILABLE")
            input_limit, output_limit, attempt_limit = PROFILE_LIMITS[call["purpose"]]
            if call["purpose"] == "chat" and getattr(
                self.adapter, "continuous_release", False
            ):
                input_limit = 100000
            if call["purpose"] == "consolidate" and getattr(
                self.adapter, "disable_maintenance_thinking", False
            ):
                output_limit = 4096
            if (
                not unlimited and (input_est > input_limit or output_cap > output_limit)
            ) or max_attempts > attempt_limit:
                raise StoreError("PROFILE_LIMIT")
            count = conn.execute(
                "SELECT count(*) FROM yy_call_attempts WHERE call_id=?", (call_id,)
            ).fetchone()[0]
            if count >= max_attempts:
                raise StoreError("ATTEMPT_LIMIT")
            if self.remaining_http_attempts(conn=conn, now=now) == 0:
                raise StoreError("MVP0_PROBE_HTTP_LIMIT")
            amount = input_est + (output_cap or 0)
            pending = conn.execute(
                "SELECT COALESCE(sum(amount),0) FROM yy_reservations WHERE state IN ('reserved','unknown')"
            ).fetchone()[0]
            if (
                self.max_pending_tokens is not None
                and pending + amount > self.max_pending_tokens
            ):
                raise StoreError("BUDGET_DENIED")
            day = datetime.fromtimestamp(now / 1000, self.timezone).date().isoformat()
            buckets = [
                (day, "total", "tokens"),
                (day, "purpose:" + call["purpose"], "tokens"),
                (call["root_task_id"], "task", "tokens"),
            ]
            for key in buckets:
                bucket = conn.execute(
                    "SELECT * FROM yy_budget_buckets WHERE period_key=? AND category=? AND unit=?",
                    key,
                ).fetchone()
                if not bucket or (
                    bucket["limit_value"] is not None
                    and bucket["settled"] + bucket["reserved"] + amount
                    > bucket["limit_value"]
                ):
                    raise StoreError("BUDGET_DENIED")
            for key in buckets:
                conn.execute(
                    "UPDATE yy_budget_buckets SET reserved=reserved+? WHERE period_key=? AND category=? AND unit=?",
                    (amount, *key),
                )
            attempt, reservation = str(uuid4()), str(uuid4())
            conn.execute(
                "INSERT INTO yy_reservations VALUES(?,1,?,?,?,?,?,'reserved',?,NULL)",
                (reservation, now, now, json.dumps(buckets), attempt, amount, deadline),
            )
            conn.execute(
                "INSERT INTO yy_call_attempts VALUES(?,1,?,?,?,?, 'reserved',?,?,?,?,NULL)",
                (
                    attempt,
                    now,
                    now,
                    call_id,
                    count + 1,
                    reservation,
                    digest,
                    input_est,
                    output_cap,
                ),
            )
            return attempt

    def settle(
        self, attempt_id: str, *, usage: dict | None, model: str | None = None
    ) -> None:
        """Settle known usage once; retain reservations on missing/invalid totals.

        Args:
            attempt_id: Attempt UUID.
            usage: Provider usage; total_tokens already includes reasoning/cache.
            model: Actual response model revision if supplied by the provider.

        Raises:
            StoreError: Attempt is missing or a conflicting settlement is requested.
        """
        total = usage.get("total_tokens") if isinstance(usage, dict) else None
        known = type(total) is int and total >= 0
        safe_usage = {
            key: value
            for key, value in (usage if isinstance(usage, dict) else {}).items()
            if key
            in {
                "total_tokens",
                "prompt_tokens",
                "completion_tokens",
                "prompt_cache_hit_tokens",
                "prompt_cache_miss_tokens",
            }
            and type(value) is int
            and value >= 0
        }
        encoded = json.dumps(safe_usage, sort_keys=True)
        with self.repository.transaction() as conn:
            row = conn.execute(
                "SELECT a.*,r.amount,r.bucket_refs_json,r.state AS reservation_state,r.settled_amount FROM yy_call_attempts a JOIN yy_reservations r ON r.id=a.reservation_id WHERE a.id=?",
                (attempt_id,),
            ).fetchone()
            if not row:
                raise StoreError("INVALID_INPUT")
            if row["state"] == "settled":
                if not known or row["settled_amount"] != total:
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                return
            now = self.clock()
            if known:
                for key in json.loads(row["bucket_refs_json"]):
                    cursor = conn.execute(
                        "UPDATE yy_budget_buckets SET reserved=reserved-?, settled=settled+? WHERE period_key=? AND category=? AND unit=? AND reserved>=?",
                        (row["amount"], total, *key, row["amount"]),
                    )
                    if cursor.rowcount != 1:
                        raise StoreError("STORAGE_UNAVAILABLE")
            state = "settled" if known else "unknown"
            conn.execute(
                "UPDATE yy_reservations SET state=?, settled_amount=?, revision=revision+1,updated_at=? WHERE id=?",
                (state, total if known else None, now, row["reservation_id"]),
            )
            conn.execute(
                "UPDATE yy_call_attempts SET state=?,actual_usage_json=?,revision=revision+1,updated_at=? WHERE id=?",
                (state, encoded, now, attempt_id),
            )
            conn.execute(
                "UPDATE yy_model_calls SET model_returned=COALESCE(?,model_returned),revision=revision+1,updated_at=? WHERE id=?",
                (model, now, row["call_id"]),
            )


class AttemptSession:
    """Bind one logical request to the actual HTTP-attempt adapter.

    Args:
        gateway: Atomic budget service.
        call_id: Persisted logical request.
        input_est: Estimate of the entire provider payload, including tools/media.
        output_cap: Required actual output limit.
        max_attempts: Actual HTTP attempt limit across all provider retries.
        deadline: Absolute UTC epoch-millisecond deadline.
        attempt_timeout_ms: Per-attempt wall-clock timeout, bounded by deadline.
        admission_check: Optional live authorization check owned by the caller.
    """

    def __init__(
        self,
        gateway: ModelGateway,
        *,
        call_id: str,
        input_est: int,
        output_cap: int | None,
        max_attempts: int,
        deadline: int,
        attempt_timeout_ms: int = 30000,
        admission_check=None,
    ):
        self.gateway = gateway
        self.call_id, self.input_est, self.output_cap = call_id, input_est, output_cap
        self.max_attempts, self.deadline = max_attempts, deadline
        if type(attempt_timeout_ms) is not int or attempt_timeout_ms <= 0:
            raise StoreError("INVALID_INPUT")
        self.attempt_timeout_ms = attempt_timeout_ms
        self.attempt_started = False
        self.admission_check = admission_check

    async def request(self, provider_id: str, factory, payload: dict):
        """Reserve before requesting and account for response or full stream.

        Args:
            provider_id: Actual configured provider instance identifier.
            factory: One HTTP attempt with SDK retries disabled.
            payload: Final effective request; only a digest enters the ledger.

        Returns:
            Completion or a stream wrapper that records final/missing usage.

        Raises:
            StoreError: Admission or storage failed.
            TimeoutError: Absolute deadline expired.
        """
        if self.admission_check is not None:
            self.admission_check()
        attempt = self.gateway.reserve(
            call_id=self.call_id,
            provider_id=provider_id,
            payload=payload,
            input_est=self.input_est,
            output_cap=self.output_cap,
            max_attempts=self.max_attempts,
            deadline=self.deadline,
        )
        self.attempt_started = True
        attempt_deadline = min(
            self.deadline, self.gateway.clock() + self.attempt_timeout_ms
        )

        submitted = False

        async def execute():
            nonlocal submitted
            live = self.gateway.repository.connection.execute(
                "SELECT state,result_redacted FROM yy_model_calls WHERE id=?",
                (self.call_id,),
            ).fetchone()
            if live is None or live["state"] != "open" or live["result_redacted"]:
                raise StoreError("STALE_CONTEXT")
            if self.gateway.clock() >= attempt_deadline:
                raise StoreError("STALE_CONTEXT")
            if self.admission_check is not None:
                self.admission_check()
            submitted = True
            return await factory()

        try:
            response = await asyncio.wait_for(
                execute(),
                timeout=max(
                    0,
                    (attempt_deadline - self.gateway.clock()) / 1000,
                ),
            )
        except BaseException:
            self.gateway.settle(
                attempt,
                usage={"total_tokens": 0}
                if self.admission_check is not None and not submitted
                else None,
            )
            raise
        if not payload.get("stream", False):
            usage = getattr(response, "usage", None)
            if hasattr(usage, "model_dump"):
                usage = usage.model_dump()
            self.gateway.settle(
                attempt, usage=usage, model=getattr(response, "model", None)
            )
            return response

        async def stream():
            usage, model = None, None
            try:
                iterator = response.__aiter__()
                while True:
                    try:
                        chunk = await asyncio.wait_for(
                            iterator.__anext__(),
                            timeout=max(
                                0,
                                (attempt_deadline - self.gateway.clock()) / 1000,
                            ),
                        )
                    except StopAsyncIteration:
                        break
                    current = getattr(chunk, "usage", None)
                    if current is not None:
                        usage = (
                            current.model_dump()
                            if hasattr(current, "model_dump")
                            else current
                        )
                    model = getattr(chunk, "model", None) or model
                    yield chunk
            finally:
                try:
                    self.gateway.settle(attempt, usage=usage, model=model)
                finally:
                    close = getattr(response, "close", None) or getattr(
                        response, "aclose", None
                    )
                    if close:
                        await close()

        return stream()
