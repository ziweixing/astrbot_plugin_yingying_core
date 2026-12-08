"""Development-only remote-agent protocol; no installed DSH API is assumed."""

import asyncio
import hashlib
import json
import secrets
from datetime import datetime
from typing import Literal
from uuid import NAMESPACE_URL, uuid4, uuid5

from pydantic import Field, JsonValue, StrictInt, StrictStr

from .context import ContextRequest
from .contracts import (
    Actor,
    EvidenceRef,
    ModelRequest,
    ModelResult,
    ScopeKey,
    StrictContract,
)
from .store import StoreError
from .tasks import TaskSpec


class RemoteModelIntent(StrictContract):
    call_id: StrictStr = Field(min_length=1, max_length=128)
    task_id: StrictStr
    scope: StrictStr
    session_id: StrictStr
    epoch: StrictInt = Field(ge=1)
    fence: StrictInt = Field(ge=1)
    model: StrictStr
    call_kind: Literal["turn", "summary", "subagent"] = "turn"
    messages: tuple[dict[StrictStr, JsonValue], ...] = Field(
        min_length=1, max_length=128
    )
    tool_names: tuple[StrictStr, ...] = Field(default=(), max_length=16)
    output_cap: StrictInt | None = Field(ge=1)


class RemoteToolIntent(StrictContract):
    call_id: StrictStr = Field(min_length=1, max_length=128)
    task_id: StrictStr
    scope: StrictStr
    session_id: StrictStr
    epoch: StrictInt = Field(ge=1)
    fence: StrictInt = Field(ge=1)
    name: StrictStr
    arguments: dict[StrictStr, JsonValue]


class RemoteCallLookup(StrictContract):
    call_id: StrictStr = Field(min_length=1, max_length=128)
    task_id: StrictStr
    scope: StrictStr
    session_id: StrictStr
    epoch: StrictInt = Field(ge=1)
    fence: StrictInt = Field(ge=1)


def fingerprint(value) -> str:
    """Hash canonical protocol data independently of JSON key order.

    Args:
        value: Validated protocol value.

    Returns:
        Stable SHA256, without storing credentials in request metadata.
    """
    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode()
    ).hexdigest()


class RemoteProxy:
    """Prototype core-owned model/tool admission; not a production HTTP listener.

    Args:
        runtime: Sole running core, whose gateway owns all actual HTTP attempts.
        max_calls: Core-controlled logical model-round ceiling, at most six.
    """

    def __init__(self, runtime, *, max_calls=6):
        if type(max_calls) is not int or not 1 <= max_calls <= 6:
            raise StoreError("INVALID_REMOTE_LIMIT")
        self.runtime = runtime
        self.repository, self.clock = runtime.repository, runtime.clock
        self.max_calls = max_calls
        self.tools = {}
        self.running = {}

    def register_session(self, *, task_id, session_id) -> str:
        """Issue an out-of-band session credential to a trusted host adapter only.

        Args:
            task_id: Already accepted isolated task, not a proposed model goal.
            session_id: Actual host session identity supplied by reviewed host code.

        Returns:
            Ephemeral transport credential; never pass it to the model or log it.
        """
        self.runtime.require_ready()
        row = self.repository.connection.execute(
            "SELECT * FROM yy_tasks WHERE id=?", (task_id,)
        ).fetchone()
        if (
            row is None
            or row["state"] != "running"
            or not row["remote_run_id"]
            or row["source_invalidated"]
            or row["cancel_requested_at"] is not None
            or row["deadline_at"] <= self.clock()
            or not isinstance(session_id, str)
            or not session_id
            or len(session_id) > 128
        ):
            raise StoreError("REMOTE_TASK_NOT_ACTIVE")
        spec = TaskSpec.model_validate_json(row["spec_json"])
        if (
            spec.task_id != task_id
            or spec.scope != row["scope"]
            or fingerprint(spec.model_dump(mode="json")) != row["spec_digest"]
        ):
            raise StoreError("REMOTE_TASK_SPEC_MISMATCH")
        decision = self.runtime.policy.authorize(spec.action_request())
        if decision["decision"] != "allow":
            raise StoreError(decision["reason_code"])
        token = secrets.token_urlsafe(32)
        with self.repository.transaction() as conn:
            previous = conn.execute(
                "SELECT * FROM yy_remote_proxy_sessions WHERE session_id=?",
                (session_id,),
            ).fetchone()
            if previous is not None:
                if previous["task_id"] != task_id or previous["scope"] != row["scope"]:
                    raise StoreError("REMOTE_SESSION_CONFLICT")
                conn.execute(
                    "UPDATE yy_remote_proxy_sessions SET token_hash=?,run_id=?,epoch=?,fence=? WHERE id=?",
                    (
                        hashlib.sha256(token.encode()).hexdigest(),
                        row["remote_run_id"],
                        self.runtime.generation,
                        row["fence"],
                        previous["id"],
                    ),
                )
            else:
                conn.execute(
                    "INSERT INTO yy_remote_proxy_sessions VALUES(?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        hashlib.sha256(token.encode()).hexdigest(),
                        task_id,
                        row["scope"],
                        session_id,
                        row["remote_run_id"],
                        self.runtime.generation,
                        row["fence"],
                    ),
                )
            bucket = conn.execute(
                "SELECT limit_value FROM yy_budget_buckets WHERE period_key=? AND category='task' AND unit='tokens'",
                (task_id,),
            ).fetchone()
            if self.runtime.token_limits_disabled:
                conn.execute(
                    "INSERT INTO yy_budget_buckets(period_key,category,unit,limit_value) VALUES(?,'task','tokens',NULL) ON CONFLICT(period_key,category,unit) DO UPDATE SET limit_value=NULL",
                    (task_id,),
                )
            elif bucket is None:
                conn.execute(
                    "INSERT INTO yy_budget_buckets(period_key,category,unit,limit_value) VALUES(?,'task','tokens',?)",
                    (task_id, spec.budget.max_tokens),
                )
            elif bucket[0] is None or bucket[0] > spec.budget.max_tokens:
                raise StoreError("TASK_BUDGET_MISMATCH")
        return token

    def _admit(self, intent, token):
        """Check actual task, scope, session, epoch, cancellation and current grants.

        Args:
            intent: Strict untrusted remote intent.
            token: Out-of-band authenticated transport credential.

        Returns:
            Live task, frozen spec and core session binding.
        """
        self.runtime.require_ready()
        if not isinstance(token, str) or len(token) > 256:
            raise StoreError("REMOTE_SESSION_DENIED")
        conn = self.repository.connection
        session = conn.execute(
            "SELECT * FROM yy_remote_proxy_sessions WHERE token_hash=?",
            (hashlib.sha256(token.encode()).hexdigest(),),
        ).fetchone()
        if (
            session is None
            or (
                session["task_id"],
                session["scope"],
                session["session_id"],
                session["epoch"],
                session["fence"],
            )
            != (
                intent.task_id,
                intent.scope,
                intent.session_id,
                intent.epoch,
                intent.fence,
            )
            or intent.epoch != self.runtime.generation
        ):
            raise StoreError("REMOTE_SESSION_DENIED")
        row = conn.execute(
            "SELECT * FROM yy_tasks WHERE id=?", (intent.task_id,)
        ).fetchone()
        if (
            row is None
            or row["state"] != "running"
            or row["source_invalidated"]
            or row["cancel_requested_at"] is not None
            or row["fence"] != intent.fence
            or row["scope"] != intent.scope
            or row["remote_run_id"] != session["run_id"]
            or row["deadline_at"] <= self.clock()
        ):
            raise StoreError("REMOTE_TASK_NOT_ACTIVE")
        spec = TaskSpec.model_validate_json(row["spec_json"])
        if (
            spec.task_id != intent.task_id
            or spec.scope != intent.scope
            or fingerprint(spec.model_dump(mode="json")) != row["spec_digest"]
        ):
            raise StoreError("REMOTE_TASK_SPEC_MISMATCH")
        decision = self.runtime.policy.authorize(spec.action_request())
        if decision["decision"] != "allow":
            raise StoreError(decision["reason_code"])
        dispatch = conn.execute(
            "SELECT * FROM yy_task_dispatches WHERE task_id=?", (intent.task_id,)
        ).fetchone()
        if (
            dispatch is None
            or dispatch["account_identity"] != decision["account_identity"]
            or dispatch["account_version"] != decision["account_version"]
            or dispatch["capability_version"] != decision["capability_version"]
        ):
            raise StoreError("REMOTE_BINDING_VERSION_CHANGED")
        return row, spec, session

    def bind_read_tool(self, *, name, capability_id, callback) -> None:
        """Register only an exact reviewed capability function, with no shell fallback.

        Args:
            name: Canonical model-visible function identity.
            capability_id: Installed strict read capability.
            callback: Host-owned asynchronous bounded read implementation.
        """
        cap = self.runtime.policy.capabilities.get(capability_id)
        if (
            cap is None
            or cap.action_kind != "read"
            or cap.side_effect != "none"
            or not callable(callback)
            or not isinstance(name, str)
            or not name
            or name in self.tools
        ):
            raise StoreError("REMOTE_TOOL_DENIED")
        self.tools[name] = (capability_id, callback)

    def _tool(self, name, spec):
        """Resolve an exact tool within the current task capability intersection.

        Args:
            name: Remote requested function.
            spec: Current constrained task specification.

        Returns:
            Strict capability and reviewed callback.
        """
        binding = self.tools.get(name)
        if binding is None or binding[0] != spec.capability_id:
            raise StoreError("REMOTE_TOOL_DENIED")
        cap = self.runtime.policy.capabilities.get(binding[0])
        if cap is None or cap.action_kind != "read" or cap.side_effect != "none":
            raise StoreError("REMOTE_TOOL_DENIED")
        return cap, binding[1]

    def _cached_model(self, row):
        """Read a matching gateway receipt without any inference or retry.

        Args:
            row: Existing proxy logical call, pinned to one exact core request.

        Returns:
            Live bounded result or None. Missing/expired/deleted results are not rerun.
        """
        if not row["request_json"] or row["state"] == "redacted":
            return None
        request = ModelRequest.model_validate_json(row["request_json"])
        if (
            request.packet.persona_version
            != hashlib.sha256(self.runtime.persona_text.encode()).hexdigest()
        ):
            return None
        owner = self.repository.connection.execute(
            "SELECT scope FROM yy_tasks WHERE id=?", (row["task_id"],)
        ).fetchone()
        if owner is None or owner["scope"] != request.packet.scope:
            raise StoreError("REMOTE_RECEIPT_MISMATCH")
        call = self.repository.connection.execute(
            "SELECT c.* FROM yy_commands k JOIN yy_model_calls c ON c.id=json_extract(k.result_json,'$.call_id') WHERE k.command_id=?",
            (row["id"],),
        ).fetchone()
        if (
            call is None
            or call["state"] != "completed"
            or call["result_redacted"]
            or call["result_json"] is None
            or self.clock() >= call["result_expires_at"]
        ):
            return None
        if (
            call["root_task_id"] != row["task_id"]
            or call["scope"] != request.packet.scope
            or call["request_digest"]
            != hashlib.sha256(request.model_dump_json().encode()).hexdigest()
        ):
            raise StoreError("REMOTE_RECEIPT_MISMATCH")
        for ref in request.packet.evidence_refs:
            if not self.repository.connection.execute(
                "SELECT 1 FROM yy_evidence WHERE id=? AND revision=? AND scope=? AND status='active'",
                (ref.id, ref.revision, request.packet.scope),
            ).fetchone():
                return None
        result = ModelResult.model_validate_json(call["result_json"])
        if result.call_id != call["id"]:
            raise StoreError("REMOTE_RECEIPT_MISMATCH")
        return result

    def lookup_model(self, intent: RemoteCallLookup, *, session_token) -> ModelResult:
        """Recover an existing result after lost acknowledgement, never infer again.

        Args:
            intent: Current authenticated task/session envelope and stable remote call ID.
            session_token: Out-of-band session credential.

        Returns:
            Existing valid gateway result, including across an authorized session rebind.
        """
        self._admit(intent, session_token)
        row = self.repository.connection.execute(
            "SELECT * FROM yy_remote_model_calls WHERE task_id=? AND remote_call_id=?",
            (intent.task_id, intent.call_id),
        ).fetchone()
        result = self._cached_model(row) if row else None
        if result is None:
            raise StoreError("REMOTE_CALL_RESULT_UNAVAILABLE")
        return result

    async def invoke_model(
        self, intent: RemoteModelIntent, *, session_token
    ) -> ModelResult:
        """Proxy one logical request with stable identity and per-HTTP live checks.

        Args:
            intent: Remote model input; upstream URLs/keys/provider overrides are absent.
            session_token: Authenticated transport credential, outside model input.

        Returns:
            Core gateway result, or its existing bounded cache. Never restart unknown work.
        """
        intent = RemoteModelIntent.model_validate_json(intent.model_dump_json())
        if not self.runtime.token_limits_disabled and (
            intent.output_cap is None or intent.output_cap > 2048
        ):
            raise StoreError("PROFILE_LIMIT")
        task, spec, session = self._admit(intent, session_token)
        wire = intent.model_dump_json()
        if not self.runtime.token_limits_disabled and len(wire.encode()) > 65536:
            raise StoreError("REMOTE_INPUT_TOO_LARGE")
        if session_token in wire:
            raise StoreError("REMOTE_CREDENTIAL_IN_INPUT")
        if intent.model != self.runtime.model:
            raise StoreError("REMOTE_MODEL_DENIED")
        digest = fingerprint(intent.model_dump(mode="json"))
        conn = self.repository.connection
        old = conn.execute(
            "SELECT * FROM yy_remote_model_calls WHERE task_id=? AND remote_call_id=?",
            (intent.task_id, intent.call_id),
        ).fetchone()
        if old and (
            old["request_digest"] != digest or old["session_id"] != session["id"]
        ):
            raise StoreError("IDEMPOTENCY_CONFLICT")
        if old is None:
            schemas = []
            for name in intent.tool_names:
                cap, _ = self._tool(name, spec)
                schemas.append(
                    {
                        "type": "function",
                        "function": {
                            "name": name,
                            "description": "Authorized scoped read",
                            "parameters": cap.argument_schema.model_json_schema(),
                        },
                    }
                )
            if intent.scope == "internal/yingying":
                actor = Actor(
                    platform_instance="internal", account_id="yingying", kind="service"
                )
            else:
                scope = ScopeKey.parse(intent.scope)
                actor = Actor(
                    platform_instance=scope.platform_instance,
                    account_id=scope.bot_account,
                    kind="bot",
                )
            refs = tuple(
                EvidenceRef(id=row["id"], revision=row["revision"])
                for row in conn.execute(
                    "SELECT e.id,e.revision FROM yy_evidence_links l JOIN yy_evidence e ON e.id=l.evidence_id WHERE l.owner_kind='task' AND l.owner_id=? AND e.status='active'",
                    (intent.task_id,),
                )
            )
            packet = self.runtime.context.build(
                ContextRequest(
                    purpose="deliberate",
                    scope=intent.scope,
                    actor=actor,
                    topic=spec.goal,
                    input_cap=None if self.runtime.token_limits_disabled else 10000,
                    persona_version=hashlib.sha256(
                        self.runtime.persona_text.encode()
                    ).hexdigest(),
                    system_prompt=self.runtime.persona_text,
                    state_revision=task["revision"],
                    history=intent.messages,
                    history_evidence_refs=refs,
                    tools=tuple(schemas),
                ),
                tool_policy=lambda request: intent.tool_names,
            )
            identity = str(
                uuid5(
                    NAMESPACE_URL,
                    "yingying:remote-model:" + intent.task_id + ":" + intent.call_id,
                )
            )
            request = ModelRequest(
                command_id=identity,
                purpose="deliberate",
                profile="remote-deliberate-v1",
                provider_id=self.runtime.provider_id,
                model=self.runtime.model,
                packet=packet,
                output_cap=None
                if self.runtime.token_limits_disabled
                else intent.output_cap,
                deadline=min(task["deadline_at"], self.clock() + 60000),
                root_task=intent.task_id,
            )
            with self.repository.transaction() as transaction:
                if (
                    transaction.execute(
                        "SELECT count(*) FROM yy_remote_model_calls WHERE task_id=?",
                        (intent.task_id,),
                    ).fetchone()[0]
                    >= self.max_calls
                ):
                    raise StoreError("REMOTE_MODEL_ROUND_LIMIT")
                transaction.execute(
                    "INSERT INTO yy_remote_model_calls VALUES(?,?,?,?,?,?,'prepared')",
                    (
                        identity,
                        intent.task_id,
                        intent.call_id,
                        session["id"],
                        digest,
                        request.model_dump_json(),
                    ),
                )
            old = conn.execute(
                "SELECT * FROM yy_remote_model_calls WHERE id=?", (identity,)
            ).fetchone()
        cached = self._cached_model(old)
        if cached is not None:
            with self.repository.transaction() as transaction:
                transaction.execute(
                    "UPDATE yy_remote_model_calls SET state='completed' WHERE id=? AND state!='redacted'",
                    (old["id"],),
                )
            return cached
        if old["state"] in {"failed", "unknown", "redacted", "completed"}:
            raise StoreError("REMOTE_CALL_RESULT_UNAVAILABLE")
        if old["state"] == "invoking":
            pending = self.running.get(old["id"])
            if pending is None:
                raise StoreError("INVOCATION_IN_PROGRESS")
            await pending.wait()
            return await self.invoke_model(intent, session_token=session_token)
        request = ModelRequest.model_validate_json(old["request_json"])
        if (
            request.packet.persona_version
            != hashlib.sha256(self.runtime.persona_text.encode()).hexdigest()
        ):
            raise StoreError("STALE_CONTEXT")
        lease = self.runtime.scheduler.acquire(
            "model:shared",
            old["id"],
            ttl_ms=max(1, min(60000, request.deadline - self.clock())),
            priority=30,
        )

        def guard():
            self._admit(intent, session_token)
            self.runtime.scheduler.validate(lease)
            if (
                request.packet.persona_version
                != hashlib.sha256(self.runtime.persona_text.encode()).hexdigest()
            ):
                raise StoreError("STALE_CONTEXT")

        event = asyncio.Event()
        self.running[old["id"]] = event
        owner = asyncio.current_task()
        self.runtime.executing.add(owner)
        try:
            with self.repository.transaction() as transaction:
                if (
                    transaction.execute(
                        "UPDATE yy_remote_model_calls SET state='invoking' WHERE id=? AND state='prepared'",
                        (old["id"],),
                    ).rowcount
                    != 1
                ):
                    raise StoreError("INVOCATION_IN_PROGRESS")
            if self.runtime.token_limits_disabled:
                day = datetime.fromtimestamp(
                    self.clock() / 1000, self.runtime.gateway.timezone
                ).date().isoformat()
                for category in ("total", "purpose:deliberate"):
                    self.runtime.gateway.configure_bucket(
                        period=day, category=category, limit=None
                    )
            result = await self.runtime.gateway.invoke(request, admission_check=guard)
            self._admit(intent, session_token)
            with self.repository.transaction() as transaction:
                if (
                    transaction.execute(
                        "UPDATE yy_remote_model_calls SET state='completed' WHERE id=? AND state='invoking'",
                        (old["id"],),
                    ).rowcount
                    != 1
                ):
                    raise StoreError("SOURCE_DELETED")
            return result
        except BaseException as error:
            with self.repository.transaction() as transaction:
                actual = transaction.execute(
                    "SELECT c.state FROM yy_commands k JOIN yy_model_calls c ON c.id=json_extract(k.result_json,'$.call_id') WHERE k.command_id=?",
                    (old["id"],),
                ).fetchone()
                state = (
                    "completed"
                    if actual and actual[0] == "completed"
                    else "unknown"
                    if isinstance(error, asyncio.CancelledError)
                    or actual
                    and actual[0] in {"unknown", "open"}
                    else "failed"
                )
                transaction.execute(
                    "UPDATE yy_remote_model_calls SET state=? WHERE id=? AND state='invoking'",
                    (state, old["id"]),
                )
            raise
        finally:
            self.runtime.executing.discard(owner)
            event.set()
            self.running.pop(old["id"], None)
            self.runtime.scheduler.release(lease)

    async def invoke_tool(self, intent: RemoteToolIntent, *, session_token):
        """Deny unknown/write/nested bypasses before a reviewed read function executes.

        Args:
            intent: Exact named read and strict arguments.
            session_token: Out-of-band authenticated credential.

        Returns:
            Bounded strict result, reused on duplicate tool ID without re-execution.
        """
        intent = RemoteToolIntent.model_validate_json(intent.model_dump_json())
        task, spec, session = self._admit(intent, session_token)
        wire = intent.model_dump_json()
        if len(wire.encode()) > 65536:
            raise StoreError("REMOTE_INPUT_TOO_LARGE")
        if session_token in wire:
            raise StoreError("REMOTE_CREDENTIAL_IN_INPUT")
        cap, callback = self._tool(intent.name, spec)
        arguments = cap.argument_schema.model_validate_json(
            json.dumps(intent.arguments, allow_nan=False)
        ).model_dump(mode="json")
        if arguments != intent.arguments or fingerprint(arguments) != fingerprint(
            spec.arguments
        ):
            raise StoreError("REMOTE_TOOL_ARGUMENTS_DENIED")
        digest = fingerprint(intent.model_dump(mode="json"))
        identity = str(
            uuid5(
                NAMESPACE_URL,
                "yingying:remote-tool:" + intent.task_id + ":" + intent.call_id,
            )
        )
        with self.repository.transaction() as conn:
            old = conn.execute(
                "SELECT * FROM yy_remote_tool_calls WHERE task_id=? AND remote_call_id=?",
                (intent.task_id, intent.call_id),
            ).fetchone()
            if old:
                if (
                    old["request_digest"] != digest
                    or old["session_id"] != session["id"]
                ):
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                if old["state"] != "completed":
                    raise StoreError("REMOTE_TOOL_RESULT_UNAVAILABLE")
                return json.loads(old["result_json"])
            if (
                conn.execute(
                    "SELECT count(*) FROM yy_remote_tool_calls WHERE task_id=?",
                    (intent.task_id,),
                ).fetchone()[0]
                >= spec.budget.max_tool_steps
            ):
                raise StoreError("REMOTE_TOOL_STEP_LIMIT")
            conn.execute(
                "INSERT INTO yy_remote_tool_calls VALUES(?,?,?,?,?,NULL,'invoking')",
                (identity, intent.task_id, intent.call_id, session["id"], digest),
            )
        owner = asyncio.current_task()
        self.runtime.executing.add(owner)
        try:
            self._admit(intent, session_token)
            result = await asyncio.wait_for(
                callback(dict(spec.target), arguments),
                timeout=max(
                    0.001, min(20, (task["deadline_at"] - self.clock()) / 1000)
                ),
            )
            result = cap.result_schema.model_validate_json(
                json.dumps(result, allow_nan=False)
            ).model_dump(mode="json")
            body = json.dumps(result, ensure_ascii=False, allow_nan=False)
            if session_token in body:
                raise StoreError("REMOTE_CREDENTIAL_IN_OUTPUT")
            if len(body.encode()) > 65536:
                raise StoreError("REMOTE_TOOL_RESULT_TOO_LARGE")
            self._admit(intent, session_token)
            with self.repository.transaction() as conn:
                if (
                    conn.execute(
                        "UPDATE yy_remote_tool_calls SET state='completed',result_json=? WHERE id=? AND state='invoking'",
                        (body, identity),
                    ).rowcount
                    != 1
                ):
                    raise StoreError("SOURCE_DELETED")
            return result
        except BaseException:
            with self.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_remote_tool_calls SET state='unknown' WHERE id=? AND state='invoking'",
                    (identity,),
                )
            raise
        finally:
            self.runtime.executing.discard(owner)
