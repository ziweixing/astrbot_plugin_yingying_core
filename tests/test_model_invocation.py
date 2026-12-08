"""Run actual provider method bodies through invoke with a fake SDK boundary."""

import ast
import asyncio
import copy
import importlib.util
import json
import logging
import random
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.astrbot import AstrBotModelAdapter
from astrbot_plugin_yingying_core.contracts import (
    ContextPacket,
    ModelParameters,
    ModelRequest,
    ScopeKey,
)
from astrbot_plugin_yingying_core.model_gateway import ModelGateway
from astrbot_plugin_yingying_core.store import Repository, StoreError
from tenacity import (
    AsyncRetrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

NOW = 1793948400000
SCOPE = str(ScopeKey("fixture", "bot", "group", "A"))


@pytest.fixture
def invocation(tmp_path):
    directory = (
        Path(__file__).resolve().parents[4]
        / "AstrBot/AstrBot/astrbot/core/provider/sources"
    )
    spec = importlib.util.spec_from_file_location(
        "invoke_boundary_test", directory / "attempt_context.py"
    )
    boundary = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(boundary)
    requests, outcomes = [], []

    class Completion:
        usage = {"total_tokens": 20}
        model = "mock-revision"
        completion_text = "fixture reply"
        tools_call_name = ["fixture.read"]
        tools_call_args = [{"resource": "fixture:only"}]
        tools_call_ids = ["tool-1"]
        tools_call_extra_content = {}
        is_chunk = False

    class State:
        def handle_chunk(self, _):
            pass

        def get_final_completion(self):
            return Completion()

    class Chunk:
        def __init__(self, *args, **kwargs):
            pass

    env = {
        "asyncio": asyncio,
        "copy": copy,
        "json": json,
        "random": random,
        "logger": logging.getLogger("test"),
        "observed_request": boundary.observed_request,
        "attempt_observer": boundary.attempt_observer,
        "build_conversation_headers": lambda _: {},
        "ChatCompletion": Completion,
        "LLMResponse": Chunk,
        "ChatCompletionStreamState": State,
        "is_connection_error": lambda error: isinstance(error, ConnectionError),
        "coerce_int_config": lambda value, **kwargs: value,
        "AsyncRetrying": AsyncRetrying,
        "retry_if_exception": retry_if_exception,
        "stop_after_attempt": stop_after_attempt,
        "wait_exponential": wait_exponential,
        "REQUEST_RETRY_ATTEMPTS": 5,
        "REQUEST_RETRY_WAIT_MIN_S": 0,
        "REQUEST_RETRY_WAIT_MAX_S": 0,
        "REQUEST_RETRY_STATUS_CODES": {408, 409, 429, 500, 502, 503, 504, 529},
    }
    retry_tree = ast.parse((directory / "request_retry.py").read_text(encoding="utf-8"))
    retry_defs = [
        node
        for node in retry_tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name
        in {
            "_get_status_code",
            "_is_retryable_provider_request_error",
            "_log_retry",
            "_build_retrying",
            "retry_provider_request",
        }
    ]
    exec(
        compile(
            ast.fix_missing_locations(ast.Module(body=retry_defs, type_ignores=[])),
            str(directory / "request_retry.py"),
            "exec",
            flags=__import__("__future__").annotations.compiler_flag,
        ),
        env,
    )
    tree = ast.parse((directory / "openai_source.py").read_text(encoding="utf-8"))
    names = {
        "_query",
        "_query_stream",
        "_prepare_chat_payload",
        "_finally_convert_payload",
        "text_chat",
        "text_chat_stream",
        "_handle_api_error",
    }
    methods = [
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in names
    ]
    cls = ast.ClassDef(
        name="Provider", bases=[], keywords=[], body=methods, decorator_list=[]
    )
    exec(
        compile(
            ast.fix_missing_locations(ast.Module(body=[cls], type_ignores=[])),
            str(directory / "openai_source.py"),
            "exec",
            flags=__import__("__future__").annotations.compiler_flag,
        ),
        env,
    )
    provider = env["Provider"]()

    async def chunks():
        yield SimpleNamespace(
            choices=[],
            usage={"total_tokens": 20},
            model="mock-revision",
            id="fixture-chunk",
        )

    async def create(**kwargs):
        requests.append(copy.deepcopy(kwargs))
        if outcomes:
            outcome = outcomes.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            if callable(outcome):
                await outcome()
        return chunks() if kwargs["stream"] else Completion()

    async def parse(completion, _):
        return completion

    provider.client = SimpleNamespace(
        max_retries=0,
        base_url=SimpleNamespace(host="api.deepseek.com"),
        chat=SimpleNamespace(completions=SimpleNamespace(create=create)),
    )
    provider.api_keys = ["fixture-key"]
    provider.provider_config = {
        "id": "provider",
        "custom_extra_body": {"max_tokens": 9999, "thinking": {"type": "enabled"}},
    }
    provider.default_params = {
        "model",
        "messages",
        "max_tokens",
        "tools",
        "temperature",
        "top_p",
    }
    provider.yingying_attempt_protocol_version = 1
    provider.meta = lambda: SimpleNamespace(id="provider")
    provider._ensure_message_to_dicts = lambda contexts: contexts
    provider._context_contains_image = lambda _: False
    provider._sanitize_assistant_messages = lambda _: None
    provider._apply_provider_specific_request_overrides = lambda *args: None
    provider._parse_openai_completion = parse
    provider._extract_usage = lambda usage: usage
    provider._extract_reasoning_content = lambda _: None

    @contextmanager
    def bind(session):
        token = boundary.attempt_observer.set(session)
        try:
            yield
        finally:
            boundary.attempt_observer.reset(token)

    repo = Repository(tmp_path / "memory.db")
    repo.migrate(now_ms=NOW)
    clock = [NOW]
    adapter = AstrBotModelAdapter(
        lambda identity: provider if identity == "provider" else None, bind_session=bind
    )
    gateway = ModelGateway(
        repo, lambda: clock[0], max_pending_tokens=30000, adapter=adapter
    )
    from datetime import datetime

    day = datetime.fromtimestamp(NOW / 1000, gateway.timezone).date().isoformat()
    for period, category in ((day, "total"), (day, "purpose:chat"), ("task", "task")):
        gateway.configure_bucket(period=period, category=category, limit=20000)
    packet = ContextPacket(
        scope=SCOPE,
        actor_id="fixture/member",
        persona_version="fixture-v1",
        state_revision=0,
        kb_revision="none",
        messages=(
            {"role": "system", "content": "fixture persona"},
            {"role": "assistant", "content": "earlier reply"},
            {"role": "user", "content": "fixture question"},
        ),
        tools=(
            {
                "type": "function",
                "function": {"name": "fixture.read", "parameters": {"type": "object"}},
            },
        ),
        token_estimate=400,
    )
    request = ModelRequest(
        command_id="invoke-1",
        purpose="chat",
        profile="P2",
        provider_id="provider",
        model="deepseek-flash",
        packet=packet,
        output_cap=40,
        deadline=NOW + 60000,
        root_task="task",
        parameters=ModelParameters(thinking="disabled"),
    )
    yield SimpleNamespace(
        repo=repo,
        clock=clock,
        gateway=gateway,
        provider=provider,
        adapter=adapter,
        requests=requests,
        outcomes=outcomes,
        request=request,
        boundary=boundary,
        completion_class=Completion,
    )
    repo.close()


@pytest.mark.parametrize("streaming", [False, True])
def test_full_invoke_payload_settlement_and_durable_replay(invocation, streaming):
    state = invocation
    request = state.request.model_copy(update={"streaming": streaming})
    first = asyncio.run(state.gateway.invoke(request))
    assert (
        first.content == "fixture reply" and first.tool_calls[0].name == "fixture.read"
    )
    assert first.usage == {
        "total_tokens": 20,
        "known_tokens": 20,
        "unknown_attempts": 0,
    }
    assert len(first.attempt_ids) == 1
    new_gateway = ModelGateway(
        state.repo,
        lambda: state.clock[0],
        max_pending_tokens=30000,
        adapter=state.adapter,
    )
    assert asyncio.run(new_gateway.invoke(request)) == first
    assert len(state.requests) == 1
    payload = state.requests[0]
    assert payload["max_tokens"] == 40 and "max_tokens" not in payload["extra_body"]
    assert payload["extra_body"]["thinking"] == {"type": "disabled"}
    assert payload["messages"][1]["reasoning_content"] == ""
    assert payload["tools"][0]["function"]["name"] == "fixture.read"
    assert (
        state.repo.connection.execute("SELECT state FROM yy_model_calls").fetchone()[0]
        == "completed"
    )
    assert state.boundary.attempt_observer.get() is None
    with pytest.raises(StoreError, match="IDEMPOTENCY_CONFLICT"):
        asyncio.run(state.gateway.invoke(request.model_copy(update={"output_cap": 41})))
    assert len(state.requests) == 1


def test_gateway_owns_transport_retry_and_preserves_unknown_charge(invocation):
    state = invocation
    state.outcomes.append(ConnectionError("fixture transport failure"))
    result = asyncio.run(state.gateway.invoke(state.request))
    assert len(state.requests) == 2
    assert len(result.attempt_ids) == 2 and result.usage["unknown_attempts"] == 1
    assert result.usage["total_tokens"] is None and result.usage["known_tokens"] == 20
    rows = list(state.repo.connection.execute("SELECT state FROM yy_reservations"))
    assert [row[0] for row in rows] == ["unknown", "settled"]


def test_http_rejection_is_not_retried_or_rotated(invocation):
    state = invocation

    class Rejection(Exception):
        status_code = 429

    state.outcomes.append(Rejection("fixture rate limit"))
    with pytest.raises(Rejection):
        asyncio.run(state.gateway.invoke(state.request))
    assert len(state.requests) == 1
    with pytest.raises(StoreError, match="MODEL_REQUEST_FAILED"):
        asyncio.run(state.gateway.invoke(state.request))
    assert len(state.requests) == 1


def test_same_command_concurrency_has_one_network_owner(invocation):
    state = invocation

    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        async def wait():
            entered.set()
            await release.wait()

        state.outcomes.append(wait)
        first = asyncio.create_task(state.gateway.invoke(state.request))
        await entered.wait()
        with pytest.raises(StoreError, match="INVOCATION_IN_PROGRESS"):
            await state.gateway.invoke(state.request)
        release.set()
        await first

    asyncio.run(run())
    assert len(state.requests) == 1


def test_unpatched_provider_rejected_before_network(invocation):
    state = invocation
    state.provider.yingying_attempt_protocol_version = 0
    with pytest.raises(StoreError, match="CAPABILITY_UNAVAILABLE"):
        asyncio.run(state.gateway.invoke(state.request))
    assert state.requests == []
    assert (
        state.repo.connection.execute(
            "SELECT count(*) FROM yy_call_attempts"
        ).fetchone()[0]
        == 0
    )


def test_expired_owner_cannot_publish_result_or_resubmit(invocation):
    state = invocation

    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        async def wait():
            entered.set()
            await release.wait()

        state.outcomes.append(wait)
        task = asyncio.create_task(state.gateway.invoke(state.request))
        await entered.wait()
        state.clock[0] += 60001
        assert state.gateway.recover_invocations() == 1
        release.set()
        with pytest.raises(StoreError, match="REVISION_CONFLICT"):
            await task
        assert (
            state.repo.connection.execute(
                "SELECT state FROM yy_model_calls"
            ).fetchone()[0]
            == "unknown"
        )
        assert (
            state.repo.connection.execute(
                "SELECT result_json FROM yy_model_calls"
            ).fetchone()[0]
            is None
        )

    asyncio.run(run())
    assert len(state.requests) == 1


def test_expired_result_is_not_regenerated(invocation):
    state = invocation
    asyncio.run(state.gateway.invoke(state.request))
    state.clock[0] += 300001
    state.gateway.recover_invocations()
    with pytest.raises(StoreError, match="STALE_CONTEXT"):
        asyncio.run(state.gateway.invoke(state.request))
    assert len(state.requests) == 1


@pytest.mark.parametrize("during_request", [False, True])
def test_q10_deleted_source_invalidates_cached_or_inflight_result(
    invocation, during_request
):
    import hashlib

    from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef, InputEvent
    from astrbot_plugin_yingying_core.ingress import Ingress
    from astrbot_plugin_yingying_core.memory.evidence import Evidence
    from astrbot_plugin_yingying_core.memory.payloads import Payloads

    state = invocation
    payloads = Payloads(state.repo, lambda: NOW)
    ref = payloads.stage(scope=SCOPE, text="private fixture source")
    event = InputEvent(
        command_id="input",
        scope=SCOPE,
        actor=Actor(platform_instance="fixture", account_id="member", kind="member"),
        kind="message",
        occurred_at=NOW,
        payload_ref=ref,
        digest=hashlib.sha256(b"private fixture source").hexdigest(),
        external_message_id="input-1",
    )
    source = asyncio.run(
        Ingress(state.repo, lambda: NOW, payloads=payloads).accept(event)
    )
    packet = state.request.packet.model_copy(
        update={"evidence_refs": (EvidenceRef(id=source.evidence_id, revision=1),)}
    )
    request = state.request.model_copy(update={"packet": packet})

    async def remove():
        await Evidence(state.repo, lambda: NOW).tombstone(
            command_id="delete-source",
            evidence_id=source.evidence_id,
            scope=SCOPE,
            expected_revision=1,
        )

    async def run():
        if during_request:
            entered, release = asyncio.Event(), asyncio.Event()

            async def wait():
                entered.set()
                await release.wait()

            state.outcomes.append(wait)
            task = asyncio.create_task(state.gateway.invoke(request))
            await entered.wait()
            await remove()
            release.set()
            with pytest.raises(StoreError, match="SCOPE_DENIED"):
                await task
        else:
            await state.gateway.invoke(request)
            await remove()
        with pytest.raises(StoreError, match="SCOPE_DENIED"):
            await state.gateway.invoke(request)

    asyncio.run(run())
    assert len(state.requests) == 1
    assert (
        state.repo.connection.execute(
            "SELECT result_json FROM yy_model_calls"
        ).fetchone()[0]
        is None
    )
    assert (
        state.repo.connection.execute("SELECT text FROM yy_payloads").fetchone()[0]
        == ""
    )


def test_cancelled_request_keeps_unknown_reservation(invocation):
    state = invocation

    async def run():
        entered = asyncio.Event()

        async def wait():
            entered.set()
            await asyncio.Event().wait()

        state.outcomes.append(wait)
        task = asyncio.create_task(state.gateway.invoke(state.request))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (
            state.repo.connection.execute(
                "SELECT state FROM yy_model_calls"
            ).fetchone()[0]
            == "unknown"
        )
        assert (
            state.repo.connection.execute(
                "SELECT state FROM yy_reservations"
            ).fetchone()[0]
            == "unknown"
        )
        assert (
            state.repo.connection.execute(
                "SELECT reserved FROM yy_budget_buckets WHERE category='total'"
            ).fetchone()[0]
            > 0
        )

    asyncio.run(run())
    assert state.boundary.attempt_observer.get() is None


def test_result_commit_failure_does_not_reissue_paid_request(invocation):
    import sqlite3

    state = invocation
    state.repo.connection.execute("CREATE TABLE fail_parent(id INTEGER PRIMARY KEY)")
    state.repo.connection.execute(
        "CREATE TABLE fail_child(id INTEGER REFERENCES fail_parent(id) DEFERRABLE INITIALLY DEFERRED)"
    )
    state.repo.connection.execute(
        "CREATE TRIGGER fail_result AFTER UPDATE ON yy_model_calls WHEN NEW.state='completed' BEGIN INSERT INTO fail_child VALUES(1); END"
    )
    with pytest.raises(sqlite3.IntegrityError):
        asyncio.run(state.gateway.invoke(state.request))
    assert (
        state.repo.connection.execute(
            "SELECT result_json FROM yy_model_calls"
        ).fetchone()[0]
        is None
    )
    assert (
        state.repo.connection.execute(
            "SELECT settled FROM yy_budget_buckets WHERE category='total'"
        ).fetchone()[0]
        == 20
    )
    with pytest.raises(StoreError, match="MODEL_REQUEST_FAILED"):
        asyncio.run(state.gateway.invoke(state.request))
    assert len(state.requests) == 1


@pytest.mark.parametrize("valid_output", [True, False])
def test_consolidation_prepare_invoke_validate_and_atomic_commit(
    invocation, valid_output
):
    import hashlib

    from astrbot_plugin_yingying_core.contracts import Actor, InputEvent
    from astrbot_plugin_yingying_core.ingress import Ingress
    from astrbot_plugin_yingying_core.memory.consolidation import ConsolidationPlanner
    from astrbot_plugin_yingying_core.memory.payloads import Payloads

    state = invocation
    payloads = Payloads(state.repo, lambda: NOW)
    text = "更正：我不吃辣"
    ref = payloads.stage(scope=SCOPE, text=text)
    event = InputEvent(
        command_id="input",
        scope=SCOPE,
        actor=Actor(platform_instance="fixture", account_id="member", kind="member"),
        kind="message",
        occurred_at=NOW,
        payload_ref=ref,
        digest=hashlib.sha256(text.encode()).hexdigest(),
        external_message_id="input",
    )
    source = asyncio.run(
        Ingress(state.repo, lambda: NOW, payloads=payloads).accept(event)
    )
    day = state.repo.connection.execute(
        "SELECT period_key FROM yy_budget_buckets WHERE category='total'"
    ).fetchone()[0]
    state.gateway.configure_bucket(
        period=day, category="purpose:consolidate", limit=20000
    )
    planner = ConsolidationPlanner(state.repo, lambda: state.clock[0])
    window = planner.next_window()
    prepared = planner.prepare(
        window,
        payloads=payloads,
        command_id="consolidate-model",
        root_task="task",
        provider_id="provider",
        model="deepseek-flash",
        deadline=NOW + 60000,
    )
    assert prepared.request.packet.token_estimate <= 4000
    state.completion_class.tools_call_name = []
    state.completion_class.tools_call_args = []
    state.completion_class.tools_call_ids = []
    state.completion_class.completion_text = (
        json.dumps(
            {
                "claims": [
                    {
                        "subject_id": "fixture/member",
                        "aspect": "饮食",
                        "value": "不吃辣",
                        "support": [
                            {"evidence_id": source.evidence_id, "quote": "不吃辣"}
                        ],
                    }
                ],
                "episodes": [],
                "desire_candidates": [],
            }
        )
        if valid_output
        else '{"claims":[],"scope":"forged"}'
    )

    async def run():
        if valid_output:
            result = await planner.run_prepared(
                prepared, gateway=state.gateway, payloads=payloads
            )
            assert len(result["claim_ids"]) == 1
            state.clock[0] += 400000
            state.gateway.recover_invocations()
            assert (
                await planner.run_prepared(
                    prepared, gateway=state.gateway, payloads=payloads
                )
                == result
            )
        else:
            with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
                await planner.run_prepared(
                    prepared, gateway=state.gateway, payloads=payloads
                )
            assert (
                state.repo.connection.execute(
                    "SELECT count(*) FROM yy_memory_watermarks"
                ).fetchone()[0]
                == 0
            )

    asyncio.run(run())
    assert len(state.requests) == 1
