"""Per-attempt budget race, timeout, stream and provider-boundary tests."""

import ast
import asyncio
import importlib.util
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from astrbot_plugin_yingying_core.model_gateway import AttemptSession, ModelGateway
from astrbot_plugin_yingying_core.store import Repository, StoreError

NOW = int(
    datetime(2026, 11, 6, 23, 59, 59, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp()
    * 1000
)


@pytest.fixture
def setup(tmp_path):
    repo = Repository(tmp_path / "memory.db")
    repo.migrate(now_ms=1)
    clock = [NOW]
    gateway = ModelGateway(repo, lambda: clock[0], max_pending_tokens=10000)
    gateway.configure_bucket(period="2026-11-06", category="total", limit=100)
    gateway.configure_bucket(period="2026-11-06", category="purpose:chat", limit=100)
    gateway.configure_bucket(period="task", category="task", limit=1000)
    call = gateway.open_call(
        command_id="call",
        root_task="task",
        purpose="chat",
        profile="chat",
        provider_id="provider",
        model="mock-model",
    )
    yield repo, gateway, call, clock
    repo.close()


def reserve(gateway, call, **overrides):
    args = {
        "call_id": call,
        "provider_id": "provider",
        "payload": {"model": "mock-model", "max_tokens": 40},
        "input_est": 40,
        "output_cap": 40,
        "max_attempts": 2,
        "deadline": NOW + 60000,
    }
    args.update(overrides)
    return gateway.reserve(**args)


def test_q24_two_writers_last_budget(setup):
    repo, _, call, _ = setup

    def run(_):
        local = Repository(repo.path)
        try:
            gateway = ModelGateway(local, lambda: NOW, max_pending_tokens=10000)
            try:
                return reserve(gateway, call)
            except StoreError as error:
                return error.code
        finally:
            local.close()

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(run, range(2)))
    assert results.count("BUDGET_DENIED") == 1
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_call_attempts").fetchone()[0]
        == 1
    )
    assert (
        repo.connection.execute(
            "SELECT reserved FROM yy_budget_buckets WHERE category='total'"
        ).fetchone()[0]
        == 80
    )


def test_settlement_once_total_includes_reasoning_cache(setup):
    repo, gateway, call, _ = setup
    attempt = reserve(gateway, call)
    gateway.settle(
        attempt,
        usage={
            "total_tokens": 50,
            "prompt_tokens": 20,
            "completion_tokens": 30,
            "reasoning_tokens": 25,
            "prompt_cache_hit_tokens": 10,
        },
        model="mock-revision",
    )
    gateway.settle(attempt, usage={"total_tokens": 50})
    row = repo.connection.execute(
        "SELECT * FROM yy_budget_buckets WHERE category='total'"
    ).fetchone()
    assert row["settled"] == 50 and row["reserved"] == 0
    assert (
        repo.connection.execute("SELECT model_returned FROM yy_model_calls").fetchone()[
            0
        ]
        == "mock-revision"
    )
    with pytest.raises(StoreError, match="IDEMPOTENCY_CONFLICT"):
        gateway.settle(attempt, usage={"total_tokens": 0})


def test_q26_unknown_retains_old_day_and_global_exposure(setup):
    repo, gateway, call, clock = setup
    gateway.max_pending_tokens = 100
    attempt = reserve(gateway, call)
    gateway.settle(attempt, usage=None)
    clock[0] += 2000
    gateway.configure_bucket(period="2026-11-07", category="total", limit=100)
    gateway.configure_bucket(period="2026-11-07", category="purpose:chat", limit=100)
    with pytest.raises(StoreError, match="BUDGET_DENIED"):
        reserve(gateway, call)
    old = repo.connection.execute(
        "SELECT reserved FROM yy_budget_buckets WHERE period_key='2026-11-06' AND category='total'"
    ).fetchone()[0]
    assert old == 80
    gateway.settle(attempt, usage={"total_tokens": 30})
    reserve(gateway, call)
    assert (
        repo.connection.execute(
            "SELECT settled FROM yy_budget_buckets WHERE period_key='2026-11-06' AND category='total'"
        ).fetchone()[0]
        == 30
    )


def test_caps_missing_bucket_and_storage_failure_fail_closed(setup):
    repo, gateway, call, _ = setup
    with pytest.raises(StoreError, match="OUTPUT_CAP_MISMATCH"):
        reserve(
            gateway,
            call,
            payload={
                "model": "mock-model",
                "max_tokens": 40,
                "extra_body": {"max_tokens": 1000},
            },
        )
    gateway.configure_bucket(period="2026-11-06", category="total", limit=0)
    with pytest.raises(StoreError, match="BUDGET_DENIED"):
        reserve(gateway, call)
    gateway.configure_bucket(period="2026-11-06", category="total", limit=None)
    repo.connection.execute("DROP TABLE yy_budget_buckets")
    with pytest.raises(sqlite3.Error):
        reserve(gateway, call)
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_call_attempts").fetchone()[0]
        == 0
    )


def test_full_payload_cannot_hide_large_tools_or_unverified_media(setup):
    _, gateway, call, _ = setup
    with pytest.raises(StoreError, match="PROFILE_LIMIT"):
        reserve(
            gateway,
            call,
            input_est=1,
            payload={
                "model": "mock-model",
                "max_tokens": 40,
                "tools": [{"description": "x" * 5000}],
            },
        )
    with pytest.raises(StoreError, match="CAPABILITY_UNAVAILABLE"):
        reserve(
            gateway,
            call,
            payload={
                "model": "mock-model",
                "max_tokens": 40,
                "messages": [
                    {
                        "content": [
                            {"type": "image_url", "image_url": {"url": "fixture:only"}}
                        ]
                    }
                ],
            },
        )


def test_q25_each_transport_attempt_charged_and_limit_blocks_network(setup):
    repo, gateway, call, _ = setup
    gateway.configure_bucket(period="2026-11-06", category="total", limit=1000)
    gateway.configure_bucket(period="2026-11-06", category="purpose:chat", limit=1000)
    session = AttemptSession(
        gateway,
        call_id=call,
        input_est=40,
        output_cap=40,
        max_attempts=2,
        deadline=NOW + 10000,
    )
    network = []

    async def failing():
        network.append(1)
        raise ConnectionError("synthetic transport loss")

    async def run():
        for _ in range(2):
            with pytest.raises(ConnectionError):
                await session.request(
                    "provider", failing, {"model": "mock-model", "max_tokens": 40}
                )
        with pytest.raises(StoreError, match="ATTEMPT_LIMIT"):
            await session.request(
                "provider", failing, {"model": "mock-model", "max_tokens": 40}
            )

    asyncio.run(run())
    assert len(network) == 2
    assert [
        r[0] for r in repo.connection.execute("SELECT state FROM yy_call_attempts")
    ] == ["unknown", "unknown"]


@pytest.mark.parametrize(
    "has_usage,early_close", [(True, False), (False, False), (True, True)]
)
def test_stream_usage_missing_and_consumer_cancellation(setup, has_usage, early_close):
    repo, gateway, call, _ = setup
    session = AttemptSession(
        gateway,
        call_id=call,
        input_est=40,
        output_cap=40,
        max_attempts=1,
        deadline=NOW + 10000,
    )
    closed = []

    class Stream:
        def __init__(self):
            self.chunks = iter(
                [
                    SimpleNamespace(usage=None, model="mock-revision"),
                    SimpleNamespace(
                        usage={"total_tokens": 20} if has_usage else None,
                        model="mock-revision",
                    ),
                ]
            )

        def __aiter__(self):
            return self

        async def __anext__(self):
            try:
                return next(self.chunks)
            except StopIteration:
                raise StopAsyncIteration

        async def close(self):
            closed.append(1)

    async def factory():
        return Stream()

    async def run():
        stream = await session.request(
            "provider",
            factory,
            {"model": "mock-model", "max_tokens": 40, "stream": True},
        )
        if early_close:
            await stream.__anext__()
            await stream.aclose()
        else:
            async for _ in stream:
                pass

    asyncio.run(run())
    assert closed == [1]
    state = repo.connection.execute("SELECT state FROM yy_call_attempts").fetchone()[0]
    assert state == ("settled" if has_usage and not early_close else "unknown")


def test_development_framework_observer_is_opt_in_and_context_local(setup):
    _, gateway, call, _ = setup
    workspace = Path(__file__).resolve().parents[4]
    path = (
        workspace / "AstrBot/AstrBot/astrbot/core/provider/sources/attempt_context.py"
    )
    spec = importlib.util.spec_from_file_location("attempt_boundary_test", path)
    boundary = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(boundary)
    session = AttemptSession(
        gateway,
        call_id=call,
        input_est=40,
        output_cap=40,
        max_attempts=1,
        deadline=NOW + 10000,
    )

    async def factory():
        return SimpleNamespace(usage={"total_tokens": 20}, model="mock-revision")

    async def run():
        token = boundary.attempt_observer.set(session)
        try:
            result = await boundary.observed_request(
                "provider", factory, {"model": "mock-model", "max_tokens": 40}
            )
            assert result.model == "mock-revision"
        finally:
            boundary.attempt_observer.reset(token)
        assert boundary.attempt_observer.get() is None
        assert (
            await boundary.observed_request("unmanaged", factory, {})
        ).model == "mock-revision"

    asyncio.run(run())


@pytest.mark.parametrize("streaming", [False, True])
def test_actual_query_payload_overrides_and_error_recovery(setup, streaming):
    repo, gateway, call, _ = setup
    source = (
        Path(__file__).resolve().parents[4]
        / "AstrBot/AstrBot/astrbot/core/provider/sources"
    )
    spec = importlib.util.spec_from_file_location(
        "boundary_payload_test", source / "attempt_context.py"
    )
    boundary = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(boundary)
    tree = ast.parse((source / "openai_source.py").read_text(encoding="utf-8"))
    functions = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef)
        and node.name in {"_query", "_query_stream", "_handle_api_error"}
    ]
    cls = ast.ClassDef(
        name="Subject", bases=[], keywords=[], body=functions, decorator_list=[]
    )
    module = ast.fix_missing_locations(ast.Module(body=[cls], type_ignores=[]))

    class Completion:
        usage = {"total_tokens": 20}
        model = "mock-revision"

    class State:
        def handle_chunk(self, _):
            pass

        def get_final_completion(self):
            return Completion()

    class Response:
        def __init__(self, *args, **kwargs):
            pass

    async def retry(_, factory, **kwargs):
        return await factory()

    env = {
        "observed_request": boundary.observed_request,
        "attempt_observer": boundary.attempt_observer,
        "retry_provider_request": retry,
        "build_conversation_headers": lambda _: {},
        "ChatCompletion": Completion,
        "logger": logging.getLogger("test"),
        "LLMResponse": Response,
        "ChatCompletionStreamState": State,
    }
    exec(
        compile(
            module,
            str(source / "openai_source.py"),
            "exec",
            flags=__import__("__future__").annotations.compiler_flag,
        ),
        env,
    )
    subject = env["Subject"]()
    requests = []

    async def chunks():
        yield SimpleNamespace(
            choices=[], usage={"total_tokens": 20}, model="mock-revision", id="chunk"
        )

    async def create(**kwargs):
        requests.append(kwargs)
        return chunks() if kwargs["stream"] else Completion()

    async def parse(completion, _):
        return completion

    subject.client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=create))
    )
    subject.default_params = {"model", "messages", "max_tokens"}
    subject.provider_config = {
        "id": "provider",
        "custom_extra_body": {"thinking": {"type": "enabled"}},
    }
    subject._apply_provider_specific_request_overrides = lambda *args: None
    subject._sanitize_assistant_messages = lambda *args: None
    subject._parse_openai_completion = parse
    subject._extract_reasoning_content = lambda _: None
    subject._extract_usage = lambda usage: usage
    session = AttemptSession(
        gateway,
        call_id=call,
        input_est=40,
        output_cap=40,
        max_attempts=1,
        deadline=NOW + 10000,
    )

    async def run():
        token = boundary.attempt_observer.set(session)
        try:
            payload = {
                "model": "mock-model",
                "max_tokens": 40,
                "messages": [],
                "thinking": {"type": "disabled"},
            }
            if streaming:
                async for _ in subject._query_stream(payload, None):
                    pass
            else:
                await subject._query(payload, None)
            with pytest.raises(StoreError, match="BUDGET_DENIED"):
                await subject._handle_api_error(
                    StoreError("BUDGET_DENIED"), {}, [], None, "never-used", [], 0, 10
                )
        finally:
            boundary.attempt_observer.reset(token)

    asyncio.run(run())
    assert len(requests) == 1
    assert requests[0]["extra_body"]["thinking"] == {"type": "disabled"}
    assert requests[0]["max_tokens"] == 40
    assert (
        repo.connection.execute("SELECT state FROM yy_call_attempts").fetchone()[0]
        == "settled"
    )
