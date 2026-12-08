"""Execute legacy isolation paths with synthetic SQLite and framework doubles."""

import ast
import asyncio
import importlib.util
import json
import logging
import random
import sqlite3
import sys
import time
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

LEGACY_SOURCE = Path(__file__).resolve().parents[2] / "90_历史归档/20261204_旧盈盈插件"
MEMORY = LEGACY_SOURCE / "astrbot_plugin_memory_core"
GROUP = LEGACY_SOURCE / "astrbot_plugin_yingying_group"


def methods(path, names, namespace):
    """Load actual methods without importing or starting the framework.

    Args:
        path: Source file.
        names: Methods under test.
        namespace: Explicit dependencies and mock framework services.

    Returns:
        Class containing the unchanged production method bodies.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"))
    selected = []
    for node in ast.walk(tree):
        if (
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name in names
        ):
            node.decorator_list = []
            selected.append(node)
    assert len(selected) == len(names)
    cls = ast.ClassDef(
        name="Subject", bases=[], keywords=[], body=selected, decorator_list=[]
    )
    module = ast.fix_missing_locations(ast.Module(body=[cls], type_ignores=[]))
    exec(
        compile(
            module,
            str(path),
            "exec",
            flags=__import__("__future__").annotations.compiler_flag,
        ),
        namespace,
    )
    return namespace["Subject"]


@pytest.fixture
def legacy(monkeypatch):
    package = types.ModuleType("isolation_legacy")
    package.__path__ = [str(MEMORY)]
    monkeypatch.setitem(sys.modules, package.__name__, package)
    api = types.ModuleType("astrbot.api")
    api.logger = logging.getLogger("test")
    monkeypatch.setitem(sys.modules, "astrbot.api", api)
    llm = types.ModuleType("isolation_legacy.llm")
    monkeypatch.setitem(sys.modules, llm.__name__, llm)
    modules = {}
    for name in ("db", "textutil", "retrieve", "export"):
        spec = importlib.util.spec_from_file_location(
            f"isolation_legacy.{name}", MEMORY / f"{name}.py"
        )
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, spec.name, module)
        spec.loader.exec_module(module)
        modules[name] = module
    connection = sqlite3.connect(":memory:")
    connection.row_factory = sqlite3.Row
    connection.executescript(modules["db"]._SCHEMA)
    db = SimpleNamespace(
        all=lambda sql, params=(): connection.execute(sql, params).fetchall(),
        one=lambda sql, params=(): connection.execute(sql, params).fetchone(),
        fts_ok=False,
    )
    yield modules, db, connection
    connection.close()


def test_q03_q04_recall_never_reranks_or_traces_other_scope(legacy, monkeypatch):
    modules, db, conn = legacy
    now = time.time()
    for n, session, text in (
        (1, "qq:GroupMessage:A", "PRIVATE_A_CANARY"),
        (2, "qq:GroupMessage:B", "VISIBLE_B"),
        (3, "qq:FriendMessage:P", "PRIVATE_P_CANARY"),
    ):
        conn.execute(
            "INSERT INTO raw_messages(id,ts,session,message_id,text) VALUES(?,?,?,?,?)",
            (n, now, session, str(n), text),
        )
        conn.execute(
            "INSERT INTO events(id,ts,session,text,kind,status,accepted,evidence) VALUES(?,?,?,?, 'chat','open',1,'[]')",
            (n, now, session, text),
        )
    for n, roots, text in (
        (1, [1], "PRIVATE_A_CANARY"),
        (2, [2], "VISIBLE_B"),
        (3, [1, 2], "MIXED_CANARY"),
        (4, [999], "ORPHAN_CANARY"),
    ):
        refs = json.dumps([{"kind": "raw", "id": root} for root in roots])
        conn.execute(
            "INSERT INTO facts(id,subject,aspect,value,evidence,accepted,updated_at) VALUES(?, 'person:test',?,?,?,1,?)",
            (n, f"food-{n}", text, refs, now),
        )
    recall = modules["retrieve"]
    candidates = [("event", n) for n in (1, 2, 3)] + [("fact", n) for n in (1, 2, 3, 4)]
    monkeypatch.setattr(recall, "_like_candidates", lambda *args: candidates)
    monkeypatch.setattr(recall, "_evidence_score", lambda *args, **kwargs: 10)
    seen = []
    original = recall._rerank

    def capture(rerank, query, events, facts):
        seen.extend(events + facts)
        return original(rerank, query, events, facts)

    monkeypatch.setattr(recall, "_rerank", capture)
    result = recall.recall(
        db, query="还记得我的忌口吗", session="qq:GroupMessage:B", now=now
    )
    rendered = recall.render(db, result, header="memories")
    serialized = json.dumps([seen, result, rendered])
    assert "VISIBLE_B" in serialized
    for secret in (
        "PRIVATE_A_CANARY",
        "PRIVATE_P_CANARY",
        "MIXED_CANARY",
        "ORPHAN_CANARY",
    ):
        assert secret not in serialized
    assert result["trace"]["candidates"] == [["event", 2], ["fact", 2]]
    assert recall.recall(db, query="还记得我的忌口吗", session="")["facts"] == []


def test_old_disk_projections_cannot_reach_heartbeat_prompts(tmp_path):
    for name in (
        "self.md",
        "intentions.json",
        "opinions.json",
        "mood.json",
        "heartbeat.md",
        "heartbeat-B.md",
    ):
        (tmp_path / name).write_text("PRIVATE_DISK_CANARY", encoding="utf-8")
    names = {
        "_mind_self",
        "_mind_intents",
        "_mind_opinions",
        "_mind_mood",
        "_mind_heartbeat",
        "_heartbeat_system_prompt",
        "_heartbeat_user_prompt",
    }
    subject = methods(
        GROUP / "main.py",
        names,
        {
            "time": time,
            "random": random,
            "heartbeat_mod": SimpleNamespace(
                _ANGLE_RULES="angle", _JUDGE_BLOCK="judge", _OPEN_STYLES=["style"]
            ),
        },
    )()
    subject._day_dir = lambda: tmp_path
    subject._cfg_bool = lambda *args: True
    subject._probability = lambda *args: 0
    subject._persona_full = lambda: "stable persona"
    subject._cfg_str = lambda *args: ""
    assert subject._mind_intents() == []
    assert subject._mind_heartbeat(group_id="B") == ""
    assert "PRIVATE" not in subject._heartbeat_user_prompt(
        "B context", time.time(), group_id="B"
    )
    assert "PRIVATE" not in subject._heartbeat_system_prompt()


def test_final_request_excludes_global_projections():
    class TextPart:
        def __init__(self, text):
            self.text = text

        def mark_as_temp(self):
            return self

    subject = methods(
        MEMORY / "main.py",
        {"inject", "_inject_selfdoc", "_lessons_block"},
        {
            "TextPart": TextPart,
            "summary_mod": SimpleNamespace(render=lambda *a, **k: "B summary"),
            "logger": logging.getLogger("test"),
        },
    )()
    subject.db = object()
    subject._cfg_bool = lambda *args: True
    subject._cfg_int = lambda *args: 160
    subject._recent_actions_block = lambda **kwargs: "B action"

    async def recall(_):
        return "B memory"

    subject._recall_block = recall
    req = SimpleNamespace(system_prompt="stable persona", extra_user_content_parts=[])
    subject._inject_selfdoc(req)
    asyncio.run(
        subject.inject(SimpleNamespace(unified_msg_origin="qq:GroupMessage:B"), req)
    )
    assert req.system_prompt == "stable persona"
    assert req.extra_user_content_parts[0].text == "B action\nB memory\nB summary"
    assert subject._lessons_block() == ""


def test_exports_clear_global_interface_and_unscoped_heartbeat(legacy, tmp_path):
    modules, db, conn = legacy
    conn.execute(
        "INSERT INTO selfdoc(id,text,revision,updated_at) VALUES(1,'PRIVATE_CANARY',1,1)"
    )
    modules["export"].write_all(db, tmp_path)
    assert (tmp_path / "self.md").read_text(encoding="utf-8") == ""
    assert json.loads((tmp_path / "intentions.json").read_text()) == {"items": []}
    assert modules["export"].heartbeat_block(db) == ""
