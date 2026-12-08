"""Group-scoped comprehension glossary and curated short phrases preserving default persona."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any
from uuid import uuid4

from .contracts import ScopeKey, StrictContract
from .store import Repository, StoreError

DEFAULT_GROUP_EXPRESSION_MAX_PHRASES = 3
DEFAULT_REMINDER_DRAFT_TTL_MS = 600_000

_PROFANITY_PATTERNS = (
    "傻逼",
    "煞笔",
    "草泥马",
    "操你妈",
    "他妈的",
    "妈的",
    "去死",
    "脑残",
    "智障",
    "废物",
    "sb",
    "cnm",
    "nmsl",
    "nmd",
    "fuck",
    "bitch",
    "shit",
    "asshole",
)
_NICKNAME_MARKER_RE = re.compile(r"绰号|外号|花名|私下叫|专门叫|专称")
_QUOTED_SLANG_RE = re.compile(r"[「“\"]([^」”\"\n]{2,14})[」”\"]")
_SHORT_PHRASE_RE = re.compile(r"[\u4e00-\u9fff]{2,8}")
_STOP_PHRASES = frozenset(
    {"我们", "你们", "他们", "什么", "这个", "那个", "这样", "那样", "可以", "不是", "没有", "就是", "哈哈哈", "哈哈哈哈"}
)


def extract_group_expression_candidates(
    messages: list[dict] | tuple[dict, ...],
    *,
    min_occurrences: int = 2,
    max_candidates: int = 6,
) -> list[dict[str, Any]]:
    """Extract safe recurring local slang/phrase candidates from active group messages."""
    term_stats: dict[str, dict[str, Any]] = {}
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        text = str(msg.get("text") or "").strip()
        ev_id = msg.get("evidence_id")
        if not text:
            continue
        found: set[tuple[str, str]] = set()
        for match in _QUOTED_SLANG_RE.finditer(text):
            found.add(("glossary", match.group(1).strip()))
        for match in _SHORT_PHRASE_RE.finditer(text):
            tok = match.group(0).strip()
            if tok not in _STOP_PHRASES and len(set(tok)) > 1:
                found.add(("phrase", tok))
        for kind, term in found:
            bucket = term_stats.setdefault(
                f"{kind}:{term}",
                {
                    "kind": kind,
                    "term": term,
                    "count": 0,
                    "source_evidence_id": ev_id,
                    "snippet": text[:120],
                },
            )
            bucket["count"] += 1
            if ev_id:
                bucket["source_evidence_id"] = ev_id
                bucket["snippet"] = text[:120]

    candidates: list[dict[str, Any]] = []
    ordered = sorted(
        term_stats.values(),
        key=lambda item: (-item["count"], item["kind"], item["term"]),
    )
    for entry in ordered:
        if entry["count"] < min_occurrences:
            continue
        meaning = f"群内高频用法参考（例：{entry['snippet'][:60]}）"
        try:
            clean_term, clean_meaning, clean_scene = validate_group_expression_content(
                kind=entry["kind"],
                term=entry["term"],
                meaning=meaning,
                scene="group_chat",
                is_personal_nickname=False,
            )
        except StoreError:
            continue
        candidates.append(
            {
                "kind": entry["kind"],
                "term": clean_term,
                "meaning": clean_meaning,
                "scene": clean_scene,
                "sample_count": entry["count"],
                "source_evidence_id": entry["source_evidence_id"],
            }
        )
        if len(candidates) >= max_candidates:
            break
    return candidates


class GroupExpressionItem(StrictContract):
    """Validated group glossary entry or curated phrase."""

    id: str
    scope: str
    kind: str
    term: str
    meaning: str
    scene: str
    source_evidence_id: str | None = None
    status: str
    curated_by: str
    revision: int
    created_at: int
    updated_at: int


def validate_group_expression_content(
    *,
    kind: str,
    term: str,
    meaning: str,
    scene: str = "general",
    is_personal_nickname: bool = False,
) -> tuple[str, str, str]:
    """Validate kind, safety rules (no profanity or personal nicknames), and bounds."""
    if kind not in ("glossary", "phrase"):
        raise StoreError("INVALID_INPUT")
    if not isinstance(term, str) or not isinstance(meaning, str) or not isinstance(scene, str):
        raise StoreError("INVALID_INPUT")
    clean_term = term.strip()
    clean_meaning = meaning.strip()
    clean_scene = (scene or "general").strip()
    combined_lower = f"{clean_term} {clean_meaning} {clean_scene}".lower()
    if any(bad in combined_lower for bad in _PROFANITY_PATTERNS):
        raise StoreError("GROUP_EXPRESSION_PROFANITY_DENIED")
    if (
        is_personal_nickname
        or "@" in clean_term
        or "@" in clean_meaning
        or _NICKNAME_MARKER_RE.search(f"{clean_term} {clean_meaning}")
    ):
        raise StoreError("GROUP_EXPRESSION_NICKNAME_DENIED")
    max_term_len = 24 if kind == "phrase" else 40
    if (
        not clean_term
        or len(clean_term) > max_term_len
        or not clean_meaning
        or len(clean_meaning) > 160
        or not clean_scene
        or len(clean_scene) > 48
    ):
        raise StoreError("INVALID_INPUT")
    return clean_term, clean_meaning, clean_scene


class GroupExpressions:
    """Manage strictly group-scoped comprehension glossary and curated short phrases."""

    def __init__(self, repository: Repository, clock: Callable[[], int]):
        self.repository = repository
        self.clock = clock

    @staticmethod
    def _has_table(conn) -> bool:
        return bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_group_expressions'"
            ).fetchone()
        )

    @staticmethod
    def _has_candidate_table(conn) -> bool:
        return bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_group_expression_candidates'"
            ).fetchone()
        )

    def upsert(
        self,
        *,
        scope: str,
        kind: str,
        term: str,
        meaning: str,
        scene: str = "general",
        source_evidence_id: str | None = None,
        curated_by: str = "admin",
        is_personal_nickname: bool = False,
        expression_id: str | None = None,
        expected_revision: int | None = None,
        verification_ref: str | None = None,
    ) -> dict[str, Any]:
        """Insert or update one curated group glossary entry or short phrase."""
        self.repository.require_ready()
        parsed = ScopeKey.parse(scope)
        if parsed.conversation_type != "group":
            raise StoreError("INVALID_INPUT")
        clean_term, clean_meaning, clean_scene = validate_group_expression_content(
            kind=kind,
            term=term,
            meaning=meaning,
            scene=scene,
            is_personal_nickname=is_personal_nickname,
        )
        curator = str(curated_by or "admin").strip() or "admin"
        now = self.clock()
        with self.repository.transaction() as conn:
            if not self._has_table(conn):
                raise StoreError("SCHEMA_NOT_READY")
            if source_evidence_id is not None:
                ev = conn.execute(
                    "SELECT status, ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                    (source_evidence_id, scope),
                ).fetchone()
                cutoff = conn.execute(
                    "SELECT COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)"
                ).fetchone()[0]
                if ev is None or ev["status"] != "active" or ev["ingest_seq"] <= cutoff:
                    raise StoreError("SOURCE_NOT_ACTIVE")
            if expression_id is not None:
                existing = conn.execute(
                    "SELECT * FROM yy_group_expressions WHERE id=? AND scope=?",
                    (expression_id, scope),
                ).fetchone()
                if existing is not None:
                    if (
                        expected_revision is not None
                        and existing["revision"] != expected_revision
                    ):
                        raise StoreError("REVISION_CONFLICT")
                    new_rev = existing["revision"] + 1
                    conn.execute(
                        "UPDATE yy_group_expressions SET kind=?,term=?,meaning=?,scene=?,"
                        "source_evidence_id=?,status='active',curated_by=?,revision=?,updated_at=? "
                        "WHERE id=? AND scope=?",
                        (
                            kind,
                            clean_term,
                            clean_meaning,
                            clean_scene,
                            source_evidence_id,
                            curator,
                            new_rev,
                            now,
                            expression_id,
                            scope,
                        ),
                    )
                    target_id = expression_id
                    old_state = existing["status"]
                else:
                    target_id = expression_id
                    new_rev = 1
                    old_state = None
                    conn.execute(
                        "INSERT INTO yy_group_expressions VALUES(?,?,?,?,?, ?,?,'active',?,1,?,?)",
                        (
                            target_id,
                            scope,
                            kind,
                            clean_term,
                            clean_meaning,
                            clean_scene,
                            source_evidence_id,
                            curator,
                            now,
                            now,
                        ),
                    )
            else:
                target_id = str(uuid4())
                new_rev = 1
                old_state = None
                conn.execute(
                    "INSERT INTO yy_group_expressions VALUES(?,?,?,?,?, ?,?,'active',?,1,?,?)",
                    (
                        target_id,
                        scope,
                        kind,
                        clean_term,
                        clean_meaning,
                        clean_scene,
                        source_evidence_id,
                        curator,
                        now,
                        now,
                    ),
                )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"group-expr-save:{target_id}:r{new_rev}",
                    "group_expression",
                    target_id,
                    old_state,
                    "active",
                    "GROUP_EXPRESSION_SAVED",
                    curator,
                    now,
                    verification_ref or f"{scope}:{kind}:{clean_term}",
                ),
            )
            row = conn.execute(
                "SELECT * FROM yy_group_expressions WHERE id=?", (target_id,)
            ).fetchone()
        return dict(row)

    def revoke(
        self,
        *,
        scope: str,
        expression_id: str,
        expected_revision: int | None = None,
        operator: str = "dashboard",
        verification_ref: str = "",
    ) -> dict[str, Any]:
        """Revoke one group expression immediately without affecting other scopes."""
        self.repository.require_ready()
        ScopeKey.parse(scope)
        now = self.clock()
        with self.repository.transaction() as conn:
            if not self._has_table(conn):
                raise StoreError("SCHEMA_NOT_READY")
            row = conn.execute(
                "SELECT * FROM yy_group_expressions WHERE id=? AND scope=?",
                (expression_id, scope),
            ).fetchone()
            if row is None:
                raise StoreError("GROUP_EXPRESSION_NOT_FOUND")
            if expected_revision is not None and row["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            new_rev = row["revision"] + 1
            conn.execute(
                "UPDATE yy_group_expressions SET status='revoked',revision=?,updated_at=? WHERE id=? AND scope=?",
                (new_rev, now, expression_id, scope),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"group-expr-revoke:{expression_id}:r{new_rev}",
                    "group_expression",
                    expression_id,
                    row["status"],
                    "revoked",
                    "GROUP_EXPRESSION_REVOKED",
                    operator,
                    now,
                    verification_ref or scope,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM yy_group_expressions WHERE id=?", (expression_id,)
            ).fetchone()
        return dict(updated)

    def list_active(self, scope: str, *, limit: int = 20) -> list[dict[str, Any]]:
        """List strictly same-scope active expressions whose source evidence remains valid."""
        conn = self.repository.connection
        if not self._has_table(conn):
            return []
        rows = conn.execute(
            "SELECT g.* FROM yy_group_expressions g "
            "WHERE g.scope=? AND g.status='active' "
            "AND (g.source_evidence_id IS NULL OR EXISTS("
            "SELECT 1 FROM yy_evidence e WHERE e.id=g.source_evidence_id AND e.scope=g.scope "
            "AND e.status='active' "
            "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)"
            ")) ORDER BY CASE g.kind WHEN 'glossary' THEN 0 ELSE 1 END, g.updated_at DESC, g.id LIMIT ?",
            (scope, limit),
        ).fetchall()
        return [dict(row) for row in rows]

    def build_prompt_block(self, scope: str, *, max_phrases: int = 3) -> str:
        """Render non-intrusive per-group glossary and phrase guidance keeping Yingying's persona."""
        rows = self.list_active(scope, limit=24)
        if not rows:
            return ""
        glossary = [row for row in rows if row["kind"] == "glossary"][:10]
        phrases = (
            [row for row in rows if row["kind"] == "phrase"][:max_phrases]
            if max_phrases > 0
            else []
        )
        if not glossary and not phrases:
            return ""
        lines = [
            "[当前群表达参考（仅限本群理解与少量辅助；须始终保持盈盈自己原本的人设与自然口吻，不覆盖默认人格、不在不同群混用，避免生硬或突兀）]"
        ]
        if glossary:
            lines.append("本群词义帮助理解（按需理解群友用语，不强行模仿）：")
            for item in glossary:
                lines.append(
                    f"- 「{item['term']}」在本群指：{item['meaning']}（场景：{item['scene']}）"
                )
        if phrases:
            lines.append("本群精选短句参考（仅在语境非常贴合时偶尔点缀使用）：")
            for item in phrases:
                lines.append(
                    f"- 「{item['term']}」—— {item['meaning']}（适用：{item['scene']}）"
                )
        return "\n".join(lines)

    def record_candidates(
        self, scope: str, candidates: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Persist extracted candidates into the strictly scoped pending_review pool."""
        self.repository.require_ready()
        parsed = ScopeKey.parse(scope)
        if parsed.conversation_type != "group" or not candidates:
            return []
        now = self.clock()
        saved: list[dict[str, Any]] = []
        with self.repository.transaction() as conn:
            if not self._has_candidate_table(conn) or not self._has_table(conn):
                return []
            cutoff = conn.execute(
                "SELECT COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)"
            ).fetchone()[0]
            for item in candidates:
                kind = item.get("kind")
                term = item.get("term")
                meaning = item.get("meaning")
                scene = item.get("scene", "group_chat")
                ev_id = item.get("source_evidence_id")
                count = max(1, int(item.get("sample_count", 1)))
                try:
                    clean_term, clean_meaning, clean_scene = (
                        validate_group_expression_content(
                            kind=kind,
                            term=term,
                            meaning=meaning,
                            scene=scene,
                            is_personal_nickname=False,
                        )
                    )
                except StoreError:
                    continue
                if ev_id is not None:
                    ev = conn.execute(
                        "SELECT status, ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                        (ev_id, scope),
                    ).fetchone()
                    if ev is None or ev["status"] != "active" or ev["ingest_seq"] <= cutoff:
                        continue
                if conn.execute(
                    "SELECT 1 FROM yy_group_expressions WHERE scope=? AND kind=? AND term=? AND status='active'",
                    (scope, kind, clean_term),
                ).fetchone():
                    continue
                existing = conn.execute(
                    "SELECT * FROM yy_group_expression_candidates WHERE scope=? AND kind=? AND term=?",
                    (scope, kind, clean_term),
                ).fetchone()
                if existing is not None:
                    if existing["status"] in ("rejected", "approved"):
                        continue
                    new_rev = existing["revision"] + 1
                    conn.execute(
                        "UPDATE yy_group_expression_candidates SET meaning=?, scene=?, "
                        "source_evidence_id=?, sample_count=sample_count+?, status='pending_review', "
                        "revision=?, updated_at=? WHERE id=?",
                        (
                            clean_meaning,
                            clean_scene,
                            ev_id,
                            count,
                            new_rev,
                            now,
                            existing["id"],
                        ),
                    )
                    cid = existing["id"]
                else:
                    cid = str(uuid4())
                    conn.execute(
                        "INSERT INTO yy_group_expression_candidates VALUES(?,?,?,?,?,?,?,?,'pending_review',NULL,1,?,?)",
                        (
                            cid,
                            scope,
                            kind,
                            clean_term,
                            clean_meaning,
                            clean_scene,
                            ev_id,
                            count,
                            now,
                            now,
                        ),
                    )
                row = conn.execute(
                    "SELECT * FROM yy_group_expression_candidates WHERE id=?", (cid,)
                ).fetchone()
                if row is not None:
                    saved.append(dict(row))
        return saved

    def list_candidates(
        self,
        scope: str | None = None,
        *,
        status: str = "pending_review",
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        """List strictly active-source expression candidates."""
        conn = self.repository.connection
        if not self._has_candidate_table(conn):
            return []
        scope_sql = "AND c.scope=? " if scope is not None else ""
        active_evidence_sql = (
            "AND (c.source_evidence_id IS NULL OR EXISTS("
            "SELECT 1 FROM yy_evidence e WHERE e.id=c.source_evidence_id AND e.scope=c.scope "
            "AND e.status='active' "
            "AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0))) "
            if status == "pending_review"
            else ""
        )
        params: list[Any] = [status]
        if scope is not None:
            params.append(scope)
        params.append(limit)
        rows = conn.execute(
            "SELECT c.* FROM yy_group_expression_candidates c "
            f"WHERE c.status=? {scope_sql}"
            f"{active_evidence_sql}"
            "ORDER BY c.sample_count DESC, c.updated_at DESC, c.id LIMIT ?",
            tuple(params),
        ).fetchall()
        return [dict(r) for r in rows]

    def approve_candidate(
        self,
        *,
        scope: str,
        candidate_id: str,
        expected_revision: int | None = None,
        operator: str = "dashboard",
        verification_ref: str = "",
        meaning: str | None = None,
        scene: str | None = None,
    ) -> dict[str, Any]:
        """Approve one candidate into active yy_group_expressions inside a single transaction."""
        self.repository.require_ready()
        ScopeKey.parse(scope)
        now = self.clock()
        curator = str(operator or "dashboard").strip() or "dashboard"
        with self.repository.transaction() as conn:
            if not self._has_candidate_table(conn) or not self._has_table(conn):
                raise StoreError("SCHEMA_NOT_READY")
            cand = conn.execute(
                "SELECT * FROM yy_group_expression_candidates WHERE id=? AND scope=?",
                (candidate_id, scope),
            ).fetchone()
            if cand is None or cand["status"] != "pending_review":
                raise StoreError("GROUP_EXPRESSION_CANDIDATE_NOT_FOUND")
            if expected_revision is not None and cand["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            clean_term, clean_meaning, clean_scene = validate_group_expression_content(
                kind=cand["kind"],
                term=cand["term"],
                meaning=meaning if meaning is not None else cand["meaning"],
                scene=scene if scene is not None else cand["scene"],
                is_personal_nickname=False,
            )
            ev_id = cand["source_evidence_id"]
            if ev_id is not None:
                cutoff = conn.execute(
                    "SELECT COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)"
                ).fetchone()[0]
                ev = conn.execute(
                    "SELECT status, ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                    (ev_id, scope),
                ).fetchone()
                if ev is None or ev["status"] != "active" or ev["ingest_seq"] <= cutoff:
                    raise StoreError("SOURCE_NOT_ACTIVE")
            expr_id = str(uuid4())
            conn.execute(
                "INSERT INTO yy_group_expressions VALUES(?,?,?,?,?, ?,?,'active',?,1,?,?)",
                (
                    expr_id,
                    scope,
                    cand["kind"],
                    clean_term,
                    clean_meaning,
                    clean_scene,
                    ev_id,
                    curator,
                    now,
                    now,
                ),
            )
            cand_rev = cand["revision"] + 1
            conn.execute(
                "UPDATE yy_group_expression_candidates SET status='approved', "
                "approved_expression_id=?, revision=?, updated_at=? WHERE id=? AND scope=?",
                (expr_id, cand_rev, now, candidate_id, scope),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"group-expr-cand-approve:{candidate_id}:r{cand_rev}",
                    "group_expression_candidate",
                    candidate_id,
                    "pending_review",
                    "approved",
                    "GROUP_EXPRESSION_CANDIDATE_APPROVED",
                    curator,
                    now,
                    verification_ref or f"{scope}:{clean_term}",
                ),
            )
            return {
                "candidate_id": candidate_id,
                "candidate_revision": cand_rev,
                "status": "approved",
                "expression": dict(
                    conn.execute(
                        "SELECT * FROM yy_group_expressions WHERE id=?", (expr_id,)
                    ).fetchone()
                ),
            }

    def reject_candidate(
        self,
        *,
        scope: str,
        candidate_id: str,
        expected_revision: int | None = None,
        operator: str = "dashboard",
        verification_ref: str = "",
    ) -> dict[str, Any]:
        """Reject one group expression candidate so auto extraction does not re-queue it."""
        self.repository.require_ready()
        ScopeKey.parse(scope)
        now = self.clock()
        curator = str(operator or "dashboard").strip() or "dashboard"
        with self.repository.transaction() as conn:
            if not self._has_candidate_table(conn):
                raise StoreError("SCHEMA_NOT_READY")
            cand = conn.execute(
                "SELECT * FROM yy_group_expression_candidates WHERE id=? AND scope=?",
                (candidate_id, scope),
            ).fetchone()
            if cand is None:
                raise StoreError("GROUP_EXPRESSION_CANDIDATE_NOT_FOUND")
            if expected_revision is not None and cand["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            cand_rev = cand["revision"] + 1
            conn.execute(
                "UPDATE yy_group_expression_candidates SET status='rejected', revision=?, updated_at=? "
                "WHERE id=? AND scope=?",
                (cand_rev, now, candidate_id, scope),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"group-expr-cand-reject:{candidate_id}:r{cand_rev}",
                    "group_expression_candidate",
                    candidate_id,
                    cand["status"],
                    "rejected",
                    "GROUP_EXPRESSION_CANDIDATE_REJECTED",
                    curator,
                    now,
                    verification_ref or scope,
                ),
            )
            return dict(
                conn.execute(
                    "SELECT * FROM yy_group_expression_candidates WHERE id=?",
                    (candidate_id,),
                ).fetchone()
            )


def personalization_admin_metadata() -> dict[str, dict[str, Any]]:
    """Field metadata exposed to Yingying SettingsView for Batch 6 toggles."""
    return {
        "group_expression_enabled": {
            "key": "group_expression_enabled",
            "label": "同群词义与精选表达",
            "description": "按单个群隔离加载人工精选的同群词义理解与少量短句参考，保持盈盈默认人设；粗口与私人绰号禁止入库。",
            "type": "boolean",
            "default": False,
            "scope": "仅 mvp0-plugin-qq-v1 群聊",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后立刻退回原人设理解和回答，保留历史条目供查看",
        },
        "group_expression_max_phrases": {
            "key": "group_expression_max_phrases",
            "label": "同群精选短句上限",
            "description": "每次群聊组包最多注入的精选短句条数（0 表示仅注入词义理解、不参考短句）。",
            "type": "integer",
            "default": DEFAULT_GROUP_EXPRESSION_MAX_PHRASES,
            "min": 0,
            "max": 5,
            "unit": "条",
            "scope": "group_expression_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认 3 条或设为 0",
        },
        "reminder_confirm_card_enabled": {
            "key": "reminder_confirm_card_enabled",
            "label": "自然语言提醒确认卡",
            "description": "对自然语言提醒或相对日期请求生成待确认草稿卡（含北京时间、内容、会话），追问缺失时间并仅允许原请求人确认登记至现有 M5。",
            "type": "boolean",
            "default": False,
            "scope": "需同时开启 m5_enabled（mvp0-plugin-qq-v1）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后已有固定命令提醒与已登记提醒照常工作",
        },
        "reminder_draft_ttl_ms": {
            "key": "reminder_draft_ttl_ms",
            "label": "提醒草稿有效期（毫秒）",
            "description": "提醒确认卡在未确认前的有效时间窗口，超时自动作废避免误登记。",
            "type": "integer",
            "default": DEFAULT_REMINDER_DRAFT_TTL_MS,
            "min": 60_000,
            "max": 3_600_000,
            "unit": "ms",
            "scope": "reminder_confirm_card_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认 600000ms（10 分钟）",
        },
        "memory_management_view_enabled": {
            "key": "memory_management_view_enabled",
            "label": "人物与记忆管理扩展视图",
            "description": "在「盈盈身边人」视图提供六项结构化记忆展示、只读疑似重复预览以及带审计与撤销联动的手工纠正入口。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后退回原有账号关联人物与概览视图，保留已提交纠正记录",
        },
    }
