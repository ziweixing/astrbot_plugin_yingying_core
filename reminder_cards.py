"""Natural-language reminder confirmation cards delegating confirmed entries to M5."""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from .contracts import Actor, ScopeKey
from .reminders import TZ, Reminders, parse_time
from .store import Repository, StoreError

CONFIRM_DRAFT_RE = re.compile(r"^确认提醒(?:\s+([0-9a-f]{4,32}))?$", re.I)
CANCEL_DRAFT_RE = re.compile(r"^取消(?:提醒草稿|草稿)(?:\s+([0-9a-f]{4,32}))?$", re.I)
EDIT_DRAFT_RE = re.compile(r"^(?:修改草稿|编辑草稿)\s+([0-9a-f]{4,32})\s+(.+)$", re.I)

_DATE_OFFSETS = {
    "今天": 0,
    "今日": 0,
    "今晚": 0,
    "今早": 0,
    "明天": 1,
    "明日": 1,
    "明早": 1,
    "明晚": 1,
    "后天": 2,
    "后日": 2,
    "大后天": 3,
}
_CN_NUMS = {
    "零": 0,
    "〇": 0,
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
    "十": 10,
}
_REL_CN_RE = re.compile(
    r"(半|一|二|两|三|四|五|六|七|八|九|十|\d{1,4})\s*个?\s*(分钟|小时|天)后"
)
_DATE_PART_RE = re.compile(r"(大后天|今天|今日|今晚|今早|明天|明日|明早|明晚|后天|后日)")
_YMD_RE = re.compile(r"(\d{4})-(\d{1,2})-(\d{1,2})")
_MD_RE = re.compile(r"(\d{1,2})月(\d{1,2})[日号]")
_PERIOD_RE = re.compile(r"(凌晨|早上|早晨|今早|明早|上午|中午|下午|午后|傍晚|晚上|今晚|明晚|夜里)")
_CLOCK_RE = re.compile(
    r"(\d{1,2})[:：](\d{2})|(\d{1,2}|[零一二两三四五六七八九十]{1,3})\s*点\s*(半|整|(\d{1,2})分?)?"
)
_REMIND_INTENT_RE = re.compile(
    r"^(?:(?:在|等下|到)?(?P<prefix>.{0,28}?))?(?:麻烦|帮我|请)?(?:记得)?提醒我\s*(?P<tail>.*)$"
)


def _cn_int(token: str) -> int | None:
    if token.isdigit():
        return int(token)
    if token in _CN_NUMS:
        return _CN_NUMS[token]
    if "十" in token:
        parts = token.split("十")
        if len(parts) == 2:
            tens = 1 if parts[0] == "" else _CN_NUMS.get(parts[0])
            ones = 0 if parts[1] == "" else _CN_NUMS.get(parts[1])
            if tens is not None and ones is not None:
                return tens * 10 + ones
    return None


def _extract_nl_due(text: str, now_ms: int, *, context_text: str = "") -> tuple[int | None, bool, str]:
    """Parse relative dates/times in Asia/Shanghai; returns (due_ms, has_time_expr, matched_span)."""
    fixed = parse_time(text, now_ms)
    if fixed is not None:
        return fixed, True, text.strip()
    rel = _REL_CN_RE.search(text)
    if rel:
        unit = rel.group(2)
        amt_raw = rel.group(1)
        if amt_raw == "半" and unit == "小时":
            return now_ms + 30 * 60_000, True, rel.group(0)
        amt = _cn_int(amt_raw)
        if amt and amt >= 1:
            factor = {"分钟": 60_000, "小时": 3_600_000, "天": 86_400_000}[unit]
            return now_ms + amt * factor, True, rel.group(0)

    clock_match = _CLOCK_RE.search(text)
    if not clock_match:
        return None, False, ""

    base_dt = datetime.fromtimestamp(now_ms / 1000, TZ)
    date_match = _DATE_PART_RE.search(text) or _DATE_PART_RE.search(context_text)
    ymd_match = _YMD_RE.search(text) or _YMD_RE.search(context_text)
    md_match = _MD_RE.search(text) or _MD_RE.search(context_text)
    period_match = _PERIOD_RE.search(text) or _PERIOD_RE.search(context_text)

    if ymd_match:
        target_date = datetime(
            int(ymd_match.group(1)),
            int(ymd_match.group(2)),
            int(ymd_match.group(3)),
            tzinfo=TZ,
        ).date()
    elif md_match:
        target_date = base_dt.date().replace(
            month=int(md_match.group(1)), day=int(md_match.group(2))
        )
        if target_date < base_dt.date():
            target_date = target_date.replace(year=target_date.year + 1)
    elif date_match:
        offset = _DATE_OFFSETS[date_match.group(1)]
        target_date = (base_dt + timedelta(days=offset)).date()
    else:
        target_date = base_dt.date()

    if clock_match.group(1) is not None:
        hour = int(clock_match.group(1))
        minute = int(clock_match.group(2))
    else:
        hour = _cn_int(clock_match.group(3))
        if hour is None:
            return None, False, ""
        tail = clock_match.group(4)
        if tail == "半":
            minute = 30
        elif clock_match.group(5) is not None:
            minute = int(clock_match.group(5))
        else:
            minute = 0

    period = period_match.group(1) if period_match else ""
    if period in ("下午", "午后", "傍晚", "晚上", "今晚", "明晚", "夜里") and 1 <= hour <= 11:
        hour += 12
    elif period == "中午" and 1 <= hour <= 5:
        hour += 12
    elif period in ("凌晨", "早上", "早晨", "今早", "明早", "上午") and hour == 12:
        hour = 0

    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None, True, clock_match.group(0)
    try:
        candidate = datetime(
            target_date.year, target_date.month, target_date.day, hour, minute, tzinfo=TZ
        )
    except ValueError:
        return None, True, clock_match.group(0)
    due_ms = int(candidate.timestamp() * 1000)
    if due_ms <= now_ms:
        return None, True, clock_match.group(0)
    span_bits = [
        m.group(0)
        for m in (ymd_match, md_match, date_match, period_match, clock_match)
        if m is not None and m.group(0) in text
    ]
    return due_ms, True, "".join(span_bits) or clock_match.group(0)


def _strip_time_and_filler(body: str) -> str:
    cleaned = body.strip()
    cleaned = _YMD_RE.sub("", cleaned)
    cleaned = _MD_RE.sub("", cleaned)
    cleaned = _REL_CN_RE.sub("", cleaned)
    cleaned = _DATE_PART_RE.sub("", cleaned)
    cleaned = _PERIOD_RE.sub("", cleaned)
    cleaned = _CLOCK_RE.sub("", cleaned)
    cleaned = re.sub(r"^(?:一下|我|要去|要|记得|，|,|：|:|\s)+", "", cleaned)
    return cleaned.strip(" ，,。.!！")


def render_confirmation_card(draft: dict[str, Any]) -> str:
    """Format the human-verifiable confirmation card showing Asia/Shanghai local time."""
    dt_str = datetime.fromtimestamp(draft["due_at"] / 1000, TZ).strftime("%Y-%m-%d %H:%M")
    return (
        f"【待确认提醒草稿】编号：{draft['id']}\n"
        f"时间：{dt_str}（Asia/Shanghai，北京时间）\n"
        f"内容：{draft['body']}\n"
        f"会话：{draft['scope']}\n"
        f"请原请求人回复「确认提醒 {draft['id']}」完成登记，或回复「修改草稿 {draft['id']} 新时间/内容」「取消草稿 {draft['id']}」。"
    )


class ReminderCards:
    """Manage natural-language reminder confirmation cards before writing yy_reminders."""

    def __init__(
        self,
        repository: Repository,
        clock: Callable[[], int],
        reminders: Reminders,
        ttl_ms_getter: Callable[[], int] | None = None,
        payload_reader: Callable[..., str] | None = None,
    ):
        self.repository = repository
        self.clock = clock
        self.reminders = reminders
        self.ttl_ms_getter = ttl_ms_getter or (lambda: 600_000)
        self.payload_reader = payload_reader

    @staticmethod
    def _has_table(conn) -> bool:
        return bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_reminder_drafts'"
            ).fetchone()
        )

    def _expire_stale_drafts(self, conn, *, now: int) -> None:
        conn.execute(
            "UPDATE yy_reminder_drafts SET state='expired',revision=revision+1,updated_at=? "
            "WHERE state IN ('awaiting_time','pending_confirm') AND expires_at<=?",
            (now, now),
        )

    def _source_active(self, conn, evidence_id: str, scope: str) -> bool:
        row = conn.execute(
            "SELECT status FROM yy_evidence WHERE id=? AND scope=?",
            (evidence_id, scope),
        ).fetchone()
        return bool(row and row["status"] == "active")

    def _find_draft_by_prefix(self, conn, *, scope: str, prefix: str):
        return conn.execute(
            "SELECT * FROM yy_reminder_drafts WHERE scope=? AND id LIKE ? ORDER BY updated_at DESC, id LIMIT 2",
            (scope, prefix.lower() + "%"),
        ).fetchall()

    def process(self, *, source, text: str) -> str | None:
        """Process NL reminder creation, missing-time follow-up, edit, cancel, or confirm."""
        self.repository.require_ready()
        if not self._has_table(self.repository.connection):
            return None
        actor = Actor.model_validate_json(source["actor_json"])
        if actor.kind != "member":
            raise StoreError("SCOPE_DENIED")
        scope = source["scope"]
        now = self.clock()
        clean_text = text.strip()
        if not clean_text:
            return None

        confirm_m = CONFIRM_DRAFT_RE.fullmatch(clean_text)
        cancel_m = CANCEL_DRAFT_RE.fullmatch(clean_text)
        edit_m = EDIT_DRAFT_RE.fullmatch(clean_text)

        if confirm_m:
            return self._handle_confirm(
                source=source, actor=actor, prefix=confirm_m.group(1), now=now
            )
        if cancel_m:
            return self._handle_cancel(
                source=source, actor=actor, prefix=cancel_m.group(1), now=now
            )
        if edit_m:
            return self._handle_edit(
                source=source,
                actor=actor,
                prefix=edit_m.group(1),
                patch_text=edit_m.group(2).strip(),
                now=now,
            )

        # Check awaiting_time follow-up for this requester in this scope
        with self.repository.transaction() as conn:
            self._expire_stale_drafts(conn, now=now)
            awaiting = conn.execute(
                "SELECT * FROM yy_reminder_drafts WHERE scope=? AND requester_id=? AND state='awaiting_time' "
                "ORDER BY updated_at DESC LIMIT 1",
                (scope, actor.key),
            ).fetchone()
        if awaiting is not None and "提醒我" not in clean_text:
            orig_context = ""
            if self.payload_reader is not None:
                src_ev = self.repository.connection.execute(
                    "SELECT payload_ref FROM yy_evidence WHERE id=? AND scope=?",
                    (awaiting["source_evidence_id"], scope),
                ).fetchone()
                if src_ev is not None:
                    try:
                        orig_context = self.payload_reader(
                            src_ev["payload_ref"], scope=scope
                        )
                    except StoreError:
                        orig_context = ""
            due_ms, has_time, _ = _extract_nl_due(
                clean_text,
                source["occurred_at"],
                context_text=orig_context,
            )
            if has_time and due_ms is not None and due_ms > now:
                return self._update_awaiting_time(
                    draft=dict(awaiting),
                    source=source,
                    due_ms=due_ms,
                    now=now,
                )
            if has_time and (due_ms is None or due_ms <= now):
                return "这个时间已经过去或无法确定具体时刻，请说一个未来的具体时间（例如：明天上午9点半）。"

        intent = _REMIND_INTENT_RE.match(clean_text)
        if not intent and "提醒我" not in clean_text:
            return None

        parsed_scope = ScopeKey.parse(scope)
        if parsed_scope.conversation_type == "group" and "_" in parsed_scope.conversation_id:
            return "当前群会话的原生提醒路由暂不可用，这次没有生成提醒草稿。"

        prefix_part = (intent.group("prefix") or "") if intent else clean_text.split("提醒我", 1)[0]
        tail_part = (intent.group("tail") or "") if intent else clean_text.split("提醒我", 1)[1]
        time_input = f"{prefix_part} {tail_part}".strip()
        due_ms, has_time, _ = _extract_nl_due(time_input, source["occurred_at"])
        body = _strip_time_and_filler(tail_part) or _strip_time_and_filler(prefix_part)
        if not body:
            body = "你设定的事项"
        if len(body) > 256:
            return "请提供不超过256字的提醒内容。"
        if has_time and (due_ms is None or due_ms <= now):
            return "这个时间已经过去了或不够明确，请给出未来的具体时间（例如：明天 09:30 或 下午3点半）。"

        draft_id = uuid5(NAMESPACE_URL, "yingying-reminder-draft:" + source["id"]).hex[:10]
        ttl_ms = max(60_000, int(self.ttl_ms_getter()))
        state = "pending_confirm" if due_ms is not None else "awaiting_time"
        # Preserve original date/period hint inside hint string when awaiting_time (stored in timezone column only? No! Keep timezone='Asia/Shanghai'!)
        hint_date = _DATE_PART_RE.search(time_input)
        hint_period = _PERIOD_RE.search(time_input)
        stored_tz = "Asia/Shanghai"

        def apply(conn):
            self._expire_stale_drafts(conn, now=now)
            existing = conn.execute(
                "SELECT * FROM yy_reminder_drafts WHERE id=?", (draft_id,)
            ).fetchone()
            if existing is not None:
                return dict(existing)
            conn.execute(
                "INSERT INTO yy_reminder_drafts VALUES(?,?,?,?,?,?,?,?,?,?,?,1,?,?,?)",
                (
                    draft_id,
                    scope,
                    actor.key,
                    actor.account_id,
                    source["id"],
                    source["id"],
                    body,
                    due_ms,
                    stored_tz,
                    state,
                    None,
                    now + ttl_ms,
                    now,
                    now,
                ),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"reminder-draft-create:{source['id']}",
                    "reminder_draft",
                    draft_id,
                    None,
                    state,
                    "REMINDER_DRAFT_CREATED",
                    actor.key,
                    now,
                    scope,
                ),
            )
            return dict(
                conn.execute("SELECT * FROM yy_reminder_drafts WHERE id=?", (draft_id,)).fetchone()
            )

        draft = self.repository.command(
            "reminder-draft-create:" + source["id"],
            {"source": source["id"], "scope": scope, "actor": actor.key, "due_at": due_ms, "body": body},
            apply,
        )
        if state == "awaiting_time":
            hint_prefix = "".join(m.group(0) for m in (hint_date, hint_period) if m)
            example = f"{hint_prefix}09:00" if hint_prefix else "明天 09:00 或 下午3点半"
            return (
                f"好，先把「{body}」记成待补时间的提醒草稿（编号 {draft_id}）。"
                f"你想让我具体什么时候提醒你？可以直接回复时间，例如「{example}」（北京时间）。"
            )
        return render_confirmation_card(draft)

    def _update_awaiting_time(self, *, draft: dict[str, Any], source, due_ms: int, now: int) -> str:
        ttl_ms = max(60_000, int(self.ttl_ms_getter()))
        scope = source["scope"]

        def apply(conn):
            self._expire_stale_drafts(conn, now=now)
            current = conn.execute(
                "SELECT * FROM yy_reminder_drafts WHERE id=? AND scope=?",
                (draft["id"], scope),
            ).fetchone()
            if current is None or current["state"] != "awaiting_time":
                raise StoreError("REVISION_CONFLICT")
            conn.execute(
                "UPDATE yy_reminder_drafts SET due_at=?,latest_evidence_id=?,state='pending_confirm',"
                "revision=revision+1,expires_at=?,updated_at=? WHERE id=? AND revision=?",
                (due_ms, source["id"], now + ttl_ms, now, draft["id"], current["revision"]),
            )
            return dict(
                conn.execute("SELECT * FROM yy_reminder_drafts WHERE id=?", (draft["id"],)).fetchone()
            )

        updated = self.repository.command(
            f"reminder-draft-time:{draft['id']}:{source['id']}",
            {"draft_id": draft["id"], "due_at": due_ms, "source": source["id"]},
            apply,
        )
        return render_confirmation_card(updated)

    def _resolve_target_draft(self, conn, *, scope: str, actor: Actor, prefix: str | None, states: tuple[str, ...]):
        if prefix:
            rows = self._find_draft_by_prefix(conn, scope=scope, prefix=prefix)
            if not rows:
                return None, "没有找到对应的提醒草稿，请重新描述你要安排的提醒。"
            if len(rows) > 1:
                return None, "匹配到多条提醒草稿，请提供完整草稿编号。"
            row = rows[0]
        else:
            ph = ",".join("?" for _ in states)
            rows = conn.execute(
                f"SELECT * FROM yy_reminder_drafts WHERE scope=? AND requester_id=? AND state IN ({ph}) "
                "ORDER BY updated_at DESC LIMIT 2",
                (scope, actor.key, *states),
            ).fetchall()
            if len(rows) != 1:
                return None, "请附上提醒草稿编号，例如「确认提醒 编号」。"
            row = rows[0]
        if row["requester_id"] != actor.key:
            return None, "只有原请求人本人可以确认、修改或取消这条提醒草稿。"
        return dict(row), None

    def _handle_edit(self, *, source, actor: Actor, prefix: str, patch_text: str, now: int) -> str:
        scope = source["scope"]
        with self.repository.transaction() as conn:
            self._expire_stale_drafts(conn, now=now)
            draft, err = self._resolve_target_draft(
                conn, scope=scope, actor=actor, prefix=prefix, states=("awaiting_time", "pending_confirm")
            )
        if err is not None or draft is None:
            return err or "没有找到对应的提醒草稿。"
        if draft["state"] in ("expired", "cancelled", "source_invalidated"):
            return f"提醒草稿 {draft['id']} 已{ {'expired':'过期','cancelled':'取消','source_invalidated':'失效'}[draft['state']] }，无法修改。"
        if draft["state"] == "confirmed":
            return f"提醒草稿 {draft['id']} 已确认登记为提醒 {draft['reminder_id']}，请使用正式提醒命令修改。"

        new_due, has_time, span = _extract_nl_due(patch_text, source["occurred_at"])
        if has_time and (new_due is None or new_due <= now):
            return "请提供未来的明确时间进行修改（例如：明天 10:30）。"
        new_body = _strip_time_and_filler(patch_text.replace(span, "") if span else patch_text)
        if new_body.startswith("内容"):
            new_body = new_body[2:].strip()
        final_due = new_due if new_due is not None else draft["due_at"]
        final_body = new_body or draft["body"]
        if len(final_body) > 256:
            return "提醒内容不能超过 256 字。"
        if final_due is None:
            return f"修改草稿 {draft['id']} 仍缺少具体时间，请附上未来时间（如 明天 09:00）。"

        ttl_ms = max(60_000, int(self.ttl_ms_getter()))

        def apply(conn):
            self._expire_stale_drafts(conn, now=now)
            cur = conn.execute(
                "SELECT * FROM yy_reminder_drafts WHERE id=? AND scope=?",
                (draft["id"], scope),
            ).fetchone()
            if cur is None or cur["revision"] != draft["revision"] or cur["state"] not in ("awaiting_time", "pending_confirm"):
                raise StoreError("REVISION_CONFLICT")
            conn.execute(
                "UPDATE yy_reminder_drafts SET due_at=?,body=?,latest_evidence_id=?,state='pending_confirm',"
                "revision=revision+1,expires_at=?,updated_at=? WHERE id=? AND revision=?",
                (final_due, final_body, source["id"], now + ttl_ms, now, draft["id"], cur["revision"]),
            )
            return dict(
                conn.execute("SELECT * FROM yy_reminder_drafts WHERE id=?", (draft["id"],)).fetchone()
            )

        updated = self.repository.command(
            f"reminder-draft-edit:{draft['id']}:{source['id']}",
            {"draft_id": draft["id"], "due_at": final_due, "body": final_body, "source": source["id"]},
            apply,
        )
        return render_confirmation_card(updated)

    def _handle_cancel(self, *, source, actor: Actor, prefix: str | None, now: int) -> str:
        scope = source["scope"]
        with self.repository.transaction() as conn:
            self._expire_stale_drafts(conn, now=now)
            draft, err = self._resolve_target_draft(
                conn, scope=scope, actor=actor, prefix=prefix, states=("awaiting_time", "pending_confirm")
            )
        if err is not None or draft is None:
            return err or "没有找到可取消的提醒草稿。"
        if draft["state"] == "cancelled":
            return f"提醒草稿 {draft['id']} 已取消。"
        if draft["state"] == "confirmed":
            return f"提醒草稿 {draft['id']} 已登记为提醒 {draft['reminder_id']}，如需取消请发送「取消提醒 {draft['reminder_id']}」。"
        if draft["state"] in ("expired", "source_invalidated"):
            return f"提醒草稿 {draft['id']} 已失效，无需取消。"

        def apply(conn):
            cur = conn.execute(
                "SELECT * FROM yy_reminder_drafts WHERE id=? AND scope=?", (draft["id"], scope)
            ).fetchone()
            if cur is None or cur["revision"] != draft["revision"]:
                raise StoreError("REVISION_CONFLICT")
            conn.execute(
                "UPDATE yy_reminder_drafts SET state='cancelled',revision=revision+1,updated_at=? WHERE id=? AND revision=?",
                (now, draft["id"], cur["revision"]),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"reminder-draft-cancel:{draft['id']}:{source['id']}",
                    "reminder_draft",
                    draft["id"],
                    cur["state"],
                    "cancelled",
                    "REMINDER_DRAFT_CANCELLED",
                    actor.key,
                    now,
                    scope,
                ),
            )
            return {"id": draft["id"]}

        self.repository.command(
            f"reminder-draft-cancel:{draft['id']}:{source['id']}",
            {"draft_id": draft["id"], "source": source["id"]},
            apply,
        )
        return f"已取消提醒草稿 {draft['id']}。"

    def _handle_confirm(self, *, source, actor: Actor, prefix: str | None, now: int) -> str:
        scope = source["scope"]
        with self.repository.transaction() as conn:
            self._expire_stale_drafts(conn, now=now)
            draft, err = self._resolve_target_draft(
                conn, scope=scope, actor=actor, prefix=prefix, states=("pending_confirm", "confirmed")
            )
            if err is not None or draft is None:
                return err or "没有找到可确认的提醒草稿。"
            if draft["state"] == "confirmed" and draft["reminder_id"]:
                return f"提醒草稿 {draft['id']} 已确认登记为提醒 {draft['reminder_id']}，不会重复登记。"
            if draft["state"] == "expired" or now > draft["expires_at"]:
                return f"提醒草稿 {draft['id']} 已过期，请重新说一次你要安排的提醒。"
            if draft["state"] == "cancelled":
                return f"提醒草稿 {draft['id']} 已取消，无法确认。"
            if draft["state"] == "source_invalidated":
                return f"提醒草稿 {draft['id']} 原请求已删除失效，无法确认。"
            if draft["state"] == "awaiting_time" or draft["due_at"] is None:
                return f"提醒草稿 {draft['id']} 还没有具体时间，请先补充具体时刻（如 明天 09:00）。"
            if draft["due_at"] <= now:
                return f"提醒草稿 {draft['id']} 对应时间已过，请修改草稿时间或重新创建。"
            if not (
                self._source_active(conn, draft["source_evidence_id"], scope)
                and self._source_active(conn, draft["latest_evidence_id"], scope)
            ):
                conn.execute(
                    "UPDATE yy_reminder_drafts SET state='source_invalidated',revision=revision+1,updated_at=? WHERE id=?",
                    (now, draft["id"]),
                )
                return f"提醒草稿 {draft['id']} 的来源证据已删除失效，无法登记。"

        reminder_id = uuid5(NAMESPACE_URL, "yingying-reminder-card:" + draft["id"]).hex[:12]

        def apply(conn):
            self._expire_stale_drafts(conn, now=now)
            cur = conn.execute(
                "SELECT * FROM yy_reminder_drafts WHERE id=? AND scope=?",
                (draft["id"], scope),
            ).fetchone()
            if cur is None:
                raise StoreError("DRAFT_NOT_FOUND")
            if cur["state"] == "confirmed" and cur["reminder_id"]:
                return {"reminder_id": cur["reminder_id"], "due_at": cur["due_at"], "body": cur["body"], "duplicate": True}
            if cur["state"] != "pending_confirm" or cur["revision"] != draft["revision"]:
                raise StoreError("REVISION_CONFLICT")
            self.reminders.register_confirmed_draft(
                conn,
                reminder_id=reminder_id,
                scope=scope,
                actor=actor,
                source_evidence_id=cur["source_evidence_id"],
                confirm_evidence_id=source["id"],
                body=cur["body"],
                due_at=cur["due_at"],
                now=now,
            )
            conn.execute(
                "UPDATE yy_reminder_drafts SET state='confirmed',reminder_id=?,latest_evidence_id=?,revision=revision+1,updated_at=? "
                "WHERE id=? AND revision=?",
                (reminder_id, source["id"], now, draft["id"], cur["revision"]),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"reminder-draft-confirm:{draft['id']}",
                    "reminder_draft",
                    draft["id"],
                    "pending_confirm",
                    "confirmed",
                    "REMINDER_DRAFT_CONFIRMED",
                    actor.key,
                    now,
                    reminder_id,
                ),
            )
            return {"reminder_id": reminder_id, "due_at": cur["due_at"], "body": cur["body"], "duplicate": False}

        result = self.repository.command(
            f"reminder-draft-confirm:{draft['id']}:{source['id']}",
            {"draft_id": draft["id"], "reminder_id": reminder_id, "source": source["id"]},
            apply,
        )
        if result["duplicate"]:
            return f"提醒草稿 {draft['id']} 已确认登记为提醒 {result['reminder_id']}，不会重复登记。"
        dt_text = datetime.fromtimestamp(result["due_at"] / 1000, TZ).strftime("%Y-%m-%d %H:%M")
        return f"已确认并登记提醒 {result['reminder_id']}，时间 {dt_text}（北京时间）：{result['body']}"
