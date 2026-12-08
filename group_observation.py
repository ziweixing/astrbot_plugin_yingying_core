"""Group batching, single-wait lifecycle guards, and metadata schema (Batch 2)."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence

from .contracts import Actor, ScopeKey

EXPECTED_WAIT_KINDS = ("image", "media", "link", "followup_text", "any")
CONTINUATION_CONTEXT_WINDOW_MS = 30 * 60_000
CONTINUATION_MAX_INTERVENING_MESSAGES = 12
CONTINUATION_ADJACENT_MAX_INTERVENING = 4
CONTINUATION_SPEECH_CANDIDATES = 5
DUPLICATE_REPLY_COALESCE_WINDOW_MS = 15_000
DEFAULT_BATCH_WINDOW_MS = 1500
DEFAULT_BATCH_MAX_MESSAGES = 12
DEFAULT_WAIT_MAX_MS = 90000
DEFAULT_BACKGROUND_PENDING_LIMIT = 8

_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_ALNUM_TOKEN_RE = re.compile(r"[a-z0-9_]{2,}", re.IGNORECASE)
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]{2,}")

_FILLER_RE = re.compile(
    r"^(?:等下|等一下|等我一下|稍等|稍等一下|马上|马上好|在传了|等会|等会儿|我发一下|稍后|好嘞|好的|ok|okk|1+)[!！。.，,~～]*$",
    re.IGNORECASE,
)
_CANCEL_WAIT_RE = re.compile(
    r"(?:算了|不发了|不用了|先不发|没事了|换个话题|不说这个了|聊别的|不看了|跳过吧)"
)
_STOPWORDS = frozenset(
    {
        "一个",
        "这个",
        "那个",
        "这些",
        "那些",
        "什么",
        "怎么",
        "为什么",
        "可以",
        "一下",
        "看看",
        "问下",
        "大家",
        "是不是",
        "还是",
        "或者",
        "因为",
        "所以",
        "现在",
        "今天",
        "刚才",
        "最近",
        "觉得",
        "感觉",
        "我们",
        "你们",
        "他们",
    }
)


def extract_topic_tokens(text: str) -> set[str]:
    """Extract normalized multi-character keywords for lightweight topic matching."""
    if not text:
        return set()
    tokens: set[str] = set()
    for match in _ALNUM_TOKEN_RE.findall(text.lower()):
        if match not in _STOPWORDS:
            tokens.add(match)
    for run in _CJK_RUN_RE.findall(text):
        if len(run) == 2:
            if run not in _STOPWORDS:
                tokens.add(run)
        else:
            for idx in range(len(run) - 1):
                bigram = run[idx : idx + 2]
                if bigram not in _STOPWORDS:
                    tokens.add(bigram)
    return tokens


def is_wait_filler(text: str) -> bool:
    """Return True when text is only a brief 'hold on' filler rather than real content."""
    return bool(_FILLER_RE.match((text or "").strip()))


def has_link(text: str, bilibili_shares: tuple = ()) -> bool:
    """Return True if text carries an HTTP(S) URL or parsed Bilibili share card."""
    return bool(bilibili_shares) or bool(_URL_RE.search(text or ""))


def matches_wait_material(
    *,
    expected_kind: str,
    target_actor_id: str,
    actor_id: str,
    text: str,
    has_images: bool,
    has_media: bool,
    has_links: bool,
    reply_to_external_id: str | None,
    anchor_external_id: str | None,
    topic_hint: str = "",
) -> bool:
    """Return True if an inbound group message supplies the waited supplementary material."""
    same_or_reply = (actor_id == target_actor_id) or (
        bool(reply_to_external_id)
        and bool(anchor_external_id)
        and reply_to_external_id == anchor_external_id
    )
    if not same_or_reply:
        return False
    if expected_kind == "image":
        return has_images
    if expected_kind == "media":
        return has_media
    if expected_kind == "link":
        return has_links
    stripped = (text or "").strip()
    if expected_kind == "followup_text":
        return bool(stripped) and not is_wait_filler(stripped)
    return has_images or has_media or has_links or (bool(stripped) and not is_wait_filler(stripped))


def should_consume_wait_on_direct(
    *,
    wait: Mapping[str, object],
    actor_id: str,
    text: str,
    has_images: bool,
    has_media: bool,
    has_links: bool,
    reply_to_external_id: str | None,
    anchor_external_id: str | None,
) -> bool:
    """Decide whether a new directed message supersedes the active group wait."""
    if actor_id == wait["target_actor_id"]:
        return True
    if (
        reply_to_external_id
        and anchor_external_id
        and reply_to_external_id == anchor_external_id
    ):
        return True
    if matches_wait_material(
        expected_kind=str(wait["expected_kind"]),
        target_actor_id=str(wait["target_actor_id"]),
        actor_id=actor_id,
        text=text,
        has_images=has_images,
        has_media=has_media,
        has_links=has_links,
        reply_to_external_id=reply_to_external_id,
        anchor_external_id=anchor_external_id,
        topic_hint=str(wait.get("topic_hint") or ""),
    ):
        return True
    hint = str(wait.get("topic_hint") or "").strip()
    if not hint:
        return True
    hint_tokens = extract_topic_tokens(hint)
    if not hint_tokens:
        return True
    return bool(hint_tokens & extract_topic_tokens(text))


def cancels_wait(*, wait: Mapping[str, object], actor_id: str, text: str) -> bool:
    """Only the participant supplying the material can explicitly abandon it."""
    return actor_id == wait["target_actor_id"] and bool(_CANCEL_WAIT_RE.search(text.strip()))


def format_wait_reeval_context(
    *,
    wait: Mapping[str, object],
    anchor_external_id: str,
    triggered_by_material: bool,
) -> str:
    """Build explicit single-reevaluation status block for the prompt."""
    trigger_line = (
        "触发原因：新补充材料已到达。"
        if triggered_by_material
        else "触发原因：等待已到期，未收到预期补充材料。"
    )
    hint = str(wait.get("topic_hint") or "").strip() or "（未指定主题）"
    return (
        "\n[等待复判上下文]\n"
        f"原等待目标：{wait['target_actor_id']}（锚点消息 {anchor_external_id}，等待水位 seq={wait['source_watermark_seq']}）\n"
        f"待补材料类型：{wait['expected_kind']}｜主题：{hint}\n"
        f"{trigger_line}\n"
        "注意：这是针对该次等待的唯一一次复判，必须返回 wait=null（禁止再次等待）；"
        "如补充材料仍未到达且问题无法推进，直接选择沉默（speak=false）。"
    )


def group_observation_metadata() -> dict[str, dict[str, object]]:
    """Export visual-config metadata schema for Batch 2 group observation settings."""
    return {
        "m4_batch_enabled": {
            "key": "m4_batch_enabled",
            "label": "群聊按批查看",
            "description": "在短窗内按原顺序合并普通群消息。上一批查看期间，新消息进入下一批；明确找盈盈及明显接话优先。",
            "type": "boolean",
            "default": False,
            "scope": "已开启 m4_enabled 的群聊（mvp0-plugin-qq-v1）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭并重载后改按单条消息排队，结束已有合批与等待。",
        },
        "m4_wait_enabled": {
            "key": "m4_wait_enabled",
            "label": "群聊一次等待补充材料",
            "description": "材料到达或超时时至多复判一次；等待期间的其他话题照常进入判断。",
            "type": "boolean",
            "default": False,
            "scope": "依赖 m4_batch_enabled=true 且仅用于主动群聊（mvp0-plugin-qq-v1）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭此开关并重载后，现存 waiting 纪录将立即标为 WAIT_DISABLED 结束",
        },
        "m4_batch_window_ms": {
            "key": "m4_batch_window_ms",
            "label": "群聊合批等待窗（毫秒）",
            "description": "从首条普通消息起计算合批窗口。到时查看，达到条数上限则提前查看。",
            "type": "integer",
            "default": DEFAULT_BATCH_WINDOW_MS,
            "min": 250,
            "max": 10000,
            "unit": "ms",
            "scope": "m4_batch_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认值 1500ms",
        },
        "m4_batch_max_messages": {
            "key": "m4_batch_max_messages",
            "label": "单批最多合并消息数",
            "description": "同一批未查看的非定向消息达到该条数时立即触发一次查看。",
            "type": "integer",
            "default": DEFAULT_BATCH_MAX_MESSAGES,
            "min": 1,
            "max": 50,
            "unit": "条",
            "scope": "m4_batch_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认值 12 条",
        },
        "m4_wait_max_ms": {
            "key": "m4_wait_max_ms",
            "label": "一次等待最长时长（毫秒）",
            "description": "等待补充材料的最长超时上限；模型请求的等待时长会受此上限钳制。",
            "type": "integer",
            "default": DEFAULT_WAIT_MAX_MS,
            "min": 5000,
            "max": 240000,
            "unit": "ms",
            "scope": "m4_wait_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认值 90000ms",
        },
        "m4_background_pending_limit": {
            "key": "m4_background_pending_limit",
            "label": "后台群聊观测并发待办上限",
            "description": "全局待查看批与等待记录总上限，超过后新的非定向批记录为跳过（消息照常入账）。",
            "type": "integer",
            "default": DEFAULT_BACKGROUND_PENDING_LIMIT,
            "min": 1,
            "max": 64,
            "unit": "个",
            "scope": "m4_batch_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认值 8",
        },
    }


def _has_table(conn, name: str) -> bool:
    return bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
    )


def _memory_cutoff_seq(conn) -> int:
    if not _has_table(conn, "yy_memory_reset"):
        return 0
    row = conn.execute("SELECT cutoff_seq FROM yy_memory_reset WHERE id=1").fetchone()
    return int(row[0]) if row else 0


def _lookup_outbound_speech_id(conn, scope: str, reply_to: str) -> str | None:
    if _has_table(conn, "yy_outbound_message_ids"):
        row = conn.execute(
            "SELECT om.speech_id FROM yy_outbound_message_ids om "
            "JOIN yy_speeches s ON s.id=om.speech_id "
            "WHERE om.scope=? AND om.message_id=? AND om.state IN ('submitted','confirmed') "
            "AND s.scope=? AND s.state IN ('submitted','confirmed') LIMIT 1",
            (scope, reply_to, scope),
        ).fetchone()
        if row is not None:
            return str(row["speech_id"])
    row = conn.execute(
        "SELECT a.speech_id FROM yy_delivery_attempts a "
        "JOIN yy_speeches s ON s.id=a.speech_id "
        "WHERE s.scope=? AND a.message_id=? AND a.state IN ('submitted','confirmed') "
        "AND s.state IN ('submitted','confirmed') LIMIT 1",
        (scope, reply_to),
    ).fetchone()
    if row is not None:
        return str(row["speech_id"])
    row = conn.execute(
        "SELECT id AS speech_id FROM yy_speeches "
        "WHERE scope=? AND message_id=? AND state IN ('submitted','confirmed') LIMIT 1",
        (scope, reply_to),
    ).fetchone()
    return str(row["speech_id"]) if row is not None else None


def _has_retracted_outbound_message(conn, scope: str, reply_to: str) -> bool:
    if _has_table(conn, "yy_outbound_message_ids"):
        row = conn.execute(
            "SELECT s.state FROM yy_outbound_message_ids om "
            "JOIN yy_speeches s ON s.id=om.speech_id "
            "WHERE om.scope=? AND om.message_id=? LIMIT 1",
            (scope, reply_to),
        ).fetchone()
        if row is not None and row["state"] not in ("submitted", "confirmed"):
            return True
    row = conn.execute(
        "SELECT s.state FROM yy_delivery_attempts a "
        "JOIN yy_speeches s ON s.id=a.speech_id "
        "WHERE s.scope=? AND a.message_id=? LIMIT 1",
        (scope, reply_to),
    ).fetchone()
    if row is not None and row["state"] not in ("submitted", "confirmed"):
        return True
    row = conn.execute(
        "SELECT state FROM yy_speeches WHERE scope=? AND message_id=? LIMIT 1",
        (scope, reply_to),
    ).fetchone()
    return row is not None and row["state"] not in ("submitted", "confirmed")


def resolve_real_reply_to_bot(
    conn,
    scope: str,
    *,
    reply_to: str | None,
    reply_to_self: bool,
    actor_kind: str = "member",
    actor_id: str | None = None,
) -> dict[str, object]:
    """Verify whether an inbound reply targets Yingying's still-valid same-scope message."""
    try:
        parsed_scope = ScopeKey.parse(scope)
    except ValueError:
        return {"matched": False, "reason": "INVALID_SCOPE", "target_speech_id": None}
    if actor_kind != "member" or (actor_id and str(actor_id) == parsed_scope.bot_account):
        return {"matched": False, "reason": "NON_HUMAN_OR_SELF", "target_speech_id": None}
    ref = reply_to.strip() if isinstance(reply_to, str) and reply_to.strip() else None
    if ref is not None:
        retracted = conn.execute(
            "SELECT status, actor_id FROM yy_evidence "
            "WHERE scope=? AND kind='message' AND external_id=? "
            "ORDER BY ingest_seq DESC LIMIT 1",
            (scope, ref),
        ).fetchone()
        if retracted is not None and retracted["status"] != "active":
            return {"matched": False, "reason": "TARGET_RETRACTED", "target_speech_id": None}
        speech_id = _lookup_outbound_speech_id(conn, scope, ref)
        if speech_id is not None:
            src_status = conn.execute(
                "SELECT e.status FROM yy_speeches s "
                "JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id "
                "JOIN yy_evidence e ON e.id=j.payload_ref WHERE s.id=? LIMIT 1",
                (speech_id,),
            ).fetchone()
            if src_status is not None and src_status["status"] != "active":
                return {"matched": False, "reason": "TARGET_RETRACTED", "target_speech_id": None}
            return {
                "matched": True,
                "reason": "REAL_REPLY_OUTBOUND_ID",
                "target_speech_id": speech_id,
            }
        if _has_retracted_outbound_message(conn, scope, ref):
            return {"matched": False, "reason": "TARGET_RETRACTED", "target_speech_id": None}
        if retracted is not None and retracted["actor_id"] != parsed_scope.bot_account:
            return {"matched": False, "reason": "REPLY_TO_OTHER_MEMBER", "target_speech_id": None}
        if reply_to_self:
            return {"matched": True, "reason": "REAL_REPLY_TO_SELF", "target_speech_id": None}
        return {"matched": False, "reason": "MISSING_OUTBOUND_ID", "target_speech_id": None}
    if reply_to_self:
        return {"matched": True, "reason": "REAL_REPLY_TO_SELF", "target_speech_id": None}
    return {"matched": False, "reason": "NO_REPLY", "target_speech_id": None}


def is_reply_to_bot(conn, scope: str, evidence_id: str) -> bool:
    """Return True if an active human observation directly replies to Yingying's own message."""
    if not _has_table(conn, "yy_message_observations"):
        return False
    row = conn.execute(
        "SELECT e.status, e.actor_id, e.actor_json, o.reply_to_self, o.reply_to "
        "FROM yy_evidence e "
        "JOIN yy_message_observations o ON o.evidence_id=e.id "
        "WHERE e.id=? AND e.scope=?",
        (evidence_id, scope),
    ).fetchone()
    if row is None or row["status"] != "active":
        return False
    try:
        actor = Actor.model_validate_json(row["actor_json"])
    except Exception:
        return False
    return bool(
        resolve_real_reply_to_bot(
            conn,
            scope,
            reply_to=row["reply_to"],
            reply_to_self=bool(row["reply_to_self"]),
            actor_kind=actor.kind,
            actor_id=row["actor_id"],
        )["matched"]
    )


_LEADING_MENTION_RE = re.compile(r"^(?:@\S+\s+)+")
_DEICTIC_FOLLOWUP_RE = re.compile(
    r"^(?:"
    r"那(?:呢|么|啊|呀|后来|然后|现在|岂不是|也就是说|为什么|怎么|还有|是不是|不就是|这个呢|那个呢|[，,？?！!]|$)"
    r"|这(?:么说|么回事|么夸张|倒也是|倒不是|是啥意思|是什么意思|什么意思|样啊|样吗|个呢|[，,？?！!]|$)"
    r"|它(?:呢|后来|现在|怎么|为什么|[，,？?！!]|$)"
    r"|还有|后来|然后|为什么|怎么[样说回办了]|具体|详细|真的[吗假]?|确实|对啊|是的|原来|意思是|再说说|举个例子|所以|不过|展开讲讲"
    r"|不是吧|不会吧|居然|竟然|哪有|然后呢|后来呢|真的假的|怎么回事|啥意思|什么意思|也就是说|换句话说|你的意思是|照这么说|听起来|我也觉得|同感|有道理|说得对"
    r")"
)
_PUNCT_STRIP_RE = re.compile(r"[\s,，。.!！?？;；:：、~～\"'“”‘’()（）\[\]【】]+")
_THIRD_PERSON_BEFORE_RE = re.compile(
    r"(?:刚才|刚刚|前面|之前|上次|昨天|今天|听|听说|看|觉得|感觉|以为|说|聊|讨论|关于|像|跟|和|把|被|让|给|找|等|问过|夸|吐槽|好像|貌似|其实|确实|果然|原来|不是|就是|这是|那是|难道|莫非|好像连)\s*(?:那个|这位)?(?:小)?盈盈"
)
_THIRD_PERSON_AFTER_RE = re.compile(
    r"(?:小)?盈盈\s*(?:刚才|刚刚|之前|昨天|今天|说得|说的|说过|讲得|讲的|回得|回的|写得|写的|好像|貌似|应该|肯定|估计|不会|不是|没|没有|也|都|还|很|好|真|太|挺|确实|居然|竟然|已经|正在|一直|平时|一般|本来|其实|怎么这么|为什么会|这个人|这人|她)"
)
_LEADING_VOCATIVE_RE = re.compile(
    r"^(?:(?:嘿|嗨|喂|诶|哎|那|那个|对了|话说|顺便)[\s，,、]*)?(?:小)?盈盈(?:(?:[呀啊呐呢宝酱]|同学)?(?:[\s，,：:！!？?、~～]+|$)|(?:[你帮能可怎咋知在来看说讲解推评查找算写回告教]))"
)
_REQUEST_VOCATIVE_RE = re.compile(
    r"(?:^|[\s，,；;：:。！!？?])(?:请问|问下|问一下|问问|麻烦|拜托|叫下|喊下)\s*(?:小)?盈盈(?![的这那])"
)
_CLAUSE_VOCATIVE_RE = re.compile(
    r"(?:^|[，,；;。！!？?\n])\s*(?:(?:嘿|嗨|喂|诶|哎|那)[\s，,、]*)?(?:小)?盈盈(?:[呀啊呐呢宝酱])?(?:[\s，,：:！!？?、~～]+|[你帮能可怎咋知在来看说讲解推评查找算写回告教]|$)"
)
_TRAILING_VOCATIVE_RE = re.compile(
    r"[，,、\s]+(?:小)?盈盈(?:[呀啊呐呢])?[？?！!。~～\s]*$"
)
_TRAILING_OBJECT_VERB_RE = re.compile(
    r"(?:像|是|找|等|问|夸|说|提|聊|叫|听|看|跟|和|给|比|叫作|叫做|说的|找的|问的|像的)\s*(?:那个)?(?:小)?盈盈(?:[呀啊呐呢])?[？?！!。~～\s]*$"
)


def is_direct_name_address(text: str) -> bool:
    """Return True if a group message directly calls Yingying rather than mentioning her in third person."""
    stripped = (text or "").strip()
    if not stripped or "盈盈" not in stripped:
        return False
    if _THIRD_PERSON_BEFORE_RE.search(stripped) or _THIRD_PERSON_AFTER_RE.search(stripped):
        return False
    if _LEADING_VOCATIVE_RE.match(stripped):
        return True
    if _REQUEST_VOCATIVE_RE.search(stripped):
        return True
    if _CLAUSE_VOCATIVE_RE.search(stripped):
        return True
    if _TRAILING_VOCATIVE_RE.search(stripped) and not _TRAILING_OBJECT_VERB_RE.search(stripped):
        return True
    return False


def is_third_person_name_mention(text: str) -> bool:
    """Return True when text mentions Yingying in third person rather than calling her directly."""
    stripped = (text or "").strip()
    if not stripped or "盈盈" not in stripped:
        return False
    return not is_direct_name_address(stripped)


def classify_group_direct_address(
    conn,
    scope: str,
    *,
    text: str,
    reply_to: str | None,
    reply_to_self: bool,
    actor_kind: str = "member",
    actor_id: str | None = None,
    already_directed: bool = False,
    allows_proactive: bool = False,
    mentions_other_only: bool = False,
) -> dict[str, object]:
    """Unified group direct-address classifier (real @, real valid Reply, or vocative in proactive groups)."""
    try:
        parsed_scope = ScopeKey.parse(scope)
    except ValueError:
        return {"directed": False, "entry_kind": "ordinary", "reason": "INVALID_SCOPE", "target_speech_id": None}
    if parsed_scope.conversation_type != "group":
        return {
            "directed": bool(already_directed),
            "entry_kind": "direct_at" if already_directed else "ordinary",
            "reason": "NOT_GROUP_SCOPE",
            "target_speech_id": None,
        }
    if actor_kind != "member" or (actor_id and str(actor_id) == parsed_scope.bot_account):
        return {"directed": False, "entry_kind": "ordinary", "reason": "NON_HUMAN_OR_SELF", "target_speech_id": None}
    if already_directed:
        return {"directed": True, "entry_kind": "direct_at", "reason": "REAL_AT", "target_speech_id": None}

    reply_match = resolve_real_reply_to_bot(
        conn,
        scope,
        reply_to=reply_to,
        reply_to_self=reply_to_self,
        actor_kind=actor_kind,
        actor_id=actor_id,
    )
    if reply_match["matched"]:
        return {
            "directed": True,
            "entry_kind": "direct_reply",
            "reason": reply_match["reason"],
            "target_speech_id": reply_match.get("target_speech_id"),
        }
    if reply_match["reason"] == "TARGET_RETRACTED":
        return {
            "directed": False,
            "entry_kind": "ordinary",
            "reason": "TARGET_RETRACTED",
            "target_speech_id": None,
        }
    if (
        allows_proactive
        and not mentions_other_only
        and reply_match["reason"] != "REPLY_TO_OTHER_MEMBER"
        and is_direct_name_address(text)
    ):
        return {
            "directed": True,
            "entry_kind": "direct_name",
            "reason": "DIRECT_NAME_ADDRESS",
            "target_speech_id": None,
        }
    return {
        "directed": False,
        "entry_kind": "ordinary",
        "reason": reply_match["reason"],
        "target_speech_id": None,
    }


def normalize_reply_text(text: str) -> str:
    """Normalize short-window reply text for duplicate quote coalescing."""
    cleaned = _LEADING_MENTION_RE.sub("", (text or "").strip())
    return _PUNCT_STRIP_RE.sub("", cleaned).lower()


def is_topic_continuous(current_text: str, anchor_texts: Sequence[str]) -> bool:
    """Check whether an unquoted follow-up stays on the same conversational topic."""
    stripped = (current_text or "").strip()
    if not stripped:
        return False
    cur_tokens = extract_topic_tokens(stripped)
    anchor_tokens: set[str] = set()
    for item in anchor_texts:
        anchor_tokens |= extract_topic_tokens(item or "")
    if cur_tokens and anchor_tokens and (cur_tokens & anchor_tokens):
        return True
    if _DEICTIC_FOLLOWUP_RE.match(stripped) and len(stripped) <= 16 and len(cur_tokens) <= 4:
        return True
    return False


def evaluate_inferred_continuation(
    conn,
    payloads,
    *,
    scope: str,
    evidence_id: str,
    now_ms: int,
) -> dict[str, object]:
    """Evaluate relaxed inferred continuation using freshness as a context-retrieval window."""
    try:
        parsed_scope = ScopeKey.parse(scope)
    except ValueError:
        return {"matched": False, "reason": "INVALID_SCOPE"}
    if parsed_scope.conversation_type != "group":
        return {"matched": False, "reason": "NOT_GROUP_SCOPE"}
    cutoff_seq = _memory_cutoff_seq(conn)
    cur = conn.execute(
        "SELECT id, scope, kind, actor_id, actor_json, payload_ref, ingest_seq, occurred_at, status "
        "FROM yy_evidence WHERE id=? AND scope=?",
        (evidence_id, scope),
    ).fetchone()
    if (
        cur is None
        or cur["status"] != "active"
        or cur["kind"] != "message"
        or int(cur["ingest_seq"]) <= cutoff_seq
    ):
        return {"matched": False, "reason": "SOURCE_INVALID"}
    try:
        cur_actor = Actor.model_validate_json(cur["actor_json"])
    except Exception:
        return {"matched": False, "reason": "INVALID_ACTOR"}
    if cur_actor.kind != "member" or cur["actor_id"] == parsed_scope.bot_account:
        return {"matched": False, "reason": "NON_HUMAN_OR_SELF"}
    if _has_table(conn, "yy_message_observations"):
        cur_obs = conn.execute(
            "SELECT reply_to, reply_to_self FROM yy_message_observations WHERE evidence_id=?",
            (evidence_id,),
        ).fetchone()
        if cur_obs is not None and (cur_obs["reply_to"] or cur_obs["reply_to_self"]):
            return {"matched": False, "reason": "EXPLICIT_REPLY_NOT_INFERRED"}

    cur_occurred = int(cur["occurred_at"])
    cur_seq = int(cur["ingest_seq"])
    speech_rows = conn.execute(
        "SELECT s.id, s.cause_id, MAX(a.sent_at) AS sent_at "
        "FROM yy_speeches s "
        "JOIN yy_speech_segments g ON g.speech_id=s.id AND g.state IN ('submitted','confirmed') "
        "JOIN yy_delivery_attempts a ON a.speech_id=s.id AND a.segment_no=g.segment_no "
        "AND a.state IN ('submitted','confirmed') AND a.sent_at<=? "
        "WHERE s.scope=? AND s.purpose IN ('direct','proactive') "
        "AND s.state IN ('submitted','confirmed','uncertain') AND g.text<>'' "
        "AND NOT EXISTS ("
        "SELECT 1 FROM yy_jobs curj WHERE curj.scope=s.scope AND curj.dedup_key=s.cause_id AND curj.payload_ref=?"
        ") "
        "GROUP BY s.id ORDER BY sent_at DESC, s.updated_at DESC LIMIT ?",
        (cur_occurred, scope, evidence_id, CONTINUATION_SPEECH_CANDIDATES),
    ).fetchall()
    if not speech_rows:
        return {"matched": False, "reason": "NO_PRIOR_SPEECH"}

    cur_text = ""
    if payloads is not None:
        try:
            cur_text = payloads.read(cur["payload_ref"], scope=scope)
        except Exception:
            cur_text = ""
    cur_stripped = (cur_text or "").strip()

    last_reason = "TOPIC_DISCONTINUOUS"
    for s_row in speech_rows:
        sent_at = int(s_row["sent_at"])
        age_ms = cur_occurred - sent_at
        if age_ms > CONTINUATION_CONTEXT_WINDOW_MS:
            last_reason = "CONTEXT_TOO_STALE"
            continue
        prev_ev = conn.execute(
            "SELECT e.id, e.status, e.scope, e.actor_id, e.actor_json, e.payload_ref, e.ingest_seq "
            "FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref "
            "WHERE j.scope=? AND j.dedup_key=? LIMIT 1",
            (scope, s_row["cause_id"]),
        ).fetchone()
        if prev_ev is not None:
            if (
                prev_ev["status"] != "active"
                or prev_ev["scope"] != scope
                or int(prev_ev["ingest_seq"]) <= cutoff_seq
                or int(prev_ev["ingest_seq"]) >= cur_seq
            ):
                last_reason = "PRIOR_TARGET_INVALID"
                continue
            anchor_seq = int(prev_ev["ingest_seq"])
            intervening = conn.execute(
                "SELECT COUNT(*) FROM yy_evidence "
                "WHERE scope=? AND kind='message' AND status='active' "
                "AND ingest_seq>? AND ingest_seq<? AND occurred_at>=?",
                (scope, anchor_seq, cur_seq, sent_at),
            ).fetchone()[0]
        else:
            intervening = conn.execute(
                "SELECT COUNT(*) FROM yy_evidence "
                "WHERE scope=? AND kind='message' AND status='active' "
                "AND ingest_seq<? AND ingest_seq>? AND occurred_at>=?",
                (scope, cur_seq, cutoff_seq, sent_at),
            ).fetchone()[0]
        if intervening > CONTINUATION_MAX_INTERVENING_MESSAGES:
            last_reason = "CONTEXT_TOO_FAR"
            continue

        prev_text = ""
        if payloads is not None and prev_ev is not None:
            try:
                prev_text = payloads.read(prev_ev["payload_ref"], scope=scope)
            except Exception:
                prev_text = ""
        seg_texts = [
            row[0]
            for row in conn.execute(
                "SELECT g.text FROM yy_speech_segments g WHERE g.speech_id=? "
                "AND g.state IN ('submitted','confirmed') AND EXISTS ("
                "SELECT 1 FROM yy_delivery_attempts a WHERE a.speech_id=g.speech_id "
                "AND a.segment_no=g.segment_no AND a.state IN ('submitted','confirmed') AND a.sent_at<=?"
                ") ORDER BY g.segment_no",
                (s_row["id"], cur_occurred),
            ).fetchall()
        ]
        speech_text = "\n".join(t for t in seg_texts if t).strip()

        cur_tokens = extract_topic_tokens(cur_stripped)
        anchor_tokens: set[str] = set()
        for item in (prev_text, *seg_texts):
            anchor_tokens |= extract_topic_tokens(item or "")

        match_reason: str | None = None
        if is_third_person_name_mention(cur_stripped):
            match_reason = "CONTINUATION_NAME_MENTION"
        elif cur_tokens and anchor_tokens and (cur_tokens & anchor_tokens):
            match_reason = "CONTINUATION_TOPIC_OVERLAP"
        elif (
            intervening <= CONTINUATION_ADJACENT_MAX_INTERVENING
            and _DEICTIC_FOLLOWUP_RE.match(cur_stripped)
            and len(cur_stripped) <= 24
        ):
            match_reason = "CONTINUATION_ADJACENT_FOLLOWUP"

        if match_reason is not None:
            return {
                "matched": True,
                "reason": match_reason,
                "anchor_speech_id": str(s_row["id"]),
                "anchor_speech_text": speech_text,
                "anchor_evidence_id": str(prev_ev["id"]) if prev_ev is not None else None,
                "actor_id": cur["actor_id"],
                "intervening_messages": int(intervening),
                "age_ms": int(age_ms),
                "expires_at": sent_at + CONTINUATION_CONTEXT_WINDOW_MS,
            }
        last_reason = "TOPIC_DISCONTINUOUS"

    return {"matched": False, "reason": last_reason}


def w5_optimization_metadata() -> dict[str, dict[str, object]]:
    """Export visual-config metadata schema for W5 dual-model, emoji, and breaker settings."""
    return {
        "expression_fallback_to_main_enabled": {
            "key": "expression_fallback_to_main_enabled",
            "label": "表达模型故障安全退回主模型",
            "description": "当独立的语言表达模型超时、出错或返回空内容时，自动以文本表达契约安全退回主对话模型完成润色输出，并记录审计。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1（配置了独立 expression 模型时生效）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后表达模型异常仍按原失败路径处理",
        },
        "expression_fast_path_enabled": {
            "key": "expression_fast_path_enabled",
            "label": "短闲聊双模型单跳直出",
            "description": "在无工具调用、无作品附带且决策意图已是简短自然口语（<=48 字、非指令描述）时跳过二次 HTTP 请求直出。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1（双模型分流激活时生效）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后全部发言经表达模型润色",
        },
        "qq_semantic_emoji_enabled": {
            "key": "qq_semantic_emoji_enabled",
            "label": "可控语义表情池与防刷屏冷却",
            "description": "基于决策情绪/意图、语境词汇与可选向量匹配 7 类安全白名单表情，并对同会话最近 3 次已用表情自动去重冷却。",
            "type": "boolean",
            "default": False,
            "scope": "依赖 qq_emoji_enabled=true 与允许白名单",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后退回基础关键词 3 表情匹配",
        },
        "proactive_circuit_breaker_enabled": {
            "key": "proactive_circuit_breaker_enabled",
            "label": "主动通道连续拒收指数退避熔断",
            "description": "同一群主动消息连续被平台权限/限流拒收满 3 次即触发指数退避熔断（5m→10m→20m，上限 24h），并在行动观察页发出红色告警。",
            "type": "boolean",
            "default": False,
            "scope": "依赖 m4_enabled=true（mvp0-plugin-qq-v1）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后停止触发与检查主动熔断器",
        },
    }
