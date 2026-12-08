"""Batch 4: QQ adapter capabilities, conditional quote, dual-bubble splitting, and media expression."""

from __future__ import annotations

import math
import re
from typing import Any

from .contracts import ScopeKey
from .store import StoreError

DEFAULT_QUOTE_MODE = "conditional"
DEFAULT_CASUAL_BUBBLE_MAX_SEGMENTS = 2
DEFAULT_TYPING_DELAY_MAX_MS = 1500
DEFAULT_EMOJI_COOLDOWN_WINDOW = 3

QUOTE_MODES = ("conditional", "always_directed")

SUPPORTED_VOICE_FORMATS = frozenset({"wav", "mp3", "silk", "amr", "ogg"})

ADAPTER_CAPABILITIES: dict[str, dict[str, Any]] = {
    "qq_official": {
        "adapter_name": "qq_official",
        "receive": True,
        "passive_send": True,
        "active_send": False,
        "proactive_group_send": True,
        "persistent_reply_verified": False,
        "platform_deadline_verified": False,
        "send_fence_verified": False,
        "reliable_receipt": False,
        "host_may_retry_or_fallback": True,
        "multi_segment_direct": True,
        "native_quote": False,
        "file_attachment": False,
        "emoji_image": True,
        "voice_record": False,
        "max_text_chars": 4096,
        "max_total_chars": 8192,
        "passive_window_ms": 300_000,
    },
    "aiocqhttp": {
        "adapter_name": "aiocqhttp",
        "receive": True,
        "passive_send": True,
        "active_send": True,
        "proactive_group_send": True,
        "persistent_reply_verified": True,
        "platform_deadline_verified": False,
        "send_fence_verified": True,
        "reliable_receipt": True,
        "host_may_retry_or_fallback": False,
        "multi_segment_direct": True,
        "native_quote": True,
        "file_attachment": False,
        "emoji_image": True,
        "voice_record": True,
        "max_text_chars": 4096,
        "max_total_chars": 8192,
        "passive_window_ms": 300_000,
    },
    "unknown": {
        "adapter_name": "unknown",
        "receive": False,
        "passive_send": False,
        "active_send": False,
        "proactive_group_send": False,
        "persistent_reply_verified": False,
        "platform_deadline_verified": False,
        "send_fence_verified": False,
        "reliable_receipt": False,
        "host_may_retry_or_fallback": False,
        "multi_segment_direct": False,
        "native_quote": False,
        "file_attachment": False,
        "emoji_image": False,
        "voice_record": False,
        "max_text_chars": 4096,
        "max_total_chars": 4096,
        "passive_window_ms": 0,
    },
}

CURATED_EMOJIS: dict[str, dict[str, Any]] = {
    "smile": {
        "id": "smile",
        "label": "开心微笑",
        "asset_name": "builtin://emoji/smile.png",
        "alt": "[开心]",
        "cues": ("开心", "高兴", "哈哈", "嘿嘿", "早安", "太好了", "😊", "✨"),
        "emotions": ("开心", "愉快", "轻松", "友好", "喜悦", "高兴"),
        "intents": ("轻松打招呼", "愉快回应", "友好互动"),
        "description": "轻松微笑、友好开朗的正向回应表情。",
    },
    "nod": {
        "id": "nod",
        "label": "点头收到",
        "asset_name": "builtin://emoji/nod.png",
        "alt": "[点头]",
        "cues": ("好呀", "没问题", "收到", "交给我", "嗯嗯", "可以呀"),
        "emotions": ("认可", "赞同", "理解", "平静", "稳重"),
        "intents": ("赞同观点", "收到确认", "表示理解"),
        "description": "点头同意、收到并理解对方话语的表情。",
    },
    "cheer": {
        "id": "cheer",
        "label": "加油鼓励",
        "asset_name": "builtin://emoji/cheer.png",
        "alt": "[加油]",
        "cues": ("加油", "辛苦", "冲鸭", "慢慢来", "没关系", "抱抱"),
        "emotions": ("鼓励", "振奋", "加油", "兴奋", "祝贺", "暖心"),
        "intents": ("加油打气", "祝贺成功", "激励对方"),
        "description": "为对方加油打气、鼓劲鼓励的表情。",
    },
}

SEMANTIC_CURATED_EMOJIS: dict[str, dict[str, Any]] = {
    **CURATED_EMOJIS,
    "thinking": {
        "id": "thinking",
        "label": "好奇思索",
        "asset_name": "builtin://emoji/thinking.png",
        "alt": "[思考]",
        "cues": ("想想", "好奇", "琢磨", "原来如此", "有意思", "怎么说"),
        "emotions": ("好奇", "思考", "疑惑", "琢磨", "认真"),
        "intents": ("好奇提问", "认真思索", "探讨细节"),
        "description": "好奇追问或认真琢磨细节时的思考表情。",
    },
    "warm_hug": {
        "id": "warm_hug",
        "label": "温柔安慰",
        "asset_name": "builtin://emoji/warm_hug.png",
        "alt": "[抱抱]",
        "cues": ("抱抱", "辛苦啦", "别难过", "安慰", "摸摸头", "心疼"),
        "emotions": ("温柔", "安慰", "体贴", "关心", "心疼", "共情"),
        "intents": ("温柔安慰", "关心照顾", "辛苦了"),
        "description": "对方疲惫或低落时传递温暖安慰的表情。",
    },
    "shy_thanks": {
        "id": "shy_thanks",
        "label": "开心致谢",
        "asset_name": "builtin://emoji/shy_thanks.png",
        "alt": "[谢谢]",
        "cues": ("谢谢", "多谢", "不好意思", "感动", "谢谢你", "感谢"),
        "emotions": ("感谢", "害羞", "欣喜", "感动", "谦虚"),
        "intents": ("表达感谢", "开心收下", "夸奖回应"),
        "description": "被夸奖或受到帮助时害羞感谢的表情。",
    },
    "surprise": {
        "id": "surprise",
        "label": "惊喜感叹",
        "asset_name": "builtin://emoji/surprise.png",
        "alt": "[哇]",
        "cues": ("哇", "居然", "没想到", "竟然", "好厉害", "太强了"),
        "emotions": ("惊讶", "意外", "震惊", "惊喜", "赞叹"),
        "intents": ("感到意外", "惊喜反应", "夸赞惊叹"),
        "description": "听到厉害或意外消息时的惊喜表情。",
    },
}

_VOICE_REQUEST_RE = re.compile(
    r"(?:发(?:一条)?语音|用语音|语音(?:回复|说|讲|发)|念给我听|读给我听|讲给我听)"
)
_VOICE_WITH_TEXT_RE = re.compile(r"(?:带文字|顺便发文字|加文字|文字和语音|语音和文字)")

_OPEN_TO_CLOSE = {
    "(": ")",
    "（": "）",
    "[": "]",
    "【": "】",
    "《": "》",
    "{": "}",
    "「": "」",
    "『": "』",
}
_CLOSE_TO_OPEN = {v: k for k, v in _OPEN_TO_CLOSE.items()}
_QUOTE_CHARS = ('"', "“", "”")

_DISALLOW_SPLIT_RE = re.compile(r"```|`|https?://|(?:^|\n)\s*(?:[-*+]|\d+[.)]|#{1,6})\s")
_SENTENCE_END_CHARS = frozenset({"。", "！", "？", "!", "?", "~", "～"})


def resolve_adapter_capabilities(binding: Any, scope: str) -> dict[str, Any]:
    """Audit and return normalized adapter capabilities for a conversation scope."""
    selected = binding
    if binding is not None and hasattr(binding, "for_scope"):
        try:
            selected = binding.for_scope(scope)
        except StoreError:
            selected = None

    adapter_name = "unknown"
    if selected is not None:
        cls_name = type(selected).__name__
        if cls_name == "HostChannelIngress":
            adapter_name = "unknown"
        elif hasattr(selected, "account"):
            adapter_name = "aiocqhttp"
        elif cls_name == "OfficialQQIngress" or hasattr(selected, "application_id"):
            adapter_name = "qq_official"

    caps = dict(ADAPTER_CAPABILITIES.get(adapter_name, ADAPTER_CAPABILITIES["unknown"]))
    if selected is not None and callable(getattr(selected, "capabilities", None)):
        declared = selected.capabilities()
        if isinstance(declared, dict):
            caps.update(declared)
    caps.setdefault("adapter_name", adapter_name)

    # Allow live or mock platform instances to override verified per-instance capabilities.
    if selected is not None:
        override = getattr(selected, "yy_capabilities", None)
        if isinstance(override, dict):
            caps.update(override)
        ctx = getattr(selected, "context", None)
        inst_name = None
        try:
            inst_name = ScopeKey.parse(scope).platform_instance
        except ValueError:
            inst_name = None
        if ctx is not None and inst_name and callable(getattr(ctx, "get_platform_inst", None)):
            try:
                platform = ctx.get_platform_inst(inst_name)
            except Exception:
                platform = None
            plat_override = getattr(platform, "yy_capabilities", None) if platform is not None else None
            if isinstance(plat_override, dict):
                caps.update(plat_override)

    return caps


def detect_voice_request(user_text: str) -> str | None:
    """Return 'voice_with_text', 'voice_only', or None based on explicit user request."""
    if not user_text or not _VOICE_REQUEST_RE.search(user_text):
        return None
    if _VOICE_WITH_TEXT_RE.search(user_text):
        return "voice_with_text"
    return "voice_only"


def select_curated_emoji(
    reply_text: str,
    user_text: str = "",
    *,
    catalog: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Deterministically select a curated emoji when the reply tone calls for it."""
    entries = CURATED_EMOJIS if catalog is None else catalog
    if not entries or not reply_text:
        return None
    combined = f"{user_text}\n{reply_text}"
    for key in ("cheer", "smile", "nod"):
        item = entries.get(key)
        if item is None:
            continue
        cues = item.get("cues") or ()
        if any(cue in reply_text for cue in cues):
            return dict(item)
    if any(word in combined for word in ("发个表情", "来个表情", "表情包")):
        for key in ("smile", "nod", "cheer"):
            if key in entries:
                return dict(entries[key])
    return None


def _cosine_similarity(vec_a: Any, vec_b: Any) -> float:
    """Compute bounded cosine similarity for optional vector-based emoji matching."""
    if not vec_a or not vec_b or len(vec_a) != len(vec_b):
        return 0.0
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for a, b in zip(vec_a, vec_b):
        fa = float(a)
        fb = float(b)
        dot += fa * fb
        norm_a += fa * fa
        norm_b += fb * fb
    if norm_a <= 0.0 or norm_b <= 0.0:
        return 0.0
    return dot / (math.sqrt(norm_a) * math.sqrt(norm_b))


def select_semantic_emoji(
    reply_text: str,
    user_text: str = "",
    *,
    decision_emotion: str = "",
    decision_intent: str = "",
    recent_emoji_ids: tuple[str, ...] | list[str] = (),
    catalog: dict[str, dict[str, Any]] | list[dict[str, Any]] | tuple[dict[str, Any], ...] | None = None,
    query_vector: list[float] | tuple[float, ...] | None = None,
    min_score: float = 1.0,
) -> dict[str, Any] | None:
    """Match an allowlisted emoji by decision emotion/intent/text and optional vector, with cooldown dedup."""
    if not reply_text and not decision_emotion and not decision_intent:
        return None
    if catalog is None:
        candidates = list(SEMANTIC_CURATED_EMOJIS.values())
    elif isinstance(catalog, dict):
        candidates = list(catalog.values())
    else:
        candidates = list(catalog)
    if not candidates:
        return None

    recent = {str(eid) for eid in recent_emoji_ids if eid}
    combined = f"{user_text or ''}\n{reply_text or ''}"
    emotion_ctx = (decision_emotion or "").strip()
    intent_ctx = (decision_intent or "").strip()
    explicit_request = any(
        word in combined for word in ("发个表情", "来个表情", "表情包")
    )

    best_item: dict[str, Any] | None = None
    best_score = 0.0
    for item in candidates:
        emoji_id = str(item.get("id") or "")
        if not emoji_id or emoji_id in recent:
            continue
        score = 0.0
        emotions = tuple(str(e) for e in (item.get("emotions") or ()) if e)
        intents = tuple(str(i) for i in (item.get("intents") or ()) if i)
        cues = tuple(str(c) for c in (item.get("cues") or ()) if c)

        if emotion_ctx:
            for tag in emotions:
                if tag in emotion_ctx or emotion_ctx in tag:
                    score += 2.5
        if intent_ctx:
            intent_hits = 0.0
            for phrase in (*emotions, *intents, *cues):
                if phrase and (phrase in intent_ctx or intent_ctx in phrase):
                    intent_hits += 1.5
            score += min(4.5, intent_hits)
        lexical_hits = 0.0
        for token in (*cues, *emotions):
            if token and token in combined:
                lexical_hits += 1.0
        score += min(3.0, lexical_hits)
        item_vec = item.get("vector") or item.get("embedding")
        if query_vector and item_vec:
            cos = _cosine_similarity(query_vector, item_vec)
            if cos > 0.0:
                score += 3.0 * cos
        if explicit_request and score == 0.0:
            score = 1.0

        if score > best_score:
            best_score = score
            best_item = item

    if best_item is None or best_score < min_score:
        return None
    picked = dict(best_item)
    picked["semantic_score"] = round(best_score, 3)
    return picked


def apply_addressee_fallback(text: str, addressee: str | None) -> str:
    """Naturally prepend addressee when quoting is unavailable without inventing noise."""
    if not text or not addressee:
        return text
    clean_name = addressee.strip()
    if not clean_name:
        return text
    stripped = text.lstrip()
    if stripped.startswith((clean_name, f"@{clean_name}")):
        return text
    return f"{clean_name}，{text}"


def plan_quote(
    conn,
    *,
    scope: str,
    source_evidence_id: str,
    source_external_id: str | None,
    purpose: str,
    quote_mode: str,
    capabilities: dict[str, Any],
) -> dict[str, Any]:
    """Decide whether segment 0 should carry a native quote or safe fallback."""
    if purpose not in ("direct", "proactive"):
        return {
            "quote_state": "none",
            "quote_target_id": None,
            "quote_evidence_id": None,
            "quote_addressee": None,
        }

    scope_key = ScopeKey.parse(scope)
    anchor = conn.execute(
        "SELECT id, scope, status, actor_id, ingest_seq, occurred_at "
        "FROM yy_evidence WHERE id=? AND scope=?",
        (source_evidence_id, scope),
    ).fetchone()
    if anchor is None or anchor["status"] != "active" or not source_external_id:
        return {
            "quote_state": "fallback_anchor_invalid",
            "quote_target_id": None,
            "quote_evidence_id": None,
            "quote_addressee": None,
        }

    obs = conn.execute(
        "SELECT display_name, reply_to FROM yy_message_observations WHERE evidence_id=?",
        (source_evidence_id,),
    ).fetchone()
    actor_fallback = anchor["actor_id"].split(":", 1)[-1]
    addressee = (
        obs["display_name"].strip()
        if obs is not None and obs["display_name"] and obs["display_name"].strip()
        else actor_fallback
    )

    if quote_mode == "always_directed" and purpose == "direct":
        needs_quote = True
    else:
        if scope_key.conversation_type != "group":
            needs_quote = False
        else:
            has_newer = bool(
                conn.execute(
                    "SELECT 1 FROM yy_evidence "
                    "WHERE scope=? AND kind='message' AND status='active' AND ingest_seq>? LIMIT 1",
                    (scope, anchor["ingest_seq"]),
                ).fetchone()
            )
            recent_actors = {
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT actor_id FROM yy_evidence "
                    "WHERE scope=? AND kind='message' AND status='active' AND occurred_at>=? "
                    "ORDER BY ingest_seq DESC LIMIT 8",
                    (scope, max(0, int(anchor["occurred_at"]) - 300_000)),
                ).fetchall()
            }
            multi_person = len(recent_actors) >= 2
            replied_old = bool(obs is not None and obs["reply_to"])
            needs_quote = has_newer or multi_person or replied_old

    if not needs_quote:
        return {
            "quote_state": "skipped_not_needed",
            "quote_target_id": None,
            "quote_evidence_id": None,
            "quote_addressee": addressee,
        }

    if capabilities.get("native_quote"):
        return {
            "quote_state": "planned",
            "quote_target_id": source_external_id,
            "quote_evidence_id": source_evidence_id,
            "quote_addressee": addressee,
        }

    return {
        "quote_state": "fallback_no_capability",
        "quote_target_id": None,
        "quote_evidence_id": None,
        "quote_addressee": addressee,
    }


def _protected_indices(text: str) -> set[int]:
    """Return character indices inside brackets, quotes, or kaomoji that must stay whole."""
    protected: set[int] = set()
    stack: list[tuple[str, int]] = []
    double_quote_start: int | None = None
    cn_quote_start: int | None = None

    for idx, ch in enumerate(text):
        if ch in _OPEN_TO_CLOSE:
            stack.append((ch, idx))
        elif ch in _CLOSE_TO_OPEN:
            expected_open = _CLOSE_TO_OPEN[ch]
            for pos in range(len(stack) - 1, -1, -1):
                if stack[pos][0] == expected_open:
                    _, start = stack[pos]
                    del stack[pos:]
                    protected.update(range(start, idx + 1))
                    break
        elif ch == '"':
            if double_quote_start is None:
                double_quote_start = idx
            else:
                protected.update(range(double_quote_start, idx + 1))
                double_quote_start = None
        elif ch == "“":
            cn_quote_start = idx
        elif ch == "”" and cn_quote_start is not None:
            protected.update(range(cn_quote_start, idx + 1))
            cn_quote_start = None

    # Protect any unclosed bracket tail as well so unmatched brackets are never torn apart.
    if stack:
        protected.update(range(stack[0][1], len(text)))
    if cn_quote_start is not None:
        protected.update(range(cn_quote_start, len(text)))
    return protected


def split_casual_bubbles(
    text: str,
    *,
    max_segments: int = 2,
    scene_key: str = "group",
    has_work: bool = False,
    purpose: str = "direct",
) -> tuple[list[str], str]:
    """Optionally split a casual message at one natural complete boundary (max 2 bubbles)."""
    if (
        max_segments <= 1
        or purpose == "service_notification"
        or has_work
        or scene_key == "long_answer"
        or len(text.strip()) < 24
        or _DISALLOW_SPLIT_RE.search(text)
    ):
        return [text], "single"

    protected = _protected_indices(text)
    mid = len(text) / 2.0
    candidates: list[tuple[float, int]] = []

    i = 0
    while i < len(text) - 1:
        if i in protected:
            i += 1
            continue
        ch = text[i]
        split_at = None
        if ch in _SENTENCE_END_CHARS:
            # Consume adjacent trailing sentence punctuation like '？！' or '～～'
            j = i + 1
            while j < len(text) and text[j] in _SENTENCE_END_CHARS and j not in protected:
                j += 1
            split_at = j
        elif ch == "\n":
            j = i + 1
            while j < len(text) and text[j] == "\n":
                j += 1
            split_at = j

        if split_at is not None and split_at < len(text):
            left = text[:split_at].strip()
            right = text[split_at:].strip()
            if len(left) >= 6 and len(right) >= 6:
                candidates.append((abs(split_at - mid), split_at))
            i = split_at
            continue
        i += 1

    if not candidates:
        return [text], "single"

    _, best = min(candidates, key=lambda item: item[0])
    seg0 = text[:best].rstrip()
    seg1 = text[best:].lstrip()
    if not seg0 or not seg1:
        return [text], "single"
    return [seg0, seg1], "casual_dual"


def split_long_segments(text: str, *, segment_size: int = 4096) -> list[str]:
    """Split text exceeding segment_size without dropping or reordering characters."""
    if segment_size < 1:
        raise StoreError("INVALID_INPUT")
    if len(text) <= segment_size:
        return [text]
    segments: list[str] = []
    pos = 0
    total = len(text)
    while pos < total:
        end = min(total, pos + segment_size)
        if end < total:
            min_cut = pos + max(1, (segment_size * 3) // 4)
            cut = None
            for marker in ("\n\n", "\n", "。", "！", "？", "! ", "? "):
                found = text.rfind(marker, min_cut, end)
                if found != -1 and found + len(marker) > pos:
                    cut = found + len(marker)
                    break
            if cut is not None:
                end = cut
        segments.append(text[pos:end])
        pos = end
    return segments


def compute_typing_delay_ms(text: str, *, max_ms: int = DEFAULT_TYPING_DELAY_MAX_MS) -> int:
    """Compute a deterministic bounded typing delay in milliseconds."""
    if not text or max_ms <= 0:
        return 0
    return min(int(max_ms), max(100, len(text) * 45))


def build_capacity_limitation_notice(*, original_chars: int, max_chars: int) -> str:
    """Build an explicit non-truncated notice when adapter lacks capacity for full delivery."""
    return (
        f"当前通道单条最多仅支持 {max_chars} 字且暂不支持分段或原文文件附件，"
        f"原稿共 {original_chars} 字，无法在保持原文完整的前提下直接发出。"
    )


def build_work_attachment_summary(*, title: str | None, original_chars: int) -> str:
    """Build a short cover message when full work text is attached as a file."""
    label = f"《{title}》" if title else "原稿"
    return f"完整{label}共 {original_chars} 字，已通过原文文件附件发出，请查收。"


def qq_expression_metadata() -> dict[str, dict[str, Any]]:
    """Export visual-config Chinese schema metadata for Batch 4 QQ expression settings."""
    return {
        "qq_quote_enabled": {
            "key": "qq_quote_enabled",
            "label": "QQ 条件原生引用",
            "description": "群聊多人同题或接续旧消息时，仅在首段使用经验证的源消息原生引用；不支持原生引用时自动退回点明对象。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1（按各适配器 native_quote 能力门控）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后保持现有纯文本与上下文引用标记，不发送原生引用段",
        },
        "qq_quote_mode": {
            "key": "qq_quote_mode",
            "label": "QQ 引用触发策略",
            "description": "conditional 仅在群聊多人同题或回复旧消息时附带引用；always_directed 对全部定向直答首段附带引用。",
            "type": "select",
            "options": list(QUOTE_MODES),
            "default": DEFAULT_QUOTE_MODE,
            "scope": "qq_quote_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认 conditional",
        },
        "multi_segment_delivery_enabled": {
            "key": "multi_segment_delivery_enabled",
            "label": "QQ 多段安全投递与长稿适配",
            "description": "控制同一次回复是否允许按多段安全发送；保留事件与语音段投递句柄直至末段完成，长回答按现有策略切分，单条通道（如微信/未核验官方 QQ）保持单条兼容。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1（受各适配器能力上限门控）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后退回原 4096 字符拒绝门与单段直发路径",
        },
        "casual_bubble_split_enabled": {
            "key": "casual_bubble_split_enabled",
            "label": "闲聊自然气泡分段",
            "description": "仅在允许的闲聊场景下接受模型给出的有序气泡列表（首批上限 1–2 个气泡）；长答、链接、引用、代码块、列表、语音与作品仍按原完整规则或长度策略处理。",
            "type": "boolean",
            "default": False,
            "scope": "依赖 multi_segment_delivery_enabled=true",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后退回单条完整文字回复",
        },
        "casual_bubble_max_segments": {
            "key": "casual_bubble_max_segments",
            "label": "闲聊最大气泡数（1–2）",
            "description": "首轮限制单次闲聊气泡上限（1 表示单条，2 表示最多 2 个气泡；不影响长答分段策略）。",
            "type": "integer",
            "default": DEFAULT_CASUAL_BUBBLE_MAX_SEGMENTS,
            "min": 1,
            "max": 2,
            "unit": "条",
            "scope": "casual_bubble_split_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认值 2 条",
        },
        "typing_simulation_enabled": {
            "key": "typing_simulation_enabled",
            "label": "气泡间隔模拟打字（非阻塞）",
            "description": "多气泡第 2 段以后通过 outbox.next_run_at 非阻塞排期，绝不占住后续定向提问执行通道。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后多段立即可调度发送",
        },
        "typing_delay_max_ms": {
            "key": "typing_delay_max_ms",
            "label": "单段打字延时上限（毫秒）",
            "description": "多气泡段间模拟打字的最大延时上界（毫秒）。",
            "type": "integer",
            "default": DEFAULT_TYPING_DELAY_MAX_MS,
            "min": 100,
            "max": 5000,
            "unit": "ms",
            "scope": "typing_simulation_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认值 1500ms",
        },
        "qq_emoji_enabled": {
            "key": "qq_emoji_enabled",
            "label": "会话授权精选表情",
            "description": "仅在白名单同意会话的轻量互动中附带精选表情，且受适配器 emoji_image 能力门控；不可用时退回文字。",
            "type": "boolean",
            "default": False,
            "scope": "仅 qq_emoji_allowed_scopes 列表内会话",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后仅发文字回复",
        },
        "qq_emoji_allowed_scopes": {
            "key": "qq_emoji_allowed_scopes",
            "label": "允许精选表情会话白名单",
            "description": "逐会话精确 scope 列表（如 official/app-123/group/group-456），未在列表内绝不发送表情。",
            "type": "string_list",
            "default": [],
            "scope": "mvp0-plugin-qq-v1",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "清空列表即停用所有会话表情",
        },
        "qq_voice_enabled": {
            "key": "qq_voice_enabled",
            "label": "按需语音表达（能力门控）",
            "description": "仅在明确请求语音/朗读且语音合成与适配器 voice_record 均可用时发送语音；提交前不可用安全退回文字。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1（须经适配器 voice_record 核验）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后所有请求均只以文字回答",
        },
    }
