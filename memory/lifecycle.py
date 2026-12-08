"""Memory 2.0 durability tiers, person-modulated decay, open-loop TTL, and impression formatting."""

from __future__ import annotations

import re
from typing import Literal

DAY_MS = 86_400_000
OPEN_LOOP_TTL_MS = 30 * DAY_MS

DURABILITY_HALF_LIFE_MS: dict[str, int | None] = {
    "ephemeral": 1 * DAY_MS,
    "short": 14 * DAY_MS,
    "normal": 120 * DAY_MS,
    "durable": 730 * DAY_MS,
    "pinned": None,
}

_OPEN_LOOP_PATTERN = re.compile(
    r"(?:打算|准备|计划|待办|约好|回头|下周|下次|找时间|等会儿|改天)"
)
_EPHEMERAL_PATTERN = re.compile(r"(?:今晚|今天临时|刚点了|临时|刚才|马上|等下)")
_PINNED_PATTERN = re.compile(r"(?:忌口|过敏|生日|老家|名字叫|最讨厌)")


def infer_lifecycle(candidate, *, occurred_at: int, now_ms: int) -> dict:
    """Infer or validate durability tier and open-loop expiry for a committed claim."""
    tier = getattr(candidate, "durability_tier", None)
    if tier not in DURABILITY_HALF_LIFE_MS:
        memory_kind = getattr(candidate, "memory_kind", "ordinary")
        importance = int(getattr(candidate, "importance", 50) or 50)
        text = f"{getattr(candidate, 'aspect', '')} {getattr(candidate, 'value', '')} {getattr(candidate, 'condition_key', '')}"
        if importance >= 90 or _PINNED_PATTERN.search(text):
            tier = "pinned"
        elif memory_kind == "important" or importance >= 75:
            tier = "durable"
        elif memory_kind == "trivial" and _EPHEMERAL_PATTERN.search(text):
            tier = "ephemeral"
        elif memory_kind == "trivial":
            tier = "short"
        else:
            tier = "normal"

    explicit_open_loop = getattr(candidate, "open_loop", None)
    text = f"{getattr(candidate, 'condition_key', '')} {getattr(candidate, 'value', '')}"
    if explicit_open_loop is None:
        is_open_loop = bool(_OPEN_LOOP_PATTERN.search(text))
    else:
        is_open_loop = bool(explicit_open_loop)

    expires_at = (occurred_at + OPEN_LOOP_TTL_MS) if is_open_loop else None
    return {
        "durability_tier": tier,
        "open_loop": 1 if is_open_loop else 0,
        "expires_at": expires_at,
        "updated_at": now_ms,
    }


def effective_retention(
    *,
    age_ms: int,
    tier: str = "normal",
    person_decay_factor: float = 1.0,
    open_loop: bool = False,
    expires_at: int | None = None,
    resolved_at: int | None = None,
    now_ms: int = 0,
) -> float:
    """Compute bounded retention [0.0, 1.0] modulated by durability and person weight."""
    if open_loop and resolved_at is None and expires_at is not None and now_ms > expires_at:
        return 0.0
    half_life = DURABILITY_HALF_LIFE_MS.get(tier, DURABILITY_HALF_LIFE_MS["normal"])
    if half_life is None:
        return 1.0
    if age_ms <= 0:
        return 1.0
    scaled_half_life = max(1.0, float(half_life) * max(0.25, float(person_decay_factor)))
    decayed = 0.5 ** (float(age_ms) / scaled_half_life)
    return max(0.05, min(1.0, decayed))


def classify_clarity(retention: float) -> Literal["clear", "fuzzy", "faded"]:
    """Map retention probability into clear / fuzzy / faded prompt presentation bands."""
    if retention >= 0.45:
        return "clear"
    if retention >= 0.15:
        return "fuzzy"
    return "faded"


def format_humanized_memory_lines(items: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split dynamic memory items into clear lines and fuzzy impression lines.

    Never emits raw timestamps, similarity floats, or retention scores into prompt text.
    """
    clear_items: list[dict] = []
    fuzzy_items: list[dict] = []
    for item in items:
        clarity = item.get("clarity")
        if clarity == "faded":
            continue
        if clarity == "fuzzy":
            raw_text = str(item.get("text", "")).strip()
            fuzzy_item = {
                **item,
                "text": "[模糊印象：时间较久，只记得大概，不要装作记得每个细节] " + raw_text,
            }
            fuzzy_items.append(fuzzy_item)
        else:
            clear_items.append(item)
    return clear_items, fuzzy_items


def memory_v2_metadata() -> dict:
    """Describe W2 Memory 2.0 toggles for the AstrBot settings dashboard."""
    return {
        "fields": [
            {
                "key": "memory_vector_enabled",
                "label": "启用语义向量召回",
                "type": "boolean",
                "default": False,
                "requires": ["memory_enabled", "embedding"],
                "description": "在 FTS5 词法检索之外启用授权 Embedding 向量召回，并在失败时自动退化。",
                "applies_to": "所有启用记忆的会话",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "memory_humanization_enabled",
                "label": "启用拟人化衰减与模糊印象",
                "type": "boolean",
                "default": False,
                "requires": ["memory_enabled"],
                "description": "按 5 档耐久度与人物关系系数计算记忆衰减，将陈旧记忆标为模糊印象。",
                "applies_to": "所有启用记忆的会话",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "person_card_enabled",
                "label": "启用人卡分量注入",
                "type": "boolean",
                "default": False,
                "requires": ["memory_enabled"],
                "description": "按 6 档人物权重组织授权的 <person_memory> 对话人卡。",
                "applies_to": "所有启用记忆的会话",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "self_experience_enabled",
                "label": "启用自身经历与感悟",
                "type": "boolean",
                "default": False,
                "requires": ["memory_enabled"],
                "description": "提炼盈盈自身去隐私化感悟用于跨群连续人设，支持撤回/重置级联失效。",
                "applies_to": "所有启用记忆的会话",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "memory_drain_enabled",
                "label": "启用长尾会话自动排空整理",
                "type": "boolean",
                "default": False,
                "requires": ["memory_enabled"],
                "description": "低频会话证据超过 48 小时且满 2 条时轮转排空归档。",
                "applies_to": "所有启用记忆的会话",
                "takes_effect": "插件重载后生效",
            },
        ],
        "embedding_schema": {
            "label": "语义向量模型 (Embedding)",
            "description": "用于记忆向量化与语义召回；支持 AstrBot 托管模型或独立 OpenAI /embeddings 连接。",
            "type": "embedding_model",
            "default": None,
            "host_role": "embedding",
            "applies_to": "语义向量记忆索引与召回",
            "takes_effect": "插件重载后生效",
        },
    }
