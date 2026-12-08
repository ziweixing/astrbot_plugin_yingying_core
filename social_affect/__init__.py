"""W3 Social Affect & Lightweight Living-Rhythm Domain Package."""

from __future__ import annotations

from .chronotype import ChronotypeState, collect_real_activities, describe_chronotype_state
from .group_mood import (
    MOOD_LABELS,
    GroupMoodSnapshot,
    assess_group_mood,
    decay_tension,
    format_group_mood_guidance,
    load_group_mood_snapshot,
    save_group_mood_snapshot,
)
from .joke_boundary import (
    DO_NOT_JOKE_THRESHOLD,
    JOKE_HALF_LIFE_MS,
    JokeBoundaryState,
    apply_boundary_signal,
    decay_sensitivity,
    detect_joke_pushback,
    format_joke_boundary_guidance,
    read_joke_boundary,
    record_joke_boundary_signal,
)
from .reply_temperature import (
    ReplyTemperatureDecision,
    compute_reply_temperature,
    format_reply_temperature_guidance,
)

SOCIAL_AFFECT_HEADER = "[社交语境与分寸参考]"

__all__ = [
    "ChronotypeState",
    "DO_NOT_JOKE_THRESHOLD",
    "GroupMoodSnapshot",
    "JOKE_HALF_LIFE_MS",
    "JokeBoundaryState",
    "MOOD_LABELS",
    "ReplyTemperatureDecision",
    "SOCIAL_AFFECT_HEADER",
    "apply_boundary_signal",
    "assess_group_mood",
    "collect_real_activities",
    "compute_reply_temperature",
    "decay_sensitivity",
    "decay_tension",
    "describe_chronotype_state",
    "detect_joke_pushback",
    "format_group_mood_guidance",
    "format_joke_boundary_guidance",
    "format_reply_temperature_guidance",
    "load_group_mood_snapshot",
    "read_joke_boundary",
    "record_joke_boundary_signal",
    "save_group_mood_snapshot",
    "social_affect_metadata",
]


def social_affect_metadata() -> dict:
    """Field metadata exposed to SettingsView for W3 toggles."""
    return {
        "fields": [
            {
                "key": "group_mood_enabled",
                "label": "群氛围与社交紧张度感知",
                "type": "boolean",
                "default": False,
                "description": "统计近 30 分钟群内消息信号识别 6 类氛围与紧张度，火药味或严肃场景自动抑制玩梗并倾向沉默。",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "joke_boundary_enabled",
                "label": "按人玩笑边界护栏",
                "type": "boolean",
                "default": False,
                "description": "记录成员撤回及明确反对玩笑信号（14 天半衰期衰减），达标后自动避免对该成员玩梗。",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "reply_temperature_enabled",
                "label": "回复温度与轻量节律",
                "type": "boolean",
                "default": False,
                "description": "结合人物分量上限、边界检测与真实后台状态输出四档回复姿态与时段提醒（不编造日常剧本）。",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "private_burst_merge_enabled",
                "label": "私聊连发合并防补答",
                "type": "boolean",
                "default": False,
                "description": "对方私聊短时连发多句且前一条尚未处理时自动合并为一条综合语境回应，避免刚回完下一句又补答上一句。",
                "takes_effect": "插件重载后生效",
            },
            {
                "key": "group_expression_auto_candidates_enabled",
                "label": "同群表达半自动候选池",
                "type": "boolean",
                "default": False,
                "requires": ["group_expression_enabled"],
                "description": "在群聊整理后收集本群高频短语进入待审核候选表，经「盈盈身边人」确认后才启用。",
                "takes_effect": "插件重载后生效",
            },
        ]
    }
