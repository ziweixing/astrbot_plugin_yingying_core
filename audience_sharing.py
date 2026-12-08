"""Batch 5: Unified audience isolation, link normalization, coverage reports, and autonomous sharing gates."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

DEFAULT_LINK_PREREAD_DAILY_LIMIT = 5
DEFAULT_SHARE_QUIET_HOURS_START = 23
DEFAULT_SHARE_QUIET_HOURS_END = 8
DEFAULT_SHARE_FOLLOWUP_WINDOW_MS = 1_800_000
AUTONOMOUS_SHARE_MODES = ("legacy", "off", "gated")

_TRACKING_PARAM_PREFIXES = ("utm_", "share_", "spm", "from_")
_TRACKING_PARAM_NAMES = frozenset(
    {
        "spm_id_from",
        "vd_source",
        "from_spmid",
        "bbid",
        "ts",
        "buvid",
        "mid",
        "is_story_h5",
        "up_id",
        "unique_k",
        "plat_id",
        "rt",
        "tdsourcetag",
        "referer",
    }
)
_BILIBILI_URL_RE = re.compile(
    r"https?://(?:(?:www\.|m\.)?bilibili\.com/[^\s<>\"'\]）)]+|b23\.tv/[0-9A-Za-z_-]+(?:\?[^\s<>\"'\]）)]+)?)",
    re.IGNORECASE,
)
_BVID_PATH_RE = re.compile(r"/(?:video/)?(BV[0-9A-Za-z]{10})(?:/|$)", re.IGNORECASE)
_BVID_MENTION_RE = re.compile(r"(?<![0-9A-Za-z])(BV[0-9A-Za-z]{10})(?![0-9A-Za-z])")


def mentioned_bvids(text: str) -> set[str]:
    """Recognize complete case-sensitive BV identifiers in conversation text."""
    return set(_BVID_MENTION_RE.findall(text))

_POSITIVE_MOOD_WORDS = (
    "开心",
    "高兴",
    "欢喜",
    "欣喜",
    "轻松",
    "愉快",
    "振奋",
    "满意",
    "暖心",
    "期待",
    "有趣",
    "爽快",
    "元气",
    "好心情",
)
_CALM_MOOD_WORDS = (
    "平静",
    "安稳",
    "淡然",
    "安静",
    "放松",
    "柔和",
    "发呆",
)
_LOW_MOOD_WORDS = (
    "低落",
    "难过",
    "失落",
    "沮丧",
    "郁闷",
    "累",
    "疲惫",
    "烦躁",
    "委屈",
    "紧张",
    "焦虑",
    "遗憾",
    "担心",
    "叹气",
)


def abstract_cross_scope_mood(text: str, *, fading: bool = False) -> str:
    """Distill a short abstract tone cue from mood text without leaking entities, events, topics, or places."""
    raw = text or ""
    if any(word in raw for word in _LOW_MOOD_WORDS):
        cue = "心情略有一点疲倦和收敛，说话温和轻声即可"
    elif any(word in raw for word in _POSITIVE_MOOD_WORDS):
        cue = "最近整体心情轻快柔和，说话带一点轻松感"
    elif any(word in raw for word in _CALM_MOOD_WORDS):
        cue = "当下情绪平稳安静，保持自然舒缓语气即可"
    else:
        cue = "带有短暂的个人情绪余韵，保持自然口吻，不提及具体经历或他人情况"
    if fading:
        return f"抽象语气提示（余韵渐退）：{cue}"
    return f"抽象语气提示：{cue}"


def normalize_share_url(url: str) -> str:
    """Normalize Bilibili/web URLs by stripping tracking query parameters, fragments, and trailing slashes."""
    raw = (url or "").strip()
    if not raw:
        return ""
    parsed = urlparse(raw)
    scheme = (parsed.scheme or "https").lower()
    netloc = parsed.netloc.lower()
    if netloc == "m.bilibili.com":
        netloc = "www.bilibili.com"
    path = parsed.path or ""
    if "bilibili.com" in netloc:
        m = _BVID_PATH_RE.search(path)
        if m:
            path = f"/video/{m.group(1)}"
    path = path.rstrip("/") or "/"

    kept_params = []
    is_bili = "bilibili.com" in netloc
    for k, v in parse_qsl(parsed.query, keep_blank_values=False):
        kl = k.lower()
        if kl in _TRACKING_PARAM_NAMES or any(
            kl.startswith(prefix) for prefix in _TRACKING_PARAM_PREFIXES
        ):
            continue
        if is_bili and kl == "p":
            raw_p = v.strip()
            if raw_p.isdigit():
                p_val = int(raw_p)
                if p_val > 1:
                    kept_params.append(("p", str(p_val)))
            continue
        kept_params.append((k, v))
    kept_params.sort(key=lambda item: (item[0], item[1]))
    query = urlencode(kept_params)
    return urlunparse((scheme, netloc, path, "", query, ""))


def extract_bilibili_links(text: str) -> tuple[dict[str, str], ...]:
    """Extract and deduplicate Bilibili links from plain message text."""
    seen: set[str] = set()
    found: list[dict[str, str]] = []
    for match in _BILIBILI_URL_RE.finditer(text or ""):
        raw = match.group(0).rstrip(".,;!?，。；！？")
        norm = normalize_share_url(raw)
        if not norm or norm in seen:
            continue
        seen.add(norm)
        found.append({"url": raw[:512], "title": ""})
    return tuple(found)


def build_reading_coverage_summary(
    *,
    duration: float | int | None,
    transcript: dict[str, Any] | None,
    windows: list | tuple,
) -> dict[str, Any]:
    """Separate verified subtitles, sampled preview windows, and unobserved ranges cleanly."""
    observed_segments: list[list[float]] = []
    for entry in windows or ():
        if isinstance(entry, tuple):
            options = entry[0]
            observation = entry[2] if len(entry) > 2 else None
        else:
            options = entry
            observation = None
        if isinstance(observation, dict) and observation.get("status") not in (
            None,
            "observed",
        ):
            continue
        inspected = (
            observation.get("inspection_window")
            if isinstance(observation, dict)
            else None
        )
        if (
            isinstance(inspected, (list, tuple))
            and len(inspected) == 2
            and isinstance(inspected[0], (int, float))
            and isinstance(inspected[1], (int, float))
            and inspected[1] > inspected[0]
        ):
            start = round(float(inspected[0]), 2)
            end = round(float(inspected[1]), 2)
            observed_segments.append([start, end])
            continue
        if isinstance(options, dict) and "start" in options and "end" in options:
            start = round(float(options["start"]), 2)
            end = round(float(options["end"]), 2)
            if end > start:
                observed_segments.append([start, end])
    observed_segments.sort(key=lambda pair: (pair[0], pair[1]))

    # Merge overlapping intervals for uncovered calculation
    merged: list[list[float]] = []
    for seg in observed_segments:
        if not merged or seg[0] > merged[-1][1]:
            merged.append([seg[0], seg[1]])
        else:
            merged[-1][1] = max(merged[-1][1], seg[1])

    dur = float(duration or 0)
    uncovered_ranges: list[list[float]] = []
    if dur > 0:
        cursor = 0.0
        for start, end in merged:
            clamped_start = max(0.0, min(dur, start))
            clamped_end = max(0.0, min(dur, end))
            if clamped_start > cursor:
                uncovered_ranges.append([round(cursor, 2), round(clamped_start, 2)])
            cursor = max(cursor, clamped_end)
        if cursor < dur:
            uncovered_ranges.append([round(cursor, 2), round(dur, 2)])

    verified_subtitles = (
        {
            "available": True,
            "language": transcript.get("language"),
            "cues": transcript.get("cues"),
            "covers_seconds": transcript.get("covers_seconds"),
            "truncated": bool(transcript.get("truncated")),
        }
        if transcript
        else {"available": False}
    )
    sub_desc = (
        f"可验证字幕：{transcript.get('language', 'unknown')}（{transcript.get('cues', 0)}条"
        f"{'，超长截断' if transcript.get('truncated') else ''}）"
        if transcript
        else "可验证字幕：无可用字幕轨"
    )
    win_desc = (
        "已采样画面片段："
        + ("、".join(f"{s:.0f}-{e:.0f}s" for s, e in merged) if merged else "无")
    )
    uncov_desc = (
        "未观察画面区间："
        + (
            "、".join(f"{s:.0f}-{e:.0f}s" for s, e in uncovered_ranges)
            if uncovered_ranges
            else "无" if dur > 0 else "未知总时长"
        )
    )
    note_suffix = f"\n[可观察范围声明] {sub_desc}；{win_desc}；{uncov_desc}。结论仅限上述已观察范围。"
    return {
        "coverage_mode": "preview",
        "verified_subtitles": verified_subtitles,
        "observed_segments": merged,
        "uncovered_ranges": uncovered_ranges,
        "note_suffix": note_suffix,
    }


def is_in_quiet_hours(
    now_ms: int,
    start_hour: int,
    end_hour: int,
    *,
    tz_offset_hours: int = 8,
) -> bool:
    """Check whether local wall-clock hour falls within [start_hour, end_hour)."""
    if start_hour == end_hour:
        return False
    tz = timezone(timedelta(hours=tz_offset_hours))
    local_hour = datetime.fromtimestamp(now_ms / 1000, tz).hour
    if start_hour < end_hour:
        return start_hour <= local_hour < end_hour
    return local_hour >= start_hour or local_hour < end_hour


def autonomous_sharing_metadata() -> dict[str, dict[str, Any]]:
    """Export Chinese visual-config schema metadata for Batch 5 audience & autonomous sharing."""
    return {
        "audience_isolation_enabled": {
            "key": "audience_isolation_enabled",
            "label": "统一受众隔离与作品发布门控",
            "description": "修复静默风险 2：跨会话心情仅传抽象语气提示，私密看法与未显式发布草稿不泄露到其他群聊或私聊。",
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后退回原有跨作用域读取逻辑（已保存发布记录保留）",
        },
        "link_preread_enabled": {
            "key": "link_preread_enabled",
            "label": "同意会话链接规范化预读",
            "description": "仅对白名单同意会话的新分享链接做规范化去重预读，受每日预算控制，区分可验证字幕/片段与未观察区间。",
            "type": "boolean",
            "default": False,
            "scope": "仅 link_preread_allowed_scopes 白名单内会话",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后停止按白名单预读新链接，已保存观察成果仍按原授权可查",
        },
        "link_preread_allowed_scopes": {
            "key": "link_preread_allowed_scopes",
            "label": "允许链接预读的会话白名单",
            "description": "允许自动预读 B 站/分享链接的精确会话 scope 列表；撤销授权立即拦截后续入队与待执行预读。",
            "type": "string_list",
            "default": [],
            "scope": "link_preread_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "清空列表即停用白名单预读",
        },
        "link_preread_daily_limit": {
            "key": "link_preread_daily_limit",
            "label": "每日链接预读上限",
            "description": "24 小时内允许触发的链接预读任务总数上限，防止刷屏链接消耗媒体与视觉配额。",
            "type": "integer",
            "default": DEFAULT_LINK_PREREAD_DAILY_LIMIT,
            "min": 0,
            "max": 100,
            "unit": "次/天",
            "scope": "link_preread_enabled=true 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认值 5 次/天",
        },
        "autonomous_share_mode": {
            "key": "autonomous_share_mode",
            "label": "自主分享模式",
            "description": "legacy 保持原有分享路径；off 彻底停止自主对外分享；gated 在顺势/独立分享时严格检查静默时段、对方等待状态、作品受众与一次未接续即收住。",
            "type": "select",
            "options": list(AUTONOMOUS_SHARE_MODES),
            "default": "legacy",
            "scope": "mvp0-plugin-qq-v1（需同时开启 memory_enabled 与 m4_enabled）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "切为 off 立即停止自主分享，切回 legacy 退回原逻辑",
        },
        "autonomous_share_allowed_scopes": {
            "key": "autonomous_share_allowed_scopes",
            "label": "允许自主开话头分享的会话白名单",
            "description": "autonomous_share_mode=gated 时仅允许向白名单内会话主动分享新进展；列表为空时不对任何会话自主分享。",
            "type": "string_list",
            "default": [],
            "scope": "autonomous_share_mode=gated 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "移除某会话或清空列表即立刻停止对应自主分享，保留已保存作品",
        },
        "share_quiet_hours_start": {
            "key": "share_quiet_hours_start",
            "label": "自主分享静默开始时段（小时）",
            "description": "北京时间（UTC+8）自主分享免打扰起始小时（0–23，与结束相等表示不启用静默时段）。",
            "type": "integer",
            "default": DEFAULT_SHARE_QUIET_HOURS_START,
            "min": 0,
            "max": 23,
            "unit": "时",
            "scope": "autonomous_share_mode=gated 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认 23 时",
        },
        "share_quiet_hours_end": {
            "key": "share_quiet_hours_end",
            "label": "自主分享静默结束时段（小时）",
            "description": "北京时间（UTC+8）自主分享免打扰结束小时（0–23）。",
            "type": "integer",
            "default": DEFAULT_SHARE_QUIET_HOURS_END,
            "min": 0,
            "max": 23,
            "unit": "时",
            "scope": "autonomous_share_mode=gated 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认 8 时",
        },
        "share_followup_window_ms": {
            "key": "share_followup_window_ms",
            "label": "自主分享等待接续窗口（毫秒）",
            "description": "自主开话头发出后等待对方接续的最长时间；超时无人接续即收住该进展，需有新证据才能再成候选。",
            "type": "integer",
            "default": DEFAULT_SHARE_FOLLOWUP_WINDOW_MS,
            "min": 60000,
            "max": 86400000,
            "unit": "ms",
            "scope": "autonomous_share_mode=gated 时生效",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "恢复默认 1800000ms（30 分钟）",
        },
    }
