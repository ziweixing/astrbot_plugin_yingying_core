"""Pure, bounded M6 command parsing and read-result presentation.

This module performs no dispatch, account access, network request or message send.
"""

import re
from dataclasses import dataclass
from urllib.parse import parse_qs, urlsplit

from .adapters.bilibili_read import VideoObservation

_BVID = r"BV[0-9A-Za-z]{10}"
_READ = re.compile(r"^读取B站字幕(?:\s+(.*))?$", re.I)
_LOOKUP = re.compile(r"^(查询任务|取消任务)\s+([0-9a-f-]{4,36})$", re.I)
_PAGE = re.compile(r"^我的任务(?:\s*第([1-9][0-9]{0,5})页)?$")


@dataclass(frozen=True)
class TaskCommand:
    action: str
    value: str = ""
    page: int = 1


def parse_command(text: str) -> TaskCommand | None:
    """Recognize only explicitly named task operations and first-part video IDs."""
    text = text.strip()
    if match := _READ.fullmatch(text):
        target = (match[1] or "").strip()
        if re.fullmatch(_BVID, target):
            return TaskCommand("read", target)
        try:
            url = urlsplit(target)
            if (
                url.scheme != "https"
                or url.hostname not in {"bilibili.com", "www.bilibili.com"}
                or url.username is not None
                or url.password is not None
                or url.port not in (None, 443)
                or url.fragment
            ):
                return TaskCommand("invalid_read")
            path = re.fullmatch(r"/video/(" + _BVID + r")/?", url.path)
            query = parse_qs(url.query, keep_blank_values=True, strict_parsing=True)
            if (
                not path
                or any(k != "p" for k in query)
                or query.get("p", ["1"]) != ["1"]
            ):
                return TaskCommand("invalid_read")
            return TaskCommand("read", path[1])
        except ValueError:
            return TaskCommand("invalid_read")
    if match := _LOOKUP.fullmatch(text):
        return TaskCommand(
            "query" if match[1] == "查询任务" else "cancel", match[2].lower()
        )
    if match := _PAGE.fullmatch(text):
        return TaskCommand("list", page=int(match[1] or 1))
    return None


def format_observation(
    task_id: str, observation: VideoObservation, *, limit: int = 1500
) -> str:
    """Render bounded source-labelled text without claiming to observe video frames."""
    if not 256 <= limit <= 1500:
        raise ValueError("INVALID_RESULT_LIMIT")
    obs = VideoObservation.model_validate(observation)
    header = f"任务 {task_id}\n{obs.title}（{obs.bvid}，首P）\n"
    if obs.coverage == "metadata_only":
        return (header + "仅取得视频元数据，未读取字幕或视频画面。")[:limit]
    label = f"字幕语言：{obs.subtitle_language or '未知'}\n"
    suffix = "\n（字幕内容已截断）"
    remaining = max(0, limit - len(header) - len(label) - len(suffix))
    truncated = obs.truncated or len(obs.text) > remaining
    return header + label + obs.text[:remaining] + (suffix if truncated else "")
