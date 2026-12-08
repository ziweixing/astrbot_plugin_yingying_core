"""Scenario prompt defaults, validation, versioning, and safe fallback."""

from __future__ import annotations

import hashlib
import re
import string
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass

SCENE_KEYS = ("group", "private", "long_answer", "proactive_share")
SCENE_PROMPT_HEADER = "[场景回复指引]"
BUILTIN_VERSION = "v1"
MAX_TEMPLATE_LENGTH = 1000

_CHAT_PLACEHOLDERS = frozenset(
    {"bot_name", "conversation_kind", "speaker_name", "speaker_id", "reply_mode"}
)
_SHARE_PLACEHOLDERS = frozenset(
    {"bot_name", "conversation_kind", "share_kind", "max_chars"}
)

ALLOWED_PLACEHOLDERS: dict[str, frozenset[str]] = {
    "group": _CHAT_PLACEHOLDERS,
    "private": _CHAT_PLACEHOLDERS,
    "long_answer": _CHAT_PLACEHOLDERS,
    "proactive_share": _SHARE_PLACEHOLDERS,
}

PLACEHOLDER_DESCRIPTIONS: dict[str, str] = {
    "bot_name": "机器人称呼（如“盈盈”）",
    "conversation_kind": "会话场景类型（如“群聊”“私聊”）",
    "speaker_name": "当前发言成员展示名",
    "speaker_id": "当前发言成员真实账号 ID",
    "reply_mode": "当前回复档位（如“直接回应”“主动接话”“详细说明”）",
    "share_kind": "分享进展类别（如“阅读发现”“真实近况”）",
    "max_chars": "单条分享最大字数上限",
}

BUILTIN_SCENE_TEMPLATES: dict[str, str] = {
    "group": (
        "当前为{conversation_kind}（{reply_mode}）。"
        "先接清楚{speaker_name}（ID {speaker_id}）正在聊的那件事，每次默认只接一个话题。"
        "轻量闲聊建议 1–2 句自然口语直接说，不要套话或列提纲；"
        "已经表达过且没有新信息时就收住，保持自然原文口吻。"
    ),
    "private": (
        "当前为{conversation_kind}（{reply_mode}）。"
        "顺着{speaker_name}（ID {speaker_id}）这次的话自然往下走，上一句没聊完就接着聊。"
        "有可说的具体内容就直接给出来，篇幅跟着对方的投入和话题自然展开，保持自然原文口吻。"
    ),
    "long_answer": (
        "当前为{conversation_kind}（{reply_mode}），对方需要详细说明或专业内容。"
        "按{speaker_name}（ID {speaker_id}）的要求把问题讲透，保留必要的结构、步骤、例子、引用与完整代码，"
        "不要为了凑短句删减关键信息，保持准确自然。"
    ),
    "proactive_share": (
        "当前为{conversation_kind}的主动分享（{share_kind}）。"
        "先用自然口语说出这次真正看到、做完或改动了什么，只点具体亮点或进展，"
        "不复述正文、不编造经历，给对方留个自然接话的空间，单条不超过 {max_chars} 字。"
    ),
}

SCENE_METADATA: dict[str, dict[str, str]] = {
    "group": {
        "label": "群聊场景措辞",
        "description": "群聊普通回应与 M4 主动接话的口吻与篇幅指引（轻量建议 1–2 句，单次接一个话题）。",
        "scope": "所有允许的群聊会话（mvp0-plugin-qq-v1）",
    },
    "private": {
        "label": "私聊场景措辞",
        "description": "私聊对话的口吻与续接指引（跟着对方投入和未完话题自然展开）。",
        "scope": "所有允许的私聊会话（mvp0-plugin-qq-v1）",
    },
    "long_answer": {
        "label": "长答与教程措辞",
        "description": "遇到教程、分析、代码或明确要求详细说明时的完整表达指引。",
        "scope": "群聊与私聊定向长答（mvp0-plugin-qq-v1）",
    },
    "proactive_share": {
        "label": "主动分享措辞",
        "description": "阅读发现或真实近况分享给朋友或群聊时的开场口吻指引。",
        "scope": "主动分享决策与跟进（mvp0-plugin-qq-v1）",
    },
}

_SAFE_VAR_DEFAULTS: dict[str, str] = {
    "bot_name": "盈盈",
    "conversation_kind": "会话",
    "speaker_name": "对方",
    "speaker_id": "unknown",
    "reply_mode": "正常交流",
    "share_kind": "真实近况",
    "max_chars": "4096",
}

_FORMATTER = string.Formatter()

_CODE_FENCE_RE = re.compile(r"```|traceback\s*\(most recent call last\)", re.IGNORECASE)
_EXPLICIT_LONG_RE = re.compile(
    r"(?:详细说|详细讲|详细解释|详细说明|展开说说|展开讲讲|具体说说|具体讲讲|细说一下|"
    r"系统讲|全面分析|深入分析|分点说明|列一下步骤|完整步骤|长答|多写一点|"
    r"一步步教|手把手|从头讲)"
)
_TUTORIAL_GUIDE_RE = re.compile(
    r"(?:教程|指南|入门步骤|操作步骤|怎么配置|如何配置|怎么安装|如何安装|"
    r"怎么搭建|如何搭建|怎么实现|如何实现|怎么部署|如何部署|"
    r"原理是什么|底层原理|区别是什么|对比一下|优缺点)"
)
_ANALYSIS_RE = re.compile(
    r"(?:分析一下|帮我分析|对比分析|复盘一下|拆解一下|梳理一下|总结一下|方案评估|架构设计)"
)
_CODING_HELP_RE = re.compile(
    r"(?:写一段代码|写段代码|写个代码|写个脚本|写个函数|"
    r"写一个.{0,12}(?:函数|脚本|代码|正则)|"
    r"代码示例|示例代码|改一下代码|帮我看.{0,12}代码|"
    r"这段代码为什么|报错怎么修|报错怎么解决|异常怎么排查)"
)


def builtin_version_id(scene: str) -> str:
    """Return the stable built-in template version identifier for a scene."""
    return f"builtin:{scene}:{BUILTIN_VERSION}"


def custom_version_id(scene: str, template: str) -> str:
    """Return a deterministic content-addressed version ID for a custom template."""
    digest = hashlib.sha256(template.encode("utf-8")).hexdigest()[:12]
    return f"custom:{scene}:{digest}"


def _digest_rejected(value: object) -> str:
    raw = value if isinstance(value, str) else repr(value)
    return hashlib.sha256(raw.encode("utf-8", errors="replace")).hexdigest()[:12]


def validate_scene_template(scene: str, template: object) -> tuple[str | None, str | None]:
    """Validate one scene template against length, syntax, and placeholder whitelists."""
    if scene not in SCENE_KEYS:
        return "SCENE_PROMPT_UNKNOWN_SCENE", str(scene)
    if type(template) is not str:
        return "SCENE_PROMPT_INVALID_TYPE", type(template).__name__
    if not template.strip():
        return "SCENE_PROMPT_EMPTY", scene
    if len(template) > MAX_TEMPLATE_LENGTH:
        return "SCENE_PROMPT_TOO_LONG", f"{len(template)}>{MAX_TEMPLATE_LENGTH}"
    try:
        tokens = list(_FORMATTER.parse(template))
    except ValueError as exc:
        return "SCENE_PROMPT_SYNTAX_ERROR", str(exc)[:120]
    allowed = ALLOWED_PLACEHOLDERS[scene]
    for _, field_name, format_spec, conversion in tokens:
        if field_name is None:
            continue
        if field_name == "" or field_name.isdigit():
            return "SCENE_PROMPT_SYNTAX_ERROR", "positional_placeholder"
        if conversion is not None or format_spec:
            return "SCENE_PROMPT_SYNTAX_ERROR", f"format_spec:{field_name}"
        if "." in field_name or "[" in field_name or "]" in field_name:
            return "SCENE_PROMPT_INVALID_PLACEHOLDER", field_name
        if field_name not in allowed:
            return "SCENE_PROMPT_INVALID_PLACEHOLDER", field_name
    return None, None


def validate_scene_prompts(
    overrides: Mapping[str, object], *, allow_none: bool = False
) -> list[tuple[str, str, str]]:
    """Validate a mapping of scene overrides and return (scene, code, detail) errors."""
    errors: list[tuple[str, str, str]] = []
    for scene, value in overrides.items():
        if allow_none and value is None and scene in SCENE_KEYS:
            continue
        code, detail = validate_scene_template(str(scene), value)
        if code is not None:
            errors.append((str(scene), code, detail or ""))
    return errors


def _safe_render(template: str, variables: Mapping[str, object]) -> str:
    """Substitute whitelisted placeholders literally without re-parsing variable values."""
    parts: list[str] = []
    for literal_text, field_name, _, _ in _FORMATTER.parse(template):
        if literal_text:
            parts.append(literal_text)
        if field_name is not None:
            if field_name not in variables:
                raise KeyError(field_name)
            parts.append(str(variables[field_name]))
    return "".join(parts)


def is_long_answer_request(text: str) -> bool:
    """Heuristically classify requests that deserve structured, detailed replies."""
    if not text or not text.strip():
        return False
    return bool(
        _CODE_FENCE_RE.search(text)
        or _EXPLICIT_LONG_RE.search(text)
        or _TUTORIAL_GUIDE_RE.search(text)
        or _ANALYSIS_RE.search(text)
        or _CODING_HELP_RE.search(text)
    )


def select_scene(
    *,
    conversation_type: str,
    purpose: str,
    text: str,
    has_social_candidate: bool = False,
) -> str:
    """Choose one of the four prompt scenes for a QQ turn."""
    if has_social_candidate:
        return "proactive_share"
    if purpose == "direct" and is_long_answer_request(text):
        return "long_answer"
    if conversation_type == "private":
        return "private"
    return "group"


@dataclass(frozen=True)
class SceneTemplateState:
    """Resolved active or fallback template held by the registry."""

    scene: str
    template: str
    version: str
    source: str
    updated_at: int


@dataclass(frozen=True)
class ScenePromptError:
    """Locatable error recorded when a custom scene template is rejected or fails."""

    scene: str
    code: str
    detail: str
    fallback_version: str
    rejected_digest: str
    occurred_at: int

    def to_dict(self) -> dict[str, object]:
        return {
            "scene": self.scene,
            "code": self.code,
            "detail": self.detail,
            "fallback_version": self.fallback_version,
            "rejected_digest": self.rejected_digest,
            "occurred_at": self.occurred_at,
        }


@dataclass(frozen=True)
class ResolvedScenePrompt:
    """Rendered scenario guidance bound to its exact template version."""

    scene: str
    text: str
    template_version: str
    source: str
    fallback_error_code: str | None = None


class ScenePromptRegistry:
    """Manage scene prompt overrides, last-valid fallback, and locatable diagnostics."""

    def __init__(
        self,
        *,
        overrides: Mapping[str, object] | None = None,
        clock: Callable[[], int] | None = None,
        audit_sink: Callable[[ScenePromptError], None] | None = None,
    ) -> None:
        self._clock = clock or (lambda: time.time_ns() // 1_000_000)
        self._audit_sink = audit_sink
        self._errors: list[ScenePromptError] = []
        self._unaudited: list[ScenePromptError] = []
        self._scene_errors: dict[str, ScenePromptError] = {}
        now = self._clock()
        self._active: dict[str, SceneTemplateState] = {}
        self._last_valid: dict[str, SceneTemplateState] = {}
        for scene in SCENE_KEYS:
            builtin = SceneTemplateState(
                scene=scene,
                template=BUILTIN_SCENE_TEMPLATES[scene],
                version=builtin_version_id(scene),
                source="builtin",
                updated_at=now,
            )
            self._active[scene] = builtin
            self._last_valid[scene] = builtin
        if overrides:
            self.apply_overrides(overrides, now_ms=now)

    def attach_audit_sink(self, sink: Callable[[ScenePromptError], None]) -> None:
        """Bind durable audit writer and flush any startup validation errors once."""
        self._audit_sink = sink
        pending = list(self._unaudited)
        self._unaudited.clear()
        for error in pending:
            sink(error)

    def _record_error(self, error: ScenePromptError) -> None:
        self._errors.append(error)
        if len(self._errors) > 32:
            self._errors = self._errors[-32:]
        if error.scene in SCENE_KEYS:
            self._scene_errors[error.scene] = error
        if self._audit_sink is not None:
            self._audit_sink(error)
        else:
            self._unaudited.append(error)

    def apply_overrides(
        self, overrides: Mapping[str, object], *, now_ms: int | None = None
    ) -> list[ScenePromptError]:
        """Apply custom overrides cleanly, preserving last-valid or built-in on error."""
        ts = self._clock() if now_ms is None else now_ms
        recorded: list[ScenePromptError] = []
        for raw_key, raw_val in overrides.items():
            if raw_key not in SCENE_KEYS:
                err = ScenePromptError(
                    scene=str(raw_key),
                    code="SCENE_PROMPT_UNKNOWN_SCENE",
                    detail=str(raw_key),
                    fallback_version="builtin",
                    rejected_digest=_digest_rejected(raw_val),
                    occurred_at=ts,
                )
                self._record_error(err)
                recorded.append(err)
        for scene in SCENE_KEYS:
            if scene not in overrides or overrides[scene] is None:
                builtin = SceneTemplateState(
                    scene=scene,
                    template=BUILTIN_SCENE_TEMPLATES[scene],
                    version=builtin_version_id(scene),
                    source="builtin",
                    updated_at=ts,
                )
                self._active[scene] = builtin
                self._last_valid[scene] = builtin
                self._scene_errors.pop(scene, None)
                continue
            value = overrides[scene]
            code, detail = validate_scene_template(scene, value)
            if code is None:
                template = value
                state = SceneTemplateState(
                    scene=scene,
                    template=template,
                    version=custom_version_id(scene, template),
                    source="custom",
                    updated_at=ts,
                )
                self._active[scene] = state
                self._last_valid[scene] = state
                self._scene_errors.pop(scene, None)
            else:
                fallback = self._last_valid[scene]
                self._active[scene] = fallback
                err = ScenePromptError(
                    scene=scene,
                    code=code,
                    detail=detail or "",
                    fallback_version=fallback.version,
                    rejected_digest=_digest_rejected(value),
                    occurred_at=ts,
                )
                self._record_error(err)
                recorded.append(err)
        return recorded

    def render(
        self,
        scene: str,
        variables: Mapping[str, object],
        *,
        now_ms: int | None = None,
    ) -> ResolvedScenePrompt:
        """Render the active template for scene, falling back to built-in if rendering fails."""
        resolved_scene = scene if scene in SCENE_KEYS else "group"
        state = self._active[resolved_scene]
        fallback_err = self._scene_errors.get(resolved_scene)
        merged_vars = {
            key: str(variables[key]) if key in variables else _SAFE_VAR_DEFAULTS[key]
            for key in ALLOWED_PLACEHOLDERS[resolved_scene]
        }
        try:
            rendered = _safe_render(state.template, merged_vars)
            return ResolvedScenePrompt(
                scene=resolved_scene,
                text=rendered,
                template_version=state.version,
                source=state.source,
                fallback_error_code=fallback_err.code if fallback_err else None,
            )
        except (KeyError, ValueError, TypeError) as exc:
            ts = self._clock() if now_ms is None else now_ms
            builtin_ver = builtin_version_id(resolved_scene)
            err = ScenePromptError(
                scene=resolved_scene,
                code="SCENE_PROMPT_RENDER_FALLBACK",
                detail=str(exc)[:120],
                fallback_version=builtin_ver,
                rejected_digest=_digest_rejected(state.template),
                occurred_at=ts,
            )
            self._record_error(err)
            rendered = _safe_render(BUILTIN_SCENE_TEMPLATES[resolved_scene], merged_vars)
            return ResolvedScenePrompt(
                scene=resolved_scene,
                text=rendered,
                template_version=builtin_ver,
                source="builtin",
                fallback_error_code=err.code,
            )

    def snapshot(self) -> dict[str, object]:
        """Return a read-only summary of active versions and recent errors."""
        active: dict[str, dict[str, object]] = {}
        for scene in SCENE_KEYS:
            state = self._active[scene]
            err = self._scene_errors.get(scene)
            active[scene] = {
                "version": state.version,
                "source": state.source,
                "fallback": err is not None,
                "error_code": err.code if err else None,
                "error_detail": err.detail if err else None,
            }
        return {
            "active": active,
            "recent_errors": [error.to_dict() for error in self._errors[-10:]],
        }


def scene_prompt_metadata() -> dict[str, object]:
    """Export visual-config metadata schema for settings UI and documentation."""
    scenes: dict[str, dict[str, object]] = {}
    for scene in SCENE_KEYS:
        meta = SCENE_METADATA[scene]
        allowed = sorted(ALLOWED_PLACEHOLDERS[scene])
        scenes[scene] = {
            "key": f"scene_prompts.{scene}",
            "label": meta["label"],
            "description": meta["description"],
            "type": "string | null",
            "default": BUILTIN_SCENE_TEMPLATES[scene],
            "builtin_version": builtin_version_id(scene),
            "max_length": MAX_TEMPLATE_LENGTH,
            "allowed_placeholders": [
                {"name": name, "description": PLACEHOLDER_DESCRIPTIONS[name]}
                for name in allowed
            ],
            "scope": meta["scope"],
            "effective_timing": "保存后重载盈盈插件生效；置空或设为 null 可恢复内置默认",
            "rollback": f"将 scene_prompts.{scene} 设为 null 或清空整项可恢复内置措辞",
        }
    return {
        "scene_prompts_enabled": {
            "key": "scene_prompts_enabled",
            "label": "场景口吻与措辞模板",
            "description": (
                "启用群聊、私聊、长答与主动分享场景措辞、独立当前目标块与己方历史状态提示。"
            ),
            "type": "boolean",
            "default": False,
            "scope": "QQ 插件模式（mvp0-plugin-qq-v1）全部允许会话",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭此开关并重载即可回退到基线组包选择",
        },
        "scenes": scenes,
    }


def inspect_saved_scene_prompts(overrides: Mapping[str, object]) -> dict[str, object]:
    """Summarize saved on-disk scene templates without mutating runtime state."""
    scenes: dict[str, dict[str, object]] = {}
    for scene in SCENE_KEYS:
        if scene not in overrides or overrides[scene] is None:
            scenes[scene] = {
                "version": builtin_version_id(scene),
                "source": "builtin",
                "valid": True,
                "error_code": None,
                "error_detail": None,
            }
            continue
        raw = overrides[scene]
        code, detail = validate_scene_template(scene, raw)
        if code is None:
            scenes[scene] = {
                "version": custom_version_id(scene, str(raw)),
                "source": "custom",
                "valid": True,
                "error_code": None,
                "error_detail": None,
            }
        else:
            scenes[scene] = {
                "version": builtin_version_id(scene),
                "source": "invalid",
                "valid": False,
                "error_code": code,
                "error_detail": detail,
            }
    unknown = sorted(str(key) for key in overrides if key not in SCENE_KEYS)
    return {"scenes": scenes, "unknown_scenes": unknown}
