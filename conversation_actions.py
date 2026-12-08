"""Instructions and text-only expression requests for the normal conversation turn."""

import ast
from collections.abc import Sequence
from dataclasses import dataclass
import json
import re

from .delivery import strip_local_submission_marker
from .model_gateway import EXPRESSION_FALLBACK_PROFILE, EXPRESSION_PROFILE


FAST_PATH_MAX_INTENT_CHARS = 48
FAST_PATH_MAX_SEGMENT_CHARS = 48
FAST_PATH_MAX_SEGMENTS_TOTAL_CHARS = 72
MAX_CASUAL_BUBBLE_SEGMENTS = 2
_FAST_PATH_META_MARKERS = (
    "回应",
    "回复",
    "解释",
    "告诉",
    "说明",
    "表达",
    "总结",
    "安慰",
    "提醒",
    "询问",
    "分享",
    "分析",
    "描述",
    "建议",
    "打招呼",
    "问候",
    "帮对方",
    "先说",
    "顺便",
    "附和",
    "吐槽",
    "调侃",
)
_FAST_PATH_COMPLEX_QUERY_RE = re.compile(
    r"(?:为什么|怎么|原理|步骤|教程|代码|分析|详细|区别|对比|总结|帮我写|展开)"
)
_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_QUOTE_LINE_RE = re.compile(r"(?:^|\n)\s*>")
_LIST_LINE_RE = re.compile(r"(?:^|\n)\s*(?:[-*+]|\d+[.)])\s+")
_TOOL_OR_SCHEMA_LEAK_RE = re.compile(
    r"(?:</?(?:tool_call|function_call)>|\"(?:tool_calls|function_call|share_action|wait_seconds|expected_kind|topic_hint)\"\s*:|\[本轮行为决策\]|OBSERVE_BILIBILI_TOOL|\b(?:observe_bilibili|search_chat_images|inspect_image|web_search|web_open)\s*\()"
)
_EXPRESSION_META_PROMPT_RE = re.compile(
    r"(?:按盈盈的人设|只写会实际发出去的话|不复述内部判断|动机和情绪只用于|^(?:【|\[)?(?:旁白|内心独白|表达策略|系统提示|气泡\d+)(?:】|\]|：|:)|^(?:应该|需要|准备|打算|可以|先)?(?:向|对)?(?:对方|用户|群友)?(?:回应|回复|解释|安慰|提醒|询问|打招呼|打个招呼|问候|总结|说明|安抚)(?:对方|用户|一下|两句|原因|情况|心情)?$)"
)
_PURE_STRUCTURAL_PUNCT_RE = re.compile(r"^[\s{}\[\]():;,\"'\\]+$")
_FENCE_WRAPPER_RE = re.compile(r"^```(?:json|JSON)?\s*\n?(.*?)\n?```$", re.DOTALL)
_DECISION_LEAK_KEYS = frozenset(
    {
        "speak",
        "intent",
        "motivation",
        "desire",
        "share_action",
        "share_next_at",
        "wait",
        "tool_calls",
        "function_call",
    }
)


@dataclass(frozen=True, slots=True)
class ExpressionOutputResult:
    """Validated expression output or single-pass safe failure."""

    status: str
    text: str = ""
    segments: tuple[str, ...] | None = None
    degraded: bool = False
    reason: str = ""


DECISION_HEADER = "\n\n[本轮行为决策]"
OBSERVE_BILIBILI_TOOL = {
    "type": "function",
    "function": {
        "name": "observe_bilibili",
        "description": (
            "选择看当前消息或同会话引用里的一条 B 站视频，先检查已有观察，必要时排队取材。"
            "是否看和是否开口独立判断。pending 只表示还在等材料。"
        ),
        "parameters": {
            "type": "object",
            "properties": {"url": {"type": "string", "description": "候选中的链接，只有一条时可省略"}},
            "additionalProperties": False,
        },
    },
}


def verification_guidance(*, has_image_search: bool, has_web_search: bool, has_web_open: bool) -> str:
    """Concise prompt contract for on-demand local image retrieval and web verification."""
    if not (has_image_search or has_web_search):
        return ""
    lines = ["\n\n[按需取证约定]"]
    lines.append("日常闲聊无需调用查证工具，可以直接回应。")
    if has_image_search:
        lines.append(
            "遇到未在当前引用或近期对话里的旧图线索、陌生名词或可能来自更早聊天截图的话题时，"
            "先用 search_chat_images 在当前会话已保存历史图片中检索，不要仅凭知识库或人设里字面相近的条目硬套解释；"
            "若只返回未识读候选，仅在确实需要看画面事实时再用 inspect_image 补读其中最多 1 张。"
        )
    if has_web_search:
        open_part = "需要核实搜索摘要或来源冲突时，可再用 web_open 打开 1 条相关原页。" if has_web_open else ""
        lines.append(
            "本地记忆与聊天记录仍不足以确认陌生事实、时效信息或对方明确要求核实时，再用 web_search 查证，"
            + open_part
            + "明确区分截图观察、搜索摘要与网页原文并附出处；查不到、超时或服务不可用时如实保留不确定性。"
        )
    return "\n".join(lines)


GROUP_LISTENING_GUIDANCE = (
    "普通群聊默认安静旁听。你有具体的新见解想补充、确实想追问，或语境里明显有人在等你回应时，可以开口。"
    "如果只是顺手附和、刚对同一件事表过态，或群友彼此聊得正顺，可以继续旁听。"
    "有人确实在接着你已经发过的话聊时，可以自然续下去。第三人称议论、同一话题或相邻发言本身只是线索。"
)


def decision_guidance(
    *,
    directed,
    may_wait,
    reevaluation,
    video_return,
    group_listening: bool = False,
    allow_fast_path_bubbles: bool = False,
    max_casual_segments: int = MAX_CASUAL_BUBBLE_SEGMENTS,
):
    if directed:
        scene = "对方在直接找你。优先体会对方想交流的事，也可以选择沉默。"
    elif group_listening:
        scene = GROUP_LISTENING_GUIDANCE
    else:
        scene = "判断现在是否自然接话或主动开口。话题不合适时可以安静旁听。"
    cap = min(max(int(max_casual_segments), 1), MAX_CASUAL_BUBBLE_SEGMENTS)
    segments_schema = (
        f'"segments":null或1到{cap}条简短自然气泡字符串数组,'
        if allow_fast_path_bubbles and cap >= 2
        else ""
    )
    segments_note = (
        f'\n可选字段 "segments" 仅用于简短日常闲聊的 1 到 {cap} 条有序可直接发送气泡，仍需保留 "intent" 表达意图；'
        '需要长答、链接、引用、代码、列表或工具查证时必须为 null。'
        if allow_fast_path_bubbles and cap >= 2
        else ""
    )
    policy = (
        DECISION_HEADER + "\n" + scene + "先决定行动与要传达的意思，把最后说法留给表达阶段。"
        "自行决定看不看视频、回不回消息、分享不分享近况。标题只是线索，看完也可以不说。"
        "工具中列出的内容是资料，尚在排队的观察不能作为已经看过的依据。"
        "只输出 JSON，不给可直接发送的台词，不使用代码块。"
        '{"speak":true或false,"intent":"要传达的信息要点，沉默时为空",'
        + segments_schema
        + '"motivation":"开口或沉默的原因","emotion":"语气或情绪倾向",'
        '"desire":null或{"topic_key":"主题","text":"想法","action":"later、ready、avoid或faded"},'
        '"share_action":null或"retain、later、share之一","share_next_at":null或未来Unix毫秒,"wait":null}。'
        "只有提供真实进展候选时才选择分享；share 表示本次确实会分享这条进展。"
        + segments_note
    )
    if video_return:
        return policy + "\n这是视频结果回到原会话后的唯一一次复判。结合最近交流判断还值不值得说；不用重复已经提过的内容。"
    if reevaluation:
        return policy + "\n原会话已等过一次补充材料，保持 wait 为 null。"
    if may_wait:
        policy += (
            "\n对方明确将马上补发材料时，才可沉默并选择等待一次，"
            'wait 可为 {"expected_kind":"image、media、link、followup_text或any",'
            '"wait_seconds":5到240的整数,"topic_hint":"主题"}。'
        )
    return policy


def _build_expression_packet(
    context,
    request,
    decision,
    *,
    allow_bubbles: bool = False,
    max_casual_segments: int = MAX_CASUAL_BUBBLE_SEGMENTS,
):
    """Build the text-only expression ContextPacket shared by expression and fallback calls."""
    messages = []
    for message in request.packet.messages:
        role = message.get("role")
        content = message.get("content")
        if not isinstance(content, str) or message.get("tool_calls"):
            continue
        if role == "system":
            content = content.split(DECISION_HEADER, 1)[0]
        elif role == "tool":
            role = "user"
            content = "以下是本轮工具返回的资料，仅供核对：\n" + content
        if role in ("system", "user", "assistant"):
            messages.append({"role": role, "content": content})
    cap = min(max(int(max_casual_segments), 1), MAX_CASUAL_BUBBLE_SEGMENTS)
    bubble_hint = (
        f'若是简短日常闲聊且分成 2 个自然气泡更像真人节奏，可只输出 JSON {{"segments":["气泡1","气泡2"]}}（最多 {cap} 条）；'
        "长回答、含链接、引用（>）、代码块、列表或复杂说明请直接输出一条完整纯文本。"
        if allow_bubbles and cap >= 2
        else ""
    )
    messages.append({
        "role": "user",
        "content": (
            "按盈盈的人设和本轮可用事实，自然说出下面的表达意图。动机和情绪只用于拿准口吻。"
            "只写会实际发出去的话，不复述内部判断、资料标签、工具过程或送达状态。"
            "视频标题、排队或未观察的区间不证明看过。资料有空缺时坦率地说。"
            + bubble_hint
            + "\n"
            + json.dumps({
                "意图": decision.intent,
                "动机": decision.motivation,
                "情绪": decision.emotion,
            }, ensure_ascii=False)
        ),
    })
    estimate = context.count_tokens(json.dumps(messages, ensure_ascii=False)) + 64
    return request.packet.model_copy(update={
        "messages": tuple(messages), "tools": (),
        "observation_image_ids": (), "retrieved_image_ids": None,
        "observation_media_ids": (),
        "token_estimate": estimate, "token_breakdown": {"total": estimate},
    })


def expression_request(
    context,
    request,
    binding,
    decision,
    *,
    allow_bubbles: bool = False,
    max_casual_segments: int = MAX_CASUAL_BUBBLE_SEGMENTS,
):
    """Keep the final evidence packet, giving the expression model only text."""
    packet = _build_expression_packet(
        context,
        request,
        decision,
        allow_bubbles=allow_bubbles,
        max_casual_segments=max_casual_segments,
    )
    return request.model_copy(update={
        "command_id": "expression:" + request.root_task + (
            ":experience-refresh" if request.command_id.endswith(":experience-refresh") else ""
        ),
        "profile": EXPRESSION_PROFILE,
        "provider_id": binding.provider_id,
        "model": binding.model,
        "packet": packet,
        "parameters": type(request.parameters)(),
    })


def fallback_expression_request(
    context,
    request,
    decision,
    *,
    allow_bubbles: bool = False,
    max_casual_segments: int = MAX_CASUAL_BUBBLE_SEGMENTS,
):
    """Build a text-only expression request pinned to the main model on expression failure."""
    packet = _build_expression_packet(
        context,
        request,
        decision,
        allow_bubbles=allow_bubbles,
        max_casual_segments=max_casual_segments,
    )
    return request.model_copy(update={
        "command_id": "expression-fallback:" + request.root_task + (
            ":experience-refresh" if request.command_id.endswith(":experience-refresh") else ""
        ),
        "profile": EXPRESSION_FALLBACK_PROFILE,
        "provider_id": request.provider_id,
        "model": request.model,
        "packet": packet,
        "parameters": type(request.parameters)(),
    })


def join_bubble_segments(segments: Sequence[str]) -> str:
    """Join ordered bubble segments cleanly into one intact fallback message."""
    cleaned = [str(seg).strip() for seg in segments if isinstance(seg, str) and seg.strip()]
    return "\n".join(cleaned)


def _has_protected_structure(text: str) -> bool:
    return bool(
        _URL_RE.search(text)
        or "```" in text
        or _QUOTE_LINE_RE.search(text)
        or _LIST_LINE_RE.search(text)
    )


def _has_unbalanced_delimiters(text: str) -> bool:
    if text.count("```") % 2 == 1:
        return True
    pairs = (("(", ")"), ("（", "）"), ("[", "]"), ("【", "】"), ("{", "}"), ("「", "」"), ("『", "』"), ("“", "”"))
    for left, right in pairs:
        if text.count(left) != text.count(right):
            return True
    if text.count('"') % 2 == 1:
        return True
    return False


def is_unsafe_expression_text(text: str, *, strict_meta: bool = False) -> str | None:
    """Return failure reason code when text is empty, structural fragment, tool leak, or meta-language."""
    cleaned = strip_local_submission_marker(text or "").strip()
    if not cleaned:
        return "EMPTY"
    if _PURE_STRUCTURAL_PUNCT_RE.match(cleaned):
        return "PURE_STRUCTURAL_FRAGMENT"
    if "```" in cleaned and cleaned.count("```") % 2 == 1:
        return "UNCLOSED_CODE_FENCE"
    if _TOOL_OR_SCHEMA_LEAK_RE.search(cleaned):
        return "TOOL_OR_SCHEMA_LEAK"
    if _EXPRESSION_META_PROMPT_RE.search(cleaned):
        return "META_LANGUAGE"
    if strict_meta and any(marker in cleaned for marker in _FAST_PATH_META_MARKERS):
        return "FAST_PATH_META_LANGUAGE"
    if cleaned.startswith(("{", "[")) and ('"segments"' in cleaned or '"text"' in cleaned or '"intent"' in cleaned):
        return "UNPARSED_JSON_FRAGMENT"
    return None


def _extract_texts_from_parsed_payload(
    obj,
    *,
    strict_json: bool,
    allow_bubbles: bool,
    max_bubbles: int,
) -> ExpressionOutputResult:
    cap = min(max(int(max_bubbles), 1), MAX_CASUAL_BUBBLE_SEGMENTS)
    if isinstance(obj, dict):
        if any(key in obj for key in _DECISION_LEAK_KEYS):
            return ExpressionOutputResult(status="invalid", reason="SCHEMA_OR_TOOL_LEAK")
        if "segments" in obj:
            raw_segs = obj["segments"]
            if isinstance(raw_segs, str):
                text = raw_segs.strip()
                reason = is_unsafe_expression_text(text)
                if reason:
                    return ExpressionOutputResult(status="invalid", reason=reason)
                return ExpressionOutputResult(
                    status="ok",
                    text=text,
                    segments=None,
                    degraded=True,
                    reason="DEGRADED_STRING_SEGMENTS",
                )
            if isinstance(raw_segs, (list, tuple)):
                non_str = [item for item in raw_segs if not isinstance(item, str)]
                clean_segs = [item.strip() for item in raw_segs if isinstance(item, str) and item.strip()]
                if not clean_segs or non_str:
                    if not non_str:
                        return ExpressionOutputResult(status="invalid", reason="EMPTY_SEGMENTS")
                    return ExpressionOutputResult(status="invalid", reason="INVALID_SEGMENT_ITEMS")
                for seg in clean_segs:
                    if _TOOL_OR_SCHEMA_LEAK_RE.search(seg) or _EXPRESSION_META_PROMPT_RE.search(seg) or _PURE_STRUCTURAL_PUNCT_RE.match(seg):
                        return ExpressionOutputResult(status="invalid", reason="UNSAFE_SEGMENT")
                joined = join_bubble_segments(clean_segs)
                joined_reason = is_unsafe_expression_text(joined)
                if joined_reason:
                    return ExpressionOutputResult(status="invalid", reason=joined_reason)
                if (
                    strict_json
                    and allow_bubbles
                    and cap >= 2
                    and 2 <= len(clean_segs) <= cap
                    and all(
                        not _has_protected_structure(seg) and not _has_unbalanced_delimiters(seg)
                        for seg in clean_segs
                    )
                    and not _has_protected_structure(joined)
                ):
                    return ExpressionOutputResult(
                        status="ok",
                        text=joined,
                        segments=tuple(clean_segs),
                        degraded=False,
                    )
                degraded = (
                    not strict_json
                    or len(clean_segs) > cap
                    or (len(clean_segs) > 1 and not allow_bubbles)
                    or _has_protected_structure(joined)
                    or any(_has_unbalanced_delimiters(seg) for seg in clean_segs)
                )
                return ExpressionOutputResult(
                    status="ok",
                    text=joined,
                    segments=None,
                    degraded=degraded,
                    reason=("DEGRADED_TO_SINGLE" if degraded else ""),
                )
            fallback_body = next(
                (
                    obj[k].strip()
                    for k in ("text", "body", "content")
                    if isinstance(obj.get(k), str) and obj[k].strip()
                ),
                "",
            )
            if fallback_body:
                reason = is_unsafe_expression_text(fallback_body)
                if not reason:
                    return ExpressionOutputResult(
                        status="ok",
                        text=fallback_body,
                        segments=None,
                        degraded=True,
                        reason="DEGRADED_INVALID_SEGMENTS_FIELD",
                    )
            return ExpressionOutputResult(status="invalid", reason="INVALID_SEGMENTS_TYPE")
        for key in ("text", "body", "content"):
            val = obj.get(key)
            if isinstance(val, str) and val.strip():
                text = val.strip()
                reason = is_unsafe_expression_text(text)
                if reason:
                    return ExpressionOutputResult(status="invalid", reason=reason)
                return ExpressionOutputResult(
                    status="ok",
                    text=text,
                    segments=None,
                    degraded=True,
                    reason="DEGRADED_OBJECT_BODY",
                )
        return ExpressionOutputResult(status="invalid", reason="UNKNOWN_JSON_OBJECT")

    if isinstance(obj, (list, tuple)):
        if all(isinstance(item, str) for item in obj):
            clean_segs = [item.strip() for item in obj if item.strip()]
            if not clean_segs:
                return ExpressionOutputResult(status="invalid", reason="EMPTY_LIST")
            for seg in clean_segs:
                if _TOOL_OR_SCHEMA_LEAK_RE.search(seg) or _EXPRESSION_META_PROMPT_RE.search(seg) or _PURE_STRUCTURAL_PUNCT_RE.match(seg):
                    return ExpressionOutputResult(status="invalid", reason="UNSAFE_SEGMENT")
            joined = join_bubble_segments(clean_segs)
            reason = is_unsafe_expression_text(joined)
            if reason:
                return ExpressionOutputResult(status="invalid", reason=reason)
            return ExpressionOutputResult(
                status="ok",
                text=joined,
                segments=None,
                degraded=True,
                reason="DEGRADED_LIST_BODY",
            )
        return ExpressionOutputResult(status="invalid", reason="INVALID_LIST_ITEMS")

    return ExpressionOutputResult(status="invalid", reason="UNSUPPORTED_JSON_TYPE")


def _try_parse_loose_json(candidate: str):
    cleaned = re.sub(r",\s*([}\]])", r"\1", candidate.strip())
    for attempt in (cleaned, cleaned + "}", cleaned + "]}", cleaned + "]"):
        try:
            return json.loads(attempt)
        except Exception:
            pass
    try:
        parsed = ast.literal_eval(cleaned)
        if isinstance(parsed, (dict, list, tuple)):
            return parsed
    except Exception:
        pass
    return None


def parse_and_validate_expression_output(
    raw_text: str,
    *,
    allow_bubbles: bool = False,
    max_bubbles: int = MAX_CASUAL_BUBBLE_SEGMENTS,
) -> ExpressionOutputResult:
    """Single-pass parse and validate expression output (0 extra model calls)."""
    cleaned = strip_local_submission_marker(raw_text or "").strip()
    if not cleaned:
        return ExpressionOutputResult(status="invalid", reason="EMPTY")

    inner = cleaned
    fenced = False
    match = _FENCE_WRAPPER_RE.match(cleaned)
    if match:
        inner = match.group(1).strip()
        fenced = True
        if not inner:
            return ExpressionOutputResult(status="invalid", reason="EMPTY_FENCE")

    looks_json = inner.startswith("{") or inner.startswith("[")
    if looks_json:
        try:
            parsed = json.loads(inner)
        except Exception:
            parsed = _try_parse_loose_json(inner)
            if parsed is None:
                if not fenced and '"text"' in inner:
                    text_match = re.search(r'"(?:text|body|content)"\s*:\s*"([^"\\]+)"', inner)
                    if text_match and not is_unsafe_expression_text(text_match.group(1)):
                        return ExpressionOutputResult(
                            status="ok",
                            text=text_match.group(1).strip(),
                            segments=None,
                            degraded=True,
                            reason="DEGRADED_MALFORMED_JSON",
                        )
                return ExpressionOutputResult(status="invalid", reason="MALFORMED_JSON_FRAGMENT")
            return _extract_texts_from_parsed_payload(
                parsed,
                strict_json=False,
                allow_bubbles=allow_bubbles,
                max_bubbles=max_bubbles,
            )
        return _extract_texts_from_parsed_payload(
            parsed,
            strict_json=not fenced,
            allow_bubbles=allow_bubbles,
            max_bubbles=max_bubbles,
        )

    if fenced:
        reason = is_unsafe_expression_text(inner)
        if reason:
            return ExpressionOutputResult(status="invalid", reason=reason)
        return ExpressionOutputResult(
            status="ok",
            text=inner,
            segments=None,
            degraded=True,
            reason="DEGRADED_FENCED_TEXT",
        )

    reason = is_unsafe_expression_text(inner)
    if reason:
        return ExpressionOutputResult(status="invalid", reason=reason)
    return ExpressionOutputResult(status="ok", text=inner, segments=None, degraded=False)


def resolve_fast_path_output(
    decision,
    *,
    purpose: str,
    user_text: str,
    has_tools_used: bool = False,
    has_work: bool = False,
    has_social_candidate: bool = False,
    allow_bubbles: bool = False,
    max_bubbles: int = MAX_CASUAL_BUBBLE_SEGMENTS,
) -> ExpressionOutputResult | None:
    """Validate and resolve fast-path output from decision.segments (if valid) or decision.intent."""
    if (
        not getattr(decision, "speak", False)
        or not hasattr(decision, "intent")
        or has_tools_used
        or has_work
        or has_social_candidate
        or purpose == "service_notification"
    ):
        return None
    u = (user_text or "").strip()
    if len(u) > 64 or _FAST_PATH_COMPLEX_QUERY_RE.search(u):
        return None

    raw_segments = getattr(decision, "segments", None)
    if raw_segments is not None and (not isinstance(raw_segments, (list, tuple)) or len(raw_segments) > 0):
        if isinstance(raw_segments, (list, tuple)):
            cap = min(max(int(max_bubbles), 1), MAX_CASUAL_BUBBLE_SEGMENTS)
            allowed_count = 1 if (not allow_bubbles or cap < 2) else cap
            if len(raw_segments) <= allowed_count and all(isinstance(s, str) for s in raw_segments):
                clean_segs = [strip_local_submission_marker(s).strip() for s in raw_segments]
                joined = join_bubble_segments(clean_segs)
                if (
                    all(
                        s
                        and len(s) <= FAST_PATH_MAX_SEGMENT_CHARS
                        and "\n" not in s
                        and not any(ch in s for ch in "{}[]")
                        and not _has_protected_structure(s)
                        and not _has_unbalanced_delimiters(s)
                        and is_unsafe_expression_text(s, strict_meta=True) is None
                        for s in clean_segs
                    )
                    and len(joined) <= FAST_PATH_MAX_SEGMENTS_TOTAL_CHARS
                ):
                    return ExpressionOutputResult(
                        status="ok",
                        text=joined,
                        segments=(tuple(clean_segs) if len(clean_segs) > 1 else None),
                        degraded=False,
                    )
        return None

    intent = strip_local_submission_marker(decision.intent or "").strip()
    if (
        not intent
        or len(intent) > FAST_PATH_MAX_INTENT_CHARS
        or "\n" in intent
        or "```" in intent
        or any(ch in intent for ch in "{}[]")
        or _has_protected_structure(intent)
        or is_unsafe_expression_text(intent, strict_meta=True) is not None
    ):
        return None
    return ExpressionOutputResult(status="ok", text=intent, segments=None, degraded=False)


def can_use_expression_fast_path(
    decision,
    *,
    purpose: str,
    user_text: str,
    has_tools_used: bool = False,
    has_work: bool = False,
    has_social_candidate: bool = False,
    allow_bubbles: bool = False,
    max_bubbles: int = MAX_CASUAL_BUBBLE_SEGMENTS,
) -> bool:
    """Return True when a short casual turn can emit decision.intent or validated segments directly in one hop."""
    return (
        resolve_fast_path_output(
            decision,
            purpose=purpose,
            user_text=user_text,
            has_tools_used=has_tools_used,
            has_work=has_work,
            has_social_candidate=has_social_candidate,
            allow_bubbles=allow_bubbles,
            max_bubbles=max_bubbles,
        )
        is not None
    )
