"""Project tool JSON Schemas into the strict subset accepted by model providers."""

from __future__ import annotations

from copy import deepcopy
from typing import Any, Iterable

_SIMPLE_KEYS = (
    "additionalProperties",
    "default",
    "description",
    "exclusiveMaximum",
    "exclusiveMinimum",
    "format",
    "maximum",
    "maxItems",
    "maxLength",
    "minimum",
    "minItems",
    "minLength",
    "pattern",
)

_TYPE_PRIORITY = {
    "boolean": 1,
    "string": 2,
    "number": 3,
    "integer": 3,
    "array": 4,
    "object": 5,
}


def _normalize_types(value: Any) -> list[str]:
    values = value if isinstance(value, list) else [value]
    return [item for item in values if isinstance(item, str) and item != "null"]


def _clean_enum_values(value: Any) -> list[Any]:
    values = value if isinstance(value, list) else [value]
    return [item for item in values if item is not None and item != "" and item != []]


def _merge_type(target: dict[str, Any], value: Any) -> None:
    types = _normalize_types(value)
    if not types:
        return
    candidate = max(types, key=lambda item: _TYPE_PRIORITY.get(item, 0))
    current = target.get("type")
    if current is None or _TYPE_PRIORITY.get(candidate, 0) > _TYPE_PRIORITY.get(current, 0):
        target["type"] = candidate


def _append_unique(target: list[Any], values: list[Any]) -> None:
    for item in values:
        if item not in target:
            target.append(item)


def _merge_schema(
    target: dict[str, Any], source: dict[str, Any], *, branch: bool = False
) -> None:
    _merge_type(target, source.get("type"))
    for key in _SIMPLE_KEYS:
        if key in source and key not in target:
            value = source[key]
            if key == "additionalProperties" and not isinstance(value, bool):
                continue
            target[key] = deepcopy(value)

    if not branch and isinstance(source.get("required"), list):
        target["required"] = list(
            dict.fromkeys(item for item in source["required"] if isinstance(item, str))
        )

    enum_values: list[Any] = []
    if "enum" in source:
        enum_values.extend(_clean_enum_values(source["enum"]))
    if "const" in source:
        const_value = source["const"]
        if isinstance(const_value, str) and not const_value:
            target.setdefault("type", "string")
            target.setdefault("pattern", "^$")
        else:
            enum_values.extend(_clean_enum_values(const_value))
    if enum_values:
        merged = _clean_enum_values(target.get("enum", []))
        _append_unique(merged, enum_values)
        if merged:
            target["enum"] = merged

    properties = source.get("properties")
    if isinstance(properties, dict):
        target_props = target.setdefault("properties", {})
        for name, child in properties.items():
            if not isinstance(name, str) or not isinstance(child, dict):
                continue
            projected_child = target_props.setdefault(name, {})
            _merge_schema(projected_child, child, branch=branch)

    if isinstance(source.get("items"), dict):
        projected_items = target.setdefault("items", {})
        _merge_schema(projected_items, source["items"], branch=branch)

    for union_key in ("allOf", "anyOf", "oneOf"):
        branches = source.get(union_key)
        if not isinstance(branches, list):
            continue
        for item in branches:
            if isinstance(item, dict):
                _merge_schema(target, item, branch=True)


def _finalize_schema(schema: dict[str, Any]) -> None:
    enum = schema.get("enum")
    if isinstance(enum, list):
        if (
            not enum
            or schema.get("type") not in (None, "string")
            or any(not isinstance(value, str) for value in enum)
        ):
            schema.pop("enum", None)
        elif "type" not in schema:
            schema["type"] = "string"

    if schema.get("type") == "array":
        items = schema.get("items")
        if not isinstance(items, dict):
            schema["items"] = {"type": "string"}
        else:
            _finalize_schema(items)

    properties = schema.get("properties")
    if isinstance(properties, dict):
        for child in properties.values():
            if isinstance(child, dict):
                _finalize_schema(child)


def project_tool_schema(schema: Any) -> dict[str, Any]:
    """Flatten schema unions and omit constraints rejected by strict tool providers."""
    result: dict[str, Any] = {}
    if isinstance(schema, dict):
        _merge_schema(result, schema)
    _finalize_schema(result)
    return result


def project_tool_definition(tool: Any) -> Any:
    """Return a projected copy of a function tool definition without mutating input."""
    copied = deepcopy(tool)
    if (
        isinstance(copied, dict)
        and copied.get("type") == "function"
        and isinstance(copied.get("function"), dict)
        and "parameters" in copied["function"]
    ):
        copied["function"]["parameters"] = project_tool_schema(
            copied["function"]["parameters"]
        )
    return copied


def project_tools(tools: Iterable[Any]) -> list[Any]:
    """Project a sequence of tool definitions into strict provider-compatible shapes."""
    return [project_tool_definition(tool) for tool in tools]
