"""Delegate native context shaping to one explicitly installed core owner."""

import copy
import hashlib
import inspect
import json

from ..context import Context, ContextRequest
from ..contracts import ScopeKey
from ..store import StoreError


class NativeContextBridge:
    """Apply one packet to the native runner without generating or sending.

    Args:
        context: Scoped context builder.
        request_factory: Trusted native-event conversion callback.
    """

    OWNER_KEY = "yingying_core.context_owner.v1"
    APPLIED_KEY = "yingying_core.context_applied.v1"
    IDENTITY_KEY = "yingying_core.context_identity.v1"

    def __init__(self, context: Context, request_factory):
        self.context, self.request_factory = context, request_factory

    def mark(self, event, *, scope: str, actor_id: str) -> None:
        """Reserve ownership after trusted ingress identity resolution.

        Args:
            event: Native event with process-local application extras.
            scope: Complete adapter-resolved scope.
            actor_id: Composite trusted actor key.

        Raises:
            StoreError: Another owner or identity already controls the event.
        """
        ScopeKey.parse(scope)
        previous = event.get_extra(self.OWNER_KEY)
        if previous is not None and previous is not self:
            raise StoreError("REVISION_CONFLICT")
        identity = event.get_extra(self.IDENTITY_KEY)
        if identity is not None and identity != (scope, actor_id):
            raise StoreError("SCOPE_DENIED")
        event.set_extra(self.OWNER_KEY, self)
        event.set_extra(self.IDENTITY_KEY, (scope, actor_id))

    async def apply(self, event, native):
        """Rewrite temporary native fields once, preserving persona and tool pairs.

        Args:
            event: Previously marked trusted event.
            native: ProviderRequest processed after ordinary request hooks.

        Returns:
            Core packet. Repeating the same native object reuses the packet.

        Raises:
            StoreError: Identity, persona, media or native protocol is unsupported.
        """
        if event.get_extra(self.OWNER_KEY) is not self:
            raise StoreError("POLICY_DENIED")
        applied = event.get_extra(self.APPLIED_KEY)
        if applied is not None and applied[0] is native:
            return applied[1]
        if getattr(native, "image_urls", None) or getattr(native, "audio_urls", None):
            raise StoreError("CAPABILITY_UNAVAILABLE")
        prepared = self.request_factory(event, native)
        if inspect.isawaitable(prepared):
            prepared = await prepared
        if not isinstance(prepared, ContextRequest):
            raise StoreError("INVALID_INPUT")
        if (prepared.scope, prepared.actor.key) != event.get_extra(self.IDENTITY_KEY):
            raise StoreError("SCOPE_DENIED")
        if prepared.system_prompt != native.system_prompt:
            raise StoreError("INVALID_PERSONA_CHANGE")
        current = (
            await native.assemble_context()
            if prepared.current_message is not None
            else None
        )
        if current != prepared.current_message:
            raise StoreError("INVALID_CONTEXT_SOURCE")
        if current is None and (
            getattr(native, "prompt", None) is not None
            or getattr(native, "extra_user_content_parts", None)
        ):
            raise StoreError("INVALID_CONTEXT_SOURCE")
        results = getattr(native, "tool_calls_result", None)
        if results:
            items = results if isinstance(results, list) else [results]
            tail = [message for item in items for message in item.to_openai_messages()]
            if tail and list(prepared.history[-len(tail) :]) != tail:
                raise StoreError("INVALID_TOOL_HISTORY")
        packet = self.context.build(prepared)
        filtered = None
        if getattr(native, "func_tool", None) is not None:
            allowed = {tool["function"]["name"] for tool in packet.tools}
            filtered = copy.copy(native.func_tool)
            filtered.tools = [
                tool
                for tool in native.func_tool.tools
                if tool.name in allowed and getattr(tool, "active", False)
            ]
        elif packet.tools:
            raise StoreError("CAPABILITY_UNAVAILABLE")
        if packet.tools:
            schema = getattr(filtered, "openai_schema", None)
            if not callable(schema):
                raise StoreError("CAPABILITY_UNAVAILABLE")
            actual_schema = sorted(schema(), key=lambda item: item["function"]["name"])
            expected_schema = sorted(
                packet.tools, key=lambda item: item["function"]["name"]
            )
            if json.dumps(actual_schema, sort_keys=True) != json.dumps(
                expected_schema, sort_keys=True
            ):
                raise StoreError("INVALID_TOOL_SCHEMA")
        native.contexts = copy.deepcopy(
            list(packet.messages[1:-1] if current is not None else packet.messages[1:])
        )
        native.func_tool = filtered
        native.tool_calls_result = None
        snapshot = {
            "system": native.system_prompt,
            "contexts": native.contexts,
            "current": current,
            "names": sorted(tool["function"]["name"] for tool in packet.tools),
        }
        digest = hashlib.sha256(
            json.dumps(snapshot, sort_keys=True, ensure_ascii=False).encode()
        ).hexdigest()
        event.set_extra(
            self.APPLIED_KEY, (native, packet, copy.deepcopy(current), digest)
        )
        return packet

    async def validate_native(self, event, native) -> bool:
        """Check the final request outside exception-swallowing plugin handlers.

        Args:
            event: Marked native event.
            native: Request about to leave the request-hook phase.

        Returns:
            Whether identity, content, tools and source revisions remain unchanged.
        """
        applied = event.get_extra(self.APPLIED_KEY)
        if (
            event.get_extra(self.OWNER_KEY) is not self
            or applied is None
            or applied[0] is not native
        ):
            return False
        packet, current = applied[1], applied[2]
        if native.system_prompt != packet.messages[0]["content"]:
            return False
        expected = list(
            packet.messages[1:-1] if current is not None else packet.messages[1:]
        )
        if native.contexts != expected or getattr(native, "tool_calls_result", None):
            return False
        if current is not None and await native.assemble_context() != current:
            return False
        if current is None and (
            getattr(native, "prompt", None) is not None
            or getattr(native, "extra_user_content_parts", None)
        ):
            return False
        names = {tool["function"]["name"] for tool in packet.tools}
        actual = getattr(getattr(native, "func_tool", None), "tools", [])
        if names != {tool.name for tool in actual} or any(
            not getattr(tool, "active", False) for tool in actual
        ):
            return False
        if names:
            schema = getattr(native.func_tool, "openai_schema", None)
            if not callable(schema) or json.dumps(
                sorted(schema(), key=lambda item: item["function"]["name"]),
                sort_keys=True,
            ) != json.dumps(
                sorted(packet.tools, key=lambda item: item["function"]["name"]),
                sort_keys=True,
            ):
                return False
        snapshot = {
            "system": native.system_prompt,
            "contexts": native.contexts,
            "current": await native.assemble_context() if current is not None else None,
            "names": sorted(tool.name for tool in actual),
        }
        if (
            hashlib.sha256(
                json.dumps(snapshot, sort_keys=True, ensure_ascii=False).encode()
            ).hexdigest()
            != applied[3]
        ):
            return False
        if event.get_extra(self.IDENTITY_KEY) != (packet.scope, packet.actor_id):
            return False
        for ref in packet.evidence_refs:
            if not self.context.repository.connection.execute(
                "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND revision=? AND status='active'",
                (ref.id, packet.scope, ref.revision),
            ).fetchone():
                return False
        return True
