"""Submit one plain group text through the public OneBot client API."""

from ..contracts import ScopeKey
from ..store import StoreError


class PluginTextTransport:
    """Bind the target and self ID on every public platform API action.

    Args:
        context: AstrBot plugin Context exposing get_platform_inst.
        scope: Sole permitted complete group audience.
    """

    def __init__(self, context, scope: str):
        parsed = ScopeKey.parse(scope)
        if parsed.conversation_type != "group" or not all(
            value.isdecimal() for value in (parsed.bot_account, parsed.conversation_id)
        ):
            raise StoreError("MVP0_GROUP_REQUIRED")
        self.context, self.scope = context, parsed
        self.blocked = False
        self.failure_generation = 0
        self.failure_reason = None
        self.hard_blocked = False
        self.failure_recorder = None

    def mark_failure(self, reason, *, hard=False):
        """Latch failures before returning to the caller; never clear on a probe."""
        self.failure_generation += 1
        self.blocked = True
        self.hard_blocked = self.hard_blocked or hard
        self.failure_reason = reason
        if self.failure_recorder is not None:
            self.failure_recorder(reason, self.failure_generation, self.hard_blocked)

    def _binding(self):
        platform = self.context.get_platform_inst(self.scope.platform_instance)
        if (
            platform is None
            or type(platform).__module__
            != "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
        ):
            raise StoreError("MVP0_ADAPTER_UNVERIFIED")
        client = platform.get_client()
        if not callable(getattr(client, "call_action", None)):
            raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
        return platform, client

    def _client(self):
        return self._binding()[1]

    async def verify_account(self, *, latch_failure: bool = True, client=None) -> bool:
        """Query the currently routed OneBot login using an explicit self ID."""
        try:
            if client is None:
                client = self._client()
        except Exception as error:
            if latch_failure:
                self.mark_failure("ROUTE_UNVERIFIED", hard=True)
            raise StoreError("MVP0_ADAPTER_UNVERIFIED") from error
        try:
            result = await client.call_action(
                "get_login_info", self_id=int(self.scope.bot_account)
            )
        except Exception as error:
            if latch_failure:
                self.mark_failure("ACCOUNT_UNAVAILABLE")
            raise StoreError("MVP0_ACCOUNT_UNAVAILABLE") from error
        if (
            not isinstance(result, dict)
            or str(result.get("user_id", "")) != self.scope.bot_account
        ):
            if latch_failure:
                self.mark_failure("ACCOUNT_CHANGED", hard=True)
            raise StoreError("ACCOUNT_CHANGED")
        return True

    async def send(self, claim, final_check):
        """Submit exactly one registered segment; API success is only submitted.

        Args:
            claim: Fenced outbox claim from the core delivery ledger.
            final_check: Synchronous final lease and outbox validation.

        Returns:
            True for a platform action response with a message ID, else unknown.
        """
        if claim["scope"] != str(self.scope):
            raise StoreError("SCOPE_DENIED")
        if self.blocked:
            raise StoreError("MVP0_ACCOUNT_RECHECK_REQUIRED")
        text = claim["text"]
        if not isinstance(text, str) or not text or len(text) > 4096:
            raise StoreError("INVALID_SEND_BODY")
        generation = self.failure_generation
        scope = str(self.scope)
        try:
            platform, client = self._binding()
        except Exception:
            self.mark_failure("ROUTE_UNVERIFIED", hard=True)
            raise
        await self.verify_account(client=client)

        def check_gate():
            if (
                self.blocked
                or self.failure_generation != generation
                or str(self.scope) != scope
                or claim["scope"] != scope
            ):
                raise StoreError("MVP0_ACCOUNT_RECHECK_REQUIRED")
            try:
                current_platform, current_client = self._binding()
            except Exception as error:
                self.mark_failure("ROUTE_UNVERIFIED", hard=True)
                raise StoreError("MVP0_ADAPTER_UNVERIFIED") from error
            if current_platform is not platform or current_client is not client:
                self.mark_failure("ROUTE_UNVERIFIED", hard=True)
                raise StoreError("MVP0_ADAPTER_UNVERIFIED")

        check_gate()
        final_check()
        check_gate()
        try:
            response = await client.call_action(
                "send_group_msg",
                self_id=int(self.scope.bot_account),
                group_id=int(self.scope.conversation_id),
                message=[{"type": "text", "data": {"text": text}}],
            )
        except Exception:
            self.mark_failure("SEND_UNKNOWN")
            return None
        return isinstance(response, dict) and response.get("message_id") is not None
