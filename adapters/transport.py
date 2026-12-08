"""Submit text through AstrBot's opt-in, task-local final adapter boundary."""

import asyncio
from contextlib import contextmanager

from ..contracts import ScopeKey
from ..store import StoreError


def validate_target(scope, target):
    """Verify the trusted native session agrees with its core scope.

    Args:
        scope: Parsed core audience.
        target: Native session object; unverified strings are not accepted.
    """
    expected = {"group": "GROUP_MESSAGE", "private": "FRIEND_MESSAGE"}.get(
        scope.conversation_type
    )
    if (
        expected is None
        or getattr(target, "platform_name", None) != scope.platform_instance
        or getattr(target, "session_id", None) != scope.conversation_id
        or getattr(getattr(target, "message_type", None), "name", None) != expected
    ):
        raise StoreError("SCOPE_DENIED")


@contextmanager
def bind_submission(observer):
    """Bind one send and always release its native boundary observer.

    Args:
        observer: Exact-task, scope and fence verifier.

    Yields:
        None; all submission work must complete inside the scope.
    """
    try:
        from astrbot.core.platform.submission_context import submission_observer
    except ImportError as error:
        raise StoreError("CAPABILITY_UNAVAILABLE") from error
    if submission_observer.get() is not None:
        raise StoreError("NESTED_SUBMISSION")
    token = submission_observer.set(observer)
    try:
        yield
    finally:
        submission_observer.reset(token)


class SubmissionGuard:
    """Validate the actual platform, login identity, destination and plain body.

    Args:
        claim: Durable registered attempt.
        target: Explicit native session resolved by trusted configuration.
        account_reader: Verified synchronous login identity reader for this adapter.
        final_check: Runtime lease, source and outbox fence validation.
    """

    def __init__(self, claim, target, account_reader, final_check):
        self.scope = ScopeKey.parse(claim["scope"])
        self.target, self.text = str(target), claim["text"]
        self.account_reader, self.final_check = account_reader, final_check
        self.task = asyncio.current_task()
        self.checked = False

    def check(self, platform, session, chain) -> None:
        """Fail closed immediately before the actual send_by_session call.

        Args:
            platform: Selected adapter instance.
            session: Actual native session.
            chain: Actual plain-text-only payload.
        """
        if asyncio.current_task() is not self.task or self.checked:
            raise StoreError("STALE_EXECUTOR")
        if (
            platform.meta().id != self.scope.platform_instance
            or str(session) != self.target
        ):
            raise StoreError("SCOPE_DENIED")
        validate_target(self.scope, session)
        account = self.account_reader(platform)
        if not isinstance(account, str) or account != self.scope.bot_account:
            raise StoreError("ACCOUNT_CHANGED")
        parts = getattr(chain, "chain", None)
        if (
            not isinstance(parts, list)
            or len(parts) != 1
            or type(parts[0]).__name__ != "Plain"
            or getattr(parts[0], "text", None) != self.text
        ):
            raise StoreError("INVALID_SEND_BODY")
        if (
            getattr(chain, "use_t2i_", None) is not False
            or getattr(chain, "use_markdown_", None) is not False
        ):
            raise StoreError("INVALID_SEND_BODY")
        self.final_check()
        self.checked = True


class AstrBotTextTransport:
    """Use only explicitly bound destinations and verified account readers.

    Args:
        context: Patched native Context; no provider or account is inferred.
        routes: Exact core scopes mapped to verified native session objects.
        account_reader: Adapter-specific synchronous actual login identity reader.
        chain_factory: Optional offline fixture; runtime builds native plain chains.
        binder: Optional offline ContextVar fixture; runtime uses bind_submission.
    """

    def __init__(
        self, context, *, routes, account_reader, chain_factory=None, binder=None
    ):
        if getattr(context, "yingying_send_protocol_version", None) != 1:
            raise StoreError("CAPABILITY_UNAVAILABLE")
        self.context, self.routes, self.account_reader = (
            context,
            dict(routes),
            account_reader,
        )
        for scope, target in self.routes.items():
            validate_target(ScopeKey.parse(scope), target)
        self.chain_factory = chain_factory or self._plain_chain
        self.binder = binder or bind_submission

    @staticmethod
    def _plain_chain(text):
        """Build plain text without implicit image or markdown transformation.

        Args:
            text: Registered segment body.

        Returns:
            Native MessageChain restricted to the submitted text.
        """
        from astrbot.core.message.message_event_result import MessageChain

        chain = MessageChain().message(text)
        chain.use_t2i_ = False
        chain.use_markdown_ = False
        return chain

    async def send(self, claim, final_check):
        """Send at most once; a bool never establishes platform confirmation.

        Args:
            claim: Application-owned outbox claim, never model-selected routing.
            final_check: Revalidate runtime fence immediately before submission.

        Returns:
            Native bool, mapped by Runtime to submitted or unknown.
        """
        if claim["scope"] not in self.routes:
            raise StoreError("SCOPE_DENIED")
        target = self.routes[claim["scope"]]
        chain = self.chain_factory(claim["text"])
        guard = SubmissionGuard(claim, target, self.account_reader, final_check)
        with self.binder(guard):
            result = await self.context.send_message(target, chain)
        if result is True and not guard.checked:
            raise StoreError("UNMANAGED_SEND")
        return result
