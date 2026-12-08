"""Thin AstrBot lifecycle entry; no deployment or runtime is enabled by default."""

import asyncio
import time
from pathlib import Path

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, register

from .store import StoreError


@register(
    "yingying_core",
    "Local",
    "Unified evidence, orchestration and delivery core",
    "0.1.0",
)
class YingyingCore(Star):
    """Own lifecycle only; installation supplies explicit verified runtime bindings."""

    def __init__(self, context: Context, config: dict):
        super().__init__(context)
        self.config = config
        from .log_buffer import RingLogBuffer
        from .settings_view import SettingsView

        self.log_buffer = RingLogBuffer()
        SettingsView(self).register(context)
        self.startup, self.lifecycle_error = None, None
        self.runtime, self.binding, self.manifest, self.writer_probe = (
            None,
            None,
            None,
            None,
        )

    def bind_runtime(
        self, runtime, binding, *, deletion_manifest, legacy_writer_probe
    ) -> None:
        """Install prepared bindings before initialization; never infer credentials.

        Args:
            runtime: Explicitly constructed runtime with authorized database path.
            binding: Trusted platform ingress adapter.
            deletion_manifest: Required trusted startup deletion metadata.
            legacy_writer_probe: Verified cutover probe, invoked before enabling work.
        """
        if not self.config.get("enabled", False) or self.runtime is not None:
            raise StoreError("CORE_DISABLED_OR_ALREADY_BOUND")
        self.runtime, self.binding = runtime, binding
        self.manifest, self.writer_probe = deletion_manifest, legacy_writer_probe

    async def initialize(self) -> None:
        """Start only explicitly provisioned bindings; default loading has no writes."""
        if self.runtime is None and self.config.get("enabled", False):
            profile_path = self.config.get("mvp0_profile_path")
            if (
                not isinstance(profile_path, str)
                or not Path(profile_path).is_absolute()
            ):
                self.lifecycle_error = "MVP0_PROFILE_REQUIRED"
                logger.error("Yingying MVP0 startup failed: %s", self.lifecycle_error)
                return
            if self.startup is None:
                self.startup = asyncio.create_task(self._start_mvp0(Path(profile_path)))
            return
        if self.runtime is None:
            logger.info(
                "Yingying core is disabled: verified runtime bindings are not installed."
            )
            return
        try:
            stopped = await self.writer_probe()
            one_shot = bool(
                getattr(
                    getattr(self.runtime, "release_profile", None),
                    "maintenance_recovery_once",
                    None,
                )
            )
            start_kwargs = {
                "deletion_manifest": self.manifest,
                "legacy_writers_stopped": stopped,
                "background": not one_shot,
            }
            if getattr(self, "_mvp0_managed", False):
                start_kwargs["take_over"] = True
                start_kwargs["read_only_on_busy"] = True
            await self.runtime.start(**start_kwargs)
            if getattr(self.runtime, "state", None) == "read_only":
                return
            if (
                getattr(self.runtime, "release_profile", None)
                and self.runtime.release_profile.version == "mvp0-plugin-qq-v1"
            ):
                from .person import PersonService
                from .contracts import ScopeKey

                profile = self.runtime.release_profile
                self.runtime.person_admin_capability = object()
                persons = PersonService(
                    self.runtime.repository,
                    self.runtime.clock,
                    administrator_capability=self.runtime.person_admin_capability,
                    scope_allowed=lambda value: self.runtime.release_profile.allows_scope(value),
                )
                self.runtime.persons = persons
                for account in profile.resolved_accounts(include_disabled=False):
                    platform_type = (
                        "qq_official"
                        if account.adapter == "qq_official"
                        else "qq"
                        if account.adapter == "aiocqhttp"
                        else account.adapter
                    )
                    for group in account.groups:
                        self.runtime.install_m3x_scope(
                            scope=str(
                                ScopeKey(
                                    account.platform_instance,
                                    account.self_account,
                                    "group",
                                    group,
                                )
                            ),
                            platform_type=platform_type,
                            platform_instance=account.platform_instance,
                            application_id=account.self_account,
                            binding_revision=1,
                            persons=persons,
                            native=True,
                        )
            if one_shot:
                failed_id = self.runtime.release_profile.maintenance_recovery_once
                row = self.runtime.repository.connection.execute(
                    "SELECT revision FROM yy_jobs WHERE id=?", (failed_id,)
                ).fetchone()
                if row is None:
                    raise StoreError("MAINTENANCE_RECOVERY_INELIGIBLE")
                self.runtime.recover_failed_maintenance(
                    failed_job_id=failed_id,
                    expected_revision=row[0],
                    command_id="profile-once:" + failed_id,
                    operator_id="local-profile",
                    capability=self.runtime.maintenance_recovery_capability,
                )
                self.runtime.background = asyncio.create_task(self.runtime._serve())
        except BaseException:
            await self.runtime.close()
            raise

    async def _set_mvp0_managed_and_init(self) -> None:
        self._mvp0_managed = True
        try:
            await self.initialize()
        finally:
            self._mvp0_managed = False

    async def _start_mvp0(self, profile_path):
        """Wait for native registries without blocking AstrBot initialization.

        Args:
            profile_path: Reviewed absolute local release profile.
        """
        from .contracts import ScopeKey
        from .mvp0 import MVP0Profile

        try:
            profile = MVP0Profile.model_validate_json(
                profile_path.read_text(encoding="utf-8")
            )
            if profile.version in (
                "mvp0-plugin-v1",
                "mvp0-plugin-m2-v1",
                "mvp0-plugin-m3-v1",
                "mvp0-plugin-qq-v1",
            ):
                from .assembly_plugin import assemble_plugin_mvp0

                runtime, binding, manifest, probe = assemble_plugin_mvp0(
                    self.context, profile_path
                )
                self.bind_runtime(
                    runtime,
                    binding,
                    deletion_manifest=manifest,
                    legacy_writer_probe=probe,
                )
                deadline = time.monotonic() + 120
                has_available = getattr(binding, "has_available_account", None)
                while True:
                    try:
                        await probe()
                        if not callable(has_available) or has_available():
                            break
                        if time.monotonic() >= deadline:
                            raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
                        await asyncio.sleep(0.5)
                    except StoreError as error:
                        if (
                            error.code != "MVP0_ACCOUNT_UNAVAILABLE"
                            or time.monotonic() >= deadline
                        ):
                            raise
                        await asyncio.sleep(0.5)
                status_fn = getattr(binding, "account_statuses", None)
                if callable(status_fn):
                    for item in status_fn():
                        if not item["available"]:
                            logger.warning(
                                "Yingying peer account pending recovery: %s/%s (%s)",
                                item["platform"],
                                item["account"],
                                item["reason"] or "unavailable",
                            )
                await self._set_mvp0_managed_and_init()
                return
            from .assembly import account_reader, assemble_mvp0

            scope = ScopeKey.parse(profile.owned_scope)
            deadline = time.monotonic() + 120
            while True:
                platforms = [
                    p
                    for p in self.context.platform_manager.platform_insts
                    if p.meta().id == scope.platform_instance
                ]
                provider = self.context.provider_manager.inst_map.get(
                    profile.provider_id
                )
                connected = False
                if len(platforms) == 1:
                    try:
                        connected = account_reader(platforms[0]) == scope.bot_account
                    except StoreError as error:
                        if error.code != "MVP0_ACCOUNT_UNAVAILABLE":
                            raise
                if provider is not None and connected:
                    break
                if time.monotonic() >= deadline:
                    raise StoreError("MVP0_NATIVE_REGISTRY_TIMEOUT")
                await asyncio.sleep(0.5)
            runtime, binding, manifest, probe = assemble_mvp0(
                self.context, profile_path
            )
            self.bind_runtime(
                runtime, binding, deletion_manifest=manifest, legacy_writer_probe=probe
            )
            await self._set_mvp0_managed_and_init()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.lifecycle_error = (
                error.code if isinstance(error, StoreError) else "MVP0_STARTUP_FAILED"
            )
            logger.error("Yingying MVP0 startup failed: %s", self.lifecycle_error)

    @filter.event_message_type(filter.EventMessageType.ALL, priority=10000)
    async def ingress_event(self, event: AstrMessageEvent) -> None:
        """Archive owned input and reserve native-runner dispatch to one coordinator.

        Args:
            event: Adapter-parsed event. Earlier framework filters still need V01.
        """
        if self.runtime is None or self.runtime.state != "ready":
            return
        stopped = getattr(event, "is_stopped", None)
        if callable(stopped) and stopped() is True:
            return
        try:
            if not self.binding.owns(event):
                return
        except StoreError as error:
            event.set_extra("yingying_core.ingress_exclusion", error.code)
            if getattr(event, "is_at_or_wake_command", False) is True:
                event.stop_event()
            return
        allocated, incoming = False, None
        consume = True
        try:
            incoming = self.binding.resolve(event)
            if incoming is None:
                return
            command = incoming["text"].lstrip().startswith("/")
            if getattr(self.runtime.release_profile, "version", None) == "mvp0-plugin-qq-v1":
                from .account_commands import (
                    is_authorized_administrator,
                    parse_command,
                    run_account_command,
                )
                from .contracts import ScopeKey

                original = "".join(
                    part.text for part in event.get_messages()
                    if type(part).__name__ == "Plain" and isinstance(part.text, str)
                ).strip()
                args = parse_command(original) if original.startswith("/") else None
                if args is not None:
                    scope = ScopeKey.parse(incoming["scope"])
                    if scope.conversation_type != "private" or incoming["actor"].kind != "member":
                        return
                    from astrbot.api.message_components import Plain
                    from astrbot.core.message.message_event_result import MessageChain

                    administrator = is_authorized_administrator(self.runtime, incoming)
                    try:
                        answer = run_account_command(self.runtime, incoming, args, administrator=administrator)
                    except StoreError as error:
                        answer = f"账号操作未完成（{error.code}）。"
                    event.stop_event()
                    await event.send(MessageChain(chain=[Plain(answer)]))
                    return
            if (
                self.runtime.release_profile
                and self.runtime.release_profile.version == "mvp0-plugin-qq-v1"
            ):
                # WakingStage may strip the wake prefix from message_str while
                # leaving the original Plain component and matched handlers.
                command = command or any(
                    type(part).__name__ == "Plain"
                    and part.text.lstrip().startswith("/")
                    for part in event.get_messages()
                )
                get_extra = getattr(event, "get_extra", None)
                if callable(get_extra):
                    handlers = get_extra("activated_handlers") or ()
                    command = command or any(
                        type(item).__name__ in {"CommandFilter", "CommandGroupFilter"}
                        for handler in handlers
                        for item in handler.event_filters
                    )
            if command:
                consume = False
                return
            if self.runtime.release_profile is not None:
                if (
                    incoming["actor"].kind == "member"
                    and isinstance(incoming.get("m3x_route"), dict)
                    and self.runtime.release_profile.allows_scope(incoming["scope"])
                ):
                    from .contracts import ScopeKey
                    from .group_observation import classify_group_direct_address

                    if ScopeKey.parse(incoming["scope"]).conversation_type == "group":
                        at_targets = [
                            str(getattr(part, "qq", "") or "")
                            for part in event.get_messages()
                            if type(part).__name__ == "At"
                        ]
                        self_id = str(getattr(event, "get_self_id", lambda: "")() or "")
                        mentions_other_only = bool(
                            at_targets and self_id not in at_targets
                        )
                        if mentions_other_only:
                            incoming["m3x_route"]["mentions_other_only"] = True
                        direct_cls = classify_group_direct_address(
                            self.runtime.repository.connection,
                            incoming["scope"],
                            text=incoming["text"],
                            reply_to=incoming["m3x_route"].get("reply_to"),
                            reply_to_self=bool(
                                incoming["m3x_route"].get("reply_to_self")
                            ),
                            actor_kind=incoming["actor"].kind,
                            actor_id=incoming["actor"].account_id,
                            already_directed=bool(incoming["directed"]),
                            allows_proactive=self.runtime.release_profile.allows_proactive(
                                incoming["scope"]
                            ),
                            mentions_other_only=mentions_other_only,
                        )
                        incoming["m3x_route"]["entry_kind"] = direct_cls["entry_kind"]
                        if direct_cls["directed"] and not incoming["directed"]:
                            incoming["directed"] = True
                            if direct_cls["entry_kind"] == "direct_reply":
                                incoming["m3x_route"]["real_reply_promoted"] = True
                if (
                    (
                        not incoming["directed"]
                        and not self.runtime.release_profile.allows_proactive(
                            incoming["scope"]
                        )
                    )
                    or incoming["actor"].kind == "bot"
                    or (
                        not (incoming.get("images") or incoming.get("media"))
                        and (
                            not incoming["text"].strip()
                            or not any(
                                type(part).__name__ == "Plain"
                                and isinstance(getattr(part, "text", None), str)
                                and part.text.strip()
                                for part in event.get_messages()
                            )
                        )
                        and not incoming.get("bilibili_shares")
                    )
                ):
                    consume = incoming["actor"].kind == "bot"
                    return
                if self.runtime.release_profile.version in (
                    "mvp0-v1",
                    "mvp0-plugin-qq-v1",
                ):
                    if self.runtime.release_profile.version == "mvp0-plugin-qq-v1":
                        from .contracts import ScopeKey

                        event_scope = ScopeKey.parse(incoming["scope"])
                        self.runtime.install_m3x_scope(
                            scope=incoming["scope"],
                            platform_type=incoming["m3x_route"][
                                "account"
                            ].platform_type,
                            platform_instance=event_scope.platform_instance,
                            application_id=event_scope.bot_account,
                            binding_revision=1,
                            persons=self.runtime.persons,
                            native=True,
                        )
                    if (
                        incoming["directed"]
                        or self.runtime.release_profile.version == "mvp0-plugin-qq-v1"
                    ):
                        allocated = self.runtime.event_registry.add(
                            incoming["scope"], incoming["external_id"], event
                        )
                if self.runtime.release_profile.version == "mvp0-plugin-qq-v1":
                    if allocated or incoming["directed"]:
                        item = self.runtime.event_registry.events.get(
                            (incoming["scope"], incoming["external_id"])
                        )
                        if item is None:
                            raise StoreError("M3X_NATIVE_EVENT_LOST")
                        incoming["m3x_route"]["deadline"] = item[1]
                    else:
                        incoming["m3x_route"]["deadline"] = (
                            self.runtime.clock() + 300000
                        )
            consume = True
            if incoming.get("images") or incoming.get("media"):
                event.stop_event()
                consume = False
            result = await self.runtime.accept(**incoming)
            if allocated and result["duplicate"]:
                self.runtime.event_registry.events.pop(
                    (incoming["scope"], incoming["external_id"]), None
                )
        except StoreError as error:
            if allocated and incoming:
                self.runtime.event_registry.events.pop(
                    (incoming["scope"], incoming["external_id"]), None
                )
            event.set_extra("yingying_core.ingress_exclusion", error.code)
        finally:
            if consume:
                event.stop_event()

    async def terminate(self) -> None:
        """Cancel runtime work and close its owned connection without deleting state."""
        if self.startup is not None:
            self.startup.cancel()
            await asyncio.gather(self.startup, return_exceptions=True)
        if self.runtime is not None:
            await self.runtime.close()
