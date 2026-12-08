"""Deterministic core alerts with durable logical-notification admission."""

import hashlib
import json
from typing import Literal
from uuid import NAMESPACE_URL, uuid5

from pydantic import Field, StrictBool, StrictInt, StrictStr, model_validator

from .contracts import ScopeKey, StrictContract
from .store import StoreError


class NotificationConfig(StrictContract):
    """Administrator-supplied destinations; absence disables the urgent branch."""

    management_scope: StrictStr | None = None
    ordinary_scope: StrictStr | None = None
    urgent_enabled: StrictBool = False
    scope_hourly_limit: StrictInt = Field(default=2, ge=1)
    global_hourly_limit: StrictInt = Field(default=4, ge=1)

    @model_validator(mode="after")
    def valid_destinations(self):
        """Require explicit canonical routes.

        Returns:
            Validated administrator configuration.
        """
        for value in (self.management_scope, self.ordinary_scope):
            if value is not None:
                ScopeKey.parse(value)
        return self


class CoreAlert(StrictContract):
    """Trusted adapter observation, never a model-supplied priority label."""

    category: Literal[
        "account_intervention", "external_write_unresolved", "commitment_decision"
    ]
    cause_key: StrictStr = Field(min_length=1, max_length=128)
    state_key: StrictStr = Field(min_length=1, max_length=128)
    source_scope: StrictStr | None = None
    active: StrictBool = True
    expires_at: StrictInt = Field(ge=1)


class Notifications:
    """Own core alerts; an injected trusted verifier must recheck live conditions.

    Args:
        repository: Unified state.
        clock: Injected millisecond clock.
        delivery: Existing fenced outbox service.
        config: Administrator routes and limits, unavailable to the model.
        verifier: Synchronous trusted observation/authority checker; absent disables intake.
    """

    def __init__(self, repository, clock, delivery, *, config=None, verifier=None):
        self.repository, self.clock, self.delivery = repository, clock, delivery
        self.config = config or NotificationConfig()
        if not isinstance(self.config, NotificationConfig):
            raise StoreError("INVALID_NOTIFICATION_CONFIG")
        self.verifier = verifier

    def valid(self, alert: CoreAlert) -> bool:
        """Revalidate the actual cause rather than trusting a saved urgency tag.

        Args:
            alert: Exact persisted observation.

        Returns:
            Whether a trusted observer still recognizes this exact state.
        """
        if (
            alert.category == "commitment_decision"
            and not self.repository.connection.execute(
                "SELECT 1 FROM yy_commitments WHERE id=? AND scope=? AND state IN ('active','overdue') AND source_invalidated=0",
                (alert.cause_key, alert.source_scope),
            ).fetchone()
        ):
            return False
        try:
            return bool(self.verifier is not None and self.verifier(alert) is True)
        except Exception:
            return False

    def report(self, *, command_id, alert: CoreAlert) -> dict:
        """Merge unchanged causes and persist state changes without model calls.

        Args:
            command_id: Immutable core command.
            alert: Independently verified condition or resolution.

        Returns:
            Persistent alert reference; missing destinations remain queryable only.
        """
        self.repository.require_ready()
        if not self.valid(alert):
            raise StoreError("UNTRUSTED_CORE_ALERT")
        if alert.source_scope is not None:
            ScopeKey.parse(alert.source_scope)
        if alert.category == "commitment_decision":
            if not self.repository.connection.execute(
                "SELECT 1 FROM yy_commitments WHERE id=? AND scope=? AND state IN ('active','overdue') AND source_invalidated=0",
                (alert.cause_key, alert.source_scope),
            ).fetchone():
                raise StoreError("INVALID_COMMITMENT_ALERT")
        serialized = alert.model_dump_json()
        # Expiry changes alone cannot bypass unchanged-cause deduplication.
        digest = hashlib.sha256(
            json.dumps(
                [alert.state_key, alert.active, alert.source_scope], ensure_ascii=False
            ).encode()
        ).hexdigest()
        identity = str(
            uuid5(
                NAMESPACE_URL,
                "yingying:alert:"
                + alert.category
                + ":"
                + alert.cause_key
                + ":"
                + digest,
            )
        )
        urgent = self.config.urgent_enabled and self.config.management_scope is not None
        scope = (
            self.config.management_scope
            if urgent
            else (self.config.ordinary_scope or self.config.management_scope)
        )
        if urgent and alert.category == "commitment_decision":
            scope = alert.source_scope

        def apply(conn):
            conn.execute(
                "UPDATE yy_core_alerts SET active=0 WHERE category=? AND cause_key=? AND id!=?",
                (alert.category, alert.cause_key, identity),
            )
            conn.execute(
                "INSERT OR IGNORE INTO yy_core_alerts VALUES(?,?,?,?,?,?,?,?,NULL,?)",
                (
                    identity,
                    alert.category,
                    alert.cause_key,
                    digest,
                    serialized,
                    int(alert.active),
                    scope,
                    int(urgent),
                    self.clock(),
                ),
            )
            return {
                "id": identity,
                "scope": scope,
                "urgent": bool(urgent),
                "query_only": scope is None,
            }

        return self.repository.command(command_id, alert.model_dump(mode="json"), apply)

    def materialize(self) -> int:
        """Recover pending alerts into the ordinary outbox without a model call.

        Returns:
            Number enqueued. Invalid or expired conditions are never caught up later.
        """
        from .delivery import SpeechRequest

        self.repository.require_ready()
        rows = self.repository.connection.execute(
            "SELECT * FROM yy_core_alerts WHERE active=1 AND scope IS NOT NULL AND speech_id IS NULL ORDER BY created_at,id"
        ).fetchall()
        templates = {
            "account_intervention": "账号异常需要处理，请查看管理状态。",
            "external_write_unresolved": "外部操作结果尚未核明，请查看未决操作账本。",
            "commitment_decision": "承诺可能违约，需要受诺人决定，请查看承诺账本。",
        }
        count = 0
        for row in rows:
            alert = CoreAlert.model_validate_json(row["event_json"])
            if (
                not self.valid(alert)
                or not alert.active
                or alert.expires_at <= self.clock()
            ):
                with self.repository.transaction() as conn:
                    conn.execute(
                        "UPDATE yy_core_alerts SET active=0 WHERE id=?", (row["id"],)
                    )
                continue
            current = self.repository.connection.execute(
                "SELECT revision FROM yy_conversations WHERE scope=?", (row["scope"],)
            ).fetchone()
            self.delivery.enqueue(
                SpeechRequest(
                    command_id="alert-speech:" + row["id"],
                    scope=row["scope"],
                    cause_id="core-alert:" + row["id"],
                    purpose="service_notification",
                    text=templates[alert.category],
                    expected_conversation_revision=current[0] if current else 0,
                    expires_at=alert.expires_at,
                ),
                _notification_id=row["id"],
            )
            count += 1
        return count

    def check(self, conn, speech_id, *, reserve=True) -> str | None:
        """Recheck cause validity and atomically reserve both urgent windows.

        Args:
            conn: Existing send-claim transaction.
            speech_id: Parent logical notification shared by all its segments.
            reserve: False at the final transport fence, which must never write.

        Returns:
            A denial/defer reason, or None. Unknown outcomes retain admission.
        """
        row = conn.execute(
            "SELECT * FROM yy_core_alerts WHERE speech_id=?", (speech_id,)
        ).fetchone()
        if row is None:
            return None
        alert = CoreAlert.model_validate_json(row["event_json"])
        if (
            not row["active"]
            or alert.expires_at <= self.clock()
            or not self.valid(alert)
        ):
            return "CORE_ALERT_OBSOLETE"
        if not row["urgent"]:
            return None
        if not self.config.urgent_enabled or self.config.management_scope is None:
            return "URGENT_CONFIGURATION_UNAVAILABLE"
        expected_scope = (
            alert.source_scope
            if alert.category == "commitment_decision"
            else self.config.management_scope
        )
        if row["scope"] != expected_scope:
            return "URGENT_CONFIGURATION_UNAVAILABLE"
        current = conn.execute(
            "SELECT m.* FROM yy_urgent_admissions m WHERE EXISTS(SELECT 1 FROM yy_delivery_attempts a WHERE a.speech_id=m.speech_id AND a.state IN ('prepared','submitted','confirmed','uncertain'))"
        ).fetchall()
        if any(mark["speech_id"] == speech_id for mark in current):
            return None
        if not reserve:
            return "URGENT_ADMISSION_MISSING"
        window = [
            mark for mark in current if mark["admitted_at"] > self.clock() - 3600000
        ]
        if (
            len(window) >= self.config.global_hourly_limit
            or sum(mark["scope"] == row["scope"] for mark in window)
            >= self.config.scope_hourly_limit
        ):
            return "URGENT_RATE_LIMIT"
        conn.execute(
            "INSERT INTO yy_urgent_admissions VALUES(?,?,?) ON CONFLICT(speech_id) DO UPDATE SET admitted_at=excluded.admitted_at",
            (speech_id, row["scope"], self.clock()),
        )
        return None
