"""Resolve the selected persona into a versioned request snapshot."""

import hashlib
from dataclasses import dataclass
from pathlib import Path

from ..store import StoreError


@dataclass(frozen=True)
class PersonaSnapshot:
    text: str
    source_id: str
    digest: str
    version: str


def load_persona_snapshot(context, profile):
    """Use the public manager lookup or the configured fallback file."""
    identity = profile.persona_source_id
    if profile.persona_source == "manager":
        try:
            manager = getattr(context, "persona_manager", None)
            lookup = getattr(manager, "get_persona_v3_by_id", None)
            if not callable(lookup):
                raise LookupError("PERSONA_MANAGER_UNAVAILABLE")
            item = lookup(identity)
            if item is None:
                raise LookupError("PERSONA_NOT_FOUND")
            if (
                not isinstance(item, dict)
                or item.get("name") != identity
                or not isinstance(item.get("prompt"), str)
                or not item["prompt"]
            ):
                raise StoreError("M3_PERSONA_INVALID")
            text = item["prompt"]
        except LookupError as error:
            if not profile.persona_snapshot_fallback:
                raise StoreError("M3_PERSONA_UNAVAILABLE") from error
            return _file_snapshot(profile, "fallback:" + identity)
        except StoreError:
            raise
        except Exception as error:
            if not profile.persona_snapshot_fallback:
                raise StoreError("M3_PERSONA_UNAVAILABLE") from error
            return _file_snapshot(profile, "fallback:" + identity)
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        return PersonaSnapshot(
            text,
            "manager:" + identity,
            digest,
            "manager:" + identity + ":" + digest,
        )
    return _file_snapshot(profile, "file:" + profile.persona_path)


def _file_snapshot(profile, source_id):
    try:
        text = Path(profile.persona_path).read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise StoreError("M3_PERSONA_UNAVAILABLE") from error
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    version = (
        source_id + ":" + digest
        if source_id.startswith("fallback:")
        else "file:" + digest
    )
    return PersonaSnapshot(text, source_id, digest, version)
