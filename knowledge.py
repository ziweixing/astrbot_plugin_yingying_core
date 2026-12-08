"""Stage knowledge metadata without copying KB bodies or asserting role experience."""

import hashlib
import json
from uuid import uuid4

from pydantic import Field, StrictInt, StrictStr

from .contracts import StrictContract
from .memory.projections import invalidate
from .store import Repository, StoreError


class KBEntry(StrictContract):
    entry_id: StrictStr = Field(min_length=1, max_length=128)
    domain: StrictStr = Field(min_length=1, max_length=128)
    doc_ref: StrictStr = Field(min_length=1, max_length=512)
    source_ref: StrictStr = Field(min_length=1, max_length=512)
    version: StrictStr = Field(min_length=1, max_length=128)
    story_time: StrictStr | None = Field(default=None, max_length=128)
    revealed_at: StrictInt | None = Field(default=None, ge=0)
    viewpoint: StrictStr = Field(min_length=1, max_length=128)
    supersedes_id: StrictStr | None = None
    digest: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")


class Knowledge:
    """Own metadata revisions; the existing KB remains full-text/index authority.

    Args:
        repository: Unified state.
        clock: Injected millisecond clock.
        index_ready_probe: Trusted exact index/digest readiness check; absent rejects activation.
    """

    def __init__(self, repository, clock, *, index_ready_probe=None):
        self.repository, self.clock = repository, clock
        self.index_ready_probe = index_ready_probe

    def stage(self, *, command_id, index_ref, entries: tuple[KBEntry, ...]) -> dict:
        """Persist a complete candidate manifest while leaving the active one intact.

        Args:
            command_id: Immutable sync command from the trusted file/KB adapter.
            index_ref: Candidate external index mapping, not a local file to execute.
            entries: Explicit domains, versions and viewpoints; no inferred experiences.

        Returns:
            Candidate batch and digest. It is not active or asserted retrievable yet.
        """
        self.repository.require_ready()
        if (
            not isinstance(index_ref, str)
            or not index_ref.strip()
            or len(index_ref) > 512
            or not 1 <= len(entries) <= 128
            or len({entry.entry_id for entry in entries}) != len(entries)
        ):
            raise StoreError("INVALID_KB_BATCH")
        payload = {
            "index_ref": index_ref,
            "entries": [
                entry.model_dump(mode="json")
                for entry in sorted(entries, key=lambda item: item.entry_id)
            ],
        }
        digest = hashlib.sha256(
            json.dumps(
                payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")
            ).encode()
        ).hexdigest()

        def apply(conn):
            batch, now = str(uuid4()), self.clock()
            conn.execute(
                "INSERT INTO yy_kb_batches VALUES(?,?,?,?,'staged')",
                (batch, index_ref, digest, now),
            )
            for entry in sorted(entries, key=lambda item: item.entry_id):
                previous = conn.execute(
                    "SELECT * FROM yy_kb_manifest WHERE entry_id=? AND version=?",
                    (entry.entry_id, entry.version),
                ).fetchone()
                if previous:
                    if any(
                        previous[key] != value
                        for key, value in entry.model_dump().items()
                    ):
                        raise StoreError("KB_VERSION_CONFLICT")
                    identity = previous["id"]
                else:
                    if (
                        entry.supersedes_id is not None
                        and not conn.execute(
                            "SELECT 1 FROM yy_kb_manifest WHERE id=? AND entry_id=?",
                            (entry.supersedes_id, entry.entry_id),
                        ).fetchone()
                    ):
                        raise StoreError("INVALID_KB_SUPERSESSION")
                    identity = str(uuid4())
                    conn.execute(
                        "INSERT INTO yy_kb_manifest VALUES(?,1,?,?,?,?,?,?,?,?,?,?,?,'staged',?,?)",
                        (
                            identity,
                            now,
                            now,
                            entry.entry_id,
                            entry.domain,
                            entry.doc_ref,
                            entry.source_ref,
                            entry.version,
                            entry.story_time,
                            entry.revealed_at,
                            now,
                            entry.viewpoint,
                            entry.supersedes_id,
                            entry.digest,
                        ),
                    )
                conn.execute(
                    "INSERT INTO yy_kb_batch_entries VALUES(?,?)", (batch, identity)
                )
            return {"id": batch, "digest": digest, "state": "staged"}

        return self.repository.command(command_id, payload, apply)

    def activate(
        self, *, command_id, batch_id, expected_revision, on_activate=None
    ) -> dict:
        """Switch only the core mapping after verified index readiness, atomically.

        Args:
            command_id: Immutable activation command.
            batch_id: Persisted staged complete manifest.
            expected_revision: Current core mapping revision, or zero before first use.

        Returns:
            Core KB revision. No AstrBot index API or persona is modified here.
        """
        self.repository.require_ready()
        if type(expected_revision) is not int or expected_revision < 0:
            raise StoreError("INVALID_REVISION")
        batch = self.repository.connection.execute(
            "SELECT * FROM yy_kb_batches WHERE id=?", (batch_id,)
        ).fetchone()
        if (
            batch is None
            or self.index_ready_probe is None
            or self.index_ready_probe(batch["index_ref"], batch["digest"]) is not True
        ):
            raise StoreError("KB_INDEX_NOT_VERIFIED")

        def apply(conn):
            state = conn.execute(
                "SELECT * FROM yy_kb_state WHERE id='knowledge'"
            ).fetchone()
            if (state["revision"] if state else 0) != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            current = conn.execute(
                "SELECT * FROM yy_kb_batches WHERE id=?", (batch_id,)
            ).fetchone()
            if current["state"] != "staged":
                raise StoreError("INVALID_TRANSITION")
            selected = {
                row[0]
                for row in conn.execute(
                    "SELECT manifest_id FROM yy_kb_batch_entries WHERE batch_id=?",
                    (batch_id,),
                )
            }
            old = {
                row[0]
                for row in conn.execute(
                    "SELECT id FROM yy_kb_manifest WHERE status='active'"
                )
            }
            now = self.clock()
            for identity in old - selected:
                conn.execute(
                    "UPDATE yy_kb_manifest SET status='superseded',revision=revision+1,updated_at=? WHERE id=?",
                    (now, identity),
                )
            for identity in selected - old:
                conn.execute(
                    "UPDATE yy_kb_manifest SET status='active',revision=revision+1,updated_at=? WHERE id=?",
                    (now, identity),
                )
            invalidate(
                conn,
                tuple(("kb_entry", identity) for identity in old - selected),
                now=now,
            )
            if state:
                conn.execute(
                    "UPDATE yy_kb_batches SET state='superseded' WHERE id=?",
                    (state["active_batch_id"],),
                )
                revision = Repository.compare_and_swap(
                    conn,
                    table="yy_kb_state",
                    entity_id="knowledge",
                    expected_revision=expected_revision,
                    now_ms=now,
                    changes={"active_batch_id": batch_id},
                )
            else:
                conn.execute(
                    "INSERT INTO yy_kb_state VALUES('knowledge',1,?,?,?)",
                    (now, now, batch_id),
                )
                revision = 1
            conn.execute(
                "UPDATE yy_kb_batches SET state='active' WHERE id=?", (batch_id,)
            )
            if on_activate is not None:
                on_activate(conn)
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "knowledge",
                    batch_id,
                    "staged",
                    "active",
                    "KB_MAPPING_SWITCHED",
                    "core",
                    now,
                    current["digest"],
                ),
            )
            return {
                "id": batch_id,
                "revision": revision,
                "kb_revision": current["digest"],
            }

        return self.repository.command(
            command_id,
            {"batch_id": batch_id, "expected_revision": expected_revision},
            apply,
        )
