"""Bounded fixed-version KB reads through AstrBot's document APIs.

No index, embedding, rerank, or implicit access to other KBs is created here.
Live use requires external writer coordination described in the M3 handoff.
"""

import hashlib
import inspect
import json
import re
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from pydantic import Field, StrictInt, StrictStr, model_validator

from ..contracts import ScopeKey, StrictContract
from ..knowledge import KBEntry, Knowledge
from ..memory.projections import invalidate
from ..store import StoreError

PAGE_SIZE = 16
MAX_DOCS = 4
MAX_CHUNKS = 128
MAX_BYTES = 65536


def digest(data):
    return hashlib.sha256(data).hexdigest()


def chunk_set_digest(chunks):
    data = json.dumps(
        sorted(chunks, key=lambda x: (x["index"], x["id"])),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return digest(data)


class FixedChunk(StrictContract):
    id: StrictStr = Field(min_length=1, max_length=128)
    index: StrictInt = Field(ge=0)
    text_sha256: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")


class FixedDoc(StrictContract):
    entry: KBEntry
    source_sha256: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    chunks: tuple[FixedChunk, ...] = Field(min_length=1, max_length=MAX_CHUNKS)
    chunk_set_sha256: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def check_chunks(self):
        if self.source_sha256 != self.entry.digest:
            raise ValueError("KB_SOURCE_DIGEST_MISMATCH")
        pairs = [item.model_dump() for item in self.chunks]
        if len({item.id for item in self.chunks}) != len(self.chunks) or len(
            {item.index for item in self.chunks}
        ) != len(self.chunks):
            raise ValueError("DUPLICATE_KB_CHUNK")
        if chunk_set_digest(pairs) != self.chunk_set_sha256:
            raise ValueError("INVALID_KB_CHUNK_DIGEST")
        return self


class FixedSpec(StrictContract):
    format: StrictStr = "chunks-v1"
    scope: StrictStr
    kb_id: StrictStr = Field(min_length=1, max_length=128)
    domain: StrictStr = Field(min_length=1, max_length=128)
    viewpoint: StrictStr = Field(min_length=1, max_length=128)
    docs: tuple[FixedDoc, ...] = Field(min_length=1, max_length=MAX_DOCS)

    @model_validator(mode="after")
    def validate_binding(self):
        ScopeKey.parse(self.scope)
        if (
            self.format != "chunks-v1"
            or sum(len(x.chunks) for x in self.docs) > MAX_CHUNKS
        ):
            raise ValueError("INVALID_KB_SPEC")
        if len({d.entry.entry_id for d in self.docs}) != len(self.docs) or len(
            {d.entry.doc_ref for d in self.docs}
        ) != len(self.docs):
            raise ValueError("DUPLICATE_KB_DOCUMENT")
        all_chunk_ids = [chunk.id for doc in self.docs for chunk in doc.chunks]
        if len(set(all_chunk_ids)) != len(all_chunk_ids):
            raise ValueError("DUPLICATE_KB_CHUNK")
        if any(
            d.entry.domain != self.domain or d.entry.viewpoint != self.viewpoint
            for d in self.docs
        ):
            raise ValueError("KB_DOMAIN_MISMATCH")
        return self


@dataclass(frozen=True)
class KnowledgeSnapshot:
    token: str
    data: str


@dataclass(frozen=True)
class ReadinessReceipt:
    batch_id: str
    batch_digest: str
    spec_digest: str
    scope: str
    gate_revision: int
    core_revision: int


class FixedKB:
    """Fixed manifest and bounded source-verified query for one trusted scope."""

    def __init__(self, repository, clock, manager, profile):
        self.repository, self.clock, self.manager, self.profile = (
            repository,
            clock,
            manager,
            profile,
        )
        self._receipts = set()

    def _spec(self):
        try:
            raw = Path(self.profile.kb_manifest_path).read_bytes()
            if len(raw) > 262144 or digest(raw) != self.profile.kb_manifest_sha256:
                raise StoreError("KB_SPEC_CHANGED")
            spec = FixedSpec.model_validate_json(raw)
        except StoreError:
            raise
        except Exception as error:
            raise StoreError("KB_SPEC_INVALID") from error
        if (spec.scope, spec.kb_id, spec.domain, spec.viewpoint) != (
            self.profile.owned_scope,
            self.profile.kb_id,
            self.profile.kb_domain,
            self.profile.kb_viewpoint,
        ):
            raise StoreError("KB_BINDING_MISMATCH")
        return spec

    def _index_ref(self, spec):
        return (
            "fixed-v1:"
            + spec.kb_id
            + ":"
            + self.profile.kb_manifest_sha256
            + ":"
            + self.profile.kb_helper_sha256
        )

    def _check_helper_version(self, helper):
        try:
            path = inspect.getsourcefile(type(helper))
            if (
                path is None
                or digest(Path(path).read_bytes()) != self.profile.kb_helper_sha256
            ):
                raise StoreError("KB_API_VERSION_MISMATCH")
        except StoreError:
            raise
        except (OSError, TypeError) as error:
            raise StoreError("KB_API_VERSION_MISMATCH") from error

    def stage(self, *, command_id):
        self.repository.require_ready()
        spec = self._spec()
        return Knowledge(self.repository, self.clock).stage(
            command_id=command_id,
            index_ref=self._index_ref(spec),
            entries=tuple(d.entry for d in spec.docs),
        )

    def _batch(self, batch_id, *, state):
        spec = self._spec()
        row = self.repository.connection.execute(
            "SELECT * FROM yy_kb_batches WHERE id=? AND state=?", (batch_id, state)
        ).fetchone()
        if row is None or row["index_ref"] != self._index_ref(spec):
            raise StoreError("KB_BINDING_MISMATCH")
        stored = self.repository.connection.execute(
            "SELECT m.* FROM yy_kb_batch_entries b JOIN yy_kb_manifest m ON m.id=b.manifest_id WHERE b.batch_id=?",
            (batch_id,),
        ).fetchall()
        expected = {d.entry.entry_id: d.entry.model_dump() for d in spec.docs}
        if len(stored) != len(expected):
            raise StoreError("KB_BINDING_MISMATCH")
        for item in stored:
            entry = expected.get(item["entry_id"])
            if (
                entry is None
                or (state == "active" and item["status"] != "active")
                or any(item[key] != value for key, value in entry.items())
            ):
                raise StoreError("KB_BINDING_MISMATCH")
        return spec, row

    async def _read(self, spec):
        if not callable(getattr(self.manager, "get_kb", None)):
            raise StoreError("KB_API_UNAVAILABLE")
        helper = await self.manager.get_kb(spec.kb_id)
        if (
            helper is None
            or getattr(getattr(helper, "kb", None), "kb_id", None) != spec.kb_id
        ):
            raise StoreError("KB_BINDING_MISMATCH")
        self._check_helper_version(helper)
        for method in (
            "get_document",
            "get_chunk_count_by_doc_id",
            "get_chunks_by_doc_id",
        ):
            if not callable(getattr(helper, method, None)):
                raise StoreError("KB_API_UNAVAILABLE")
        out = []
        total_bytes = 0
        for doc in spec.docs:
            identity = doc.entry.doc_ref
            record = await helper.get_document(identity)
            if (
                record is None
                or getattr(record, "doc_id", None) != identity
                or getattr(record, "kb_id", None) != spec.kb_id
            ):
                raise StoreError("KB_DOCUMENT_UNAVAILABLE")
            count = await helper.get_chunk_count_by_doc_id(identity)
            if type(count) is not int or count != len(doc.chunks) or count > MAX_CHUNKS:
                raise StoreError("KB_CHUNK_SET_MISMATCH")
            actual = []
            texts = {}
            for offset in range(0, count, PAGE_SIZE):
                limit = min(PAGE_SIZE, count - offset)
                page = await helper.get_chunks_by_doc_id(
                    identity, offset=offset, limit=limit
                )
                if not isinstance(page, list) or len(page) != limit:
                    raise StoreError("KB_CHUNK_SET_MISMATCH")
                for part in page:
                    if (
                        not isinstance(part, dict)
                        or part.get("doc_id") != identity
                        or part.get("kb_id") != spec.kb_id
                        or not isinstance(part.get("chunk_id"), str)
                        or type(part.get("chunk_index")) is not int
                        or not isinstance(part.get("content"), str)
                    ):
                        raise StoreError("KB_CHUNK_SET_MISMATCH")
                    raw = part["content"].encode("utf-8")
                    total_bytes += len(raw)
                    if total_bytes > MAX_BYTES:
                        raise StoreError("KB_CAPACITY_EXCEEDED")
                    key = (part["chunk_index"], part["chunk_id"])
                    if key in texts:
                        raise StoreError("KB_CHUNK_SET_MISMATCH")
                    texts[key] = part["content"]
                    actual.append(
                        {
                            "id": part["chunk_id"],
                            "index": part["chunk_index"],
                            "text_sha256": digest(raw),
                        }
                    )
            if await helper.get_chunks_by_doc_id(identity, offset=count, limit=1):
                raise StoreError("KB_CHUNK_SET_MISMATCH")
            if await helper.get_chunk_count_by_doc_id(identity) != count:
                raise StoreError("KB_CHUNK_SET_MISMATCH")
            again = await helper.get_document(identity)
            if (
                again is None
                or getattr(again, "doc_id", None) != identity
                or getattr(again, "kb_id", None) != spec.kb_id
            ):
                raise StoreError("KB_DOCUMENT_UNAVAILABLE")
            expected = [x.model_dump() for x in doc.chunks]
            if (
                sorted(actual, key=lambda x: (x["index"], x["id"]))
                != sorted(expected, key=lambda x: (x["index"], x["id"]))
                or chunk_set_digest(actual) != doc.chunk_set_sha256
            ):
                raise StoreError("KB_CHUNK_SET_MISMATCH")
            for key in sorted(texts):
                out.append((doc.entry, key[1], texts[key]))
        if await self.manager.get_kb(spec.kb_id) is not helper:
            raise StoreError("KB_BINDING_MISMATCH")
        self._check_helper_version(helper)
        for doc in spec.docs:
            latest = await helper.get_document(doc.entry.doc_ref)
            if (
                latest is None
                or getattr(latest, "doc_id", None) != doc.entry.doc_ref
                or getattr(latest, "kb_id", None) != spec.kb_id
            ):
                raise StoreError("KB_DOCUMENT_UNAVAILABLE")
            if await helper.get_chunk_count_by_doc_id(doc.entry.doc_ref) != len(
                doc.chunks
            ):
                raise StoreError("KB_CHUNK_SET_MISMATCH")
        return tuple(out)

    def _gate_revision(self):
        gate = self.repository.connection.execute(
            "SELECT revision,scope FROM yy_fixed_kb_gate WHERE id='knowledge'"
        ).fetchone()
        if gate and gate["scope"] != self.profile.owned_scope:
            raise StoreError("SCOPE_DENIED")
        return gate["revision"] if gate else 0

    def _core_revision(self):
        state = self.repository.connection.execute(
            "SELECT revision FROM yy_kb_state WHERE id='knowledge'"
        ).fetchone()
        return state[0] if state else 0

    async def prepare_activation(self, batch_id):
        self.repository.require_ready()
        revision = self._gate_revision()
        core_revision = self._core_revision()
        spec, row = self._batch(batch_id, state="staged")
        await self._read(spec)
        _, current = self._batch(batch_id, state="staged")
        if (
            current["digest"] != row["digest"]
            or revision != self._gate_revision()
            or core_revision != self._core_revision()
        ):
            raise StoreError("KB_BINDING_MISMATCH")
        receipt = ReadinessReceipt(
            batch_id,
            row["digest"],
            self.profile.kb_manifest_sha256,
            spec.scope,
            revision,
            core_revision,
        )
        self._receipts.add(receipt)
        return receipt

    def revoke(self):
        self.repository.require_ready()
        with self.repository.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM yy_fixed_kb_gate WHERE id='knowledge'"
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO yy_fixed_kb_gate VALUES('knowledge',1,0,?,NULL,?)",
                    (self.profile.owned_scope, self.profile.kb_manifest_sha256),
                )
            if row is not None:
                if row["scope"] != self.profile.owned_scope:
                    raise StoreError("SCOPE_DENIED")
                conn.execute(
                    "UPDATE yy_fixed_kb_gate SET enabled=0,revision=revision+1 WHERE id='knowledge'"
                )
                conn.execute(
                    "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='speech' AND state='prepared' AND payload_ref IN (SELECT speech_id FROM yy_speech_kb_dependencies WHERE scope=?)",
                    (self.clock(), row["scope"]),
                )
                conn.execute(
                    "UPDATE yy_speeches SET state='stale',revision=revision+1,updated_at=? WHERE state='queued' AND id IN (SELECT speech_id FROM yy_speech_kb_dependencies WHERE scope=?) AND NOT EXISTS (SELECT 1 FROM yy_outbox o WHERE o.payload_ref=yy_speeches.id AND o.state='claimed')",
                    (self.clock(), row["scope"]),
                )
                entries = conn.execute(
                    "SELECT manifest_id FROM yy_kb_batch_entries WHERE batch_id=?",
                    (row["batch_id"],),
                ).fetchall()
                invalidate(
                    conn,
                    tuple(("kb_entry", entry[0]) for entry in entries),
                    now=self.clock(),
                )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        "fixed-kb-revoke",
                        "knowledge",
                        row["batch_id"],
                        "enabled" if row["enabled"] else "disabled",
                        "disabled",
                        "KB_ACCESS_REVOKED",
                        "core",
                        self.clock(),
                        row["spec_digest"],
                    ),
                )
        self._receipts.clear()

    async def activate(self, receipt, *, command_id, expected_revision):
        self.repository.require_ready()
        if (
            receipt not in self._receipts
            or receipt.scope != self.profile.owned_scope
            or receipt.spec_digest != self.profile.kb_manifest_sha256
            or receipt.core_revision != expected_revision
            or receipt.core_revision != self._core_revision()
        ):
            raise StoreError("KB_INDEX_NOT_VERIFIED")
        gate = self.repository.connection.execute(
            "SELECT enabled,scope FROM yy_fixed_kb_gate WHERE id='knowledge'"
        ).fetchone()
        if gate and gate["scope"] != self.profile.owned_scope:
            raise StoreError("SCOPE_DENIED")
        if gate and gate[0]:
            raise StoreError("KB_REVOKE_REQUIRED")
        if self._gate_revision() != receipt.gate_revision:
            raise StoreError("KB_INDEX_NOT_VERIFIED")
        spec, row = self._batch(receipt.batch_id, state="staged")
        if row["digest"] != receipt.batch_digest:
            raise StoreError("KB_INDEX_NOT_VERIFIED")
        await self._read(spec)
        self.repository.require_ready()
        spec, row = self._batch(receipt.batch_id, state="staged")
        gate = self.repository.connection.execute(
            "SELECT enabled,scope FROM yy_fixed_kb_gate WHERE id='knowledge'"
        ).fetchone()
        if (
            receipt not in self._receipts
            or row["digest"] != receipt.batch_digest
            or (gate and gate[0])
            or (gate and gate["scope"] != self.profile.owned_scope)
            or self._gate_revision() != receipt.gate_revision
            or self._core_revision() != receipt.core_revision
        ):
            raise StoreError("KB_INDEX_NOT_VERIFIED")
        service = Knowledge(
            self.repository,
            self.clock,
            index_ready_probe=lambda index, value: (
                index == self._index_ref(spec)
                and value == receipt.batch_digest
                and receipt in self._receipts
            ),
        )

        def enable_gate(conn):
            current = conn.execute(
                "SELECT enabled,revision,scope FROM yy_fixed_kb_gate WHERE id='knowledge'"
            ).fetchone()
            if current and current[0]:
                raise StoreError("KB_REVOKE_REQUIRED")
            if (current["revision"] if current else 0) != receipt.gate_revision or (
                current and current["scope"] != spec.scope
            ):
                raise StoreError("KB_INDEX_NOT_VERIFIED")
            conn.execute(
                "INSERT INTO yy_fixed_kb_gate VALUES('knowledge',1,1,?,?,?) ON CONFLICT(id) DO UPDATE SET revision=revision+1,enabled=1,scope=excluded.scope,batch_id=excluded.batch_id,spec_digest=excluded.spec_digest",
                (spec.scope, receipt.batch_id, receipt.spec_digest),
            )

        result = service.activate(
            command_id=command_id,
            batch_id=receipt.batch_id,
            expected_revision=expected_revision,
            on_activate=enable_gate,
        )
        self._receipts.discard(receipt)
        return result

    def _token(self):
        row = self.repository.connection.execute(
            "SELECT g.revision AS gate_revision,g.enabled,g.scope,g.batch_id,g.spec_digest,s.revision AS state_revision,s.active_batch_id FROM yy_fixed_kb_gate g JOIN yy_kb_state s ON s.id='knowledge' WHERE g.id='knowledge'"
        ).fetchone()
        if (
            row is None
            or not row["enabled"]
            or row["scope"] != self.profile.owned_scope
            or row["batch_id"] != row["active_batch_id"]
            or row["spec_digest"] != self.profile.kb_manifest_sha256
        ):
            raise StoreError("KB_NOT_ACTIVE")
        self._spec()
        self._batch(row["batch_id"], state="active")
        return f"fixed:{row['batch_id']}:{row['state_revision']}:{row['gate_revision']}:{row['spec_digest']}"

    def validate_token(self, token):
        self.repository.require_ready()
        if self._token() != token:
            raise StoreError("KB_STALE_SNAPSHOT")

    async def query(self, *, scope, text):
        self.repository.require_ready()
        if scope != self.profile.owned_scope:
            raise StoreError("SCOPE_DENIED")
        token = self._token()
        spec = self._spec()
        records = await self._read(spec)
        self.validate_token(token)
        terms = set(re.findall(r"[\w]+", text.lower()))
        for phrase in re.findall(r"[\u3400-\u9fff]+", text):
            terms.update(phrase[i : i + 2] for i in range(max(0, len(phrase) - 1)))
        matches = []
        chunk_digests = {doc.entry.entry_id: doc.chunk_set_sha256 for doc in spec.docs}
        for entry, chunk_id, body in records:
            if terms and any(term in body.lower() for term in terms):
                if len(matches) >= 4 or len(body) > 600:
                    raise StoreError("KB_CAPACITY_EXCEEDED")
                candidate = {
                    "entry_id": entry.entry_id,
                    "source_ref": entry.source_ref,
                    "source_sha256_declared": entry.digest,
                    "chunk_set_sha256_verified": chunk_digests[entry.entry_id],
                    "version": entry.version,
                    "domain": entry.domain,
                    "viewpoint": entry.viewpoint,
                    "chunk_id": chunk_id,
                    "text": body,
                }
                if (
                    len(
                        json.dumps(
                            matches + [candidate],
                            ensure_ascii=False,
                            separators=(",", ":"),
                        ).encode("utf-8")
                    )
                    > 1600
                ):
                    raise StoreError("KB_CAPACITY_EXCEEDED")
                matches.append(candidate)
        payload = (
            json.dumps(matches, ensure_ascii=False, separators=(",", ":"))
            if matches
            else "No approved source matched; acknowledge uncertainty."
        )
        return KnowledgeSnapshot(token, payload)
