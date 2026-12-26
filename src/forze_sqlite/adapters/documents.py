"""Documents of every routed spec in one sealed SQLite file, filtered, sorted and paged in process.

A row is one keyring envelope of the whole stored document. Only the spec name and a keyed
token of the id reach SQL, so a read by id fetches one row and every other query opens every
row of its spec, then runs the shared in-process evaluator over them, as the mock does.
"""

import sqlite3
from collections.abc import Callable, Mapping, Sequence
from typing import Any, ClassVar, Final, Literal, final
from uuid import UUID

import attrs
from cryptography.exceptions import InvalidTag
from pydantic import BaseModel

from forze.application.contracts.crypto import Aead, BytesCipherPort, LockableKeyManagementPort
from forze.application.contracts.document import DocumentIndex, domains_from_create_payloads
from forze.application.contracts.document.value_objects import RowLockMode
from forze.application.contracts.querying import (
    UNSUPPORTED_QUERY_FEATURE_CODE,
    AggregatesExpression,
    CursorPaginationExpression,
    QueryExpr,
    QueryFilterExpression,
    QueryFilterExpressionParser,
    QueryFilterLimits,
    QuerySortExpression,
    normalize_sorts_for_keyset,
    validate_runtime_sort_fields,
)
from forze.application.contracts.querying.internal import QueryAnd, QueryField
from forze.application.contracts.querying.internal.matching import compile_expr, instant_key
from forze.application.contracts.querying.internal.ordering import (
    keyset_fetch,
    keyset_parse,
    sort_rows,
)
from forze.application.integrations.crypto.census import (
    CensusEntry,
    Observation,
    classify,
    current_census,
)
from forze.application.integrations.document import DocumentAdapter
from forze.application.integrations.persistence import (
    DocumentWriteCodecMixin,
    FilterParserMixin,
    HistoryOccMixin,
    ModelCodecGatewayMixin,
    ReadValidationCodecMixin,
    document_cursor_binding,
)
from forze.application.integrations.series import unopenable
from forze.base.crypto import v1_suite
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import JsonDict, build_projection
from forze.base.primitives.projection import MISSING, path_get
from forze.base.serialization import ModelCodec
from forze.domain.constants import ID_FIELD, REV_FIELD
from forze.domain.models import BaseDTO, Document

from ..kernel.payload import decode_payload, encode_payload
from ..kernel.sealed import (
    ROW_UNREADABLE_CODE,
    ResealReport,
    ResealUnreadable,
    SealedFile,
    id_ref,
    ref_id,
)

# ----------------------- #

_CHUNK: Final = 500
"""Refs bound in one ``IN (...)``, under SQLite's limit on bound parameters."""

_SERIALIZED: Final = object()
"""Tags a unique key's member held as its canonical bytes; equal to no stored value."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class SqliteDocumentsFile(SealedFile):
    """``<store>.db``: the documents of every spec routed to the store, so one transaction spans
    them."""

    schema: ClassVar[tuple[str, ...]] = (
        """CREATE TABLE documents (
            spec TEXT NOT NULL,
            ref  BLOB NOT NULL,
            blob BLOB NOT NULL,
            PRIMARY KEY (spec, ref)
        ) WITHOUT ROWID""",
    )

    # ....................... #

    async def reseal(
        self,
        cipher: BytesCipherPort,
        lockable: LockableKeyManagementPort | None = None,
    ) -> ResealReport:
        """Re-seal this file's token key and every document row under the keyring's current key.

        The token key and every row are opened and written again in one transaction; each
        row keeps its ref, AAD and original plaintext bytes. A row that does not open is
        reported and left untouched. A missing file is left missing.

        :raises CoreException: the keyring's ``core.crypto.locked`` while keys are locked; a
            key-id or infrastructure failure; ``unavailable``
            (``sqlite_store_unopenable``) for a file that does not open.
        """
        if not self.path.exists():
            return ResealReport(resealed=0, unreadable=())

        key = await self.ready(cipher, lockable)
        unreadable: list[ResealUnreadable] = []
        resealed = 0

        async with self.transaction():
            await self.reseal_token_key(cipher, key)
            rows = await self.fetch(
                lambda conn: conn.execute(
                    "SELECT spec, ref, blob FROM documents ORDER BY spec, ref"
                ).fetchall()
            )

            for spec, ref, blob in rows:
                if (
                    not isinstance(spec, str)
                    or not isinstance(ref, bytes)
                    or not isinstance(blob, bytes)
                ):
                    unreadable.append(self._reseal_unreadable(spec, ref, ROW_UNREADABLE_CODE))
                    continue

                try:
                    record_id = ref_id(key, spec, ref)

                except Exception as error:
                    # ref_id raises InvalidTag (a bare Exception) or ValueError for a bad ref.
                    if not isinstance(error, ValueError) and type(error).__name__ != "InvalidTag":
                        raise

                    unreadable.append(self._reseal_unreadable(spec, ref, ROW_UNREADABLE_CODE))
                    continue

                aad = self.aad("doc", spec, str(record_id))

                try:
                    payload = await cipher.decrypt(blob, aad=aad, tenant=None)

                except CoreException as error:
                    if not unopenable(error):
                        raise

                    unreadable.append(self._reseal_unreadable(spec, ref, error.code))
                    continue

                try:
                    decode_payload(payload)

                except ValueError:
                    unreadable.append(self._reseal_unreadable(spec, ref, ROW_UNREADABLE_CODE))
                    continue

                new_blob = await cipher.encrypt(payload, tenant=None, aad=aad)

                def update(
                    conn: sqlite3.Connection,
                    *,
                    spec: str = spec,
                    ref: bytes = ref,
                    new_blob: bytes = new_blob,
                ) -> None:
                    conn.execute(
                        "UPDATE documents SET blob = ? WHERE spec = ? AND ref = ?",
                        (new_blob, spec, ref),
                    )

                await self.run(update)
                resealed += 1

        return ResealReport(resealed=resealed, unreadable=tuple(unreadable))


# ....................... #


def _select(spec: str, refs: Sequence[bytes] | None) -> Callable[[sqlite3.Connection], list[Any]]:
    def call(conn: sqlite3.Connection) -> list[Any]:
        if refs is None:
            return conn.execute(
                "SELECT ref, blob FROM documents WHERE spec = ? ORDER BY ref", (spec,)
            ).fetchall()

        rows: list[Any] = []

        for start in range(0, len(refs), _CHUNK):
            chunk = refs[start : start + _CHUNK]
            marks = ",".join("?" * len(chunk))
            rows += conn.execute(
                f"SELECT ref, blob FROM documents WHERE spec = ? AND ref IN ({marks})",  # nosec B608
                (spec, *chunk),
            ).fetchall()

        return rows

    return call


# ....................... #


def fetch_id(expr: QueryExpr | None) -> UUID | None:
    """The one id a filter can match, when its top level is an ``id`` equality or a
    conjunction holding one; ``None`` when the read must open every row of its spec.

    It only chooses which rows are opened: the whole filter still decides each one.
    """

    items = expr.items if isinstance(expr, QueryAnd) else (expr,)

    for item in items:
        if isinstance(item, QueryField) and item.name == ID_FIELD and item.op == "$eq":
            try:
                return item.value if isinstance(item.value, UUID) else UUID(str(item.value))

            except ValueError:
                return None

    return None


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class _SqliteGateway[M: BaseModel](ModelCodecGatewayMixin[M], FilterParserMixin[M]):
    """Opening and sealing a spec's rows in the documents file."""

    client: SqliteDocumentsFile
    """The documents file; named ``client`` as every document gateway names its connection."""

    spec_name: str
    cipher: BytesCipherPort = attrs.field(repr=False)
    lockable: LockableKeyManagementPort | None = attrs.field(default=None, repr=False)
    model_type: type[M]
    codec: ModelCodec[M, Any] = attrs.field(eq=False, repr=False)
    lenient_read_fields: frozenset[str] = attrs.field(factory=frozenset)
    filter_limits: QueryFilterLimits | None = attrs.field(default=None)
    filter_parser: QueryFilterExpressionParser = attrs.field(
        default=attrs.Factory(lambda self: self.build_filter_parser(), takes_self=True),
        init=False,
    )

    # ....................... #

    @property
    def tenant_aware(self) -> bool:
        """Every route here is deployment-wide."""

        return False

    # ....................... #

    def require_tenant_if_aware(self) -> None:
        return None

    # ....................... #

    async def _key(self) -> bytes:
        return await self.client.ready(self.cipher, self.lockable)

    # ....................... #

    def _aad(self, record_id: UUID) -> bytes:
        return self.client.aad("doc", self.spec_name, str(record_id))

    # ....................... #

    def _unreadable(self, reason: str) -> CoreException:
        return exc.internal(
            f"A stored {self.spec_name!r} document does not open ({reason}); it is not skipped, "
            "so reads of this spec fail until it is restored or removed.",
            code=ROW_UNREADABLE_CODE,
            details={"spec": self.spec_name, "reason": reason},
        )

    # ....................... #

    async def _open(
        self, raw: Sequence[Any], seen: dict[UUID, Observation] | None = None
    ) -> list[JsonDict]:
        """*raw*'s rows, opened; into *seen*, what each counts as for the census."""

        key = await self._key()
        rows: list[JsonDict] = []

        if (census := current_census()) is not None:
            census.reader(self.spec_name, self.cipher)

        for ref, blob in raw:
            if not isinstance(ref, bytes) or not isinstance(blob, bytes):
                raise self._unreadable("a cell is not a blob")

            try:
                record_id = ref_id(key, self.spec_name, ref)

            except (InvalidTag, ValueError):
                raise self._unreadable("its ref was not made under this file's key") from None

            if seen is not None:
                # A read opens more rows than it returns: it counts only those it returns.
                seen[record_id] = classify(self.spec_name, blob)

            try:
                payload = await self.cipher.decrypt(blob, aad=self._aad(record_id), tenant=None)

            except CoreException as error:
                if unopenable(error):
                    raise self._unreadable(error.code) from None

                raise

            try:
                rows.append(decode_payload(payload))

            except ValueError:
                raise self._unreadable("its payload is malformed") from None

        return rows

    # ....................... #

    async def _seal(self, mapping: JsonDict) -> tuple[bytes, bytes]:
        key = await self._key()
        record_id = UUID(str(mapping[ID_FIELD]))
        blob = await self.cipher.encrypt(
            encode_payload(mapping), tenant=None, aad=self._aad(record_id)
        )

        return id_ref(key, self.spec_name, record_id), blob

    # ....................... #

    async def _stored_by_ids(
        self, ids: Sequence[UUID], seen: dict[UUID, Observation] | None = None
    ) -> dict[UUID, JsonDict]:
        key = await self._key()
        refs = [id_ref(key, self.spec_name, record_id) for record_id in dict.fromkeys(ids)]
        rows = await self._open(await self.client.fetch(_select(self.spec_name, refs)), seen)

        return {UUID(str(row[ID_FIELD])): row for row in rows}

    # ....................... #

    async def _stored_all(self, seen: dict[UUID, Observation] | None = None) -> list[JsonDict]:
        await self._key()

        return await self._open(await self.client.fetch(_select(self.spec_name, None)), seen)

    # ....................... #

    async def _matching(
        self,
        filters: QueryFilterExpression | None,  # type: ignore[valid-type]
        parsed: QueryExpr | None = None,
        seen: dict[UUID, Observation] | None = None,
    ) -> list[JsonDict]:
        """The stored rows the filter matches, opened."""

        expr = parsed if parsed is not None else self.compile_filters(filters)
        one = fetch_id(expr)
        rows = (
            list((await self._stored_by_ids([one], seen)).values())
            if one is not None
            else await self._stored_all(seen)
        )

        if expr is None:
            return rows

        matches = compile_expr(expr)

        return [row for row in rows if matches(row)]


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SqliteReadGateway[M: BaseModel](ReadValidationCodecMixin[M], _SqliteGateway[M]):
    """Reads a spec's documents: by id through its ref, every other query over every row."""

    read_validation: Literal["strict", "trusted"] = attrs.field(default="strict")

    # ....................... #

    def _refuse_aggregates(self) -> CoreException:
        return exc.precondition(
            "The SQLite document store does not run aggregates.",
            code=UNSUPPORTED_QUERY_FEATURE_CODE,
        )

    # ....................... #

    async def _shaped(
        self,
        rows: Sequence[JsonDict],
        *,
        return_model: type[BaseModel] | None,
        return_fields: Sequence[str] | None,
    ) -> Any:
        if return_model is not None and return_fields is not None:
            raise exc.precondition("return_model and return_fields cannot be combined")

        if return_fields is not None:
            return [build_projection(row, return_fields) for row in rows]

        if return_model is not None:
            return await self._adecode_rows(rows, model=return_model)

        return await self._adecode_rows(rows)

    # ....................... #

    @staticmethod
    def _seen() -> dict[UUID, Observation] | None:
        """Where one read keeps what each row it opens counts as, while a census is bound."""

        return {} if current_census() is not None else None

    def _returned(self, seen: dict[UUID, Observation] | None, rows: Sequence[JsonDict]) -> None:
        """Count *rows*, which this read returns, as *seen* recorded them when they opened."""

        if seen is not None and (census := current_census()) is not None:
            for row in rows:
                census.count(self.spec_name, seen.get(UUID(str(row[ID_FIELD]))))

    # ....................... #

    def _sorted(self, rows: list[JsonDict], sorts: QuerySortExpression | None) -> list[JsonDict]:
        if not sorts:
            return rows

        validate_runtime_sort_fields(
            sorts,
            model=self.model_type,
            backend="sqlite",
            materialized=self.read_codec.materialized,
            lenient=self.lenient_read_fields,
        )

        return sort_rows(rows, sorts)

    # ....................... #

    async def get(self, pk: UUID, *, for_update: RowLockMode = False) -> M:
        # A transaction here excludes every other, so a row read inside one is locked already.
        _ = for_update
        seen = self._seen()
        found = await self._stored_by_ids([pk], seen)

        if pk not in found:
            raise exc.not_found(f"Record not found: {pk}")

        self._returned(seen, [found[pk]])

        return await self._adecode_row(found[pk])

    # ....................... #

    async def get_many(self, pks: Sequence[UUID]) -> list[M]:
        seen = self._seen()
        found = await self._stored_by_ids(pks, seen)
        missing = [pk for pk in pks if pk not in found]

        if missing:
            raise exc.not_found(f"Some records not found: {missing}")

        rows = [found[pk] for pk in pks]
        self._returned(seen, rows)

        return await self._adecode_rows(rows)

    # ....................... #

    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = False,
        return_model: type[BaseModel] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> Any:
        _ = for_update
        seen = self._seen()
        rows = await self._matching(filters, seen=seen)

        if not rows:
            return None

        self._returned(seen, rows[:1])
        (shaped,) = await self._shaped(
            rows[:1], return_model=return_model, return_fields=return_fields
        )

        return shaped

    # ....................... #

    async def find_many(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        limit: int | None = None,
        offset: int | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        aggregates: AggregatesExpression | None = None,
        return_model: type[BaseModel] | None = None,
        return_fields: Sequence[str] | None = None,
        parsed: QueryExpr | None = None,
    ) -> Any:
        if aggregates is not None:
            raise self._refuse_aggregates()

        seen = self._seen()
        rows = self._sorted(await self._matching(filters, parsed, seen), sorts)[offset or 0 :]

        if limit is not None:
            rows = rows[:limit]

        self._returned(seen, rows)

        return await self._shaped(rows, return_model=return_model, return_fields=return_fields)

    # ....................... #

    async def find_many_unbounded(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        sorts: QuerySortExpression | None = None,
        *,
        return_model: type[BaseModel] | None = None,
        return_fields: Sequence[str] | None = None,
        parsed: QueryExpr | None = None,
    ) -> Any:
        """Every matching row in one read: each batch of a paged scan would open every row of
        the spec again."""

        return await self.find_many(
            filters,
            sorts=sorts,
            return_model=return_model,
            return_fields=return_fields,
            parsed=parsed,
        )

    # ....................... #

    async def find_many_aggregates(self, *args: Any, **kwargs: Any) -> Any:
        _ = args, kwargs
        raise self._refuse_aggregates()

    # ....................... #

    async def count_aggregates(self, *args: Any, **kwargs: Any) -> int:
        _ = args, kwargs
        raise self._refuse_aggregates()

    # ....................... #

    async def _cursor_rows(
        self,
        filters: QueryFilterExpression | None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None,
        sorts: QuerySortExpression | None,
    ) -> list[JsonDict]:
        normalized = normalize_sorts_for_keyset(
            sorts, read_fields=self.read_fields, model=self.model_type
        )
        lim, _after, use_before = keyset_parse(cursor)
        seen = self._seen()
        rows = keyset_fetch(
            await self._matching(filters, seen=seen),
            cursor=cursor,
            sort_keys=[k for k, _, _ in normalized],
            directions=[d for _, d, _ in normalized],
            nulls=[n for _, _, n in normalized],
            binding=document_cursor_binding(self, filters),
        )
        # The page assembly drops the row fetched past the limit, which the next page returns.
        self._returned(seen, rows[:lim])

        if use_before:
            # Fetched nearest the cursor first; the page assembly reads it re-reversed.
            rows.reverse()

        return rows

    # ....................... #

    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        return_model: type[BaseModel] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> Any:
        rows = await self._cursor_rows(filters, cursor, sorts)

        return await self._shaped(rows, return_model=return_model, return_fields=return_fields)

    # ....................... #

    async def find_many_with_cursor_seek(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        return_model: type[BaseModel] | None = None,
    ) -> tuple[list[Any], list[JsonDict]]:
        """A cursor page decoded into models, with each row's stored mapping, which the next
        page's token seeks from: a read validator may have rewritten a key on the model."""

        rows = await self._cursor_rows(filters, cursor, sorts)

        return (
            list(await self._shaped(rows, return_model=return_model, return_fields=None)),
            rows,
        )

    # ....................... #

    async def count(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        *,
        parsed: QueryExpr | None = None,
    ) -> int:
        return len(await self._matching(filters, parsed))


# ....................... #


def _index_key(row: Mapping[str, Any], index: DocumentIndex) -> tuple[Any, ...] | None:
    """The row's tuple for *index*, compared as the mock compares it; ``None`` when a null
    exempts it."""

    values = [path_get(row, field) for field in index.fields]
    values = [None if value is MISSING else value for value in values]

    if index.skip_null and any(value is None for value in values):
        return None

    return tuple(_hashable(instant_key(value)) for value in values)


# ....................... #


def _hashable(value: Any) -> Any:
    """*value*, or when it does not hash its canonical bytes, tagged so that they never equal a
    stored ``bytes`` value."""

    try:
        hash(value)

    except TypeError:
        return (_SERIALIZED, encode_payload({"v": value}, sort_keys=True))

    return value


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SqliteWriteGateway[D: Document, C: BaseDTO, U: BaseDTO](
    DocumentWriteCodecMixin[D],
    HistoryOccMixin[D],
    ReadValidationCodecMixin[D],
    _SqliteGateway[D],
):
    """Writes a spec's documents, each call in one transaction on the file, or in the caller's.

    Revisions are checked against the opened row, so a stale one is refused with no SQLite
    error behind it. Unique ``required_indexes`` are kept by checking the spec's other rows
    inside the write's transaction, which no other writer can interleave with.
    """

    read_validation: Literal["strict", "trusted"] = attrs.field(default="strict")
    create_codec: ModelCodec[D, Any] = attrs.field(eq=False, repr=False)
    update_codec: ModelCodec[U, Any] | None = attrs.field(default=None, eq=False, repr=False)
    update_cmd_type: type[U] | None = attrs.field(default=None)
    write_omit_fields: frozenset[str] = attrs.field(factory=frozenset)
    unique_indexes: tuple[DocumentIndex, ...] = attrs.field(default=())
    history_gw: None = attrs.field(default=None, init=False)

    # ....................... #

    def _patch_codec(self) -> ModelCodec[Any, Any]:
        return self.update_codec if self.update_codec is not None else self.read_codec

    # ....................... #

    def _require_update_cmd(self) -> None:
        if self.update_cmd_type is None:
            raise exc.internal("Update command type is not supported for this model")

    # ....................... #

    def _stored(self, mapping: JsonDict) -> JsonDict:
        return {k: v for k, v in mapping.items() if k not in self.write_omit_fields}

    # ....................... #

    async def _current(self, pk: UUID) -> tuple[D, JsonDict]:
        found = await self._stored_by_ids([pk])

        if pk not in found:
            raise exc.not_found(f"Record not found: {pk}")

        return await self._adecode_row(found[pk]), found[pk]

    # ....................... #

    async def _check_unique(
        self,
        written: Mapping[UUID, JsonDict],
        before: Mapping[UUID, JsonDict | None],
    ) -> None:
        """Refuse a written row whose tuple another row already holds, for each unique index
        the write sets or changes."""

        if not self.unique_indexes:
            return

        # Compared as stored: a row read back holds an enum member's value, an address's text.
        written = {rid: decode_payload(encode_payload(row)) for rid, row in written.items()}
        changed = [
            index
            for index in self.unique_indexes
            if any(
                (old := before.get(rid)) is None or _index_key(old, index) != _index_key(row, index)
                for rid, row in written.items()
            )
        ]

        if not changed:
            return

        rows = {UUID(str(row[ID_FIELD])): row for row in await self._stored_all()}
        rows.update(written)

        for index in changed:
            holders: dict[Any, UUID] = {}

            for rid, row in rows.items():
                key = _index_key(row, index)

                if key is None:
                    continue

                other = holders.setdefault(key, rid)

                if other != rid and (rid in written or other in written):
                    conflict = exc.conflict(
                        "Unique violation.",
                        details={
                            "fields": list(index.fields),
                            "conflicting_id": str(other if rid in written else rid),
                            "document": self.spec_name,
                        },
                    )
                    conflict.expose_details = False
                    raise conflict

    # ....................... #

    async def _put(
        self,
        written: Mapping[UUID, JsonDict],
        before: Mapping[UUID, JsonDict | None],
    ) -> None:
        """Seal and write *written* inside the open transaction."""

        await self._check_unique(written, before)
        sealed = [await self._seal(row) for row in written.values()]
        spec = self.spec_name

        await self.client.run(
            lambda conn: conn.executemany(
                "INSERT OR REPLACE INTO documents (spec, ref, blob) VALUES (?, ?, ?)",
                [(spec, ref, blob) for ref, blob in sealed],
            )
        )

    # ....................... #

    async def _insert(self, models: Sequence[D]) -> list[D]:
        """Create *models* inside the open transaction; an id already stored, or given twice,
        is a ``conflict``."""

        mappings = [self._stored(m) for m in await self._encode_domain_many(models)]
        written = {UUID(str(m[ID_FIELD])): m for m in mappings}

        if len(written) != len(mappings) or await self._stored_by_ids(list(written)):
            conflict = exc.conflict("Unique violation.", details={"document": self.spec_name})
            conflict.expose_details = False
            raise conflict

        await self._put(written, dict.fromkeys(written))

        return list(await self._adecode_rows(mappings))

    # ....................... #

    async def create(self, payload: C, *, id: UUID | None = None) -> D:
        (model,) = domains_from_create_payloads(
            self.create_codec, [payload], None if id is None else [id]
        )
        await self._key()

        async with self.client.transaction():
            (created,) = await self._insert([model])

        return created

    # ....................... #

    async def create_many(self, payloads: Sequence[C], *, batch_size: int = 200) -> Sequence[D]:
        _ = batch_size
        models = domains_from_create_payloads(self.create_codec, payloads)
        await self._key()

        async with self.client.transaction():
            return await self._insert(models)

    # ....................... #

    async def _prepare_patch(
        self,
        current: D,
        update: JsonDict | None,
        *,
        rev: int | None,
    ) -> tuple[JsonDict, JsonDict]:
        """The diff to report and the fields to write for *update* (a touch when ``None``)."""

        if rev is not None:
            # With no history, every presented revision is checked strictly.
            self._require_revisions((current, rev))

        if update is None:
            _, diff = current.touch()
            return diff, diff

        after, diff = current.update(update, materialized=self.read_codec.materialized)

        return diff, after.stored_changes(diff)

    # ....................... #

    async def _patch(
        self,
        pk: UUID,
        update: JsonDict | None,
        *,
        rev: int | None,
    ) -> tuple[D, JsonDict]:
        """Patch one row inside the open transaction."""

        current, stored = await self._current(pk)
        diff, written = await self._prepare_patch(current, update, rev=rev)

        if not diff:
            return current, diff

        same = written is diff
        diff[REV_FIELD] = current.rev + 1
        written = diff if same else {**written, REV_FIELD: current.rev + 1}
        # Onto the row as stored, not as read: a codec that normalizes on read would otherwise
        # rewrite every field the write leaves alone.
        merged = self._stored({**stored, **written})
        await self._put({pk: merged}, {pk: stored})

        return await self._adecode_row(merged), diff

    # ....................... #

    async def update(
        self,
        pk: UUID,
        dto: U,
        *,
        rev: int | None = None,
        merge: bool = True,
    ) -> tuple[D, JsonDict]:
        self._require_update_cmd()
        self._require_revision_to_check(merge=merge, revisions=rev)
        patch = await self._encode_patch_one(dto, record_id=pk, seal=False)
        await self._key()

        async with self.client.transaction():
            return await self._patch(pk, patch, rev=rev)

    # ....................... #

    async def update_many(
        self,
        pks: Sequence[UUID],
        dtos: Sequence[U],
        *,
        revs: Sequence[int] | None = None,
        merge: bool = True,
        batch_size: int = 200,
    ) -> tuple[Sequence[D], Sequence[JsonDict]]:
        _ = batch_size
        self._require_update_cmd()

        if len(pks) != len(dtos) or (revs is not None and len(revs) != len(pks)):
            raise exc.internal("Length mismatch between primary keys, updates and revisions")

        if len(pks) != len(set(pks)):
            raise exc.precondition("Primary keys must be unique")

        self._require_revision_to_check(merge=merge, revisions=revs)
        patches = await self._encode_patch_many(dtos, record_ids=pks, seal=False)
        checked: Sequence[int | None] = revs if revs is not None else [None] * len(pks)
        results: list[D] = []
        diffs: list[JsonDict] = []
        await self._key()

        # One transaction: a stale row anywhere in the batch writes none of it.
        async with self.client.transaction():
            for pk, patch, rev in zip(pks, patches, checked, strict=True):
                updated, diff = await self._patch(pk, patch, rev=rev)
                results.append(updated)
                diffs.append(diff)

        return results, diffs

    # ....................... #

    async def update_matching(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        dto: U,
        *,
        batch_size: int = 200,
    ) -> tuple[int, Sequence[D]]:
        _ = filters, dto, batch_size
        raise exc.precondition(
            "The SQLite document store does not run update_matching; update records "
            "individually with update or update_many.",
            code="core.document.update_matching_unsupported",
        )

    # ....................... #

    async def touch(self, pk: UUID, *, rev: int | None = None) -> D:
        await self._key()

        async with self.client.transaction():
            touched, _ = await self._patch(pk, None, rev=rev)

        return touched

    # ....................... #

    async def touch_many(
        self,
        pks: Sequence[UUID],
        *,
        revs: Sequence[int] | None = None,
        batch_size: int = 200,
    ) -> Sequence[D]:
        _ = batch_size

        if len(pks) != len(set(pks)):
            raise exc.precondition("Primary keys must be unique")

        if revs is not None and len(revs) != len(pks):
            raise exc.precondition("Length mismatch between primary keys and revisions")

        checked: Sequence[int | None] = revs if revs is not None else [None] * len(pks)
        out: list[D] = []
        await self._key()

        async with self.client.transaction():
            for pk, rev in zip(pks, checked, strict=True):
                touched, _ = await self._patch(pk, None, rev=rev)
                out.append(touched)

        return out

    # ....................... #

    async def _ensure(self, id: UUID, payload: C) -> D:
        found = await self._stored_by_ids([id])

        if id in found:
            return await self._adecode_row(found[id])

        (model,) = domains_from_create_payloads(self.create_codec, [payload], [id])
        (created,) = await self._insert([model])

        return created

    # ....................... #

    async def ensure(self, id: UUID, payload: C) -> D:
        await self._key()

        async with self.client.transaction():
            return await self._ensure(id, payload)

    # ....................... #

    async def ensure_many(
        self,
        ids: Sequence[UUID],
        payloads: Sequence[C],
        *,
        batch_size: int = 200,
    ) -> Sequence[D]:
        _ = batch_size
        await self._key()

        async with self.client.transaction():
            return [await self._ensure(i, p) for i, p in zip(ids, payloads, strict=True)]

    # ....................... #

    async def _upsert(self, id: UUID, create: C, update: U) -> D:
        found = await self._stored_by_ids([id])

        if id not in found:
            (model,) = domains_from_create_payloads(self.create_codec, [create], [id])
            (created,) = await self._insert([model])

            return created

        patch = await self._encode_patch_one(update, record_id=id, seal=False)
        updated, _ = await self._patch(id, patch, rev=None)

        return updated

    # ....................... #

    async def upsert(self, id: UUID, create: C, update: U) -> D:
        self._require_update_cmd()
        await self._key()

        async with self.client.transaction():
            return await self._upsert(id, create, update)

    # ....................... #

    async def upsert_many(
        self,
        ids: Sequence[UUID],
        creates: Sequence[C],
        updates: Sequence[U],
        *,
        batch_size: int = 200,
    ) -> Sequence[D]:
        _ = batch_size
        self._require_update_cmd()
        await self._key()

        async with self.client.transaction():
            return [
                await self._upsert(i, c, u) for i, c, u in zip(ids, creates, updates, strict=True)
            ]

    # ....................... #

    async def kill(self, pk: UUID) -> None:
        await self.kill_many([pk])

    # ....................... #

    async def kill_many(self, pks: Sequence[UUID], *, batch_size: int = 200) -> None:
        _ = batch_size

        if len(pks) != len(set(pks)):
            raise exc.precondition("Primary keys must be unique")

        key = await self._key()
        spec = self.spec_name
        refs = [id_ref(key, spec, pk) for pk in pks]

        async with self.client.transaction():
            found = await self.client.fetch(_select(spec, refs))

            if len(found) != len(refs):
                raise exc.not_found(f"Some records not found: {list(pks)}")

            await self.client.run(
                lambda conn: conn.executemany(
                    "DELETE FROM documents WHERE spec = ? AND ref = ?", [(spec, r) for r in refs]
                )
            )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SqliteDocumentAdapter[R: BaseModel, D: Document, C: BaseDTO, U: BaseDTO](
    DocumentAdapter[R, D, C, U]
):
    """A spec's document ports over the documents file."""

    read_gw: SqliteReadGateway[R]  # type: ignore[assignment]
    write_gw: SqliteWriteGateway[D, C, U] | None = attrs.field(default=None)  # type: ignore[assignment]

    # ....................... #

    def is_transactionally_enlisted(self) -> bool:
        """Whether this task's open transaction is the documents file's, so a read here is
        held by it until it commits."""

        return self.read_gw.client.in_transaction()

    # ....................... #

    async def keyring_dependencies(self, record_id: UUID) -> frozenset[tuple[str, str]]:
        """The ``(operation, suite)`` pairs reading the row *record_id* and writing it again
        need: ``read`` under the suites the file's token key and the row are sealed under, and
        ``issue`` under the one the keyring seals under now. Read from the stored envelopes'
        headers, so nothing is opened."""

        gw = self.read_gw
        key = await gw.client.ready(gw.cipher, gw.lockable)
        rows = await gw.client.fetch(_select(gw.spec_name, [id_ref(key, gw.spec_name, record_id)]))
        blobs = [await gw.client.sealed_key(), *(blob for _, blob in rows)]
        read = {
            seen.suite
            for blob in blobs
            if blob is not None
            and isinstance(seen := classify(gw.spec_name, blob), CensusEntry)
            and seen.suite is not None
        }
        aead = getattr(gw.cipher, "aead", None)  # the keyring's
        issue = {v1_suite(aead.algorithm, chunked=False).id} if isinstance(aead, Aead) else read

        return frozenset({("read", suite) for suite in read} | {("issue", s) for s in issue})
