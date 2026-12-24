"""Maintenance helpers for encrypted data — re-encryption / rotation sweeps, and their verify."""

from bisect import bisect_right
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence
from itertools import batched
from types import MappingProxyType
from typing import Any, Final, Literal, final
from uuid import UUID

import attrs

from forze.application.contracts.crypto import PLAINTEXT_REJECTED_CODE, KeyRef
from forze.application.contracts.document import (
    DocumentCommandPort,
    DocumentQueryPort,
)
from forze.application.contracts.querying import QueryFilterExpression
from forze.application.contracts.storage import (
    OVERWRITE_PRECONDITION_FAILED_CODE,
    READ_PRECONDITION_FAILED_CODE,
    ObjectHead,
    StorageCommandPort,
    StorageQueryPort,
)
from forze.base.crypto import SuiteId
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.domain.constants import ID_FIELD

from .census import CensusEntry, EnvelopeCensus, observe_envelopes

# ----------------------- #

READBACK_MISMATCH_CODE: Final = "core.crypto.readback_mismatch"
"""A rewritten item read back at the sweep's own revision does not hold what it held before."""

_REVISION_MISMATCH_CODE: Final = "revision_mismatch"

_DATA_ERROR_CODES: Final = frozenset({"core.crypto.master_key_unknown", "sqlite_row_unreadable"})
"""Data errors outside the ``core.crypto`` validation codes: the local key backend's "no such
key", and a sealed SQLite row that does not open (an ``internal`` error there)."""

_BY_ID: Final[Mapping[str, Literal["asc"]]] = {ID_FIELD: "asc"}

_PRESENCE_BATCH: Final = 30
"""Ids per membership filter of verify's presence check: Firestore's ``in`` takes no more,
the smallest cap of any backend."""

type ThrottleRetry = Callable[[Callable[[], Awaitable[Any]]], Awaitable[Any]]
"""Patient retry around one call that may be throttled by the KMS port's rate limit."""


async def _call(retry: ThrottleRetry | None, thunk: Callable[[], Awaitable[Any]]) -> Any:
    """Await *thunk* through *retry* when one is given."""

    if retry is None:
        return await thunk()

    return await retry(thunk)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class UnreadableItem:
    """One stored item a pass failed on, and why: it did not open, or it held plaintext."""

    id: str | None
    """The document id or object key; ``None`` when the surface cannot name the item (a sealed
    SQLite spec lists no id without opening every row)."""

    code: str
    """The error code its read raised, such as ``core.crypto.aead_auth_failed``; for an item
    holding plaintext, ``core.crypto.plaintext_rejected``, which a decoder refusing it raises."""


# ....................... #


@attrs.define(slots=True, frozen=True, kw_only=True)
class ReencryptReport:
    """Outcome of a re-encryption sweep.

    A sweep runs against live data, so some listed items are always deleted by
    normal traffic before the sweep reaches them — nothing is left to re-encrypt,
    and the sweep skips them rather than aborting (a churning dataset could
    otherwise never complete a full pass). The report keeps the two outcomes
    apart so an operator can tell "everything re-written" from "everything that
    still existed re-written": a full pass is complete either way, but a nonzero
    ``skipped_missing`` says why the counts differ from the listing.

    Each item processed lands in exactly one count. :attr:`contended` and
    :attr:`unreadable_items` fill only when the sweep isolates items (``isolate=True``),
    :attr:`superseded` only with ``read_back=True``, and :attr:`unchanged` only for documents.
    """

    rewritten: int
    """Items re-written — re-encrypted under the current keys."""

    skipped_missing: int
    """Items listed but already deleted, or no longer matching the sweep's filters, when the
    sweep reached them."""

    contended: int = 0
    """Items still conflicting with concurrent writes after the retry budget; never rewritten.
    A later pass picks them up."""

    unreadable_items: tuple[UnreadableItem, ...] = ()
    """Every item that did not open, with its error code, in the order met."""

    superseded: int = 0
    """Items rewritten whose read-back found a newer revision, or no item: a concurrent write
    or deletion landed after the sweep's, so there was nothing of the sweep's left to check."""

    unchanged: int = 0
    """Documents whose update came back at the revision the sweep read: the store wrote
    nothing, so nothing was re-encrypted. Never counted as :attr:`rewritten`."""

    last: str | None = None
    """The checkpoint: the last document id or object key finished. Pass it back as ``after`` /
    ``after_key`` to resume. It holds no secret, so it may be stored and logged."""

    # ....................... #

    @property
    def unreadable(self) -> int:
        """Items that did not open: the length of :attr:`unreadable_items`, which is never cut."""

        return len(self.unreadable_items)


# ....................... #


def _frozen(counts: Mapping[CensusEntry, int]) -> Mapping[CensusEntry, int]:
    return MappingProxyType(dict(counts))


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class VerifyReport:
    """What a verify pass read on one surface, judged against the suites and key it expects.

    It passes only when every check holds (:attr:`failures` is empty). It speaks for the
    surface it read, never for copies held elsewhere: backups, exports, archives, or data a
    third party took.
    """

    suites: frozenset[SuiteId]
    """The suites every envelope must name."""

    key: KeyRef
    """The key every envelope must name; a ``None`` version accepts any version of it."""

    read: int
    """Items read and opened."""

    new: int = 0
    """Items read that were not in the id set taken at the start: inserted during the pass. The
    census judges them like the rest."""

    gone: int = 0
    """Items of the starting id set deleted before the pass read them."""

    unread: tuple[str, ...] = ()
    """Items of the starting id set the pass never read and that still exist."""

    unobserved: int = 0
    """Items read whose read reported nothing to the census, on a surface where each item is
    one envelope (objects)."""

    unreadable_items: tuple[UnreadableItem, ...] = ()
    """Every item that did not open, with its error code."""

    envelopes: Mapping[CensusEntry, int] = attrs.field(factory=dict, converter=_frozen)
    """The census: each suite and key read, with its count."""

    plaintext: int = 0
    """Values in an encrypted slot that were not envelopes."""

    plaintext_items: tuple[UnreadableItem, ...] = ()
    """Every item holding such a value, by id, with ``core.crypto.plaintext_rejected``. Listed
    once each, while :attr:`plaintext` counts every value."""

    hooked: bool = False
    """Whether the surface's read path reported to the census. Judged only once an item is
    read: a verify that reads nothing passes, as nothing on the surface is under any key."""

    synthetic: bool = False
    """Whether a reader was a test double's, a key backend or a searchable fields' cipher; such
    a verify proves nothing about a production key."""

    # ....................... #

    def _on_target(self, entry: CensusEntry) -> bool:
        return (
            entry.suite in self.suites
            and entry.key_id == self.key.key_id
            and self.key.version in (None, entry.key_version)
        )

    @property
    def off_target(self) -> int:
        """Envelopes under another suite or key than the target."""

        return sum(n for entry, n in self.envelopes.items() if not self._on_target(entry))

    @property
    def failures(self) -> tuple[str, ...]:
        """The checks that fail, by name; empty when the surface passes."""

        checks = (
            ("unreadable", bool(self.unreadable_items)),
            ("plaintext", self.plaintext > 0),
            ("off_target", self.off_target > 0),
            ("unread", bool(self.unread)),
            ("unobserved", self.unobserved > 0),
            ("no_census_hook", self.read > 0 and not self.hooked),
        )

        return tuple(name for name, failed in checks if failed)

    @property
    def passed(self) -> bool:
        """Whether every check holds."""

        return not self.failures


# ....................... #


def _is_missing(error: CoreException) -> bool:
    """Whether *error* says the specific item being processed no longer exists.

    Only the ``not_found`` kind qualifies — a deletion racing the sweep. Every
    other kind (KMS, auth, infrastructure, revision conflict) is a real failure
    and must abort the pass.
    """

    return error.kind is ExceptionKind.NOT_FOUND


# ....................... #


def _is_data_error(error: CoreException) -> bool:
    """Whether *error* says a stored item does not open, rather than that a service failed.

    The ``core.crypto`` validation codes (a malformed envelope, an unknown or refused suite, a
    failed tag, a key id outside the scope) and :data:`_DATA_ERROR_CODES`. An infrastructure,
    timeout, throttling or configuration error is not one: it stops the pass. Cloud key backends
    report a missing key as ``configuration``, which cannot be told from a disabled key or a
    misconfiguration, so it stops the pass too.
    """

    return (
        error.kind is ExceptionKind.VALIDATION and error.code.startswith("core.crypto.")
    ) or error.code in _DATA_ERROR_CODES


# ....................... #


def _is_conflict(error: CoreException) -> bool:
    """Whether *error* says a conditional document write lost to a concurrent one."""

    return error.code == _REVISION_MISMATCH_CODE or error.kind is ExceptionKind.CONCURRENCY


# ....................... #


def _is_replaced(error: CoreException) -> bool:
    """Whether *error* says the object was replaced while the pass held it.

    The object still exists but no longer carries the ETag the pass read: normal traffic
    re-wrote it between two ranged reads of its stream, or before the conditional overwrite.
    Recoverable by reading again: the fresh bytes get a fresh token. Every other conflict is
    a real failure.
    """

    return error.code in (OVERWRITE_PRECONDITION_FAILED_CODE, READ_PRECONDITION_FAILED_CODE)


# ....................... #


def _check_retries(max_conflict_retries: int) -> None:
    """Refuse a budget below zero: no attempt count reaches it, so a conflict would retry for
    ever."""

    if max_conflict_retries < 0:
        raise exc.configuration(
            f"max_conflict_retries is a count of retries, zero or more, not {max_conflict_retries}.",
            code="core.crypto.negative_retry_budget",
        )


# ....................... #


def _readback_mismatch(item: str) -> CoreException:
    return exc.internal(
        "A rewritten item read back at the sweep's own revision does not hold what it held "
        "before the rewrite; the pass stops here.",
        code=READBACK_MISMATCH_CODE,
        details={"item": item},
    )


# ....................... #


def _past(
    filters: QueryFilterExpression | None,  # type: ignore[valid-type]
    cursor: Any,
) -> QueryFilterExpression | None:  # type: ignore[valid-type]
    """*filters* narrowed to ids after *cursor*, the keyset a resumed walk continues from."""

    if cursor is None:
        return filters

    after: QueryFilterExpression = {"$values": {ID_FIELD: {"$gt": cursor}}}  # type: ignore[valid-type]

    return after if filters is None else {"$and": [filters, after]}


def _uuid(value: Any) -> UUID:
    return value if isinstance(value, UUID) else UUID(str(value))


# ....................... #


async def _reread(
    query: DocumentQueryPort[Any],
    filters: QueryFilterExpression | None,  # type: ignore[valid-type]
    pk: UUID,
) -> Any:
    """*pk* as stored now, past any cache, or ``None`` once it is deleted or no longer matches
    *filters*: a pass writes a document only while its selection still holds it."""

    if filters is not None:
        same: QueryFilterExpression = {"$values": {ID_FIELD: pk}}  # type: ignore[valid-type]

        return await query.find({"$and": [filters, same]})

    try:
        return await query.get(pk, skip_cache=True)

    except CoreException as error:
        if _is_missing(error):
            return None

        raise


async def _counted[T](census: EnvelopeCensus | None, read: Awaitable[T]) -> T:
    """Await *read*, counting what it opens into *census* only when it succeeds."""

    if census is None:
        return await read

    with observe_envelopes() as seen:
        result = await read

    census.merge(seen)

    return result


# ....................... #


@attrs.define(slots=True, kw_only=True)
class _Walk:
    """A keyset walk's position and the items it could not hand over."""

    cursor: Any
    """The last id finished, ``None`` before the first."""

    skipped: int = 0
    """Items listed while isolating a batch, then gone before their read."""

    unreadable: list[UnreadableItem] = attrs.field(factory=list[UnreadableItem])


async def _first_ids(
    query: DocumentQueryPort[Any],
    filters: QueryFilterExpression | None,  # type: ignore[valid-type]
    cursor: Any,
    chunk_size: int,
) -> list[UUID]:
    """The ids of the batch after *cursor*, listed without opening a sealed field."""

    stream = query.project_stream(
        [ID_FIELD], _past(filters, cursor), sorts=_BY_ID, chunk_size=chunk_size
    )

    try:
        rows = await anext(stream, ())

    finally:
        await stream.aclose()

    return [_uuid(row[ID_FIELD]) for row in rows]


async def _walk_documents(
    query: DocumentQueryPort[Any],
    filters: QueryFilterExpression | None,  # type: ignore[valid-type]
    walk: _Walk,
    *,
    chunk_size: int,
    isolate: bool,
    census: EnvelopeCensus | None,
    retry: ThrottleRetry | None,
    visit: Callable[[Sequence[Any]], Awaitable[None]],
    checkpoint: Callable[[], Awaitable[None]],
) -> None:
    """Hand each batch of documents after ``walk.cursor`` to *visit*, in id order.

    The cursor moves past a batch only once *visit* has finished it, and *checkpoint* runs
    after each move. When *isolate* is set and reading a batch raises a data error, that
    batch's ids are listed without opening a sealed field and read one at a time: each that
    opens is visited, each that does not is recorded, and the walk goes on past them. A surface
    that cannot list ids without opening them records one item with no id and stops.
    """

    while True:
        stream = query.find_stream(_past(filters, walk.cursor), sorts=_BY_ID, chunk_size=chunk_size)

        try:
            while True:
                try:
                    batch = await _counted(census, anext(stream, None))

                except CoreException as error:
                    if error.kind is ExceptionKind.THROTTLED and retry is not None:
                        await stream.aclose()

                        async def fetch() -> tuple[Any, Any]:
                            fresh = query.find_stream(
                                _past(filters, walk.cursor),
                                sorts=_BY_ID,
                                chunk_size=chunk_size,
                            )

                            try:
                                rows = await _counted(census, anext(fresh, None))

                            except BaseException:
                                await fresh.aclose()
                                raise

                            return rows, fresh

                        try:
                            batch, stream = await retry(fetch)
                        except CoreException as retried_error:
                            if not (isolate and _is_data_error(retried_error)):
                                raise
                            break

                    elif not (isolate and _is_data_error(error)):
                        raise

                    else:
                        break

                if not batch:
                    return

                await visit(batch)
                walk.cursor = batch[-1].id
                await checkpoint()

        finally:
            await stream.aclose()

        try:
            ids = await _first_ids(query, filters, walk.cursor, chunk_size)

        except CoreException as error:
            if not _is_data_error(error):
                raise

            walk.unreadable.append(UnreadableItem(id=None, code=error.code))
            return

        for pk in ids:

            async def _reread_one(pk: Any = pk) -> Any:
                return await _counted(census, _reread(query, filters, pk))

            try:
                doc = await _call(retry, _reread_one)

            except CoreException as error:
                if not _is_data_error(error):
                    raise

                walk.unreadable.append(UnreadableItem(id=str(pk), code=error.code))

            else:
                if doc is None:
                    walk.skipped += 1

                else:
                    await visit([doc])

            walk.cursor = pk

        await checkpoint()


# ....................... #


async def _rewrite_document(
    query: DocumentQueryPort[Any],
    command: DocumentCommandPort[Any, Any, Any, Any],
    doc: Any,
    walk: _Walk,
    *,
    filters: QueryFilterExpression | None,  # type: ignore[valid-type]
    to_update: Callable[[Any], Any],
    max_conflict_retries: int,
    isolate: bool,
    read_back: bool,
    retry: ThrottleRetry | None,
) -> str:
    """Rewrite one document and say what happened: rewritten, unchanged, skipped, contended,
    unreadable or superseded."""

    attempts = 0

    while True:
        dto = to_update(doc)

        try:
            if read_back:
                # The read-back compares against the revision read, so the write may not
                # merge onto a newer one: a stale revision conflicts and is re-read instead.
                async def _write(doc: Any = doc, dto: Any = dto) -> Any:
                    return await command.update(doc.id, doc.rev, dto, merge=False)

                written = await _call(retry, _write)

            else:

                async def _write(doc: Any = doc, dto: Any = dto) -> Any:
                    return await command.update(doc.id, doc.rev, dto)

                written = await _call(retry, _write)

            break

        except CoreException as error:
            if _is_missing(error):
                return "skipped"

            if not _is_conflict(error):
                raise

            if attempts == max_conflict_retries:
                if isolate:
                    return "contended"

                raise

        attempts += 1

        async def _fresh(doc: Any = doc) -> Any:
            return await _reread(query, filters, doc.id)

        try:
            fresh = await _call(retry, _fresh)

        except CoreException as error:
            if not (isolate and _is_data_error(error)):
                raise

            walk.unreadable.append(UnreadableItem(id=str(doc.id), code=error.code))
            return "unreadable"

        if fresh is None:
            return "skipped"

        doc = fresh

    # A store that skips an update changing nothing returns the copy at the revision read.
    if written.rev == doc.rev:
        return "unchanged"

    if not read_back:
        return "rewritten"

    async def _stored(doc: Any = doc) -> Any:
        return await query.get(doc.id, skip_cache=True)

    try:
        stored = await _call(retry, _stored)

    except CoreException as error:
        if _is_missing(error):
            return "superseded"

        raise

    if stored.rev != written.rev:
        return "superseded"

    fields = set(dto.model_fields_set)

    if stored.model_dump(mode="json", include=fields) != doc.model_dump(
        mode="json", include=fields
    ):
        raise _readback_mismatch(str(doc.id))

    return "rewritten"


# ....................... #


async def _rewrite_object_in_place(
    query: StorageQueryPort,
    command: StorageCommandPort,
    key: str,
    failed_reads: list[CoreException],
) -> ObjectHead:
    """Stream one object down and conditionally back to the same key; return the head read.

    The head's ETag is threaded into the overwrite as its ``if_match`` token (the
    sweep already heads each object for metadata carry-over, so no extra read), making
    the write-back refuse — instead of resurrecting or clobbering — when the object is
    deleted or replaced between this read and the write's visibility point. A backend
    that reports no ETag falls back to the unconditional overwrite (no token to match).

    An error the read raises, on the head, the download or a chunk the write pulls, is put in
    *failed_reads* before it propagates, so the caller can tell it from one the write raises.
    """

    try:
        head = await query.head(key, include_tags=True)
        streamed = await query.download_stream(key)

    except CoreException as error:
        failed_reads.append(error)
        raise

    async def read() -> AsyncIterator[bytes]:
        try:
            async for chunk in streamed.chunks:
                yield chunk

        except CoreException as error:
            failed_reads.append(error)
            raise

    await command.overwrite_stream(
        key,
        read(),
        content_type=head.content_type,
        metadata=head.metadata,
        tags=head.tags,
        if_match=head.etag or None,
    )

    return head


# ....................... #


async def _list_keys(query: StorageQueryPort, prefix: str | None, page_size: int) -> list[str]:
    """Every key under *prefix* once, sorted, so a checkpoint names a position in a fixed order."""

    # Enumerate first, rewrite second. Paging and mutation must not interleave: the
    # storage contract makes no promise about *how* ``list`` orders its results, so a
    # backend that orders by anything a rewrite touches (last-modified, say) would
    # reshuffle each object as the sweep passed over it and an advancing offset would
    # then skip keys — silently leaving blobs behind under the old key. Only the keys are
    # held (the payloads are still streamed one chunk at a time below). The listing is
    # stable only while no other writer deletes under the prefix: the port pages by
    # offset, so a delete on an earlier page moves later keys back one place, and the
    # next page can start past a live key. Paging after a key needs a port change. An
    # insert on an earlier page moves later keys forward instead, so a key can come back on
    # the next page: the set keeps each once.
    keys: list[str] = []
    offset = 0

    while True:
        page = await query.list(page_size, offset, prefix=prefix)

        if not page.objects:
            break

        keys.extend(item.key for item in page.objects)
        offset += len(page.objects)

    return sorted(set(keys))


# ....................... #


async def _gone(query: StorageQueryPort, prefix: str | None, error: CoreException) -> None:
    """Confirm a missing object is a deletion, not a vanished container; re-raise otherwise."""

    # A miss only counts as a deleted-object race while the container
    # itself is still healthy: on some backends a bucket that vanished
    # mid-sweep 404s object reads exactly like a deleted object, and a
    # pass that "skipped" every key would read as complete. The listing
    # succeeded at enumeration, so re-probing it separates the two —
    # and the probe is a *read*, so a vanished bucket raises here instead
    # of being recreated by the probe that went looking for it.
    try:
        await query.list(1, 0, prefix=prefix)

    except CoreException as probe_error:
        raise error from probe_error


# ....................... #


async def _rewrite_object(
    query: StorageQueryPort,
    command: StorageCommandPort,
    key: str,
    unreadable: list[UnreadableItem],
    *,
    prefix: str | None,
    max_conflict_retries: int,
    isolate: bool,
    read_back: bool,
) -> str:
    """Rewrite one object and say what happened: rewritten, skipped, contended, unreadable or
    superseded."""

    attempts = 0
    failed_reads: list[CoreException] = []

    try:
        while True:
            try:
                before = await _rewrite_object_in_place(query, command, key, failed_reads)
                break

            except CoreException as error:
                if not _is_replaced(error):
                    raise

                # The object was replaced (not deleted) while its rewrite was in
                # flight — its read failed rather than mixing two versions, or the
                # conditional write refused rather than clobbering the newer bytes.
                # Re-read from scratch (fresh payload, fresh ETag) and
                # retry; past the budget the key is under active contention (a rerun
                # can pick it up). A *deletion* mid-retry surfaces as not_found and is
                # skipped below.
                if attempts == max_conflict_retries:
                    if isolate:
                        return "contended"

                    raise

                attempts += 1

    except CoreException as error:
        if _is_missing(error):
            await _gone(query, prefix, error)
            return "skipped"

        # Only an object that does not open is set aside: one its write refuses stops the pass.
        read_failed = any(error is failed for failed in failed_reads)

        if not (isolate and read_failed and _is_data_error(error)):
            raise

        unreadable.append(UnreadableItem(id=key, code=error.code))
        return "unreadable"

    if not read_back:
        return "rewritten"

    try:
        after = await query.head(key, include_tags=True)

    except CoreException as error:
        if _is_missing(error):
            return "superseded"

        raise

    # The overwrite reports no ETag, so a replace landing between it and this head cannot be
    # told from the sweep's own write: any difference stops the pass.
    if (after.content_type, dict(after.metadata), dict(after.tags)) != (
        before.content_type,
        dict(before.metadata),
        dict(before.tags),
    ):
        raise _readback_mismatch(key)

    return "rewritten"


# ....................... #


async def reencrypt_documents(
    query: DocumentQueryPort[Any],
    command: DocumentCommandPort[Any, Any, Any, Any],
    *,
    to_update: Callable[[Any], Any],
    filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
    chunk_size: int = 500,
    after: UUID | str | None = None,
    isolate: bool = False,
    max_conflict_retries: int = 0,
    read_back: bool = False,
    on_batch: Callable[[ReencryptReport], Awaitable[None]] | None = None,
    retry_throttled: ThrottleRetry | None = None,
) -> ReencryptReport:
    """Re-write matching documents so their encrypted fields are re-encrypted.

    Streams the documents (decrypted on read) and writes each back via an update
    built by *to_update* — the read→write round-trip re-encrypts under the current
    keys. The migration / break-glass primitive behind key rotation:

    - **Randomized fields** get fresh envelopes (new data key / nonce) — use this
      after a suspected key compromise. (Routine KEK rotation needs no sweep —
      envelopes are self-describing.)
    - **Searchable (deterministic) fields** only change when their key changed, so
      this is the re-index step of a searchable-key rotation (run it with the new
      key active and the old key still readable).

    *to_update* maps a read model to an update DTO carrying the field values to
    re-encrypt, e.g. ``lambda d: CustomerUpdate(email=d.email)``. Best-effort: a
    row modified concurrently mid-sweep raises ``revision_mismatch`` — rerun, or wrap
    the call with retry — unless the document keeps revision history: then the write
    merges onto the newer revision, keeping its changes, and seals the fields it names
    afresh from it. A row *deleted* mid-sweep is skipped instead (nothing left
    to re-encrypt), so a pass over a live collection can complete. Returns a
    :class:`ReencryptReport` with the re-written and skipped counts.

    Documents are walked in id order, so a pass can resume. The keyword options default to
    the behaviour above:

    :param after: Resume after this id: the :attr:`ReencryptReport.last` of an earlier pass,
        as stored or as a :class:`~uuid.UUID`.
    :param isolate: Go on past an item instead of stopping the pass, for both kinds an item can
        be set aside as. An unreadable one: when a batch does not open, list its ids without
        opening a sealed field, read them one at a time, and record each that does not open in
        :attr:`ReencryptReport.unreadable_items`. A contended one: a document still conflicting
        past *max_conflict_retries* counts as :attr:`~ReencryptReport.contended`. Without it,
        either stops the pass. An infrastructure, timeout or throttling error always does.
    :param max_conflict_retries: How many times a revision conflict re-reads the document and
        retries its write: zero or more, else ``configuration`` is raised before any read.
    :param read_back: Read each rewritten document again and compare the fields its update
        names with what they held before. A newer revision counts as
        :attr:`~ReencryptReport.superseded`; a difference at the sweep's own revision raises
        ``core.crypto.readback_mismatch`` and stops the pass. With it on, an update never
        merges onto a newer revision: that conflicts, and is retried within
        *max_conflict_retries* like any conflict.
    :param on_batch: Awaited after each batch with the report so far; its
        :attr:`~ReencryptReport.last` is the checkpoint to store. A pass that stops raises,
        and the last report handed here is where to resume.
    """

    _check_retries(max_conflict_retries)
    walk = _Walk(cursor=None if after is None else _uuid(after))
    outcomes: Counter[str] = Counter()

    def report() -> ReencryptReport:
        return ReencryptReport(
            rewritten=outcomes["rewritten"],
            skipped_missing=outcomes["skipped"] + walk.skipped,
            contended=outcomes["contended"],
            unreadable_items=tuple(walk.unreadable),
            superseded=outcomes["superseded"],
            unchanged=outcomes["unchanged"],
            last=None if walk.cursor is None else str(walk.cursor),
        )

    async def visit(batch: Sequence[Any]) -> None:
        for doc in batch:
            outcomes[
                await _rewrite_document(
                    query,
                    command,
                    doc,
                    walk,
                    filters=filters,
                    to_update=to_update,
                    max_conflict_retries=max_conflict_retries,
                    isolate=isolate,
                    read_back=read_back,
                    retry=retry_throttled,
                )
            ] += 1

    async def checkpoint() -> None:
        if on_batch is not None:
            await on_batch(report())

    await _walk_documents(
        query,
        filters,
        walk,
        chunk_size=chunk_size,
        isolate=isolate,
        census=None,
        retry=retry_throttled,
        visit=visit,
        checkpoint=checkpoint,
    )

    return report()


# ....................... #


async def reencrypt_objects(
    query: StorageQueryPort,
    command: StorageCommandPort,
    *,
    prefix: str | None = None,
    page_size: int = 100,
    after_key: str | None = None,
    isolate: bool = False,
    max_conflict_retries: int = 1,
    read_back: bool = False,
    on_batch: Callable[[ReencryptReport], Awaitable[None]] | None = None,
    retry_throttled: ThrottleRetry | None = None,
) -> ReencryptReport:
    """Re-write every stored object so its payload is re-encrypted, in place.

    The object-storage counterpart of :func:`reencrypt_documents`: each object is
    streamed down (decrypted on read) and streamed back to **the same key** (re-sealed
    on write under a fresh data key), so peak memory is one chunk however large the
    object is. The break-glass primitive behind key rotation for blobs — routine KEK
    rotation needs no sweep, since envelopes are self-describing; run this after a
    suspected key compromise, or as the migration step when a route's key changes.

    Re-writing the *same* key is what keeps this possible at all: an object's encryption
    AAD binds it to ``(bucket, key)``, so a copy to a different key could not be
    decrypted. ``content_type``, user metadata, and tags are carried over from each
    object's ``head`` so the round-trip preserves them.

    On a route with no cipher this is a faithful (wasteful) rewrite — point it at an
    encrypting route. Best-effort and resumable: objects are re-written one at a time and
    each is atomic, so an interrupted sweep can be re-run, or resumed past its last finished
    key (``after_key``). An object *deleted* by concurrent traffic between
    the listing and its rewrite is skipped — there is nothing left to re-encrypt, and on
    a churning bucket a pass that aborted on the first such object could never complete.
    Returns a :class:`ReencryptReport` with the re-written and skipped counts.

    Each rewrite is **conditional on the ETag it read** (``if_match``), so the write-back
    cannot clobber concurrent traffic — and, critically, cannot *recreate* an object
    deleted after the download started: an unconditional overwrite would silently undo
    that delete, and the earlier not-found skip could never catch it because the write
    succeeds. When the condition fails the sweep reacts by outcome: the object is gone
    (``not_found``) → counted ``skipped_missing`` and it **stays deleted**; the object
    was replaced (conflict) → re-read from scratch (fresh bytes, fresh ETag) and
    retried, up to *max_conflict_retries* times; replaced *again* → the conflict propagates
    (that key is under active contention, a rerun can pick it up).

    The route's keys are enumerated up front — one string each, not the payloads — so a
    rewrite can never perturb the pagination that is still walking over it. They are then
    rewritten in sorted order, so a checkpoint names a position.

    :param after_key: Resume after this key: the :attr:`ReencryptReport.last` of an earlier
        pass.
    :param isolate: Go on past an item instead of stopping the pass, for both kinds an item can
        be set aside as: an object that does not open is recorded in
        :attr:`ReencryptReport.unreadable_items`, and one still replaced past
        *max_conflict_retries* counts as :attr:`~ReencryptReport.contended`. Without it, either
        stops the pass. An infrastructure, timeout or throttling error always does.
    :param max_conflict_retries: How many times a replaced object is re-read and retried: zero
        or more, else ``configuration`` is raised before any read.
    :param read_back: Head each rewritten object again and compare its content type, metadata
        and tags with the head read before. A deleted object counts as
        :attr:`~ReencryptReport.superseded`; any difference raises
        ``core.crypto.readback_mismatch`` and stops the pass.
    :param on_batch: Awaited after each *page_size* objects with the report so far; its
        :attr:`~ReencryptReport.last` is the checkpoint to store.
    """

    _check_retries(max_conflict_retries)
    keys = await _list_keys(query, prefix, page_size)

    if after_key is not None:
        keys = keys[bisect_right(keys, after_key) :]

    outcomes: Counter[str] = Counter()
    unreadable: list[UnreadableItem] = []
    last = after_key

    def report() -> ReencryptReport:
        return ReencryptReport(
            rewritten=outcomes["rewritten"],
            skipped_missing=outcomes["skipped"],
            contended=outcomes["contended"],
            unreadable_items=tuple(unreadable),
            superseded=outcomes["superseded"],
            last=last,
        )

    for batch in batched(keys, page_size, strict=False):
        for key in batch:

            async def _rewrite_one(key: str = key) -> str:
                return await _rewrite_object(
                    query,
                    command,
                    key,
                    unreadable,
                    prefix=prefix,
                    max_conflict_retries=max_conflict_retries,
                    isolate=isolate,
                    read_back=read_back,
                )

            outcomes[await _call(retry_throttled, _rewrite_one)] += 1

        last = batch[-1]

        if on_batch is not None:
            await on_batch(report())

    return report()


# ....................... #


async def verify_documents(
    query: DocumentQueryPort[Any],
    *,
    suites: Collection[SuiteId],
    key: KeyRef,
    filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
    chunk_size: int = 500,
    retry_throttled: ThrottleRetry | None = None,
) -> VerifyReport:
    """Read every matching document under the envelope census and judge what it found.

    Writes nothing. Takes the starting id set with an ids-only scan, then walks the documents
    in id order the way :func:`reencrypt_documents` does with ``isolate=True``,
    counting each encrypted field's suite and key. Run before a sweep, it is the survey: the
    same pass, giving the starting histogram.

    The surface passes (:attr:`VerifyReport.passed`) only when no document fails to open, no
    encrypted slot holds plaintext, every envelope names one of *suites* and *key*, every id
    of the starting set was read or is gone, and the read path reported to the census.
    Searchable (deterministic) fields carry no suite or key in their bytes, so the census counts
    no envelope for them, only a value held in plaintext.

    :param suites: The suites every envelope must name.
    :param key: The key every envelope must name, as the envelopes carry it; a ``None``
        version accepts any version.
    """

    target = frozenset(suites)
    start: set[UUID] = set()

    try:
        async for rows in query.project_stream(
            [ID_FIELD], filters, sorts=_BY_ID, chunk_size=chunk_size
        ):
            start.update(_uuid(row[ID_FIELD]) for row in rows)

    except CoreException as error:
        if not _is_data_error(error):
            raise

        # The surface cannot list its ids without opening every item (sealed SQLite).
        return VerifyReport(
            suites=target,
            key=key,
            read=0,
            unreadable_items=(UnreadableItem(id=None, code=error.code),),
        )

    walk = _Walk(cursor=None)
    census = EnvelopeCensus()
    read = new = 0

    async def visit(batch: Sequence[Any]) -> None:
        nonlocal read, new

        for doc in batch:
            read += 1

            if doc.id in start:
                start.discard(doc.id)

            else:
                new += 1

    async def checkpoint() -> None:
        return None

    await _walk_documents(
        query,
        filters,
        walk,
        chunk_size=chunk_size,
        isolate=True,
        census=census,
        retry=retry_throttled,
        visit=visit,
        checkpoint=checkpoint,
    )

    start -= {_uuid(item.id) for item in walk.unreadable if item.id is not None}
    unread: list[str] = []

    for chunk in batched(sorted(start), _PRESENCE_BATCH, strict=False):
        present: QueryFilterExpression = {"$values": {ID_FIELD: {"$in": list(chunk)}}}  # type: ignore[valid-type]

        # By id alone: a row that has left the filter still exists, and was never verified.
        async for rows in query.project_stream([ID_FIELD], present):
            unread.extend(str(_uuid(row[ID_FIELD])) for row in rows)

    return VerifyReport(
        suites=target,
        key=key,
        read=read,
        new=new,
        gone=len(start) - len(unread),
        unread=tuple(sorted(unread)),
        unreadable_items=tuple(walk.unreadable),
        envelopes=census.envelopes,
        plaintext=census.plaintext.total(),
        plaintext_items=tuple(
            UnreadableItem(id=pk, code=PLAINTEXT_REJECTED_CODE)
            for pk in sorted({str(_uuid(pk)) for _, pk in census.plaintext_ids})
        ),
        hooked=bool(census.surfaces),
        synthetic=census.synthetic,
    )


# ....................... #


async def _streamed_census(query: StorageQueryPort, key: str) -> EnvelopeCensus:
    """Stream *key* down, keeping nothing, and return what its read reported to the census."""

    with observe_envelopes() as seen:
        streamed = await query.download_stream(key)

        async for _ in streamed.chunks:
            pass

    return seen


# ....................... #


async def verify_objects(
    query: StorageQueryPort,
    *,
    suites: Collection[SuiteId],
    key: KeyRef,
    prefix: str | None = None,
    page_size: int = 100,
    retry_throttled: ThrottleRetry | None = None,
) -> VerifyReport:
    """Download every object under *prefix* under the envelope census and judge what it found.

    Writes nothing. The listing taken first is the starting set, so an object stored during the
    pass is not read, and :attr:`VerifyReport.new` stays 0. Each object is one envelope: one
    read with nothing counted fails as :attr:`~VerifyReport.unobserved`, which is also what an
    unencrypted route reports. An object replaced while it is read is read once more from a
    fresh head; replaced again, it is listed in :attr:`~VerifyReport.unread` and the pass goes
    on. Otherwise judged as :func:`verify_documents` judges documents.

    :param suites: The suites every object must name: a route that both uploads whole values
        and streams names a whole-value and a chunked suite.
    :param key: The key every object must name, as its header carries it; a ``None`` version
        accepts any version.
    """

    census = EnvelopeCensus()
    unreadable: list[UnreadableItem] = []
    plaintext: list[UnreadableItem] = []
    unread: list[str] = []
    read = gone = unobserved = 0

    for name in await _list_keys(query, prefix, page_size):

        async def _streamed(name: str = name) -> EnvelopeCensus:
            return await _streamed_census(query, name)

        try:
            try:
                seen = await _call(retry_throttled, _streamed)

            except CoreException as error:
                if not _is_replaced(error):
                    raise

                # Replaced while it was read: read the version that replaced it, once.
                seen = await _call(retry_throttled, _streamed)

        except CoreException as error:
            if _is_missing(error):
                await _gone(query, prefix, error)
                gone += 1

            elif _is_data_error(error):
                unreadable.append(UnreadableItem(id=name, code=error.code))

            elif _is_replaced(error):
                unread.append(name)

            else:
                raise

            continue

        read += 1
        unobserved += seen.observed == 0
        census.merge(seen)

        if seen.plaintext.total():
            plaintext.append(UnreadableItem(id=name, code=PLAINTEXT_REJECTED_CODE))

    return VerifyReport(
        suites=frozenset(suites),
        key=key,
        read=read,
        gone=gone,
        unread=tuple(unread),
        unobserved=unobserved,
        unreadable_items=tuple(unreadable),
        envelopes=census.envelopes,
        plaintext=census.plaintext.total(),
        plaintext_items=tuple(plaintext),
        hooked=bool(census.surfaces),
        synthetic=census.synthetic,
    )
