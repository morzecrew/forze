"""Conformance battery for the storage plane — the mock and every real object store.

The storage plane has an unusual shape: `forze_s3` and `forze_gcs` are thin subclasses of one
shared `ObjectStorageAdapter`, so real-vs-real divergence lives in the *clients*, while the
in-memory mock is a parallel reimplementation and diverges in the *adapter*. Both kinds bit
here, and probing found three divergences that were real-vs-real — not merely mock-vs-real:

- **delete of a missing key** — S3 answered 204, the GCS API 404. A cleanup path written
  against one raised against the other;
- **a second `abort_upload`** — the port docstring already promised it does not error, and
  one S3 implementation answered ``NoSuchUpload`` anyway. The guarantee was documented and
  unimplemented;
- **copy onto the same key** — AWS S3 and MinIO reject it, other implementations accept it,
  so the outcome of a caller mistake depended on which server was wired.

That last pair came out of running the S3 leg against *two* independent implementations
(MinIO and floci). A single-server suite would have concluded the plane was consistent.

The mock's own divergences were listing order (insertion, where an object store lists
lexicographically — masked while keys are generated, since uuid7 sorts by time) and allowing
a self-copy the real adapter now refuses.

Also pinned here: unconditional `overwrite_stream` on a missing key creates it, while a
*conditional* one raises. That was fixed once — a portability import stumbled into the mock
being stricter than S3/GCS — and never got a test asserting the two agree.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, final
from uuid import uuid4

import attrs
import pytest

from forze.application.contracts.storage import SELF_COPY_CODE, UploadedObject
from forze.base.exceptions import CoreException, ExceptionKind
from forze_dst.conformance.storage import (
    EXPECTED_CONTAINER_OUTCOME,
    run_container_probes,
)

# ----------------------- #


async def one_chunk(data: bytes) -> AsyncIterator[bytes]:
    """A single-piece byte stream, for the ``*_stream`` entry points."""

    yield data


@final
@attrs.define(slots=True, kw_only=True)
class StorageHarness:
    """One storage plane under test, plus a key factory unique to the run."""

    cmd: Any
    query: Any

    key: Callable[[str], str]
    """A key unique to this run, so checks are order-independent on a shared bucket."""

    for_bucket: Callable[[str], tuple[Any, Any]] | None = None
    """Build ``(query, command)`` ports over an arbitrary bucket *name*, provisioned or not.

    The absent-vs-empty check needs whole containers in known states, which the shared
    bucket cannot provide: other checks are writing into it, so it is never empty, and it
    certainly is not absent. ``None`` for a leg that cannot address an arbitrary bucket —
    the check then skips visibly rather than passing against the wrong thing.
    """


Check = Callable[[StorageHarness], Awaitable[None]]


# ....................... #


async def check_deleting_a_missing_object_is_a_no_op(h: StorageHarness) -> None:
    """Idempotent delete, because the backends disagreed and callers should not care."""

    await h.cmd.delete(h.key("never/written.txt"))

    # And deleting a real object twice is equally quiet.
    stored = await h.cmd.upload(UploadedObject(filename="gone.txt", data=b"bye"))
    await h.cmd.delete(stored.key)
    await h.cmd.delete(stored.key)

    with pytest.raises(CoreException) as missing:
        await h.query.head(stored.key)

    assert missing.value.kind is ExceptionKind.NOT_FOUND


# ....................... #


async def check_aborting_an_upload_twice_is_a_no_op(h: StorageHarness) -> None:
    """The port promised this; one S3 implementation did not deliver it."""

    session = await h.cmd.begin_upload(h.key("multi/part.bin"), content_type="text/plain")

    await h.cmd.abort_upload(session)
    await h.cmd.abort_upload(session)


# ....................... #


async def check_copying_onto_the_same_key_is_refused(h: StorageHarness) -> None:
    """Refused identically everywhere, rather than depending on the server."""

    stored = await h.cmd.upload(UploadedObject(filename="self.txt", data=b"abc"))

    with pytest.raises(CoreException) as refused:
        await h.cmd.copy(stored.key, stored.key)

    assert refused.value.code == SELF_COPY_CODE

    # The object is untouched and a real copy still works.
    other = await h.cmd.copy(stored.key, h.key("copies/other.txt"))
    assert other.size == 3


async def check_moving_onto_the_same_key_is_refused(h: StorageHarness) -> None:
    """``move`` inherits the rule, because it is a copy — and a delete.

    Left unguarded it read worse than the copy it wraps: the copy half raised on AWS/MinIO
    and did nothing elsewhere, while the delete half was skipped, so the call "succeeded"
    without moving anything on some servers and failed on others. Same mistake, same code.
    """

    stored = await h.cmd.upload(UploadedObject(filename="selfmove.txt", data=b"abcd"))

    with pytest.raises(CoreException) as refused:
        await h.cmd.move(stored.key, stored.key)

    assert refused.value.code == SELF_COPY_CODE

    # The source survived the refusal, and a real move still works.
    moved = await h.cmd.move(stored.key, h.key("moved/other.txt"))
    assert moved.size == 4


# ....................... #


async def check_listing_is_ordered_by_key(h: StorageHarness) -> None:
    """Lexicographic by key — what an object store returns, and what ``offset`` walks.

    Written with caller-supplied keys on purpose: with generated keys uuid7 sorts by time, so
    insertion order and key order agree and a divergence stays invisible.
    """

    prefix = h.key("ordered")

    for name in ("zeta", "alpha", "mid"):
        await h.cmd.overwrite_stream(
            f"{prefix}/{name}.txt", one_chunk(b"x"), content_type="text/plain"
        )

    listed = await h.query.list(limit=10, offset=0, prefix=prefix)

    assert listed.total == 3
    assert [obj.key for obj in listed.objects] == [
        f"{prefix}/alpha.txt",
        f"{prefix}/mid.txt",
        f"{prefix}/zeta.txt",
    ]

    # And ``offset`` walks that same order.
    page = (await h.query.list(limit=1, offset=1, prefix=prefix)).objects
    assert [obj.key for obj in page] == [f"{prefix}/mid.txt"]


# ....................... #


async def check_unconditional_overwrite_creates_a_missing_object(h: StorageHarness) -> None:
    """Create-or-replace, as an S3/GCS ``PUT`` does.

    The mock used to raise ``not_found`` here, which a portability import discovered by
    failing to land a blob at its archived key on a fresh backend. The fix never got a test
    asserting the two planes agree; this is it.
    """

    key = f"{h.key('archived')}/blob.bin"

    created = await h.cmd.overwrite_stream(
        key, one_chunk(b"first"), content_type="application/octet-stream"
    )

    assert created.key == key
    assert created.size == 5

    replaced = await h.cmd.overwrite_stream(
        key, one_chunk(b"second-longer"), content_type="application/octet-stream"
    )

    assert replaced.size == len(b"second-longer")

    downloaded = await h.query.download(key)
    assert downloaded.data == b"second-longer"


# ....................... #


async def check_conditional_overwrite_of_a_missing_object_fails(h: StorageHarness) -> None:
    """The other half: asserting an ETag on something that is gone is the delete/overwrite
    race, and must not silently recreate it."""

    with pytest.raises(CoreException) as missing:
        await h.cmd.overwrite_stream(
            f"{h.key('vanished')}/blob.bin",
            one_chunk(b"x"),
            content_type="application/octet-stream",
            if_match='"deadbeef"',
        )

    assert missing.value.kind is ExceptionKind.NOT_FOUND


async def check_hive_partition_keys_round_trip(h: StorageHarness) -> None:
    """``key=value`` segments address objects on every backend, as a Parquet lake lays them out.

    DuckDB, Spark and Athena prune files by these segments, so a lake written through the port
    must keep each key byte for byte: the ``=`` survives the SDK's URL encoding, a ``prefix``
    listing selects one partition, and copy/move/delete reach the same object.
    """

    lake = h.key("lake")
    btc = f"{lake}/symbol=BTCUSDT/data.parquet"
    eth = f"{lake}/symbol=ETHUSDT/data.parquet"
    day = f"{lake}/date=2026-11-06/part-0.parquet"

    for key, body in ((btc, b"btc"), (eth, b"eth"), (day, b"day")):
        stored = await h.cmd.overwrite_stream(
            key, one_chunk(body), content_type="application/octet-stream"
        )
        assert stored.key == key

    assert (await h.query.download(btc)).data == b"btc"
    assert (await h.query.head(eth)).size == 3

    partition = await h.query.list(limit=10, offset=0, prefix=f"{lake}/symbol=BTCUSDT/")
    assert [obj.key for obj in partition.objects] == [btc]

    listed = await h.query.list(limit=10, offset=0, prefix=lake)
    assert [obj.key for obj in listed.objects] == [day, btc, eth]

    # A prefix with ``=`` is valid for a generated key too.
    minted = await h.cmd.upload(
        UploadedObject(filename="bars.parquet", data=b"sol", prefix=f"{lake}/symbol=SOLUSDT")
    )
    assert minted.key.startswith(f"{lake}/symbol=SOLUSDT/")
    assert (await h.query.download(minted.key)).data == b"sol"

    copied = f"{lake}/symbol=BTCUSDT/copy.parquet"
    await h.cmd.copy(btc, copied)
    moved = f"{lake}/symbol=XRPUSDT/data.parquet"
    await h.cmd.move(copied, moved)
    assert (await h.query.download(moved)).data == b"btc"

    for key in (btc, eth, day, minted.key, moved):
        await h.cmd.delete(key)

    assert (await h.query.list(limit=10, offset=0, prefix=lake)).objects == []


# ....................... #


async def check_a_trailing_slash_prefix_lists_one_folder(h: StorageHarness) -> None:
    """``symbol=BTC/`` is a folder; ``symbol=BTC`` is a string prefix, as S3 and GCS read it.

    The shared adapter stripped the trailing ``/`` before listing, so on S3 and GCS one
    partition's listing also returned every partition whose name it prefixes. The mock kept
    the ``/``, so a mock-backed test could not see that.
    """

    lake = h.key("folders")
    btc = f"{lake}/symbol=BTC/data.parquet"
    btcusdt = f"{lake}/symbol=BTCUSDT/data.parquet"

    for key in (btc, btcusdt):
        await h.cmd.overwrite_stream(key, one_chunk(b"x"), content_type="application/octet-stream")

    async def keys(prefix: str) -> list[str]:
        page = await h.query.list(limit=10, offset=0, prefix=prefix)
        assert page.total == len(page.objects)

        return [obj.key for obj in page.objects]

    assert await keys(f"{lake}/symbol=BTC/") == [btc]
    assert await keys(f"{lake}/symbol=BTC") == [btc, btcusdt]
    # A leading ``/`` is ignored; keys never start with one.
    assert await keys(f"/{lake}/symbol=BTC/") == [btc]

    for key in (btc, btcusdt):
        await h.cmd.delete(key)


# ....................... #


async def check_an_absent_container_is_not_an_empty_one(h: StorageHarness) -> None:
    """A bucket nobody created reads differently from one that was emptied.

    This is the check the oracle could not have failed before, and not for want of effort:
    the mock reached its bucket through ``setdefault``, so a container existed the instant
    anything looked at it and ``missing_ok`` was documented as a no-op. The contract was
    structurally inexpressible there, which is a stronger statement than "untested" — every
    mock-backed test of it was green without exercising anything at all.

    Both states are built here rather than assumed: the emptied bucket is written to and
    then cleared, because a write is the only portable way to provision one (every shipped
    backend creates on demand from a write, and from nothing else).
    """

    if h.for_bucket is None:
        pytest.skip("this leg cannot address an arbitrary bucket by name")

    run = uuid4().hex[:12]
    absent_query, _ = h.for_bucket(f"forze-absent-{run}")
    emptied_query, emptied_command = h.for_bucket(f"forze-emptied-{run}")

    seeded = await emptied_command.upload(UploadedObject(filename="seed.txt", data=b"x"))
    await emptied_command.delete(seeded.key)

    outcome = await run_container_probes(
        absent=absent_query,
        emptied=emptied_query,
        missing_key=h.key("never-written"),
    )

    assert outcome == EXPECTED_CONTAINER_OUTCOME


async def check_a_naive_if_modified_since_reads_as_utc(h: StorageHarness) -> None:
    """A naive ``if_modified_since`` is UTC wall time, which is how botocore and the GCS client
    send it. The mock compared it with an aware upload time and raised ``TypeError``."""

    stored = await h.cmd.upload(UploadedObject(filename="since.txt", data=b"since"))
    modified = (await h.query.head(stored.key)).last_modified.astimezone(UTC)

    async def answers(since: datetime) -> tuple[bytes | None, bytes | None]:
        aware = await h.query.download_if_changed(stored.key, if_modified_since=since)
        naive = await h.query.download_if_changed(
            stored.key, if_modified_since=since.replace(tzinfo=None)
        )

        return (aware and aware.data), (naive and naive.data)

    # Read as a time east of UTC, the naive value would fall before the upload here; read as one
    # west of UTC, it would fall after it an hour back, which everywhere is a change.
    aware, naive = await answers(modified)
    assert naive == aware
    assert await answers(modified - timedelta(hours=1)) == (b"since", b"since")


STORAGE_BATTERY: tuple[Check, ...] = (
    check_an_absent_container_is_not_an_empty_one,
    check_deleting_a_missing_object_is_a_no_op,
    check_aborting_an_upload_twice_is_a_no_op,
    check_copying_onto_the_same_key_is_refused,
    check_moving_onto_the_same_key_is_refused,
    check_listing_is_ordered_by_key,
    check_unconditional_overwrite_creates_a_missing_object,
    check_conditional_overwrite_of_a_missing_object_fails,
    check_hive_partition_keys_round_trip,
    check_a_trailing_slash_prefix_lists_one_folder,
    check_a_naive_if_modified_since_reads_as_utc,
)
"""Every check. The mock runs them as a unit test; S3 (twice — RustFS and floci) and GCS live."""
