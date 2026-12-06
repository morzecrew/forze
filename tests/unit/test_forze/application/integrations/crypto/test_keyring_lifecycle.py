"""Keyring lifecycle: fills that straddle a purge or revoke, cancellation, TTLs, in-flight work.

Every timed scenario runs on the simulation loop, so a key backend's latency is virtual time
and a purge, revoke or lock lands at an exact point inside a fill. The backend double answers
at once and takes a virtual second to deliver it, the way a network KMS does: a call can be
answered before a lock and still return after it. Work already in flight needs no clock: it
is stepped by hand.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import attrs
import pytest

from forze.application.contracts.crypto import (
    AesGcmAead,
    DataKey,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.integrations.crypto import Keyring
from forze.base.crypto import ChunkedStreamReader, EncryptedEnvelope, unpack_envelope
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import bind_time_source
from forze_dst.runtime import run_simulation
from forze_kms.local import LocalKeyManagement, LockableKeyManagement

# ----------------------- #

_MASTER = {"cmk": b"\x07" * 32}
_DELAY = 1.0


@attrs.define(slots=True)
class _AwaitingKms:
    """A lockable backend whose answers take :data:`_DELAY` virtual seconds to arrive."""

    inner: LockableKeyManagement

    def on_lock(self, callback: Any) -> None:
        self.inner.on_lock(callback)

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        answer = await self.inner.generate_data_key(key_ref)
        await asyncio.sleep(_DELAY)
        return answer

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        answer = await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)
        await asyncio.sleep(_DELAY)
        return answer


@attrs.define(slots=True)
class _Directory:
    """A directory the test repoints, optionally slow to answer, counting its reads."""

    key_ref: KeyRef = attrs.field(factory=lambda: KeyRef(key_id="cmk"))
    delay: float = 0.0
    reads: int = 0

    async def resolve(self, tenant: TenantIdentity | None) -> KeyRef:
        _ = tenant
        self.reads += 1
        key_ref = self.key_ref

        if self.delay:
            await asyncio.sleep(self.delay)

        return key_ref


@attrs.define(slots=True)
class _DroppingKms:
    """A backend whose first *drops* calls fail after :data:`_DELAY`, like a dropped link."""

    inner: Any = attrs.field(factory=lambda: LocalKeyManagement(dict(_MASTER)))
    drops: int = 1

    async def _answer(self) -> None:
        await asyncio.sleep(_DELAY)

        if self.drops:
            self.drops -= 1
            raise RuntimeError("connection dropped")

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        await self._answer()
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        await self._answer()
        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)


def _unlocked() -> _AwaitingKms:
    inner = LockableKeyManagement()
    inner.unlock(dict(_MASTER))

    return _AwaitingKms(inner=inner)


def _ring(kms: Any = None, directory: Any = None, **kw: Any) -> Keyring:
    return Keyring(
        kms=kms if kms is not None else _unlocked(),
        aead=AesGcmAead(),
        directory=directory if directory is not None else StaticKeyDirectory(KeyRef(key_id="cmk")),
        **kw,
    )


async def _sealed(plaintext: bytes = b"value") -> bytes:
    """A value sealed by another process's keyring over the same master key."""

    writer = Keyring(
        kms=LocalKeyManagement(dict(_MASTER)),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )

    return await writer.encrypt(plaintext, tenant=None)


@attrs.define(slots=True)
class _Source:
    """A byte source that is not a generator, so one left unfinished needs no finalizer."""

    pieces: list[bytes]

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self

    async def __anext__(self) -> bytes:
        if not self.pieces:
            raise StopAsyncIteration

        return self.pieces.pop(0)


def _source(*pieces: bytes) -> _Source:
    return _Source(list(pieces))


def _refusal(error: pytest.ExceptionInfo[CoreException]) -> tuple[ExceptionKind, str | None]:
    return error.value.kind, error.value.code


_REVOKED = (ExceptionKind.UNAVAILABLE, "core.crypto.key_revoked")


# ....................... #
# fills that straddle a purge


def test_a_fill_that_straddles_a_purge_serves_its_call_and_is_not_cached() -> None:
    async def scenario() -> None:
        ring = _ring()
        blob = await _sealed()

        opening = asyncio.create_task(ring.decrypt(blob))
        await asyncio.sleep(_DELAY / 2)
        ring.purge()

        assert await opening == b"value"
        assert ring.stats().fenced_fills == 1

        assert await ring.decrypt(blob) == b"value"
        assert ring.stats().data_keys_unwrapped == 2  # nothing was published

        sealing = asyncio.create_task(ring.encrypt(b"new", tenant=None))
        await asyncio.sleep(_DELAY / 2)
        ring.purge()
        fresh = await sealing

        assert ring.stats().fenced_fills == 2
        await ring.encrypt(b"next", tenant=None)
        assert ring.stats().data_keys_generated == 2  # the straddling key was not kept
        assert await ring.decrypt(fresh) == b"new"

    run_simulation(scenario)


def test_a_resolution_that_straddles_a_purge_is_not_remembered() -> None:
    async def scenario() -> None:
        directory = _Directory(delay=_DELAY)
        ring = _ring(directory=directory)
        blob = await _sealed()

        opening = asyncio.create_task(ring.decrypt(blob))
        await asyncio.sleep(_DELAY / 2)
        ring.purge()
        assert await opening == b"value"
        assert directory.reads == 1

        await ring.decrypt(blob)
        assert directory.reads == 2  # the straddling answer was not kept

        await ring.decrypt(blob)
        assert directory.reads == 2

    run_simulation(scenario)


def test_a_pre_pass_that_straddles_a_purge_runs_again_so_sync_calls_hit() -> None:
    async def scenario() -> None:
        ring = _ring()
        blobs = [await _sealed(b"one"), await _sealed(b"two")]

        warming = asyncio.create_task(ring.ensure_unwrapped([unpack_envelope(b) for b in blobs]))
        await asyncio.sleep(_DELAY * 1.5)  # the first key is cached, the second is out
        ring.purge()
        await warming

        assert [ring.decrypt_sync(blob) for blob in blobs] == [b"one", b"two"]
        assert ring.stats().data_keys_unwrapped == 4  # the batch ran once more

        sealing = asyncio.create_task(ring.warm(None))
        await asyncio.sleep(_DELAY / 2)
        ring.purge()
        await sealing

        assert unpack_envelope(ring.encrypt_sync(b"x", tenant=None)).key_id == "cmk"
        assert ring.stats().data_keys_generated == 2

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["warm", "ensure_unwrapped"])
def test_a_pre_pass_purged_again_while_it_reruns_raises_cache_purged(path: str) -> None:
    async def scenario() -> None:
        ring = _ring()
        blob = await _sealed()

        call = (
            ring.warm(None) if path == "warm" else ring.ensure_unwrapped([unpack_envelope(blob)])
        )
        warming = asyncio.create_task(call)

        for _ in range(2):  # at 0.5 and 1.5: once inside each attempt's KMS call
            await asyncio.sleep(_DELAY / 2)
            ring.purge()
            await asyncio.sleep(_DELAY / 2)

        with pytest.raises(CoreException) as refused:
            await warming

        assert _refusal(refused) == (ExceptionKind.UNAVAILABLE, "core.crypto.cache_purged")

    run_simulation(scenario)


def test_a_warm_whose_key_lookup_expires_during_the_kms_call_looks_it_up_again() -> None:
    async def scenario() -> None:
        ring = _ring(dek_ttl_seconds=_DELAY / 2)  # the lookup expires before the key arrives

        await ring.warm(None)

        assert unpack_envelope(ring.encrypt_sync(b"x", tenant=None)).key_id == "cmk"
        assert ring.stats().data_keys_generated == 1

    run_simulation(scenario)


def test_a_rerun_whose_fill_starts_after_the_last_purge_returns_warm() -> None:
    async def scenario() -> None:
        ring = _ring(directory=_Directory(delay=_DELAY))
        blob = await _sealed()

        warming = asyncio.create_task(ring.ensure_unwrapped([unpack_envelope(blob)]))
        await asyncio.sleep(_DELAY * 1.5)
        ring.purge()  # at 1.5, inside the first unwrap
        await asyncio.sleep(_DELAY)
        ring.purge()  # at 2.5, inside the rerun's key check; its unwrap starts at 3
        await warming

        assert ring.decrypt_sync(blob) == b"value"

    run_simulation(scenario)


def test_a_pre_pass_that_straddles_a_lock_meets_the_locked_backend() -> None:
    async def scenario() -> None:
        kms = _unlocked()
        ring = _ring(kms)
        blob = await _sealed()

        warming = asyncio.create_task(ring.ensure_unwrapped([unpack_envelope(blob)]))
        await asyncio.sleep(_DELAY / 2)
        kms.inner.lock()
        ring.purge()

        with pytest.raises(CoreException) as refused:
            await warming

        assert refused.value.code == "core.crypto.locked"

    run_simulation(scenario)


# ....................... #
# fills that straddle a revoke


def test_a_fill_that_straddles_a_revoke_is_dropped_and_meets_the_locked_backend() -> None:
    async def scenario() -> None:
        kms = _unlocked()
        ring = _ring(kms)
        blob = await _sealed()

        opening = asyncio.create_task(ring.decrypt(blob))
        await asyncio.sleep(_DELAY / 2)
        kms.inner.lock()
        ring.revoke()

        with pytest.raises(CoreException) as refused:
            await opening

        assert refused.value.code == "core.crypto.locked"
        assert ring.stats().fenced_fills == 1

        sealing = asyncio.create_task(ring.encrypt(b"new", tenant=None))
        await asyncio.sleep(_DELAY / 2)
        ring.revoke()

        with pytest.raises(CoreException) as refused:
            await sealing

        assert refused.value.code == "core.crypto.locked"

    run_simulation(scenario)


def test_a_fill_that_straddles_a_revoke_resolves_once_more_to_the_current_key() -> None:
    async def scenario() -> None:
        directory = _Directory(key_ref=KeyRef(key_id="cmk", version="v1"))
        ring = _ring(directory=directory)

        sealing = asyncio.create_task(ring.encrypt(b"value", tenant=None))
        await asyncio.sleep(_DELAY / 2)
        directory.key_ref = KeyRef(key_id="cmk", version="v2")
        ring.revoke()

        assert unpack_envelope(await sealing).key_version == "v2"
        assert ring.stats().fenced_fills == 1

    run_simulation(scenario)


def test_a_seal_whose_key_lookup_straddles_a_revoke_looks_the_key_up_once_more() -> None:
    async def scenario() -> None:
        directory = _Directory(key_ref=KeyRef(key_id="retired"), delay=_DELAY)
        ring = _ring(directory=directory)

        sealing = asyncio.create_task(ring.encrypt(b"value", tenant=None))
        await asyncio.sleep(_DELAY / 2)  # the directory has read "retired" and not yet answered
        directory.key_ref = KeyRef(key_id="cmk")
        ring.revoke()

        assert unpack_envelope(await sealing).key_id == "cmk"
        assert directory.reads == 2
        stats = ring.stats()
        assert (stats.fenced_fills, stats.data_keys_generated) == (1, 1)

    run_simulation(scenario)


def test_a_seal_waiting_for_its_stripe_through_a_revoke_looks_its_key_up_once_more() -> None:
    async def scenario() -> None:
        directory = _Directory(key_ref=KeyRef(key_id="cmk", version="v1"))
        ring = _ring(directory=directory)

        holding = asyncio.create_task(ring.encrypt(b"a", tenant=None))
        waiting = asyncio.create_task(ring.encrypt(b"b", tenant=None))
        await asyncio.sleep(_DELAY / 2)  # the first is at the KMS, the second waits for the stripe
        directory.key_ref = KeyRef(key_id="cmk", version="v2")
        ring.revoke()

        sealed = await asyncio.gather(holding, waiting)
        assert [unpack_envelope(blob).key_version for blob in sealed] == ["v2", "v2"]
        assert ring.stats().data_keys_generated == 2  # the dropped v1 key, then one v2 key

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["decrypt", "ensure_unwrapped"])
def test_an_open_whose_key_check_straddles_a_revoke_checks_the_key_once_more(path: str) -> None:
    async def scenario() -> None:
        directory = _Directory(delay=_DELAY)
        ring = _ring(directory=directory)
        blob = await _sealed()

        if path == "decrypt":
            call = ring.decrypt(blob)
        else:
            call = ring.ensure_unwrapped([unpack_envelope(blob)])

        opening = asyncio.create_task(call)
        await asyncio.sleep(_DELAY / 2)  # the directory has read cmk and not yet answered
        directory.key_ref = KeyRef(key_id="other")
        ring.revoke()

        with pytest.raises(CoreException) as refused:
            await opening

        assert refused.value.code == "core.crypto.key_id_unauthorized"
        assert ring.stats().data_keys_unwrapped == 0

        with pytest.raises(CoreException) as cold:
            ring.decrypt_sync(blob)

        assert cold.value.code == "core.crypto.cipher_not_warm"

    run_simulation(scenario)


def _call(ring: Keyring, path: str, blob: bytes) -> Any:
    if path == "decrypt":
        return ring.decrypt(blob)

    if path == "decrypt_unscoped":
        return ring.decrypt_unscoped(blob)

    return ring.encrypt(b"x", tenant=None)


def test_an_unscoped_fill_that_straddles_a_revoke_unwraps_once_more() -> None:
    async def scenario() -> None:
        ring = _ring()
        blob = await _sealed()

        opening = asyncio.create_task(ring.decrypt_unscoped(blob))
        await asyncio.sleep(_DELAY / 2)
        ring.revoke()

        assert await opening == b"value"
        stats = ring.stats()
        assert (stats.fenced_fills, stats.data_keys_unwrapped) == (1, 2)

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["decrypt", "decrypt_unscoped", "encrypt"])
def test_a_second_revoke_during_the_second_fill_is_key_revoked(path: str) -> None:
    async def scenario() -> None:
        ring = _ring()
        blob = await _sealed()
        call = _call(ring, path, blob)

        task = asyncio.create_task(call)
        await asyncio.sleep(_DELAY / 2)
        ring.revoke()  # the first fill is dropped when it returns, at 1.0
        await asyncio.sleep(_DELAY)
        ring.revoke()  # at 1.5, inside the second fill

        with pytest.raises(CoreException) as refused:
            await task

        assert _refusal(refused) == _REVOKED
        assert ring.stats().fenced_fills == 2

    run_simulation(scenario)


def test_an_open_waiting_for_its_stripe_through_a_revoke_checks_its_key_once_more() -> None:
    async def scenario() -> None:
        directory = _Directory()
        ring = _ring(directory=directory)
        first, second = await _sealed(b"one"), await _sealed(b"two")

        holding = asyncio.create_task(ring.decrypt(first))
        waiting = asyncio.create_task(ring.decrypt(second))
        await asyncio.sleep(_DELAY / 2)  # the first is at the KMS, the second waits for the stripe
        directory.key_ref = KeyRef(key_id="other")
        ring.revoke()

        for task in (holding, waiting):
            with pytest.raises(CoreException) as refused:
                await task

            assert refused.value.code == "core.crypto.key_id_unauthorized"

        assert ring.stats().data_keys_unwrapped == 1  # only the call already at the KMS

    run_simulation(scenario)


def test_a_second_revoke_during_the_second_key_check_is_key_revoked() -> None:
    async def scenario() -> None:
        ring = _ring(directory=_Directory(delay=_DELAY))
        blob = await _sealed()

        opening = asyncio.create_task(ring.decrypt(blob))
        await asyncio.sleep(_DELAY * 1.5)
        ring.revoke()  # at 1.5, inside the first unwrap
        await asyncio.sleep(_DELAY)
        ring.revoke()  # at 2.5, inside the second key check

        with pytest.raises(CoreException) as refused:
            await opening

        assert _refusal(refused) == _REVOKED
        assert ring.stats().data_keys_unwrapped == 1

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["decrypt", "decrypt_unscoped", "encrypt"])
def test_a_kms_call_that_fails_across_a_revoke_resolves_once_more(path: str) -> None:
    async def scenario() -> None:
        ring = _ring(_DroppingKms())
        blob = await _sealed()

        task = asyncio.create_task(_call(ring, path, blob))
        await asyncio.sleep(_DELAY / 2)
        ring.revoke()  # the call then fails, at 1.0

        assert await task  # the second call meets the backend as it now is
        assert ring.stats().fenced_fills == 1

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["decrypt", "encrypt"])
def test_a_kms_call_that_fails_with_no_revoke_raises_its_error(path: str) -> None:
    async def scenario() -> None:
        ring = _ring(_DroppingKms())

        with pytest.raises(RuntimeError, match="connection dropped"):
            await _call(ring, path, await _sealed())

    run_simulation(scenario)


# ....................... #
# cancellation


def test_a_cancelled_fill_publishes_nothing_and_frees_its_stripe() -> None:
    async def scenario() -> None:
        ring = _ring()
        blob = await _sealed()

        opening = asyncio.create_task(ring.decrypt(blob))
        await asyncio.sleep(_DELAY / 2)
        opening.cancel()

        with pytest.raises(asyncio.CancelledError):
            await opening

        assert not ring._lock_for("cmk").locked()  # pyright: ignore[reportPrivateUsage]

        assert await ring.decrypt(blob) == b"value"
        assert ring.stats().data_keys_unwrapped == 1  # the cancelled fill cached nothing

    run_simulation(scenario)


def test_a_waiter_outlives_the_cancellation_of_the_fill_it_waited_on() -> None:
    async def scenario() -> None:
        ring = _ring()
        blob = await _sealed()

        first = asyncio.create_task(ring.decrypt(blob))
        second = asyncio.create_task(ring.decrypt(blob))
        await asyncio.sleep(_DELAY / 2)  # first holds the stripe; second waits on it
        first.cancel()

        assert await second == b"value"

    run_simulation(scenario)


# ....................... #
# clocks


def test_ttls_run_on_the_virtual_monotonic_clock() -> None:
    async def scenario() -> None:
        ring = _ring(dek_ttl_seconds=10.0)
        blob = await ring.encrypt(b"value", tenant=None)

        await asyncio.sleep(5)
        await ring.encrypt(b"again", tenant=None)
        assert ring.stats().data_keys_generated == 1

        await asyncio.sleep(6)
        await ring.encrypt(b"third", tenant=None)
        assert ring.stats().data_keys_generated == 2
        assert ring.stats().budget_rotations == 1  # retired by its TTL

        assert await ring.decrypt(blob) == b"value"
        assert ring.stats().data_keys_unwrapped == 1  # the seeded entry expired too

    run_simulation(scenario)


def test_a_scope_seeded_from_a_cached_key_loses_the_entry_when_the_key_expires() -> None:
    async def scenario() -> None:
        ring = _ring(dek_ttl_seconds=10)
        tenant_a, tenant_b = TenantIdentity(tenant_id=uuid4()), TenantIdentity(tenant_id=uuid4())

        await ring.encrypt(b"a", tenant=tenant_a)  # the key arrives at 1 and expires at 11
        await asyncio.sleep(5)
        blob = await ring.encrypt(b"b", tenant=tenant_b)  # at 6, a cached hit
        assert ring.decrypt_sync(blob, tenant=tenant_b) == b"b"

        await asyncio.sleep(6)  # 12: past the key's expiry, not past 6 + 10

        with pytest.raises(CoreException) as cold:
            ring.decrypt_sync(blob, tenant=tenant_b)

        assert cold.value.code == "core.crypto.cipher_not_warm"

    run_simulation(scenario)


def test_a_tenant_to_key_resolution_expires_with_the_decrypt_ttl() -> None:
    async def scenario(ttl: float | None) -> int:
        directory = _Directory()
        ring = _ring(directory=directory, dek_ttl_seconds=ttl)
        blob = await _sealed()

        await ring.decrypt(blob)
        await asyncio.sleep(5)
        await ring.decrypt(blob)
        assert directory.reads == 1

        await asyncio.sleep(6)
        await ring.decrypt(blob)

        return directory.reads

    assert run_simulation(lambda: scenario(10.0)) == 2
    assert run_simulation(lambda: scenario(None)) == 1


@attrs.define(slots=True)
class _RollingBackClock:
    """Wall time steps back an hour while the monotonic reading moves on."""

    t: float = 0.0

    def now(self) -> datetime:
        return datetime(2030, 1, 1, tzinfo=UTC) - timedelta(hours=self.t)

    def uuid(self):  # type: ignore[no-untyped-def]
        return uuid4()

    def monotonic(self) -> float:
        return self.t


async def test_a_wall_clock_rollback_does_not_extend_a_ttl() -> None:
    clock = _RollingBackClock()

    with bind_time_source(clock):
        ring = _ring(LocalKeyManagement(dict(_MASTER)), dek_ttl_seconds=10.0)
        await ring.encrypt(b"value", tenant=None)

        clock.t = 11.0
        await ring.encrypt(b"again", tenant=None)

    assert ring.stats().data_keys_generated == 2


# ....................... #
# in-flight work: purge lets it finish, revoke stops it


async def _chunked(ring: Keyring) -> list[bytes]:
    pieces = [piece async for piece in ring.encrypt_stream(_source(b"x" * 12), tenant=None, chunk_size=4)]
    assert len(pieces) == 4  # the header, then three chunks

    return pieces


@pytest.mark.parametrize("stop", ["purge", "revoke"])
async def test_an_encrypt_stream_in_flight(stop: str) -> None:
    ring = _ring(LocalKeyManagement(dict(_MASTER)))
    stream = ring.encrypt_stream(_source(b"x" * 12), tenant=None, chunk_size=4)
    header = await anext(stream)
    first = await anext(stream)
    getattr(ring, stop)()

    if stop == "purge":
        rest = [piece async for piece in stream]
        opened = ring.decrypt_stream(_source(header, first, *rest))
        assert b"".join([p async for p in opened]) == b"x" * 12
        return

    with pytest.raises(CoreException) as refused:
        await anext(stream)

    assert _refusal(refused) == _REVOKED



@pytest.mark.parametrize("stop", ["purge", "revoke"])
async def test_a_decrypt_stream_in_flight(stop: str) -> None:
    ring = _ring(LocalKeyManagement(dict(_MASTER)))
    pieces = await _chunked(ring)
    stream = ring.decrypt_stream(_source(*pieces))
    assert await anext(stream) == b"xxxx"
    getattr(ring, stop)()

    if stop == "purge":
        assert b"".join([p async for p in stream]) == b"x" * 8
        return

    with pytest.raises(CoreException) as refused:
        await anext(stream)

    assert _refusal(refused) == _REVOKED



@pytest.mark.parametrize("stop", ["purge", "revoke"])
async def test_a_random_access_opener_in_flight(stop: str) -> None:
    ring = _ring(LocalKeyManagement(dict(_MASTER)))
    whole = b"".join(await _chunked(ring))
    reader = ChunkedStreamReader(max_chunk_size=ring.max_chunk_size)
    reader.feed(whole)
    assert reader.take_header() is not None
    frames = list(reader.take_frames())

    opener = await ring.open_chunked_stream(whole)
    assert opener.open_frame(0, frames[0]) == b"xxxx"
    getattr(ring, stop)()

    if stop == "purge":
        assert opener.open_frame(1, frames[1]) == b"xxxx"
        return

    with pytest.raises(CoreException) as refused:
        opener.open_frame(1, frames[1])

    assert _refusal(refused) == _REVOKED



@pytest.mark.parametrize("stop", ["purge", "revoke"])
async def test_a_decrypt_snapshot_in_flight(stop: str) -> None:
    ring = _ring(LocalKeyManagement(dict(_MASTER)))
    blobs = [await ring.encrypt(b"v%d" % i, tenant=None) for i in range(2)]
    envelopes = [unpack_envelope(blob) for blob in blobs]
    await ring.ensure_unwrapped(envelopes)
    frozen = ring.freeze_decryptor(envelopes)

    assert frozen.decrypt_sync(blobs[0]) == b"v0"
    getattr(ring, stop)()

    if stop == "purge":
        assert frozen.decrypt_sync(blobs[1]) == b"v1"
        return

    with pytest.raises(CoreException) as refused:
        frozen.decrypt_sync(blobs[1])

    assert _refusal(refused) == _REVOKED


async def test_a_snapshot_whose_envelopes_are_read_through_a_revoke_opens_nothing() -> None:
    ring = _ring(LocalKeyManagement(dict(_MASTER)))
    blobs = [await ring.encrypt(b"v%d" % i, tenant=None) for i in range(2)]
    envelopes = [unpack_envelope(blob) for blob in blobs]
    await ring.ensure_unwrapped(envelopes)

    def _lazy() -> Iterator[EncryptedEnvelope]:
        yield envelopes[0]
        ring.revoke()  # after the first key is copied, before the iterable ends
        yield envelopes[1]

    frozen = ring.freeze_decryptor(_lazy())

    with pytest.raises(CoreException) as refused:
        frozen.decrypt_sync(blobs[0])

    assert _refusal(refused) == _REVOKED



def test_a_revoke_while_a_stream_awaits_its_key_refuses_once_the_call_returns() -> None:
    async def scenario() -> None:
        writer = _ring(LocalKeyManagement(dict(_MASTER)))
        pieces = await _chunked(writer)
        whole = b"".join(pieces)
        ring = _ring()

        async def _sealing() -> bytes:
            return await anext(ring.encrypt_stream(_source(b"x"), tenant=None))

        async def _opening() -> bytes:
            return await anext(ring.decrypt_stream(_source(*pieces)))

        for call in (_sealing(), _opening(), ring.open_chunked_stream(whole)):
            task = asyncio.create_task(call)
            await asyncio.sleep(_DELAY / 2)
            ring.revoke()

            with pytest.raises(CoreException) as refused:
                await task  # nothing returned: no header, no chunk, no opener

            assert _refusal(refused) == _REVOKED

    run_simulation(scenario)


def test_a_stream_whose_kms_call_fails_across_a_revoke_is_key_revoked() -> None:
    async def scenario() -> None:
        writer = _ring(LocalKeyManagement(dict(_MASTER)))
        pieces = await _chunked(writer)
        whole = b"".join(pieces)
        ring = _ring(_DroppingKms(drops=3))

        async def _sealing() -> bytes:
            return await anext(ring.encrypt_stream(_source(b"x"), tenant=None))

        async def _opening() -> bytes:
            return await anext(ring.decrypt_stream(_source(*pieces)))

        for call in (_sealing(), _opening(), ring.open_chunked_stream(whole)):
            task = asyncio.create_task(call)
            await asyncio.sleep(_DELAY / 2)
            ring.revoke()  # the call then fails

            with pytest.raises(CoreException) as refused:
                await task

            assert _refusal(refused) == _REVOKED

    run_simulation(scenario)


# ....................... #
# concurrent rotation


def test_a_repoint_during_concurrent_fills_seals_nothing_under_the_old_version() -> None:
    async def scenario() -> None:
        directory = _Directory(key_ref=KeyRef(key_id="cmk", version="v1"))
        ring = _ring(directory=directory)

        before = asyncio.create_task(ring.encrypt(b"a", tenant=None))
        await asyncio.sleep(_DELAY / 2)
        directory.key_ref = KeyRef(key_id="cmk", version="v2")
        after = asyncio.create_task(ring.encrypt(b"b", tenant=None))

        sealed = await asyncio.gather(before, after)
        assert [unpack_envelope(blob).key_version for blob in sealed] == ["v1", "v2"]

        later = [await ring.encrypt(b"c", tenant=None), ring.encrypt_sync(b"d", tenant=None)]
        assert [unpack_envelope(blob).key_version for blob in later] == ["v2", "v2"]
        assert ring.stats().data_keys_generated == 2

    run_simulation(scenario)


def test_a_slow_key_lookup_from_before_a_repoint_does_not_replace_a_later_one() -> None:
    async def scenario() -> None:
        directory = _Directory(key_ref=KeyRef(key_id="cmk", version="v1"), delay=2 * _DELAY)
        ring = _ring(directory=directory)

        slow = asyncio.create_task(ring.encrypt(b"a", tenant=None))  # reads v1, answers at 2
        await asyncio.sleep(_DELAY / 2)
        directory.key_ref, directory.delay = KeyRef(key_id="cmk", version="v2"), 0.0
        fast = asyncio.create_task(ring.encrypt(b"b", tenant=None))  # reads v2 at once

        sealed = await asyncio.gather(slow, fast)
        assert [unpack_envelope(blob).key_version for blob in sealed] == ["v1", "v2"]
        assert unpack_envelope(ring.encrypt_sync(b"c", tenant=None)).key_version == "v2"

    run_simulation(scenario)


def test_a_slow_key_lookup_does_not_replace_a_later_one_that_was_evicted() -> None:
    async def scenario() -> None:
        directory = _Directory(key_ref=KeyRef(key_id="cmk", version="v1"), delay=2 * _DELAY)
        ring = _ring(directory=directory, enc_cache_max=1)

        slow = asyncio.create_task(ring.encrypt(b"a", tenant=None))  # reads v1, answers at 2
        await asyncio.sleep(_DELAY / 2)
        directory.key_ref, directory.delay = KeyRef(key_id="cmk", version="v2"), 0.0
        await ring.encrypt(b"b", tenant=None)  # reads v2 at once
        await ring.encrypt(b"c", tenant=TenantIdentity(tenant_id=uuid4()))  # evicts that answer

        assert unpack_envelope(await slow).key_version == "v1"

        # The slow answer is older than the evicted one: a sync seal never takes it.
        try:
            blob = ring.encrypt_sync(b"d", tenant=None)

        except CoreException as error:
            assert error.code == "core.crypto.cipher_not_warm"

        else:
            assert unpack_envelope(blob).key_version == "v2"

    run_simulation(scenario)


def test_a_slow_key_lookup_does_not_replace_a_later_one_that_expired() -> None:
    async def scenario() -> None:
        directory = _Directory(key_ref=KeyRef(key_id="cmk", version="v1"), delay=5 * _DELAY)
        ring = _ring(directory=directory, dek_ttl_seconds=3 * _DELAY)

        slow = asyncio.create_task(ring.encrypt(b"a", tenant=None))  # reads v1, answers at 5
        await asyncio.sleep(_DELAY / 2)
        directory.key_ref, directory.delay = KeyRef(key_id="cmk", version="v2"), 0.0
        await ring.encrypt(b"b", tenant=None)  # reads v2 at 0.5, fresh until 3.5
        await asyncio.sleep(2.5 * _DELAY)

        with pytest.raises(CoreException):
            ring.encrypt_sync(b"c", tenant=None)  # at 4, finds the v2 answer expired and drops it

        assert unpack_envelope(await slow).key_version == "v1"

        with pytest.raises(CoreException) as cold:
            ring.encrypt_sync(b"d", tenant=None)

        assert cold.value.code == "core.crypto.cipher_not_warm"

    run_simulation(scenario)


# ....................... #
# use budgets


async def test_warming_spends_no_use_and_each_retired_key_counts_one_rotation() -> None:
    ring = _ring(LocalKeyManagement(dict(_MASTER)), max_dek_messages=2)

    await ring.warm(None)
    await ring.warm(None)
    sealed = [await ring.encrypt(b"a", tenant=None), ring.encrypt_sync(b"b", tenant=None)]

    assert len({unpack_envelope(blob).wrapped_dek for blob in sealed}) == 1
    assert ring.stats().budget_rotations == 0

    await ring.encrypt(b"c", tenant=None)  # async path retires the spent key
    stats = ring.stats()
    assert (stats.data_keys_generated, stats.budget_rotations) == (2, 1)

    await ring.encrypt(b"d", tenant=None)
    ring.encrypt_sync(b"e", tenant=None)  # the sync path retires the spent key too
    stats = ring.stats()
    assert (stats.data_keys_generated, stats.budget_rotations) == (3, 2)
