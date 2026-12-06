"""Keyring data-key budgets: encrypt and decrypt bounded apart, and the aliases that set them.

Timed scenarios run on the simulation loop, so a TTL is virtual time. The key backend is the
local one, which answers without awaiting, so a key's fill time is the moment of the call.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import attrs
import pytest

from forze.application.contracts.crypto import (
    AesGcmAead,
    DataKeyBudget,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.integrations.crypto import Keyring
from forze.base.crypto import unpack_envelope
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import bind_time_source
from forze_dst.runtime import run_simulation
from forze_kms.local import LocalKeyManagement

# ----------------------- #

_MASTER = {"cmk": b"\x07" * 32}


def _ring(directory: Any = None, kms: Any = None, **kw: Any) -> Keyring:
    return Keyring(
        kms=kms if kms is not None else LocalKeyManagement(dict(_MASTER)),
        aead=AesGcmAead(),
        directory=directory if directory is not None else StaticKeyDirectory(KeyRef(key_id="cmk")),
        **kw,
    )


def _budget(**kw: Any) -> DataKeyBudget:
    return DataKeyBudget(
        **{k: timedelta(seconds=v) if k.endswith("_ttl") and v is not None else v for k, v in kw.items()}
    )


def _cold(call: Any) -> bool:
    try:
        call()

    except CoreException as error:
        assert error.code == "core.crypto.cipher_not_warm"
        return True

    return False


async def _seal(
    ring: Keyring, path: str, plaintext: bytes, tenant: TenantIdentity | None = None
) -> bytes:
    if path == "sync":  # the local backend and a static directory fill inline
        return ring.encrypt_sync(plaintext, tenant=tenant)

    return await ring.encrypt(plaintext, tenant=tenant)


@attrs.define(slots=True)
class _Directory:
    """A directory counting its reads."""

    reads: int = 0

    async def resolve(self, tenant: TenantIdentity | None) -> KeyRef:
        _ = tenant
        self.reads += 1
        return KeyRef(key_id="cmk")


# ....................... #
# encrypt and decrypt TTLs apart


@pytest.mark.parametrize("path", ["async", "sync"])
def test_a_short_decrypt_ttl_drops_opened_keys_while_the_active_key_seals_on(path: str) -> None:
    async def scenario() -> None:
        ring = _ring(budget=_budget(decrypt_ttl=10))
        blob = await _seal(ring, path, b"value")

        await asyncio.sleep(11)
        assert _cold(lambda: ring.decrypt_sync(blob))  # its read-back copy expired at 10

        again = await _seal(ring, path, b"again")
        assert ring.stats().data_keys_generated == 1  # no encrypt TTL: the key seals on
        assert ring.decrypt_sync(again) == b"again"  # a late write reads back all the same

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["async", "sync"])
def test_a_short_encrypt_ttl_retires_the_active_key_while_its_writes_still_read_back(
    path: str,
) -> None:
    async def scenario() -> None:
        ring = _ring(budget=_budget(encrypt_ttl=10, decrypt_ttl=100))
        blob = await _seal(ring, path, b"value")

        await asyncio.sleep(11)
        await _seal(ring, path, b"again")
        stats = ring.stats()
        assert (stats.data_keys_generated, stats.budget_rotations) == (2, 1)
        assert ring.decrypt_sync(blob) == b"value"  # the retired key reads back until 100

        await asyncio.sleep(90)  # 101
        assert _cold(lambda: ring.decrypt_sync(blob))

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["async", "sync"])
def test_each_scope_reads_its_write_back_for_the_decrypt_ttl_from_its_seal(path: str) -> None:
    async def scenario() -> None:
        ring = _ring(budget=_budget(encrypt_ttl=100, decrypt_ttl=10))
        tenant_a, tenant_b = TenantIdentity(tenant_id=uuid4()), TenantIdentity(tenant_id=uuid4())

        first = await _seal(ring, path, b"a", tenant_a)  # filled at 0
        await ring.warm(tenant_b)  # a sync seal shares a key only under a known lookup
        await asyncio.sleep(6)
        late = await _seal(ring, path, b"b", tenant_b)  # a hit at 6
        assert ring.stats().data_keys_generated == 1

        await asyncio.sleep(5)  # 11: past 0 + 10, not past 6 + 10
        assert _cold(lambda: ring.decrypt_sync(first, tenant=tenant_a))
        assert ring.decrypt_sync(late, tenant=tenant_b) == b"b"

        await asyncio.sleep(6)  # 17
        assert _cold(lambda: ring.decrypt_sync(late, tenant=tenant_b))
        assert ring.stats().data_keys_generated == 1  # the key still seals

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["async", "sync"])
def test_a_later_seal_in_the_same_scope_reads_back_for_the_decrypt_ttl_from_it(path: str) -> None:
    async def scenario() -> None:
        ring = _ring(budget=_budget(encrypt_ttl=100, decrypt_ttl=10))
        tenant = TenantIdentity(tenant_id=uuid4())

        await _seal(ring, path, b"a", tenant)  # filled at 0
        await asyncio.sleep(9)
        late = await _seal(ring, path, b"b", tenant)  # a hit at 9

        await asyncio.sleep(2)  # 11: past 0 + 10, not past 9 + 10
        assert ring.decrypt_sync(late, tenant=tenant) == b"b"

        await asyncio.sleep(9)  # 20
        assert _cold(lambda: ring.decrypt_sync(late, tenant=tenant))

    run_simulation(scenario)


async def test_a_seal_keeps_a_copy_cached_before_any_ttl_was_set() -> None:
    ring = _ring()
    blob = await ring.encrypt(b"a", tenant=None)  # its copy never expires

    ring.dek_ttl_seconds = 30.0
    await ring.encrypt(b"b", tenant=None)  # the same key, whose copy would now end at 30
    assert ring.decrypt_sync(blob) == b"a"


@pytest.mark.parametrize("path", ["async", "sync"])
def test_a_warm_seals_nothing_and_extends_no_read_back_copy(path: str) -> None:
    async def scenario() -> None:
        ring = _ring(budget=_budget(decrypt_ttl=10))
        blob = await _seal(ring, path, b"a")  # its copy ends at 10

        await asyncio.sleep(9)
        await ring.warm(None)

        await asyncio.sleep(6)  # 15
        assert _cold(lambda: ring.decrypt_sync(blob))

        later = await _seal(ring, path, b"b")  # a seal after the warm reads back on its own
        assert ring.decrypt_sync(later) == b"b"

    run_simulation(scenario)


def test_a_warm_that_readies_a_spare_extends_no_read_back_copy() -> None:
    async def scenario() -> None:
        kms = _AsyncOnlyKms()
        ring = _ring(kms=kms, budget=_budget(decrypt_ttl=10, encrypt_max_bytes=100))
        await ring.warm(None)
        blob = ring.encrypt_sync(b"a", tenant=None)  # its copy ends at 10

        await asyncio.sleep(9)
        await ring.warm(None)  # readies the spare
        assert kms.generated == 2

        await asyncio.sleep(6)  # 15
        assert _cold(lambda: ring.decrypt_sync(blob))

    run_simulation(scenario)


def test_a_seal_keeps_the_longer_lived_copy_an_unwrap_left() -> None:
    async def scenario() -> None:
        ring = _ring(budget=_budget(encrypt_ttl=20, decrypt_ttl=10))
        blob = await ring.encrypt(b"a", tenant=None)  # filled at 0: no read-back past 20

        await asyncio.sleep(11)
        assert await ring.decrypt(blob) == b"a"  # its copy expired at 10: unwrapped, kept to 21
        await ring.encrypt(b"b", tenant=None)  # a hit at 11, whose copy would end at 20

        await asyncio.sleep(9.5)  # 20.5
        assert ring.decrypt_sync(blob) == b"a"
        assert ring.stats().data_keys_unwrapped == 1

    run_simulation(scenario)


@pytest.mark.parametrize("path", ["async", "sync"])
def test_no_read_back_copy_outlives_the_longer_ttl_from_the_fill(path: str) -> None:
    async def scenario() -> None:
        ring = _ring(budget=_budget(encrypt_ttl=10, decrypt_ttl=5))
        tenant_a, tenant_b = TenantIdentity(tenant_id=uuid4()), TenantIdentity(tenant_id=uuid4())

        await _seal(ring, path, b"a", tenant_a)  # filled at 0: no copy lives past 10
        await ring.warm(tenant_b)  # b's lookup lapses at 5, and its sync seal takes the key
        await asyncio.sleep(8)
        late = await _seal(ring, path, b"b", tenant_b)  # 8 + 5 would be 13
        assert ring.stats().data_keys_generated == 1

        await asyncio.sleep(1)  # 9
        assert ring.decrypt_sync(late, tenant=tenant_b) == b"b"

        await asyncio.sleep(2)  # 11
        assert _cold(lambda: ring.decrypt_sync(late, tenant=tenant_b))

    run_simulation(scenario)


@pytest.mark.parametrize(
    ("budget", "reads", "unwraps"),
    [({"encrypt_ttl": 10}, 1, 1), ({"decrypt_ttl": 10}, 2, 2)],
    ids=["encrypt-ttl", "decrypt-ttl"],
)
def test_an_opened_key_and_a_resolved_key_expire_with_the_decrypt_ttl_alone(
    budget: dict[str, Any], reads: int, unwraps: int
) -> None:
    async def scenario() -> tuple[int, int]:
        directory = _Directory()
        ring = _ring(directory=directory, budget=_budget(**budget))
        blob = await _ring().encrypt(b"value", tenant=None)

        await ring.decrypt(blob)
        await asyncio.sleep(11)
        await ring.decrypt(blob)

        return directory.reads, ring.stats().data_keys_unwrapped

    assert run_simulation(scenario) == (reads, unwraps)


# ....................... #
# the budget and its aliases


def test_a_keyring_with_no_budget_keeps_today_s_bounds() -> None:
    ring = _ring()

    assert ring.budget == DataKeyBudget()
    assert (ring.max_dek_messages, ring.dek_ttl_seconds) == (1 << 20, None)


def test_the_aliases_read_back_from_the_budget() -> None:
    given = _budget(encrypt_max_uses=7, encrypt_ttl=10, decrypt_ttl=30)
    ring = _ring(budget=given)

    assert ring.budget is given
    assert ring.max_dek_messages == 7
    assert ring.dek_ttl_seconds == 30.0  # the longer of the two: how long a key stays live
    assert _ring(budget=_budget(encrypt_ttl=10)).dek_ttl_seconds is None  # no bound on opens
    assert _ring(dek_ttl_seconds=12.5).budget == _budget(encrypt_ttl=12.5, decrypt_ttl=12.5)
    assert _ring(max_dek_messages=3).budget == _budget(encrypt_max_uses=3)


async def test_the_aliases_set_after_construction_rebuild_the_budget() -> None:
    ring = _ring()

    ring.max_dek_messages = 2
    ring.dek_ttl_seconds = 30.0
    assert ring.budget == _budget(encrypt_max_uses=2, encrypt_ttl=30, decrypt_ttl=30)
    assert (ring.max_dek_messages, ring.dek_ttl_seconds) == (2, 30.0)

    sealed = [await ring.encrypt(b"v", tenant=None) for _ in range(3)]
    assert len({unpack_envelope(blob).wrapped_dek for blob in sealed}) == 2

    ring.max_dek_messages = 3
    assert ring.budget == _budget(encrypt_max_uses=3, encrypt_ttl=30, decrypt_ttl=30)

    ring.dek_ttl_seconds = None
    assert ring.budget == _budget(encrypt_max_uses=3)


@pytest.mark.parametrize("alias", [("max_dek_messages", 5), ("dek_ttl_seconds", 5.0)], ids=["uses", "ttl"])
def test_an_alias_set_on_a_keyring_given_a_budget_is_refused(alias: tuple[str, Any]) -> None:
    given = DataKeyBudget(encrypt_max_bytes=64)
    ring = _ring(budget=given)

    with pytest.raises(CoreException) as refused:
        setattr(ring, *alias)

    assert refused.value.code == "core.crypto.budget_and_alias"
    assert ring.budget is given


@pytest.mark.parametrize("alias", [{"max_dek_messages": 5}, {"dek_ttl_seconds": 5.0}], ids=["uses", "ttl"])
def test_a_budget_and_an_alias_together_are_refused(alias: dict[str, Any]) -> None:
    with pytest.raises(CoreException) as refused:
        _ring(budget=DataKeyBudget(), **alias)

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "core.crypto.budget_and_alias"


@pytest.mark.parametrize("uses", [0, -3])
async def test_a_use_alias_under_one_seals_each_value_under_a_fresh_key(uses: int) -> None:
    ring = _ring(max_dek_messages=uses)

    await ring.warm(None)  # a key with a use left, where a bound under one left none
    sealed = [ring.encrypt_sync(b"a", tenant=None), await ring.encrypt(b"b", tenant=None)]

    assert ring.max_dek_messages == 1
    assert len({unpack_envelope(blob).wrapped_dek for blob in sealed}) == 2


# A key sealed while ``uses < max_dek_messages``: the keys six seals took before the budget.
_USE_ALIAS_KEYS = [
    (1.5, 2, 3),
    (2.0, 2, 3),
    (2.5, 3, 2),
    (float("nan"), 1, 6),  # ``uses < nan`` never held, so each key sealed once
    (float("inf"), 2**63 - 1, 1),
    (1e300, 2**63 - 1, 1),
    (0, 1, 6),
    (-3, 1, 6),
    (float("-inf"), 1, 6),
    (True, 1, 6),
]


@pytest.mark.parametrize("path", ["async", "sync"])
@pytest.mark.parametrize("how", ["init", "setter"])
@pytest.mark.parametrize(("value", "bound", "keys"), _USE_ALIAS_KEYS, ids=repr)
async def test_a_use_alias_of_any_number_keeps_the_keys_it_took(
    value: Any, bound: int, keys: int, how: str, path: str
) -> None:
    if how == "init":
        ring = _ring(max_dek_messages=value)

    else:
        ring = _ring()
        ring.max_dek_messages = value

    for _ in range(6):
        await ring.warm(None)
        await _seal(ring, path, b"a")

    assert ring.max_dek_messages == bound
    assert type(ring.max_dek_messages) is int
    assert ring.stats().data_keys_generated == keys


@pytest.mark.parametrize("seconds", [0.0, -1.0, -1e30, float("-inf")])
def test_a_ttl_alias_at_or_under_zero_expires_a_key_at_once(seconds: float) -> None:
    async def scenario() -> None:
        ring = _ring(dek_ttl_seconds=seconds)
        blob = await ring.encrypt(b"a", tenant=None)
        await ring.encrypt(b"b", tenant=None)
        await ring.decrypt(blob)
        await ring.decrypt(blob)

        stats = ring.stats()
        assert (stats.data_keys_generated, stats.data_keys_unwrapped) == (2, 2)  # no clock move

        with pytest.raises(CoreException) as purged:
            await ring.warm(None)  # each key it fills has expired by its check

        assert purged.value.code == "core.crypto.cache_purged"
        assert ring.budget.encrypt_ttl == ring.budget.decrypt_ttl == timedelta(0)

    run_simulation(scenario)


def test_only_the_alias_builds_a_zero_ttl() -> None:
    _ring(dek_ttl_seconds=0.0)

    with pytest.raises(CoreException) as refused:
        DataKeyBudget(encrypt_ttl=timedelta(0))

    assert refused.value.code == "core.crypto.bad_data_key_budget"


def test_a_positive_ttl_alias_under_a_microsecond_keeps_a_key_until_the_clock_moves() -> None:
    async def scenario() -> None:
        ring = _ring(dek_ttl_seconds=1e-7)
        await ring.encrypt(b"a", tenant=None)
        await ring.encrypt(b"b", tenant=None)
        assert ring.stats().data_keys_generated == 1
        assert ring.budget.encrypt_ttl == timedelta.resolution

        await asyncio.sleep(0.001)
        await ring.encrypt(b"c", tenant=None)
        assert ring.stats().data_keys_generated == 2

    run_simulation(scenario)


@attrs.define(slots=True)
class _Clock:
    """A monotonic reading the test sets by hand."""

    t: float = 0.0

    def now(self) -> datetime:
        return datetime(2030, 1, 1, tzinfo=UTC)

    def uuid(self):  # type: ignore[no-untyped-def]
        return uuid4()

    def monotonic(self) -> float:
        return self.t


@pytest.mark.parametrize("seconds", [float("nan"), float("inf"), 1e20])
async def test_a_ttl_alias_past_any_deadline_never_expires_a_key(seconds: float) -> None:
    clock = _Clock()

    with bind_time_source(clock):
        ring = _ring(dek_ttl_seconds=seconds)
        await ring.encrypt(b"a", tenant=None)

        clock.t = 1e18
        await ring.encrypt(b"b", tenant=None)

    assert ring.stats().data_keys_generated == 1
    assert ring.budget == DataKeyBudget()


# ....................... #
# the byte bound




@pytest.mark.parametrize("path", ["async", "sync"])
async def test_a_seal_that_would_pass_the_byte_bound_takes_a_fresh_key(path: str) -> None:
    ring = _ring(budget=DataKeyBudget(encrypt_max_bytes=10))
    sizes = [4, 6, 1, 9, 4]
    sealed = [await _seal(ring, path, b"x" * size) for size in sizes]

    per_key: dict[bytes, int] = {}

    for size, blob in zip(sizes, sealed, strict=True):
        wrapped = unpack_envelope(blob).wrapped_dek
        per_key[wrapped] = per_key.get(wrapped, 0) + size

    assert list(per_key.values()) == [10, 10, 4]  # exactly at the bound fits; past it does not
    stats = ring.stats()
    assert (stats.data_keys_generated, stats.budget_rotations) == (3, 2)


@pytest.mark.parametrize("path", ["async", "sync"])
async def test_a_value_longer_than_the_byte_bound_is_refused_before_any_kms_call(path: str) -> None:
    ring = _ring(budget=DataKeyBudget(encrypt_max_bytes=10))

    with pytest.raises(CoreException) as refused:
        await _seal(ring, path, b"x" * 11)

    assert refused.value.kind is ExceptionKind.VALIDATION
    assert refused.value.code == "core.crypto.value_over_budget"
    assert ring.stats().data_keys_generated == 0


@attrs.define(slots=True)
class _AsyncOnlyKms:
    """The local key backend behind its async port only, as a real KMS is: a sync seal
    cannot generate a key, and only a warm can."""

    inner: LocalKeyManagement = attrs.field(factory=lambda: LocalKeyManagement(dict(_MASTER)))
    generated: int = 0

    async def generate_data_key(self, key_ref: KeyRef) -> Any:
        self.generated += 1
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)


async def test_a_warm_readies_the_next_key_so_no_sync_seal_within_the_byte_bound_fails() -> None:
    kms = _AsyncOnlyKms()
    ring = _ring(kms=kms, budget=DataKeyBudget(encrypt_max_bytes=10))
    sizes = [10, 1, 9, 3, 8, 10, 2]
    sealed: list[bytes] = []
    generated: list[int] = []

    for size in sizes:
        await ring.warm(None)
        generated.append(kms.generated)
        sealed.append(ring.encrypt_sync(b"x" * size, tenant=None))

    per_key: dict[bytes, int] = {}

    for size, blob in zip(sizes, sealed, strict=True):
        wrapped = unpack_envelope(blob).wrapped_dek
        per_key[wrapped] = per_key.get(wrapped, 0) + size

    assert list(per_key.values()) == [10, 10, 3, 8, 10, 2]  # none past the bound
    assert ring.stats().budget_rotations == 5
    assert generated == [1, 2, 3, 3, 4, 5, 6]  # a fresh key needs no spare; a spent one one
    assert [ring.decrypt_sync(blob) for blob in sealed] == [b"x" * size for size in sizes]


def test_a_spare_past_its_encrypt_ttl_is_not_taken() -> None:
    async def scenario() -> None:
        kms = _AsyncOnlyKms()
        ring = _ring(kms=kms, budget=_budget(encrypt_max_bytes=10, encrypt_ttl=10))

        await ring.warm(None)  # the key, filled at 0
        ring.encrypt_sync(b"x" * 5, tenant=None)
        await asyncio.sleep(1)
        await ring.warm(None)  # its spare, filled at 1
        assert kms.generated == 2

        await asyncio.sleep(11)  # 12: past both
        assert _cold(lambda: ring.encrypt_sync(b"x", tenant=None))

        await ring.warm(None)
        ring.encrypt_sync(b"x", tenant=None)
        assert kms.generated == 3

    run_simulation(scenario)


@attrs.define(slots=True)
class _GatedDirectory:
    """Answers each call in turn from *answers*, holding the calls *gates* names until set."""

    answers: list[KeyRef]
    gates: dict[int, asyncio.Event]
    calls: int = 0

    async def resolve(self, tenant: TenantIdentity | None) -> KeyRef:
        _ = tenant
        call = self.calls
        self.calls += 1

        if call in self.gates:
            await self.gates[call].wait()

        return self.answers[min(call, len(self.answers) - 1)]


async def test_a_warm_readies_the_key_its_scope_names_when_a_later_lookup_answered_first() -> None:
    gate = asyncio.Event()
    named, stale = KeyRef(key_id="y"), KeyRef(key_id="x")
    directory = _GatedDirectory([named, stale, named, named], {1: gate})
    kms = _AsyncOnlyKms(inner=LocalKeyManagement({"x": b"\x01" * 32, "y": b"\x02" * 32}))
    ring = _ring(directory=directory, kms=kms, budget=DataKeyBudget(encrypt_max_bytes=10))
    tenant = TenantIdentity(tenant_id=uuid4())

    await ring.encrypt(b"x" * 5, tenant=tenant)
    warming = asyncio.create_task(ring.warm(tenant))  # its lookup will answer the stale key
    await asyncio.sleep(0)
    await ring.encrypt(b"y", tenant=tenant)  # a later lookup, answering first: 6 bytes sealed
    gate.set()
    await warming

    ring.encrypt_sync(b"z" * 5, tenant=tenant)  # 11 bytes would pass the bound: the spare seals


async def test_a_warm_with_no_byte_bound_readies_no_second_key() -> None:
    kms = _AsyncOnlyKms()
    ring = _ring(kms=kms)

    for _ in range(5):
        await ring.warm(None)
        ring.encrypt_sync(b"x", tenant=None)

    assert kms.generated == 1


async def test_a_warm_readies_no_second_key_where_a_sync_seal_generates_its_own() -> None:
    ring = _ring(budget=DataKeyBudget(encrypt_max_bytes=10))

    for size in (6, 1, 1):
        await ring.warm(None)
        ring.encrypt_sync(b"x" * size, tenant=None)

    assert ring.stats().data_keys_generated == 1  # the local backend fills inline when due


async def test_a_value_longer_than_the_byte_bound_reads_no_key() -> None:
    directory = _Directory()
    ring = _ring(directory=directory, budget=DataKeyBudget(encrypt_max_bytes=10))

    with pytest.raises(CoreException):
        await ring.encrypt(b"x" * 11, tenant=None)

    assert directory.reads == 0


# ....................... #
# the chunk bound on a stream


async def _stream(ring: Keyring, size: int) -> list[bytes]:
    async def source() -> Any:
        yield b"x" * size

    pieces: list[bytes] = []

    async for piece in ring.encrypt_stream(source(), tenant=None, chunk_size=4):
        pieces.append(piece)

    return pieces


async def test_each_stream_seals_up_to_its_chunk_bound() -> None:
    ring = _ring(budget=DataKeyBudget(stream_max_chunks=3))

    assert len(await _stream(ring, 12)) == 4  # the header, then three chunks
    assert len(await _stream(ring, 12)) == 4  # a stream's chunks count against its own key


async def test_a_stream_is_refused_at_the_chunk_past_its_bound() -> None:
    ring = _ring(budget=DataKeyBudget(stream_max_chunks=3))
    pieces: list[bytes] = []

    async def source() -> Any:
        yield b"x" * 13

    with pytest.raises(CoreException) as refused:
        async for piece in ring.encrypt_stream(source(), tenant=None, chunk_size=4):
            pieces.append(piece)

    assert refused.value.kind is ExceptionKind.VALIDATION
    assert refused.value.code == "core.crypto.value_over_budget"
    assert len(pieces) == 4  # the header and three chunks went out before the fourth


def test_a_sync_seal_whose_lookup_expired_with_its_key_counts_the_key_it_retires() -> None:
    async def scenario() -> None:
        ring = _ring(dek_ttl_seconds=10)  # the lookup and the key expire together
        ring.encrypt_sync(b"a", tenant=None)

        await asyncio.sleep(11)
        ring.encrypt_sync(b"b", tenant=None)
        stats = ring.stats()
        assert (stats.data_keys_generated, stats.budget_rotations) == (2, 1)

    run_simulation(scenario)


def test_a_sync_seal_whose_lookup_was_evicted_generates_a_key_as_it_always_did() -> None:
    ring = _ring(enc_cache_max=1)  # each tenant's lookup evicts the other's
    tenant_a, tenant_b = TenantIdentity(tenant_id=uuid4()), TenantIdentity(tenant_id=uuid4())
    sealed = [ring.encrypt_sync(b"v", tenant=t) for t in (tenant_a, tenant_b) * 2 + (tenant_a,)]

    stats = ring.stats()
    assert (stats.data_keys_generated, stats.budget_rotations, stats.encrypt_cache_hits) == (5, 0, 0)
    assert len({unpack_envelope(blob).wrapped_dek for blob in sealed}) == 5


@attrs.define(slots=True)
class _RepointingDirectory:
    """Each tenant's key reference, from a mapping a test may change, answered without awaiting."""

    keys: dict[TenantIdentity, KeyRef]

    def resolve_sync(self, tenant: TenantIdentity | None) -> KeyRef:
        assert tenant is not None
        return self.keys[tenant]

    async def resolve(self, tenant: TenantIdentity | None) -> KeyRef:
        return self.resolve_sync(tenant)


def test_a_sync_seal_whose_key_was_repointed_generates_one_for_the_new_key() -> None:
    tenant_a, tenant_b = TenantIdentity(tenant_id=uuid4()), TenantIdentity(tenant_id=uuid4())
    directory = _RepointingDirectory({tenant_a: KeyRef(key_id="x"), tenant_b: KeyRef(key_id="y")})
    kms = LocalKeyManagement({"x": b"\x01" * 32, "y": b"\x02" * 32})
    ring = _ring(directory=directory, kms=kms, budget=DataKeyBudget(encrypt_max_bytes=10))

    ring.encrypt_sync(b"x" * 10, tenant=tenant_a)  # a's key is full
    by_b = ring.encrypt_sync(b"y", tenant=tenant_b)
    directory.keys[tenant_a] = KeyRef(key_id="y")
    by_a = ring.encrypt_sync(b"z" * 5, tenant=tenant_a)  # a's lookup is fresh, its key retired

    assert ring.stats().data_keys_generated == 3
    assert unpack_envelope(by_a).wrapped_dek != unpack_envelope(by_b).wrapped_dek
