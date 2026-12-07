"""Every keyring call names a scope, and a cached data key answers only to its own.

A tenant is its own scope and ``tenant=None`` is the deployment's. The decrypt cache is keyed
by scope, key id, version, suite and wrapped key, the encrypt cache by key id, version and
suite, so a hit carries the authorization of the call that filled it. The battery runs on an
async key backend and on the mock wiring's keyring, which fills synchronously.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from uuid import uuid4

import attrs
import pytest

from forze.application.contracts.crypto import (
    AesGcmAead,
    CryptoPolicy,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
    TenantTemplateKeyDirectory,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.integrations.crypto import Keyring
from forze.base.crypto import EncryptedEnvelope, pack_envelope, unpack_envelope
from forze.base.exceptions import CoreException
from forze.testing.context import context_from_modules
from forze_mock import MockDepsModule, MockKeyManagement

# ----------------------- #

_TEMPLATE = "tenant/{tenant_id}/cmk"


@attrs.define(slots=True)
class _CountingKms:
    """An async key backend (it suspends, and offers no synchronous fill) that counts calls."""

    inner: MockKeyManagement = attrs.field(factory=MockKeyManagement)
    generated: int = 0
    unwrapped: int = 0

    async def generate_data_key(self, key_ref: KeyRef):  # type: ignore[no-untyped-def]
        await asyncio.sleep(0)
        self.generated += 1
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        await asyncio.sleep(0)
        self.unwrapped += 1
        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)


@attrs.define(slots=True)
class _RepointableDirectory:
    """A directory whose key reference the test repoints, and which counts its reads."""

    key_ref: KeyRef
    reads: int = 0

    async def resolve(self, tenant: TenantIdentity | None) -> KeyRef:
        _ = tenant
        self.reads += 1
        return self.key_ref


@attrs.define(slots=True)
class _RotatingDirectory:
    """A directory naming a current and a previous key, both of which the test moves."""

    current: KeyRef
    previous: KeyRef | None = None
    swap_on_previous: bool = False
    """Swap the two keys inside the next previous-key read, between the reads of one check."""

    def resolve_sync(self, tenant: TenantIdentity | None) -> KeyRef:
        _ = tenant
        return self.current

    def resolve_previous_sync(self, tenant: TenantIdentity | None) -> KeyRef | None:
        _ = tenant

        if self.swap_on_previous and self.previous is not None:
            self.swap_on_previous = False
            self.current, self.previous = self.previous, self.current

        return self.previous

    async def resolve(self, tenant: TenantIdentity | None) -> KeyRef:
        return self.resolve_sync(tenant)

    async def resolve_previous(self, tenant: TenantIdentity | None) -> KeyRef | None:
        return self.resolve_previous_sync(tenant)


def _ring(directory=None, kms=None, **kw) -> Keyring:  # type: ignore[no-untyped-def]
    return Keyring(
        kms=kms or _CountingKms(),
        aead=AesGcmAead(),
        directory=directory or StaticKeyDirectory(KeyRef(key_id="cmk")),
        **kw,
    )


def _per_tenant(kms=None) -> Keyring:  # type: ignore[no-untyped-def]
    return _ring(TenantTemplateKeyDirectory(template=_TEMPLATE, default_key_id="default"), kms)


def _mock_ring() -> Keyring:
    keyring = context_from_modules(MockDepsModule()).deps.provide(KeyringDepKey)
    assert isinstance(keyring, Keyring)

    return keyring


def _tenant() -> TenantIdentity:
    return TenantIdentity(tenant_id=uuid4())


_SHARED_KEY_RINGS: list[Callable[[], Keyring]] = [_ring, _mock_ring]
"""Keyrings whose one key every scope may open: a static directory over an async KMS, and
the mock wiring's keyring (static directory, synchronous KMS)."""


async def _source(*pieces: bytes) -> AsyncIterator[bytes]:
    for piece in pieces:
        yield piece


async def _drain(stream: AsyncIterator[bytes]) -> bytes:
    return b"".join([piece async for piece in stream])


def _code(error: pytest.ExceptionInfo[CoreException]) -> str | None:
    return error.value.code


# ....................... #
# two scopes, one wrapped key


@pytest.mark.parametrize("make", _SHARED_KEY_RINGS)
async def test_a_second_scope_misses_and_is_authorized_on_its_own(
    make: Callable[[], Keyring],
) -> None:
    ring = make()
    tenant_a, tenant_b = _tenant(), _tenant()
    blob = await ring.encrypt(b"shared", tenant=tenant_a)

    assert await ring.decrypt(blob, tenant=tenant_a) == b"shared"
    assert ring.stats().data_keys_unwrapped == 0  # the seal seeded tenant A's scope

    assert await ring.decrypt(blob, tenant=tenant_b) == b"shared"
    assert ring.stats().data_keys_unwrapped == 1  # tenant B filled its own entry

    assert await ring.decrypt(blob, tenant=tenant_b) == b"shared"
    assert ring.stats().data_keys_unwrapped == 1


async def test_two_scopes_reading_one_key_at_once_each_fill_their_own() -> None:
    kms = _CountingKms()
    ring = _ring(kms=kms)
    writer = _ring()
    tenant_a, tenant_b = _tenant(), _tenant()
    blob = await writer.encrypt(b"shared", tenant=None)

    opened = await asyncio.gather(
        ring.decrypt(blob, tenant=tenant_a),
        ring.decrypt(blob, tenant=tenant_b),
        ring.decrypt(blob, tenant=tenant_a),
        ring.decrypt(blob, tenant=tenant_b),
    )

    assert opened == [b"shared"] * 4
    assert kms.unwrapped == 2  # one fill per scope, never one scope's for the other


@pytest.mark.parametrize("seal", ["encrypt", "warm", "encrypt_sync"])
async def test_a_second_scope_sealing_under_a_cached_key_reads_its_write_back(seal: str) -> None:
    kms = _CountingKms()
    ring = _ring(kms=kms)
    tenant_a, tenant_b = _tenant(), _tenant()
    await ring.encrypt(b"a-value", tenant=tenant_a)  # tenant A fills the one active key

    if seal == "encrypt":
        blob = await ring.encrypt(b"b-value", tenant=tenant_b)

    elif seal == "warm":
        await ring.warm(tenant_b)
        blob = ring.encrypt_sync(b"b-value", tenant=tenant_b)

    else:  # tenant B's key lookup is known from an open of a value sealed elsewhere
        await ring.decrypt(await _ring().encrypt(b"w", tenant=None), tenant=tenant_b)
        blob = ring.encrypt_sync(b"b-value", tenant=tenant_b)

    assert ring.decrypt_sync(blob, tenant=tenant_b) == b"b-value"
    assert kms.generated == 1


# ....................... #
# no cross-scope hits, on the async, sync and frozen paths


@pytest.mark.parametrize("make", _SHARED_KEY_RINGS)
async def test_a_tenant_a_entry_never_answers_a_tenant_b_sync_open(
    make: Callable[[], Keyring],
) -> None:
    ring = make()
    tenant_a, tenant_b = _tenant(), _tenant()
    blob = await ring.encrypt(b"a-value", tenant=tenant_a)
    await ring.ensure_unwrapped([unpack_envelope(blob)], tenant=tenant_a)

    assert ring.decrypt_sync(blob, tenant=tenant_a) == b"a-value"

    for scope in (tenant_b, None):
        with pytest.raises(CoreException) as refused:
            ring.decrypt_sync(blob, tenant=scope)

        assert _code(refused) == "core.crypto.cipher_not_warm"


@pytest.mark.parametrize("make", _SHARED_KEY_RINGS)
async def test_a_snapshot_frozen_under_tenant_a_never_answers_tenant_b(
    make: Callable[[], Keyring],
) -> None:
    ring = make()
    tenant_a, tenant_b = _tenant(), _tenant()
    blob = await ring.encrypt(b"a-value", tenant=tenant_a)
    envelope = unpack_envelope(blob)
    await ring.ensure_unwrapped([envelope], tenant=tenant_a)
    await ring.ensure_unwrapped([envelope], tenant=tenant_b)

    frozen = ring.freeze_decryptor([envelope], tenant=tenant_a)

    assert frozen.decrypt_sync(blob, tenant=tenant_a) == b"a-value"

    for scope in (tenant_b, None):
        with pytest.raises(CoreException) as refused:
            frozen.decrypt_sync(blob, tenant=scope)

        assert _code(refused) == "core.crypto.cipher_not_warm"


async def test_a_snapshot_reads_only_the_keys_warmed_under_its_scope() -> None:
    ring = _ring()
    writer = _ring()
    tenant_a, tenant_b = _tenant(), _tenant()
    blob = await writer.encrypt(b"value", tenant=None)
    envelope = unpack_envelope(blob)
    await ring.ensure_unwrapped([envelope], tenant=tenant_a)

    frozen = ring.freeze_decryptor([envelope], tenant=tenant_b)

    with pytest.raises(CoreException) as refused:
        frozen.decrypt_sync(blob, tenant=tenant_b)

    assert _code(refused) == "core.crypto.cipher_not_warm"


# ....................... #
# S2 — no tenant is the deployment's scope


async def test_the_deployment_scope_refuses_a_tenant_key_on_every_async_path() -> None:
    tenant = _tenant()
    writer = _per_tenant()
    blob = await writer.encrypt(b"tenant-value", tenant=tenant)
    stream = await _drain(writer.encrypt_stream(_source(b"chunk"), tenant=tenant))

    kms = _CountingKms()
    reader = _per_tenant(kms)

    refusals = [
        reader.decrypt(blob),
        reader.ensure_unwrapped([unpack_envelope(blob)]),
        _drain(reader.decrypt_stream(_source(stream))),
        reader.open_chunked_stream(stream),
    ]

    for refusal in refusals:
        with pytest.raises(CoreException) as refused:
            await refusal

        assert _code(refused) == "core.crypto.key_id_unauthorized"

    assert kms.unwrapped == 0  # refused before any KMS call
    assert await reader.decrypt(blob, tenant=tenant) == b"tenant-value"


def test_the_deployment_scope_refuses_a_tenant_key_on_the_sync_fill() -> None:
    tenant = _tenant()
    ring = _ring(TenantTemplateKeyDirectory(template=_TEMPLATE, default_key_id="default"),
                 MockKeyManagement())
    envelope = unpack_envelope(ring.encrypt_sync(b"tenant-value", tenant=tenant))

    with pytest.raises(CoreException) as refused:
        ring.ensure_unwrapped_sync([envelope])

    assert _code(refused) == "core.crypto.key_id_unauthorized"


async def test_the_deployment_scope_opens_the_default_key_and_its_previous_one() -> None:
    old = _ring(TenantTemplateKeyDirectory(template=_TEMPLATE, default_key_id="old-default"))
    legacy = await old.encrypt(b"legacy", tenant=None)

    migrating = _ring(
        TenantTemplateKeyDirectory(
            template=_TEMPLATE,
            default_key_id="default",
            previous_default_key_id="old-default",
        )
    )
    current = await migrating.encrypt(b"current", tenant=None)

    assert unpack_envelope(current).key_id == "default"
    assert await migrating.decrypt(current) == b"current"
    assert await migrating.decrypt(legacy) == b"legacy"

    closed = _ring(TenantTemplateKeyDirectory(template=_TEMPLATE, default_key_id="default"))

    with pytest.raises(CoreException) as refused:
        await closed.decrypt(legacy)

    assert _code(refused) == "core.crypto.key_id_unauthorized"


@pytest.mark.parametrize("make", _SHARED_KEY_RINGS)
async def test_the_deployment_scope_opens_a_static_key_whoever_sealed_it(
    make: Callable[[], Keyring],
) -> None:
    ring = make()
    reader = make()
    blob = await ring.encrypt(b"value", tenant=_tenant())

    assert await reader.decrypt(blob) == b"value"
    await reader.ensure_unwrapped([unpack_envelope(blob)])
    assert reader.decrypt_sync(blob) == b"value"


# ....................... #
# S4 — the one unscoped decrypt


async def test_an_unscoped_decrypt_opens_any_key_and_is_counted() -> None:
    tenant = _tenant()
    writer = _per_tenant()
    blob = await writer.encrypt(b"tenant-value", tenant=tenant)
    reader = _per_tenant()

    assert await reader.decrypt_unscoped(blob) == b"tenant-value"
    assert await reader.decrypt_unscoped(blob) == b"tenant-value"

    stats = reader.stats()
    assert stats.unscoped_decrypts == 2
    assert (stats.data_keys_unwrapped, stats.decrypt_cache_hits) == (1, 1)


async def test_unscoped_and_scoped_entries_never_serve_each_other() -> None:
    kms = _CountingKms()
    ring = _ring(kms=kms)
    tenant = _tenant()
    blob = await ring.encrypt(b"value", tenant=tenant)  # seeds the tenant's scope

    assert await ring.decrypt_unscoped(blob) == b"value"
    assert kms.unwrapped == 1  # the scoped entry did not answer

    await ring.decrypt(blob)  # the deployment's scope fills its own
    assert kms.unwrapped == 2

    assert await ring.decrypt_unscoped(blob) == b"value"
    assert kms.unwrapped == 2  # its own entry, now warm


async def test_an_unscoped_decrypt_still_checks_the_aad_and_the_suite() -> None:
    ring = _ring()
    blob = await ring.encrypt(b"value", tenant=None, aad=b"bound")

    with pytest.raises(CoreException) as refused:
        await ring.decrypt_unscoped(blob, aad=b"other")

    assert _code(refused) == "core.crypto.aead_auth_failed"

    relabelled = attrs.evolve(unpack_envelope(blob), alg="chacha20-poly1305")

    with pytest.raises(CoreException) as refused:
        await ring.decrypt_unscoped(pack_envelope(relabelled), aad=b"bound")

    assert _code(refused) == "core.crypto.unknown_suite"  # the v1 table compares exactly

    relabelled = attrs.evolve(unpack_envelope(blob), alg="ChaCha20-Poly1305")

    with pytest.raises(CoreException) as refused:
        await ring.decrypt_unscoped(pack_envelope(relabelled), aad=b"bound")

    assert _code(refused) == "core.crypto.algorithm_mismatch"  # no policy: its own AEAD only


# ....................... #
# rotation overlap, versions and suites in the cache keys


async def _open(ring: Keyring, blob: bytes, path: str) -> bytes:
    if path == "decrypt":
        return await ring.decrypt(blob)

    ring.ensure_unwrapped_sync([unpack_envelope(blob)])

    return ring.decrypt_sync(blob)


def _rotating_ring(directory: _RotatingDirectory, path: str) -> Keyring:
    # The mock key backend computes, so the sync pre-pass checks the key id on the sync path.
    return _ring(directory, MockKeyManagement() if path == "sync" else None)


async def _sealed_under(key_id: str, plaintext: bytes) -> bytes:
    return await _ring(StaticKeyDirectory(KeyRef(key_id=key_id))).encrypt(plaintext, tenant=None)


@pytest.mark.parametrize("path", ["decrypt", "sync"])
async def test_a_rotation_reaches_a_scope_whose_current_key_is_cached(path: str) -> None:
    k1, k2 = KeyRef(key_id="k1"), KeyRef(key_id="k2")
    directory = _RotatingDirectory(current=k1)
    ring = _rotating_ring(directory, path)
    old, new, other = [await _sealed_under(k, k.encode()) for k in ("k1", "k2", "k3")]

    assert await ring.decrypt(old) == b"k1"  # caches k1 as the deployment's current key
    directory.current, directory.previous = k2, k1

    assert [await _open(ring, blob, path) for blob in (new, old)] == [b"k2", b"k1"]

    with pytest.raises(CoreException) as refused:
        await _open(ring, other, path)

    assert _code(refused) == "core.crypto.key_id_unauthorized"


@pytest.mark.parametrize("path", ["decrypt", "sync"])
async def test_a_key_moved_to_current_between_the_reads_of_one_check_opens(path: str) -> None:
    directory = _RotatingDirectory(current=KeyRef(key_id="k1"), previous=KeyRef(key_id="k2"))
    ring = _rotating_ring(directory, path)
    blob = await _sealed_under("k2", b"value")
    directory.swap_on_previous = True  # the check reads k1 as current, then k1 as previous

    assert await _open(ring, blob, path) == b"value"


async def test_a_sync_check_that_cannot_reread_an_async_directory_asks_for_the_pre_pass() -> None:
    directory = _RepointableDirectory(KeyRef(key_id="k1"))  # answers only asynchronously
    ring = _ring(directory, MockKeyManagement())
    old, new = await _sealed_under("k1", b"k1"), await _sealed_under("k2", b"k2")

    assert await ring.decrypt(old) == b"k1"  # remembers k1
    directory.key_ref = KeyRef(key_id="k2")

    with pytest.raises(CoreException) as cold:
        ring.ensure_unwrapped_sync([unpack_envelope(new)])

    assert _code(cold) == "core.crypto.cipher_not_warm"

    await ring.ensure_unwrapped([unpack_envelope(new)])  # the async pre-pass reads it again
    assert ring.decrypt_sync(new) == b"k2"


async def test_a_previous_key_opens_during_an_overlap_and_never_seals() -> None:
    tenant = _tenant()
    old = _ring(StaticKeyDirectory(KeyRef(key_id="old-cmk")))
    legacy = await old.encrypt(b"legacy", tenant=tenant)

    migrating = _ring(
        StaticKeyDirectory(KeyRef(key_id="new-cmk"), previous_key_ref=KeyRef(key_id="old-cmk"))
    )

    assert await migrating.decrypt(legacy, tenant=tenant) == b"legacy"
    assert await migrating.decrypt(legacy) == b"legacy"

    for _ in range(3):
        sealed = await migrating.encrypt(b"fresh", tenant=tenant)
        assert unpack_envelope(sealed).key_id == "new-cmk"


async def test_a_version_repoint_takes_effect_at_the_next_seal() -> None:
    directory = _RepointableDirectory(KeyRef(key_id="cmk", version="v1"))
    kms = _CountingKms()
    ring = _ring(directory, kms)

    first = unpack_envelope(await ring.encrypt(b"one", tenant=None))
    again = unpack_envelope(await ring.encrypt(b"two", tenant=None))
    assert (first.key_version, again.key_version) == ("v1", "v1")
    assert first.wrapped_dek == again.wrapped_dek
    assert kms.generated == 1

    directory.key_ref = KeyRef(key_id="cmk", version="v2")
    repointed = unpack_envelope(await ring.encrypt(b"three", tenant=None))

    assert repointed.key_version == "v2"
    assert repointed.wrapped_dek != first.wrapped_dek
    assert kms.generated == 2

    # Each version keeps its own entry: pointing back reuses the first data key.
    directory.key_ref = KeyRef(key_id="cmk", version="v1")
    back = unpack_envelope(await ring.encrypt(b"four", tenant=None))
    assert back.wrapped_dek == first.wrapped_dek
    assert kms.generated == 2


async def test_a_version_repoint_reaches_sync_seals_at_the_next_warm() -> None:
    directory = _RepointableDirectory(KeyRef(key_id="cmk", version="v1"))
    ring = _ring(directory)

    def _sync_version() -> str | None:
        return unpack_envelope(ring.encrypt_sync(b"x", tenant=None)).key_version

    await ring.warm(None)
    assert _sync_version() == "v1"

    directory.key_ref = KeyRef(key_id="cmk", version="v2")
    assert _sync_version() == "v1"  # a sync seal cannot read the directory

    await ring.warm(None)
    assert _sync_version() == "v2"


async def test_a_read_that_sees_a_repoint_leaves_sync_seals_cold_until_the_next_warm() -> None:
    directory = _RepointableDirectory(KeyRef(key_id="k1"))
    ring = _ring(directory)  # an async key backend: a sync seal cannot fill

    await ring.warm(None)
    assert unpack_envelope(ring.encrypt_sync(b"x", tenant=None)).key_id == "k1"

    directory.key_ref = KeyRef(key_id="k2")
    assert await ring.decrypt(await _sealed_under("k2", b"k2")) == b"k2"  # remembers k2

    with pytest.raises(CoreException) as cold:
        ring.encrypt_sync(b"x", tenant=None)  # never under k1 once k2 is known

    assert _code(cold) == "core.crypto.cipher_not_warm"

    await ring.warm(None)
    assert unpack_envelope(ring.encrypt_sync(b"x", tenant=None)).key_id == "k2"


async def test_an_envelope_naming_another_suite_misses_the_cached_entry() -> None:
    kms = _CountingKms()
    ring = _ring(kms=kms, policy=CryptoPolicy(name="reads-both"))
    envelope = unpack_envelope(await ring.encrypt(b"value", tenant=None))

    await ring.ensure_unwrapped([envelope])
    assert kms.unwrapped == 0  # the seal's own suite hits

    relabelled: EncryptedEnvelope = attrs.evolve(envelope, alg="ChaCha20-Poly1305")
    await ring.ensure_unwrapped([relabelled])

    assert kms.unwrapped == 1  # same wrapped key under another suite: a miss


async def test_an_envelope_naming_another_version_misses_the_cached_entry() -> None:
    kms = _CountingKms()
    ring = _ring(kms=kms)
    envelope = unpack_envelope(await ring.encrypt(b"value", tenant=None))
    other: EncryptedEnvelope = attrs.evolve(envelope, key_version="v9")

    await ring.ensure_unwrapped([other])

    assert kms.unwrapped == 1  # same wrapped key under another version: a miss
    assert await ring.decrypt(pack_envelope(envelope)) == b"value"  # its own entry stands
    assert kms.unwrapped == 1


# ....................... #
# regressions and instance isolation


@pytest.mark.parametrize("make", _SHARED_KEY_RINGS)
async def test_a_cold_sync_open_is_not_warm_and_a_wrong_aad_fails(
    make: Callable[[], Keyring],
) -> None:
    writer = make()
    blob = await writer.encrypt(b"value", tenant=None, aad=b"bound")
    reader = make()

    with pytest.raises(CoreException) as refused:
        reader.decrypt_sync(blob, aad=b"bound")

    assert _code(refused) == "core.crypto.cipher_not_warm"

    with pytest.raises(CoreException) as refused:
        await reader.decrypt(blob, aad=b"other")

    assert _code(refused) == "core.crypto.aead_auth_failed"


async def test_two_keyrings_over_two_backends_share_nothing() -> None:
    first_kms, second_kms = _CountingKms(), _CountingKms()
    first, second = _ring(kms=first_kms), _ring(kms=second_kms)
    blob = await first.encrypt(b"value", tenant=None)

    assert await first.decrypt(blob) == b"value"
    assert await second.decrypt(blob) == b"value"

    assert (first_kms.unwrapped, second_kms.unwrapped) == (0, 1)
