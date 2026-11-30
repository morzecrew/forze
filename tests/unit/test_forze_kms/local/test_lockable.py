"""Unit tests for :class:`~forze_kms.local.LockableKeyManagement`.

The lock states run through the production wiring: ``CryptoDepsModule`` composes the
keyring, and a document with an encrypted field reads and writes through it. A data key
the keyring cached must not outlive ``lock()``, so the caches are checked directly and
through a real read that would otherwise have been served from them.
"""

from __future__ import annotations

import gc
import weakref
from typing import Any

import pytest

from forze.application.contracts.crypto import (
    AesGcmAead,
    FieldEncryption,
    KeyManagementDepKey,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
)
from forze.application.contracts.document import DocumentSpec
from forze.application.execution import CryptoDepsModule, DepsRegistry, ExecutionRuntime
from forze.application.execution.background import evaluate_readiness
from forze.application.integrations.crypto import Keyring, resolve_document_codecs
from forze.base.exceptions import CoreException, ExceptionKind
from forze_fastapi.exceptions import ERROR_CODE_HEADER, build_core_exception_response
from forze_kms.local import LockableKeyManagement
from forze_mock.adapters import MockDocumentAdapter, MockState
from tests.support.execution_context import context_from_modules
from tests.support.field_encryption_conformance import (
    Person,
    PersonCreate,
    PersonRead,
    PersonUpdate,
)

# ----------------------- #

KEY_REF = KeyRef(key_id="k1")
LOCKED = "core.crypto.locked"


def _master() -> dict[str, bytearray]:
    return {"k1": bytearray(range(32))}


def _crypto(kms: LockableKeyManagement) -> CryptoDepsModule:
    return CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KEY_REF))


def _people(keyring: Keyring, state: MockState) -> MockDocumentAdapter[Any, Any, Any, Any]:
    spec: DocumentSpec[PersonRead, Person, PersonCreate, PersonUpdate] = DocumentSpec(
        name="people",
        read=PersonRead,
        write={  # type: ignore[arg-type]
            "domain": Person,
            "create_cmd": PersonCreate,
            "update_cmd": PersonUpdate,
        },
        encryption=FieldEncryption(encrypted=frozenset({"secret"})),
    )
    codecs = resolve_document_codecs(
        spec.resolved_codecs,
        spec_name="people",
        encryption=spec.encryption,
        keyring=keyring,
        deterministic=None,
        tenant_provider=lambda: None,
        integration="mock",
        code="mock.document.encryption_wiring",
    )

    return MockDocumentAdapter(
        spec=spec,
        state=state,
        namespace="people",
        read_model=PersonRead,
        codecs=codecs,
        domain_model=Person,
    )


async def _refused(call: Any) -> CoreException:
    with pytest.raises(CoreException) as refused:
        await call()

    return refused.value


def _cached_data_keys(keyring: Keyring) -> int:
    return len(keyring._enc_cache) + len(keyring._dec_cache)  # pyright: ignore[reportPrivateUsage]


# ....................... #
# Lock states, end to end


async def test_field_encrypted_reads_and_writes_follow_the_lock_state() -> None:
    kms = LockableKeyManagement()
    keyring = context_from_modules(_crypto(kms)).deps.provide(KeyringDepKey)
    assert isinstance(keyring, Keyring)
    state = MockState()
    people = _people(keyring, state)
    alice = PersonCreate(name="alice", secret="hunter2", email="a@x.io")

    # Boots locked: a write fails with the locked code.
    write = await _refused(lambda: people.create(alice))
    assert (write.code, write.kind) == (LOCKED, ExceptionKind.UNAVAILABLE)
    assert state.documents.get("people", {}) == {}

    # Unlocked: it works, and the value is ciphertext at rest.
    kms.unlock(_master())
    created = await people.create(alice)
    assert (await people.get(created.id)).secret == "hunter2"
    assert state.documents["people"][created.id]["secret"] != "hunter2"
    assert _cached_data_keys(keyring) > 0

    # Locked again: no cached data key survives, and the read that the cache would have
    # served fails instead.
    kms.lock()
    assert _cached_data_keys(keyring) == 0

    read = await _refused(lambda: people.get(created.id))
    assert read.code == LOCKED
    write = await _refused(lambda: people.create(alice))
    assert write.code == LOCKED

    # Unlocked again, by a fresh copy of the same keys: the stored row opens.
    kms.unlock(_master())
    assert (await people.get(created.id)).secret == "hunter2"


async def test_every_keyring_over_the_backend_is_purged() -> None:
    kms = LockableKeyManagement()
    kms.unlock(_master())
    rings = [
        Keyring(kms=kms, aead=AesGcmAead(), directory=StaticKeyDirectory(KEY_REF)) for _ in range(2)
    ]

    blobs = [await ring.encrypt(b"value", tenant=None) for ring in rings]
    assert all(_cached_data_keys(ring) for ring in rings)

    kms.lock()

    assert [_cached_data_keys(ring) for ring in rings] == [0, 0]

    for ring, blob in zip(rings, blobs, strict=True):
        assert (await _refused(lambda r=ring, b=blob: r.decrypt(b))).code == LOCKED

        with pytest.raises(CoreException) as sync_write:
            ring.encrypt_sync(b"value", tenant=None)

        assert sync_write.value.code == LOCKED


async def test_a_failing_lock_callback_does_not_skip_the_other_purges() -> None:
    kms = LockableKeyManagement()
    kms.unlock(_master())

    def _failing() -> None:
        raise RuntimeError("purge failed")

    kms.on_lock(_failing)
    ring = Keyring(kms=kms, aead=AesGcmAead(), directory=StaticKeyDirectory(KEY_REF))
    await ring.encrypt(b"value", tenant=None)
    assert _cached_data_keys(ring)

    with pytest.raises(RuntimeError, match="purge failed"):
        kms.lock()

    assert kms.locked
    assert _cached_data_keys(ring) == 0


def test_a_dropped_keyring_is_not_kept_alive_by_the_backend() -> None:
    kms = LockableKeyManagement()
    kms.unlock(_master())
    ring = Keyring(kms=kms, aead=AesGcmAead(), directory=StaticKeyDirectory(KEY_REF))
    gone = weakref.ref(ring)

    del ring
    gc.collect()

    assert gone() is None
    kms.lock()  # its purge is skipped, not called on a dead keyring


# ....................... #
# The port surface


async def test_every_call_raises_the_locked_code_until_unlocked() -> None:
    kms = LockableKeyManagement()

    assert kms.locked

    for call in (
        lambda: kms.generate_data_key_sync(KEY_REF),
        lambda: kms.unwrap_data_key_sync(wrapped=b"x" * 93, key_ref=KEY_REF),
    ):
        with pytest.raises(CoreException) as refused:
            call()

        assert refused.value.code == LOCKED

    assert (await _refused(lambda: kms.generate_data_key(KEY_REF))).code == LOCKED
    assert (
        await _refused(lambda: kms.unwrap_data_key(wrapped=b"x" * 93, key_ref=KEY_REF))
    ).code == LOCKED

    kms.unlock(_master())

    assert not kms.locked
    dek = await kms.generate_data_key(KEY_REF)
    assert await kms.unwrap_data_key(wrapped=dek.wrapped, key_ref=KEY_REF) == dek.plaintext


def test_lock_overwrites_the_installed_key_bytes() -> None:
    kms = LockableKeyManagement()
    keys = _master()
    kms.unlock(keys)

    kms.lock()

    assert keys["k1"] == bytearray(32)


def test_bytes_keys_are_copied_into_a_buffer_it_owns() -> None:
    kms = LockableKeyManagement()
    key = bytes(range(32))
    kms.unlock({"k1": key})

    kms.lock()

    assert key == bytes(range(32))  # immutable input untouched; its copy was overwritten


def test_an_invalid_key_map_changes_nothing() -> None:
    kms = LockableKeyManagement()
    kms.unlock(_master())
    dek = kms.generate_data_key_sync(KEY_REF)

    with pytest.raises(CoreException) as refused:
        kms.unlock({"k1": b"short"})

    assert refused.value.code == "core.crypto.master_key_invalid"
    assert kms.unwrap_data_key_sync(wrapped=dek.wrapped, key_ref=KEY_REF) == dek.plaintext


async def test_unlocking_again_replaces_the_keys_and_purges() -> None:
    kms = LockableKeyManagement()
    first = _master()
    kms.unlock(first)
    ring = Keyring(kms=kms, aead=AesGcmAead(), directory=StaticKeyDirectory(KEY_REF))
    await ring.encrypt(b"value", tenant=None)

    kms.unlock({"k1": bytearray(range(1, 33))})

    assert first["k1"] == bytearray(32)
    assert _cached_data_keys(ring) == 0


def test_unlocking_with_the_installed_buffers_keeps_the_keys_intact() -> None:
    """Re-installing the map it already holds must not install the overwritten bytes."""

    kms = LockableKeyManagement()
    keys = _master()
    kms.unlock(keys)
    dek = kms.generate_data_key_sync(KEY_REF)

    kms.unlock(keys)

    assert kms.unwrap_data_key_sync(wrapped=dek.wrapped, key_ref=KEY_REF) == dek.plaintext


def test_lock_is_idempotent() -> None:
    kms = LockableKeyManagement()

    kms.lock()
    kms.lock()

    assert kms.locked


def test_repr_carries_no_key_material() -> None:
    kms = LockableKeyManagement()
    kms.unlock(_master())

    assert repr(kms) == "LockableKeyManagement()"


# ....................... #
# What the edge and the probes see


def test_the_locked_error_renders_as_503_with_its_code() -> None:
    with pytest.raises(CoreException) as refused:
        LockableKeyManagement().generate_data_key_sync(KEY_REF)

    response = build_core_exception_response(refused.value)

    assert response.status_code == 503
    assert response.headers[ERROR_CODE_HEADER] == LOCKED


async def test_readiness_is_not_ready_while_locked() -> None:
    kms = LockableKeyManagement()
    runtime = ExecutionRuntime(deps=DepsRegistry.from_deps(_crypto(kms)()).freeze())
    checks = {"kms": KeyManagementDepKey}

    async with runtime.scope():
        ctx = runtime.get_context()

        locked = await evaluate_readiness(ctx, checks)
        kms.unlock(_master())
        unlocked = await evaluate_readiness(ctx, checks)
        kms.lock()
        relocked = await evaluate_readiness(ctx, checks)

    assert locked == (
        503,
        {"status": "degraded", "checks": {"kms": {"ok": False, "detail": "locked"}}},
    )
    assert unlocked == (
        200,
        {"status": "ready", "checks": {"kms": {"ok": True, "detail": "unlocked"}}},
    )
    assert relocked == locked
