"""Tests for the core :class:`CryptoDepsModule` wiring."""

from __future__ import annotations

from datetime import timedelta

import pytest

from forze.application.contracts.crypto import (
    AeadDepKey,
    AesGcmAead,
    CryptoPolicy,
    DataKeyBudget,
    KeyDirectoryDepKey,
    KeyManagementDepKey,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
)
from forze.application.execution import CryptoDepsModule
from forze.application.integrations.crypto import Keyring
from forze.base.exceptions import CoreException, ExceptionKind
from forze_mock import MockKeyManagement
from tests.support.execution_context import context_from_modules

# ----------------------- #


def _module() -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )


# ....................... #


def test_registers_full_crypto_stack() -> None:
    ctx = context_from_modules(_module())

    assert isinstance(ctx.deps.provide(KeyManagementDepKey), MockKeyManagement)
    assert isinstance(ctx.deps.provide(AeadDepKey), AesGcmAead)
    assert isinstance(ctx.deps.provide(KeyDirectoryDepKey), StaticKeyDirectory)
    assert isinstance(ctx.deps.provide(KeyringDepKey), Keyring)


# ....................... #


async def test_resolved_keyring_round_trips() -> None:
    ctx = context_from_modules(_module())
    keyring = ctx.deps.provide(KeyringDepKey)

    blob = await keyring.encrypt(b"secret", tenant=None)

    assert await keyring.decrypt(blob) == b"secret"


# ....................... #


def test_keyring_cache_and_ttl_knobs_are_forwarded() -> None:
    module = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        max_dek_messages=7,
        dek_ttl_seconds=30.0,
        decrypt_cache_max=16,
        enc_cache_max=8,
        max_chunk_size=128 << 20,
    )
    keyring = context_from_modules(module).deps.provide(KeyringDepKey)

    assert keyring.max_dek_messages == 7
    assert keyring.dek_ttl_seconds == 30.0
    assert keyring.decrypt_cache_max == 16
    assert keyring.enc_cache_max == 8
    assert keyring.max_chunk_size == 128 << 20


def test_keyring_defaults_match_when_knobs_unset() -> None:
    keyring = context_from_modules(_module()).deps.provide(KeyringDepKey)

    # Unset knobs keep the keyring's own defaults — behavior is unchanged.
    assert keyring.dek_ttl_seconds is None
    assert keyring.decrypt_cache_max == 1024
    assert keyring.enc_cache_max == 1024
    assert keyring.max_chunk_size == 64 << 20


def test_the_budget_is_forwarded() -> None:
    budget = DataKeyBudget(encrypt_max_uses=9, decrypt_ttl=timedelta(minutes=5))
    module = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        budget=budget,
    )
    keyring = context_from_modules(module).deps.provide(KeyringDepKey)

    assert keyring.budget is budget
    assert context_from_modules(_module()).deps.provide(KeyringDepKey).budget == DataKeyBudget()


def test_a_budget_and_an_alias_together_are_refused_when_the_deps_are_built() -> None:
    module = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        budget=DataKeyBudget(),
        dek_ttl_seconds=30.0,
    )

    with pytest.raises(CoreException) as refused:
        module()

    assert refused.value.code == "core.crypto.budget_and_alias"


@pytest.mark.parametrize(("value", "bound"), [(1.5, 2), (float("nan"), 1), (float("inf"), 2**63 - 1)], ids=repr)
def test_a_use_alias_of_any_number_builds_the_keyring_it_did(value: float, bound: int) -> None:
    module = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        max_dek_messages=value,  # type: ignore[arg-type]
    )

    assert context_from_modules(module).deps.provide(KeyringDepKey).budget.encrypt_max_uses == bound


def test_the_use_alias_reads_its_default_and_only_another_value_conflicts_with_a_budget() -> None:
    budget = DataKeyBudget(encrypt_max_uses=9)
    beside = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        budget=budget,
        max_dek_messages=1 << 20,  # the default, which cannot be told from unset
    )
    conflicting = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        budget=budget,
        max_dek_messages=5,
    )

    assert _module().max_dek_messages == 1 << 20
    assert context_from_modules(beside).deps.provide(KeyringDepKey).budget is budget

    with pytest.raises(CoreException) as refused:
        conflicting()

    assert refused.value.code == "core.crypto.budget_and_alias"


# ....................... #


def _floored(floor: object, *, epoch: int | None) -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        required_crypto=None if epoch is None else CryptoPolicy(name="app/1", epoch=epoch),
        security_floor=floor,  # type: ignore[arg-type]
    )


@pytest.mark.parametrize(("floor", "epoch"), [(3, 2), (1, 0), (3, None), (1, None)])
def test_a_policy_below_the_floor_is_refused_when_the_module_is_built(
    floor: int, epoch: int | None
) -> None:
    with pytest.raises(CoreException) as refused:
        _floored(floor, epoch=epoch)

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "core.crypto.policy_below_floor"
    assert refused.value.summary == (
        f"Crypto policy epoch {epoch or 0} is below the security floor {floor}"
    )
    assert "cmk" not in str(refused.value)


@pytest.mark.parametrize(("floor", "epoch"), [(3, 3), (3, 4), (0, 0), (0, None), (0, -1)])
def test_a_policy_at_or_above_the_floor_builds(floor: int, epoch: int | None) -> None:
    module = _floored(floor, epoch=epoch)

    assert isinstance(context_from_modules(module).deps.provide(KeyringDepKey), Keyring)


def test_the_floor_defaults_to_none_declared() -> None:
    assert _module().security_floor == 0

    with pytest.raises(CoreException, match="epoch -1 is below the security floor 1"):
        _floored(1, epoch=-1)


@pytest.mark.parametrize("floor", [True, "3", -1, 2.0, None], ids=repr)
def test_a_malformed_floor_is_refused(floor: object) -> None:
    with pytest.raises(CoreException) as refused:
        _floored(floor, epoch=5)

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "core.crypto.policy_declaration"
