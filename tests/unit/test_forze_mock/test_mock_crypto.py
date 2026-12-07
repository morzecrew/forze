"""Crypto stubs registered by :class:`~forze_mock.execution.MockDepsModule`."""

from __future__ import annotations

import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    AeadDepKey,
    AesGcmAead,
    EnvelopeCipher,
    KeyDirectoryDepKey,
    KeyManagementDepKey,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
)
from forze.application.contracts.deps import DepKey, Deps
from forze.application.execution import (
    CryptoDepsModule,
    Exempt,
    ProductionPosture,
    build_runtime,
)
from forze.application.integrations.crypto import Keyring
from forze.base.exceptions import CoreException
from forze_kms.local import LocalKeyManagement
from forze_mock import MockDepsModule, MockDeterministicFieldCipher, MockKeyManagement
from tests.support.execution_context import context_from_modules

# ----------------------- #


def test_crypto_stubs_resolve_from_deps_module() -> None:
    ctx = context_from_modules(MockDepsModule())

    assert isinstance(ctx.deps.provide(KeyManagementDepKey), MockKeyManagement)
    assert isinstance(ctx.deps.provide(AeadDepKey), AesGcmAead)
    assert isinstance(ctx.deps.provide(KeyDirectoryDepKey), StaticKeyDirectory)
    assert isinstance(ctx.deps.provide(KeyringDepKey), Keyring)


# ....................... #


async def test_keyring_round_trips_through_resolved_deps() -> None:
    ctx = context_from_modules(MockDepsModule())
    keyring = ctx.deps.provide(KeyringDepKey)

    blob = await keyring.encrypt(b"top secret", tenant=None)

    assert await keyring.decrypt(blob) == b"top secret"


# ....................... #


async def test_envelope_cipher_round_trips_through_resolved_deps() -> None:
    ctx = context_from_modules(MockDepsModule())

    cipher = EnvelopeCipher(
        kms=ctx.deps.provide(KeyManagementDepKey),
        aead=ctx.deps.provide(AeadDepKey),
    )

    blob = await cipher.encrypt(b"top secret", key_ref=KeyRef(key_id="cmk"))

    assert await cipher.decrypt(blob) == b"top secret"


# ....................... #


_KMS = "crypto:synthetic:crypto.kms.mock"
_DETERMINISTIC = "crypto:synthetic:crypto.deterministic"


class _Settings(BaseModel):
    env: str | None = None


def _posture(env: str | None, *exempt: Exempt) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(env=env),
        environment="env",
        non_production=frozenset({"dev", "test"}),
        exempt=exempt,
    )


def _mock_crypto_module() -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )


class TestMockKeyManagementUnderAPosture:
    def test_it_reports_one_finding(self) -> None:
        assert [f.render() for f in MockKeyManagement().posture_findings()] == [
            "crypto:synthetic:crypto.kms.mock: a test double reports this component"
        ]

    @pytest.mark.parametrize("env", [None, "production"], ids=["unset", "production"])
    def test_production_refuses_the_mock_module(self, env: str | None) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(MockDepsModule(), posture=_posture(env))

        assert caught.value.code == "production_posture_refused"
        # The provider's own finding and the one the registry raises from its evidence are one.
        assert caught.value.summary.count(_KMS) == 1
        assert caught.value.summary.count(_DETERMINISTIC) == 1

    def test_production_refuses_it_in_the_crypto_module(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(_mock_crypto_module(), posture=_posture("production"))

        assert caught.value.code == "production_posture_refused"
        assert _KMS in caught.value.summary

    def test_production_refuses_it_in_built_deps(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(deps=_mock_crypto_module()(), posture=_posture("production"))

        assert _KMS in caught.value.summary

    @pytest.mark.parametrize("holder", ["keyring", "envelope_cipher"])
    def test_production_refuses_it_inside_a_cipher_in_built_deps(self, holder: str) -> None:
        directory = StaticKeyDirectory(KeyRef(key_id="cmk"))
        cipher = (
            Keyring(kms=MockKeyManagement(), aead=AesGcmAead(), directory=directory)
            if holder == "keyring"
            else EnvelopeCipher(kms=MockKeyManagement(), aead=AesGcmAead())
        )

        with pytest.raises(CoreException) as caught:
            build_runtime(
                deps=Deps.plain({DepKey[object]("app.cipher"): cipher}),
                posture=_posture("production"),
            )

        assert _KMS in caught.value.summary

    def test_a_keyring_over_a_real_key_backend_reports_nothing(self) -> None:
        keyring = Keyring(
            kms=LocalKeyManagement(keys={"cmk": b"k" * 32}),
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        )

        assert keyring.posture_findings() == ()

    def test_outside_production_it_boots(self) -> None:
        build_runtime(MockDepsModule(), posture=_posture("test"))
        build_runtime(_mock_crypto_module(), posture=_posture("dev"))

    def test_an_exemption_lets_it_boot(self) -> None:
        exempt = (
            Exempt(target=_KMS, reason="demo deployment, no real data"),
            Exempt(target=_DETERMINISTIC, reason="demo deployment, no real data"),
        )

        build_runtime(MockDepsModule(), posture=_posture("production", *exempt))

    def test_a_real_key_backend_and_root_over_the_mock_fallback_boots(self) -> None:
        real = CryptoDepsModule(
            kms=LocalKeyManagement(keys={"cmk": b"k" * 32}),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            deterministic_root=b"r" * 32,
        )

        build_runtime((MockDepsModule(), real), posture=_posture("production"))


class TestMockDeterministicCipherUnderAPosture:
    def test_it_reports_one_finding(self) -> None:
        assert [f.render() for f in MockDeterministicFieldCipher().posture_findings()] == [
            "crypto:synthetic:crypto.deterministic: a test double reports this component"
        ]

    def test_production_refuses_the_mock_module(self) -> None:
        exempt = Exempt(target=_KMS, reason="demo deployment, no real data")

        with pytest.raises(CoreException) as caught:
            build_runtime(MockDepsModule(), posture=_posture("production", exempt))

        assert caught.value.code == "production_posture_refused"
        assert _DETERMINISTIC in caught.value.summary

    def test_production_refuses_it_behind_a_real_key_backend(self) -> None:
        # A real key backend displaces the mock one, but with no deterministic root the
        # mock module's cipher still serves every searchable field.
        real = CryptoDepsModule(
            kms=LocalKeyManagement(keys={"cmk": b"k" * 32}),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        )

        with pytest.raises(CoreException) as caught:
            build_runtime((MockDepsModule(), real), posture=_posture("production"))

        assert _DETERMINISTIC in caught.value.summary
        assert _KMS not in caught.value.summary

    def test_it_round_trips_and_freezes_like_the_real_cipher(self) -> None:
        cipher = MockDeterministicFieldCipher()
        ciphertext = cipher.encrypt(tenant=None, field="email", plaintext=b"a@b.c")

        assert cipher.decrypt(tenant=None, field="email", ciphertext=ciphertext) == b"a@b.c"
        assert cipher.search_variants(tenant=None, field="email", plaintext=b"a@b.c") == (
            ciphertext,
        )
        frozen = cipher.freeze_decryptor(None, ["email"])
        assert frozen.decrypt(tenant=None, field="email", ciphertext=ciphertext) == b"a@b.c"


def test_the_mock_cipher_reports_synthetic_evidence_for_its_suite() -> None:
    (record,) = MockDeterministicFieldCipher().crypto_evidence()

    assert (record.component, record.configured_suite) == (
        "crypto.deterministic",
        "fzsiv1/aes-256-siv",
    )
    assert record.synthetic
