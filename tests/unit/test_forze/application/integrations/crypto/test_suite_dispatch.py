"""Every reader opens a value with the suite its header names, checked against its policy.

A header's label maps through the closed v1 table to one suite. With no policy a reader opens
its own AEAD's suites only, as it always has; a policy's read set decides which framework
suites it opens, and refuses the rest before any key check or KMS call. A failed open is never
retried under another suite.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import MagicMock

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    COMPATIBLE,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPolicy,
    EnvelopeCipher,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
    parse_envelope,
)
from forze.application.contracts.crypto import cipher as cipher_module
from forze.application.contracts.deps import DepKey, Deps
from forze.application.execution import CryptoDepsModule, DepsRegistry
from forze.application.integrations.crypto import EncryptingModelCodec, Keyring
from forze.application.integrations.search import SearchResultSnapshot
from forze.base.crypto import Aead, pack_envelope, unpack_envelope
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.serialization import default_model_codec
from forze.testing.context import context_from_modules
from forze_mock import MockKeyManagement
from tests.support.envelope_v1 import CASES, Case, keyring, load, write

# ----------------------- #

_AES = frozenset({"fzev1/aes-256-gcm", "fzec1/aes-256-gcm"})
_CHACHA = frozenset({"fzev1/chacha20-poly1305", "fzec1/chacha20-poly1305"})

_READS_BOTH = CryptoPolicy(name="reads-both", mode="report")
_READS_AES = CryptoPolicy(name="reads-aes", suites={"issue": _AES, "read": _AES}, mode="report")
_READS_ALL_BUT_CHUNKED_CHACHA = CryptoPolicy(
    name="reads-all-but-one",
    suites={"issue": _AES, "read": _AES | {"fzev1/chacha20-poly1305"}},
    mode="report",
)

_CHACHA_WHOLE = [c for c in CASES if c.alg == "ChaCha20-Poly1305" and c.framing == "whole"]
_CHACHA_CHUNKED = [c for c in CASES if c.alg == "ChaCha20-Poly1305" and c.framing == "chunked"]


def _code(info: pytest.ExceptionInfo[CoreException]) -> str | None:
    return info.value.code


def _ids(cases: list[Case]) -> list[str]:
    return [case.name for case in cases]


async def _one(blob: bytes) -> AsyncIterator[bytes]:
    yield blob


async def _drain(stream: AsyncIterator[bytes]) -> bytes:
    out = bytearray()

    async for piece in stream:
        out += piece

    return bytes(out)


@attrs.define(slots=True)
class _CountingKms:
    """An async key backend that counts unwraps (it offers no synchronous fill)."""

    inner: MockKeyManagement = attrs.field(factory=MockKeyManagement)
    unwrapped: int = 0

    async def generate_data_key(self, key_ref: KeyRef):  # type: ignore[no-untyped-def]
        await asyncio.sleep(0)
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        await asyncio.sleep(0)
        self.unwrapped += 1
        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)


@attrs.define(slots=True)
class _CountingSyncKms(_CountingKms):
    """:class:`_CountingKms` with the synchronous fill of a computation-only backend."""

    def generate_data_key_sync(self, key_ref: KeyRef):  # type: ignore[no-untyped-def]
        return self.inner.generate_data_key_sync(key_ref)

    def unwrap_data_key_sync(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        self.unwrapped += 1
        return self.inner.unwrap_data_key_sync(wrapped=wrapped, key_ref=key_ref)


@attrs.define(slots=True)
class _CountingDirectory:
    """A single-key directory that counts key checks."""

    reads: int = 0

    async def resolve(self, tenant: Any) -> KeyRef:
        self.reads += 1
        return KeyRef(key_id="cmk")


def _ring(aead: Aead, kms: Any = None, **kw: Any) -> Keyring:
    return Keyring(
        kms=kms if kms is not None else MockKeyManagement(),
        aead=aead,
        directory=kw.pop("directory", None) or StaticKeyDirectory(KeyRef(key_id="cmk")),
        **kw,
    )


@attrs.define(slots=True)
class _OpenLog:
    """An AEAD that opens through a framework one and logs each attempt; it cannot pre-build,
    so every open of a value reaches it."""

    inner: Aead
    log: list[str]

    @property
    def algorithm(self) -> str:
        return self.inner.algorithm

    def seal(self, *, key: bytes, plaintext: bytes, aad: bytes = b"") -> tuple[bytes, bytes]:
        return self.inner.seal(key=key, plaintext=plaintext, aad=aad)

    def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        self.log.append(self.inner.algorithm)
        return self.inner.open(key=key, nonce=nonce, ciphertext=ciphertext, aad=aad)


class _UncataloguedAead:
    """An application's own AEAD, whose label the v1 table does not know."""

    algorithm = "AES-256-GCM-SIV"

    def seal(self, *, key: bytes, plaintext: bytes, aad: bytes = b"") -> tuple[bytes, bytes]:
        return AesGcmAead().seal(key=key, plaintext=plaintext, aad=aad)

    def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        return AesGcmAead().open(key=key, nonce=nonce, ciphertext=ciphertext, aad=aad)


@pytest.fixture
def warnings(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    # The application logger is structlog-backed and writes past caplog, so it is patched.
    spy = MagicMock()
    monkeypatch.setattr(cipher_module, "logger", spy)
    return spy


# ....................... #


class TestParseEnvelope:
    @pytest.mark.parametrize(
        "case", [c for c in CASES if c.framing == "whole"], ids=lambda c: c.name
    )
    def test_a_fixture_parses_to_the_suite_its_label_names(self, case: Case) -> None:
        blob, _ = load(case)
        parsed = parse_envelope(blob)
        envelope = unpack_envelope(blob)

        assert (
            parsed.suite
            == {
                "AES-256-GCM": "fzev1/aes-256-gcm",
                "ChaCha20-Poly1305": "fzev1/chacha20-poly1305",
            }[case.alg]
        )
        assert (parsed.key_id, parsed.key_version, parsed.nonce, parsed.wrapped_dek) == (
            envelope.key_id,
            envelope.key_version,
            envelope.nonce,
            envelope.wrapped_dek,
        )
        assert parsed.ciphertext == envelope.ciphertext

    @pytest.mark.parametrize("label", ["chacha20-poly1305", "AES-256-GCM-SIV", "secret-label"])
    def test_a_label_outside_the_table_is_refused_without_echoing_it(self, label: str) -> None:
        blob, _ = load(CASES[0])
        relabelled = pack_envelope(attrs.evolve(unpack_envelope(blob), alg=label))

        with pytest.raises(CoreException) as refused:
            parse_envelope(relabelled)

        assert _code(refused) == "core.crypto.unknown_suite"
        assert label not in str(refused.value)
        assert label not in repr(refused.value.details)


# ....................... #


class TestAKeyringWithNoPolicy:
    @pytest.mark.parametrize("case", CASES, ids=_ids(list(CASES)))
    async def test_writes_the_fixture_bytes_with_a_policy_too(self, case: Case) -> None:
        blob, _ = load(case)

        assert await write(case, policy=_READS_BOTH) == blob

    async def test_refuses_the_other_framework_suite_as_before(self) -> None:
        sealed = await _ring(ChaCha20Poly1305Aead()).encrypt(b"v", tenant=None)

        with pytest.raises(CoreException) as refused:
            await _ring(AesGcmAead()).decrypt(sealed)

        assert _code(refused) == "core.crypto.algorithm_mismatch"


# ....................... #


class TestAKeyringUnderAPolicy:
    @pytest.mark.parametrize("case", _CHACHA_WHOLE, ids=_ids(_CHACHA_WHOLE))
    async def test_opens_the_other_suite_s_whole_value_on_every_path(self, case: Case) -> None:
        blob, _ = load(case)
        ring = keyring(case, aead=AesGcmAead(), policy=_READS_BOTH)

        assert await ring.decrypt(blob, aad=case.aad) == case.plaintext
        assert await ring.decrypt_unscoped(blob, aad=case.aad) == case.plaintext

        reader = keyring(case, aead=AesGcmAead(), policy=_READS_BOTH)
        await reader.ensure_unwrapped([unpack_envelope(blob)])

        assert reader.decrypt_sync(blob, aad=case.aad) == case.plaintext
        frozen = reader.freeze_decryptor([unpack_envelope(blob)])
        assert frozen.decrypt_sync(blob, aad=case.aad) == case.plaintext

    @pytest.mark.parametrize("case", _CHACHA_CHUNKED, ids=_ids(_CHACHA_CHUNKED))
    async def test_opens_the_other_suite_s_stream_on_every_path(self, case: Case) -> None:
        blob, _ = load(case)
        ring = keyring(case, aead=AesGcmAead(), policy=_READS_BOTH)

        assert await _drain(ring.decrypt_stream(_one(blob), aad=case.aad)) == case.plaintext

        opener = await ring.open_chunked_stream(blob, aad=case.aad)
        assert opener.chunk_size == case.chunk_size

    async def test_reads_a_mixed_store_through_the_synchronous_fill(self) -> None:
        kms = MockKeyManagement()
        values = [
            await _ring(AesGcmAead(), kms).encrypt(b"aes", tenant=None),
            await _ring(ChaCha20Poly1305Aead(), kms).encrypt(b"chacha", tenant=None),
        ]
        reader = _ring(AesGcmAead(), kms, policy=COMPATIBLE)

        reader.ensure_unwrapped_sync([unpack_envelope(v) for v in values])

        assert [reader.decrypt_sync(v) for v in values] == [b"aes", b"chacha"]

    async def test_removing_one_suite_from_the_read_set_refuses_only_that_suite(self) -> None:
        kms = MockKeyManagement()
        chacha = _ring(ChaCha20Poly1305Aead(), kms)
        whole = await chacha.encrypt(b"whole", tenant=None)
        stream = await _drain(
            chacha.encrypt_stream(_one(b"stream"), tenant=None, chunk_size=64)  # type: ignore[arg-type]
        )
        reader = _ring(AesGcmAead(), kms, policy=_READS_ALL_BUT_CHUNKED_CHACHA)

        assert await reader.decrypt(whole) == b"whole"

        with pytest.raises(CoreException) as refused:
            await _drain(reader.decrypt_stream(_one(stream)))

        assert _code(refused) == "core.crypto.policy_denied"

    @pytest.mark.parametrize("backend", [_CountingKms, _CountingSyncKms])
    async def test_a_suite_outside_the_read_set_is_refused_before_any_key_check_or_kms_call(
        self, backend: type[_CountingKms]
    ) -> None:
        source = MockKeyManagement()
        chacha = _ring(ChaCha20Poly1305Aead(), source)
        aes = _ring(AesGcmAead(), source)
        whole = await chacha.encrypt(b"whole", tenant=None)
        stream = await _drain(
            chacha.encrypt_stream(_one(b"stream"), tenant=None, chunk_size=64)  # type: ignore[arg-type]
        )
        permitted = unpack_envelope(await aes.encrypt(b"aes", tenant=None))
        kms, directory = backend(source), _CountingDirectory()
        reader = _ring(AesGcmAead(), kms, policy=_READS_AES, directory=directory)

        attempts = [
            lambda: reader.decrypt(whole),
            lambda: reader.decrypt_unscoped(whole),
            # The batch is checked whole first: the permitted envelope ahead is not unwrapped.
            lambda: reader.ensure_unwrapped([permitted, unpack_envelope(whole)]),
            lambda: _drain(reader.decrypt_stream(_one(stream))),
            lambda: reader.open_chunked_stream(stream),
        ]

        for attempt in attempts:
            with pytest.raises(CoreException) as refused:
                await attempt()

            assert _code(refused) == "core.crypto.policy_denied"
            assert str(refused.value).endswith("Crypto suite not permitted")

        sync_attempts = [
            lambda: reader.decrypt_sync(whole),
            lambda: reader.freeze_decryptor([permitted, unpack_envelope(whole)]),
            lambda: reader.freeze_decryptor([]).decrypt_sync(whole),
        ]

        if backend is _CountingSyncKms:  # an async backend's sync pre-pass does nothing
            sync_attempts.append(
                lambda: reader.ensure_unwrapped_sync([permitted, unpack_envelope(whole)])
            )

        for sync_attempt in sync_attempts:
            with pytest.raises(CoreException) as refused_sync:
                sync_attempt()

            assert _code(refused_sync) == "core.crypto.policy_denied"

        assert (kms.unwrapped, directory.reads) == (0, 0)

    @pytest.mark.parametrize(
        ("suites", "code"),
        [
            ({"issue": _AES, "read": _CHACHA}, "core.crypto.policy_denied"),
            ({"issue": _AES}, "core.crypto.policy_denied"),
            ({}, "core.crypto.policy_declaration"),
        ],
        ids=["issue-outside-read", "no-read-key", "no-operation"],
    )
    def test_wiring_refuses_an_issue_suite_outside_the_read_set_or_missing(
        self, suites: dict[str, frozenset[str]], code: str
    ) -> None:
        with pytest.raises(CoreException) as refused:
            _ring(
                AesGcmAead(), MockKeyManagement(), policy=CryptoPolicy(name="narrow", suites=suites)
            )

        assert refused.value.kind is ExceptionKind.CONFIGURATION
        assert _code(refused) == code

    async def test_the_issue_set_selects_the_writer_suite_and_the_read_set_applies_to_every_suite(
        self,
    ) -> None:
        kms = MockKeyManagement()
        ring = _ring(
            AesGcmAead(),
            kms,
            policy=CryptoPolicy(name="writes-chacha", suites={"issue": _CHACHA, "read": _CHACHA}),
        )
        sealed = await ring.encrypt(b"own", tenant=None)
        stream = await _drain(
            ring.encrypt_stream(_one(b"own stream"), tenant=None, chunk_size=64)  # type: ignore[arg-type]
        )

        # The policy's issue suite, not the wired AEAD, is what the keyring writes.
        assert parse_envelope(sealed).suite == "fzev1/chacha20-poly1305"
        assert stream[:5] == b"FZEc\x01"
        assert await ring.decrypt(sealed) == b"own"
        assert await _drain(ring.decrypt_stream(_one(stream))) == b"own stream"

        # The read set now covers the wired AEAD's suites too.
        other = await _ring(AesGcmAead(), kms).encrypt(b"other", tenant=None)

        with pytest.raises(CoreException) as refused:
            await ring.decrypt(other)

        assert _code(refused) == "core.crypto.policy_denied"

    def test_its_aead_and_policy_are_fixed_once_built(self) -> None:
        ring = _ring(AesGcmAead(), policy=_READS_BOTH)

        with pytest.raises(AttributeError):
            ring.aead = ChaCha20Poly1305Aead()  # type: ignore[misc]

        with pytest.raises(AttributeError):
            ring.policy = None  # type: ignore[misc]


# ....................... #


class TestOneOpenPerValue:
    @pytest.fixture
    def log(self, monkeypatch: pytest.MonkeyPatch) -> list[str]:
        log: list[str] = []
        monkeypatch.setattr(
            cipher_module,
            "_FRAMEWORK_AEADS",
            (_OpenLog(AesGcmAead(), log), _OpenLog(ChaCha20Poly1305Aead(), log)),
        )
        return log

    async def test_a_failed_open_is_never_retried_under_another_suite(self, log: list[str]) -> None:
        kms = MockKeyManagement()
        aes = await _ring(AesGcmAead(), kms).encrypt(b"aes", tenant=None)
        chacha = await _ring(ChaCha20Poly1305Aead(), kms).encrypt(b"chacha", tenant=None)
        reader = _ring(_OpenLog(AesGcmAead(), log), kms, policy=_READS_BOTH)

        assert [await reader.decrypt(aes), await reader.decrypt(chacha)] == [b"aes", b"chacha"]
        assert log == ["AES-256-GCM", "ChaCha20-Poly1305"]

        for blob, alg in ((aes, "AES-256-GCM"), (chacha, "ChaCha20-Poly1305")):
            log.clear()
            tampered = blob[:-1] + bytes([blob[-1] ^ 1])

            with pytest.raises(CoreException) as failed:
                await reader.decrypt(tampered)

            assert _code(failed) == "core.crypto.aead_auth_failed"
            assert log == [alg]

        log.clear()
        # The label swapped for the other suite: opened once, with that suite, and refused.
        relabelled = pack_envelope(attrs.evolve(unpack_envelope(aes), alg="ChaCha20-Poly1305"))

        with pytest.raises(CoreException):
            await reader.decrypt(relabelled)

        assert log == ["ChaCha20-Poly1305"]


# ....................... #


class TestTheEnvelopeCipher:
    async def test_reads_the_other_suite_under_a_policy_and_refuses_it_without_one(self) -> None:
        kms = MockKeyManagement()
        ref = KeyRef(key_id="cmk")
        sealed = await EnvelopeCipher(kms=kms, aead=ChaCha20Poly1305Aead()).encrypt(
            b"v", key_ref=ref
        )

        assert await EnvelopeCipher(kms=kms, aead=AesGcmAead(), policy=_READS_BOTH).decrypt(
            sealed
        ) == (b"v")

        with pytest.raises(CoreException) as mismatch:
            await EnvelopeCipher(kms=kms, aead=AesGcmAead()).decrypt(sealed)

        assert _code(mismatch) == "core.crypto.algorithm_mismatch"

    async def test_refuses_a_suite_outside_the_read_set_before_the_kms(self) -> None:
        source = MockKeyManagement()
        sealed = await EnvelopeCipher(kms=source, aead=ChaCha20Poly1305Aead()).encrypt(
            b"v", key_ref=KeyRef(key_id="cmk")
        )
        kms = _CountingKms(source)

        with pytest.raises(CoreException) as refused:
            await EnvelopeCipher(kms=kms, aead=AesGcmAead(), policy=_READS_AES).decrypt(sealed)

        assert _code(refused) == "core.crypto.policy_denied"
        assert kms.unwrapped == 0


# ....................... #


class _Row(BaseModel):
    id: str
    secret: str


def _codec(ring: Keyring) -> EncryptingModelCodec[_Row]:
    return EncryptingModelCodec(
        inner=default_model_codec(_Row),
        cipher=ring,
        fields=frozenset({"secret"}),
        tenant_provider=lambda: None,
    )


class TestTheCodecAndTheSnapshot:
    @pytest.mark.parametrize("backend", ["sync", "async"])
    async def test_the_codec_reads_rows_of_both_suites(self, backend: str) -> None:
        source = MockKeyManagement()
        rows = []

        for aead, value in ((AesGcmAead(), "aes"), (ChaCha20Poly1305Aead(), "chacha")):
            writer = _codec(_ring(aead, source))
            await writer.prepare_encrypt()
            rows.append(writer.encode_persistence_mapping(_Row(id=value, secret=value)))

        kms = source if backend == "sync" else _CountingKms(source)
        reader = _codec(_ring(AesGcmAead(), kms, policy=_READS_BOTH))
        await reader.prepare_decrypt(rows)

        assert [reader.decode_mapping(row).secret for row in rows] == ["aes", "chacha"]

        frozen = reader.freeze_for_decrypt(rows)
        assert frozen is not None
        assert [frozen.decode_mapping(row).secret for row in rows] == ["aes", "chacha"]

    async def test_the_codec_pre_pass_refuses_a_suite_outside_the_read_set(self) -> None:
        source = MockKeyManagement()
        writer = _codec(_ring(ChaCha20Poly1305Aead(), source))
        await writer.prepare_encrypt()
        row = writer.encode_persistence_mapping(_Row(id="1", secret="chacha"))
        kms = _CountingKms(source)

        with pytest.raises(CoreException) as refused:
            await _codec(_ring(AesGcmAead(), kms, policy=_READS_AES)).prepare_decrypt([row])

        assert _code(refused) == "core.crypto.policy_denied"
        assert kms.unwrapped == 0

    async def test_the_snapshot_reopens_a_run_sealed_under_the_other_suite(self) -> None:
        source = MockKeyManagement()

        def snapshot(ring: Keyring) -> SearchResultSnapshot:
            return SearchResultSnapshot(
                store=object(),  # type: ignore[arg-type]
                cipher=ring,
                cipher_tenant=lambda: None,
            )

        sealed = await snapshot(_ring(ChaCha20Poly1305Aead(), source))._seal_ids(
            ["a", "b"], run_id="r1"
        )
        opened = await snapshot(_ring(AesGcmAead(), source, policy=_READS_BOTH))._open_ids(
            sealed, run_id="r1"
        )

        assert opened == ["a", "b"]

        with pytest.raises(CoreException) as refused:
            await snapshot(_ring(AesGcmAead(), source, policy=_READS_AES))._open_ids(
                sealed, run_id="r1"
            )

        assert _code(refused) == "core.crypto.policy_denied"


# ....................... #


class TestAnUncataloguedAead:
    @pytest.mark.parametrize("reader", ["keyring", "envelope_cipher"])
    @pytest.mark.parametrize("policy", [None, _READS_BOTH], ids=["no_policy", "policy"])
    def test_is_refused_when_a_reader_is_built_naming_the_class_and_the_fix(
        self, reader: str, policy: CryptoPolicy | None
    ) -> None:
        with pytest.raises(CoreException) as refused:
            if reader == "keyring":
                _ring(_UncataloguedAead(), policy=policy)
            else:
                EnvelopeCipher(kms=MockKeyManagement(), aead=_UncataloguedAead(), policy=policy)

        assert refused.value.kind is ExceptionKind.CONFIGURATION
        assert _code(refused) == "core.crypto.aead_uncatalogued"
        assert "_UncataloguedAead" in str(refused.value)
        assert "Wire AesGcmAead or ChaCha20Poly1305Aead" in str(refused.value)
        assert "propose the construction upstream" in str(refused.value)

    def test_a_framework_aead_or_one_carrying_a_framework_label_is_not_refused(
        self, warnings: MagicMock
    ) -> None:
        _ring(AesGcmAead())
        _ring(_OpenLog(ChaCha20Poly1305Aead(), []))
        EnvelopeCipher(kms=MockKeyManagement(), aead=ChaCha20Poly1305Aead())

        assert warnings.warning.call_args_list == []


# ....................... #


class TestAReadSetThatLeavesOutTheReadersOwnSuites:
    def test_a_read_set_with_matching_issue_suites_is_accepted(self, warnings: MagicMock) -> None:
        _ring(AesGcmAead(), policy=_READS_AES)
        _ring(AesGcmAead(), policy=_READS_ALL_BUT_CHUNKED_CHACHA)
        _ring(ChaCha20Poly1305Aead(), policy=_READS_BOTH)
        EnvelopeCipher(kms=MockKeyManagement(), aead=AesGcmAead(), policy=_READS_AES)

        assert warnings.warning.call_args_list == []

    def test_an_issue_suite_outside_the_read_set_is_refused_at_wiring(self) -> None:
        outside = CryptoPolicy(name="issue-outside-read", suites={"issue": _CHACHA, "read": _AES})

        with pytest.raises(CoreException) as refused:
            _ring(ChaCha20Poly1305Aead(), policy=outside)

        assert refused.value.kind is ExceptionKind.CONFIGURATION
        assert _code(refused) == "core.crypto.policy_denied"

        with pytest.raises(CoreException) as crypt:
            EnvelopeCipher(kms=MockKeyManagement(), aead=ChaCha20Poly1305Aead(), policy=outside)

        assert crypt.value.kind is ExceptionKind.CONFIGURATION
        assert _code(crypt) == "core.crypto.policy_denied"


# ....................... #


class TestTheCryptoModule:
    async def test_hands_its_policy_to_the_keyring(self) -> None:
        kms = MockKeyManagement()
        directory = StaticKeyDirectory(KeyRef(key_id="cmk"))
        sealed = await _ring(ChaCha20Poly1305Aead(), kms).encrypt(b"v", tenant=None)
        module = CryptoDepsModule(kms=kms, directory=directory, required_crypto=_READS_BOTH)
        ring = context_from_modules(module).deps.provide(KeyringDepKey)
        bare = context_from_modules(CryptoDepsModule(kms=kms, directory=directory))

        assert await ring.decrypt(sealed) == b"v"
        assert bare.deps.provide(KeyringDepKey).policy is None

    @pytest.mark.parametrize("shape", ["modules", "deps", "modules_then_deps", "deps_then_modules"])
    def test_refuses_an_uncatalogued_aead_however_it_is_wired(self, shape: str) -> None:
        kms = MockKeyManagement()
        module = CryptoDepsModule(
            kms=kms,
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            aead=_UncataloguedAead(),
            required_crypto=_READS_BOTH,
        )

        def extra() -> Deps:
            return Deps.plain(
                {DepKey[object]("app.cipher"): EnvelopeCipher(kms=kms, aead=AesGcmAead())}
            )

        wire = {
            "modules": lambda: DepsRegistry.from_modules(module, extra).freeze(),
            "deps": lambda: DepsRegistry.from_deps(module(), extra()).freeze(),
            "modules_then_deps": lambda: (
                DepsRegistry.from_modules(module).with_deps(extra()).freeze()
            ),
            "deps_then_modules": lambda: (
                DepsRegistry.from_deps(module()).with_modules(extra).freeze()
            ),
        }[shape]

        with pytest.raises(CoreException) as refused:
            wire()

        assert _code(refused) == "core.crypto.aead_uncatalogued"
