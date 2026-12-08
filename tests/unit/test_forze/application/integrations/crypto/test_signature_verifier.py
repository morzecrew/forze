"""Tests for signing a payload and verifying a signature set against a keyset."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import attrs
import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519

from forze.application.contracts.crypto import CryptoPurpose, KeyIdentity
from forze.application.contracts.crypto.signing import (
    ExternalMu,
    Keyset,
    KeysetEntry,
    KeyStatus,
    Signature,
    SignaturePolicy,
    SignatureRequirement,
    VerificationKey,
    mu_for,
)
from forze.application.integrations.crypto import signing as signing_module
from forze.application.integrations.crypto.signing import (
    PyCaVerifier,
    SignatureVerifier,
    sign_payload,
)
from forze.base.crypto.mldsa import MlDsaParameterSet, MlDsaSigningKey
from forze.base.crypto.signatures import signed_message
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import (
    ThreadPoolCpuExecutor,
    bind_cpu_executor,
    bind_time_source,
    run_cpu,
)
from forze.base.primitives.time_source import FrozenTimeSource
from tests.support.counting_executor import CountingExecutor

pytestmark = pytest.mark.unit

# ----------------------- #

ML65 = "fzsig1/ml-dsa-65"
ML87 = "fzsig1/ml-dsa-87"
ED = "fzsig1/ed25519"
DOMAIN = "forze.test.artifact/v1"
PAYLOAD = b"the artifact bytes"
NOW = datetime(2026, 12, 8, 12, tzinfo=UTC)


@attrs.define(eq=False)
class _Signer:
    """A signer over a fixed seed, with the hooks a test needs to misbehave."""

    suite: str
    seed: int
    provider: str = "local"
    version: str = "v1"
    max_message_bytes: int | None = None
    answer_as: str | None = None
    corrupt: bool = False
    calls: list[str] = attrs.field(factory=list)

    @property
    def native(self) -> MlDsaSigningKey | ed25519.Ed25519PrivateKey:
        if self.suite == ED:
            return ed25519.Ed25519PrivateKey.from_private_bytes(bytes([self.seed]) * 32)

        parameter_set = cast(MlDsaParameterSet, self.suite.split("/")[1])

        return MlDsaSigningKey.from_seed(parameter_set, bytes([self.seed]) * 32)

    @property
    def key(self) -> KeyIdentity:
        return KeyIdentity(
            provider=self.provider,
            key_id=f"k{self.seed}",
            version=self.version,
            algorithm=None,
            purpose=CryptoPurpose.SIGNATURE,
            scope=None,
        )

    @property
    def verification_key(self) -> VerificationKey:
        native = self.native
        public = (
            native.public_key().public_bytes_raw()
            if isinstance(native, ed25519.Ed25519PrivateKey)
            else native.verifying_key().public_bytes()
        )

        return VerificationKey(key=self.key, suite=self.suite, public_key=public)

    def _signature(self, value: bytes) -> Signature:
        if self.corrupt:
            value = bytes([value[0] ^ 1]) + value[1:]

        return Signature(
            suite=self.suite,
            provider=self.provider,
            key_id=self.answer_as or f"k{self.seed}",
            key_version=self.version,
            value=value,
        )

    async def sign(self, message: bytes) -> Signature:
        self.calls.append("sign")

        return self._signature(self.native.sign(message))


@attrs.define(eq=False)
class _MuSigner(_Signer):
    async def sign_mu(self, mu: ExternalMu) -> Signature:
        self.calls.append("sign_mu")
        native = self.native
        assert isinstance(native, MlDsaSigningKey)

        return self._signature(native.sign_mu(mu.value))


def _entry(
    signer: _Signer, status: KeyStatus = "active", custody: str = "software", **window: Any
) -> KeysetEntry:
    return KeysetEntry(key=signer.verification_key, status=status, custody=custody, **window)


def _keyset(
    *entries: KeysetEntry,
    families: tuple[str, ...] = ("ml-dsa",),
    distinct_custody: bool = False,
    trust_domain: str = "portability",
    epoch: int = 0,
) -> Keyset:
    suites = {"ml-dsa": frozenset({ML65, ML87}), "ed25519": frozenset({ED})}
    requirements = tuple(
        SignatureRequirement(family=family, suites=suites[family])  # type: ignore[arg-type]
        for family in families
    )

    return Keyset(
        trust_domain=trust_domain,
        policy=SignaturePolicy(requirements=requirements, distinct_custody=distinct_custody),
        entries=entries,
        epoch=epoch,
    )


@pytest.fixture(autouse=True)
def _frozen_clock() -> Iterator[None]:
    with bind_time_source(FrozenTimeSource(NOW)):
        yield


async def _sign(signers: list[_Signer], keyset: Keyset) -> tuple[Signature, ...]:
    return await sign_payload(signers, keyset=keyset, domain=DOMAIN, payload=PAYLOAD)


async def _refused(
    keyset: Keyset, signatures: tuple[Signature, ...] | list[Signature], **kw: Any
) -> None:
    arguments: dict[str, Any] = {"domain": DOMAIN, "payload": PAYLOAD, **kw}

    with pytest.raises(CoreException) as refused:
        await SignatureVerifier(keyset=keyset).verify(signatures=signatures, **arguments)

    # One answer at the boundary, whatever the reason.
    assert refused.value.kind is ExceptionKind.AUTHENTICATION
    assert refused.value.code == "core.crypto.signature_invalid"
    assert refused.value.summary == "Signature verification failed"
    assert refused.value.details is None


async def _signer_refused(call: Callable[[], Any]) -> CoreException:
    with pytest.raises(CoreException) as refused:
        await call()

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "core.crypto.signer_refused"

    return refused.value


# ....................... #


class TestPolicy:
    async def test_one_family_required_and_present_verifies(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))

        await SignatureVerifier(keyset=keyset).verify(
            domain=DOMAIN, payload=PAYLOAD, signatures=await _sign([signer], keyset)
        )

    async def test_two_families_both_present_verify(self) -> None:
        pq, classical = _Signer(ML87, 1), _Signer(ED, 2)
        keyset = _keyset(_entry(pq), _entry(classical), families=("ml-dsa", "ed25519"))

        signatures = await _sign([pq, classical], keyset)
        await SignatureVerifier(keyset=keyset).verify(
            domain=DOMAIN, payload=PAYLOAD, signatures=signatures[::-1]
        )

    async def test_two_families_required_and_one_stripped_is_refused(self) -> None:
        pq, classical = _Signer(ML65, 1), _Signer(ED, 2)
        keyset = _keyset(_entry(pq), _entry(classical), families=("ml-dsa", "ed25519"))
        signatures = await _sign([pq, classical], keyset)

        await _refused(keyset, signatures[1:])
        await _refused(keyset, signatures[:1])

    async def test_two_signatures_of_one_family_never_meet_two_families(self) -> None:
        first, second = _Signer(ML65, 1), _Signer(ML87, 2)
        classical = _Signer(ED, 3)
        keyset = _keyset(
            _entry(first), _entry(second), _entry(classical), families=("ml-dsa", "ed25519")
        )

        await _refused(keyset, await _sign([first, second], keyset))

    async def test_an_extra_signature_from_an_unknown_key_is_refused(self) -> None:
        signer, stranger = _Signer(ML65, 1), _Signer(ED, 9)
        keyset = _keyset(_entry(signer), _entry(_Signer(ED, 2)), families=("ml-dsa", "ed25519"))
        signature = (await _sign([signer], keyset))[0]
        foreign = await stranger.sign(signed_message(DOMAIN, PAYLOAD))

        await _refused(keyset, [signature, foreign])

    async def test_an_extra_signature_from_a_listed_key_of_another_family_is_refused(
        self,
    ) -> None:
        pq, classical = _Signer(ML65, 1), _Signer(ED, 2)
        keyset = _keyset(_entry(pq), _entry(classical), families=("ml-dsa",))
        signature = (await _sign([pq], keyset))[0]
        extra = await classical.sign(signed_message(DOMAIN, PAYLOAD))

        await _refused(keyset, [signature, extra])

    async def test_more_signatures_than_requirements_are_refused(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signature = (await _sign([signer], keyset))[0]

        await _refused(keyset, [signature, signature])

    async def test_an_empty_set_meets_no_policy(self) -> None:
        await _refused(_keyset(_entry(_Signer(ML65, 1))), [])

    async def test_a_suite_other_than_the_entrys_is_refused(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signature = (await _sign([signer], keyset))[0]

        await _refused(keyset, [attrs.evolve(signature, suite=ML87)])

    @pytest.mark.parametrize(
        ("status", "window"),
        [
            ("revoked", {}),
            ("active", {"not_before": NOW + timedelta(seconds=1)}),
        ],
        ids=["revoked", "not-yet-valid"],
    )
    async def test_a_revoked_or_not_yet_valid_key_is_refused(
        self, status: KeyStatus, window: dict[str, datetime]
    ) -> None:
        signer = _Signer(ML65, 1)
        signature = (await _sign([signer], _keyset(_entry(signer))))[0]

        await _refused(_keyset(_entry(signer, status, **window)), [signature])

    async def test_a_verify_only_or_expired_key_still_verifies(self) -> None:
        signer = _Signer(ML65, 1)
        signature = (await _sign([signer], _keyset(_entry(signer))))[0]

        for entry in (
            _entry(signer, "verify_only"),
            _entry(signer, not_after=NOW - timedelta(days=1)),
        ):
            await SignatureVerifier(keyset=_keyset(entry)).verify(
                domain=DOMAIN, payload=PAYLOAD, signatures=[signature]
            )

    async def test_distinct_custody_refuses_one_label_twice(self) -> None:
        pq, classical = _Signer(ML65, 1), _Signer(ED, 2)
        families = ("ml-dsa", "ed25519")
        same = _keyset(_entry(pq), _entry(classical), families=families, distinct_custody=True)
        distinct = _keyset(
            _entry(pq), _entry(classical, custody="hsm"), families=families, distinct_custody=True
        )
        signatures = await _sign([pq, classical], distinct)

        await SignatureVerifier(keyset=distinct).verify(
            domain=DOMAIN, payload=PAYLOAD, signatures=signatures
        )
        await _refused(same, signatures)

    async def test_a_bad_signature_is_refused(self) -> None:
        signer = _Signer(ED, 1)
        keyset = _keyset(_entry(signer), families=("ed25519",))
        signature = (await _sign([signer], keyset))[0]
        flipped = bytes([signature.value[0] ^ 1]) + signature.value[1:]

        await _refused(keyset, [attrs.evolve(signature, value=flipped)])


class TestFraming:
    async def test_a_signature_for_one_domain_fails_as_another(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signatures = await _sign([signer], keyset)

        await _refused(keyset, signatures, domain="forze.test.other/v1")

    async def test_a_signature_over_the_unframed_payload_fails(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        unframed = await signer.sign(PAYLOAD)

        await _refused(keyset, [unframed])


class TestTenantAndClaims:
    async def test_the_same_key_id_under_another_provider_does_not_resolve(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signature = (await _sign([signer], keyset))[0]

        await _refused(keyset, [attrs.evolve(signature, provider="tenant-b")])

    async def test_another_claimed_trust_domain_is_refused(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signatures = await _sign([signer], keyset)

        await _refused(keyset, signatures, claimed_trust_domain="audit")
        await SignatureVerifier(keyset=keyset).verify(
            domain=DOMAIN,
            payload=PAYLOAD,
            signatures=signatures,
            claimed_trust_domain="portability",
        )

    async def test_a_claimed_epoch_above_the_keysets_is_refused(self) -> None:
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer), epoch=2)
        signatures = await _sign([signer], keyset)

        await _refused(keyset, signatures, claimed_epoch=3)

    async def test_a_claimed_lower_epoch_selects_nothing_older(self) -> None:
        signer = _Signer(ML65, 1)
        signatures = await _sign([signer], _keyset(_entry(signer), epoch=2))

        # The current keyset revoked the key; a claim of an older epoch does not bring it back.
        await _refused(_keyset(_entry(signer, "revoked"), epoch=2), signatures, claimed_epoch=1)


@attrs.define
class _Counting:
    """A verifier that accepts everything it is asked, and counts the asks."""

    calls: int = 0

    def supports(self, suite: str) -> bool:
        return True

    async def verify(self, message: bytes, signature: Signature, *, key: VerificationKey) -> None:
        self.calls += 1


class TestBounds:
    async def test_a_wrong_length_never_reaches_a_verifier(self) -> None:
        counting = _Counting()
        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signature = (await _sign([signer], keyset))[0]

        for value in (signature.value[:-1], signature.value + b"\x00", b""):
            with pytest.raises(CoreException):
                await SignatureVerifier(keyset=keyset, verifiers=(counting,)).verify(
                    domain=DOMAIN,
                    payload=PAYLOAD,
                    signatures=[attrs.evolve(signature, value=value)],
                )

        assert counting.calls == 0

    @pytest.mark.parametrize(
        ("signed", "relabelled"), [(ED, ML65), (ML65, ML87)], ids=["across-families", "in-family"]
    )
    async def test_a_relabelled_suite_never_reaches_a_verifier(
        self, signed: str, relabelled: str
    ) -> None:
        # A verifier that checks nothing itself must still never see a signature whose suite is
        # not its entry's, even when the policy allows both suites.
        signer = _Signer(signed, 1)
        keyset = _keyset(_entry(signer), _entry(_Signer(ML65, 2)), families=("ml-dsa",))
        signature = await signer.sign(signed_message(DOMAIN, PAYLOAD))
        counting = _Counting()

        with pytest.raises(CoreException):
            await SignatureVerifier(keyset=keyset, verifiers=(counting,)).verify(
                domain=DOMAIN,
                payload=PAYLOAD,
                signatures=[attrs.evolve(signature, suite=relabelled)],
            )

        assert counting.calls == 0

    async def test_a_cancelled_check_keeps_its_slot_until_its_native_call_ends(self) -> None:
        # A native call cannot be stopped, so the bound holds only if its slot outlives the caller.
        release, started = threading.Event(), threading.Semaphore(0)
        running: list[int] = []

        def native() -> None:
            running.append(1)
            started.release()
            release.wait(5)
            running.pop()

        class _Native(_Counting):
            async def verify(
                self, message: bytes, signature: Signature, *, key: VerificationKey
            ) -> None:
                await run_cpu(native)

        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signature = (await _sign([signer], keyset))[0]
        verifier = SignatureVerifier(keyset=keyset, verifiers=(_Native(),), max_concurrent=1)

        def check() -> Any:
            return verifier.verify(domain=DOMAIN, payload=PAYLOAD, signatures=[signature])

        with bind_cpu_executor(ThreadPoolCpuExecutor(max_workers=2)):
            first = asyncio.create_task(check())
            await asyncio.to_thread(started.acquire)
            first.cancel()
            second = asyncio.create_task(check())
            await asyncio.sleep(0.05)

            assert len(running) == 1

            release.set()
            await second
            with pytest.raises(asyncio.CancelledError):
                await first

    def test_max_concurrent_is_at_least_one(self) -> None:
        with pytest.raises(CoreException):
            SignatureVerifier(keyset=_keyset(), max_concurrent=0)

    async def test_a_suite_no_verifier_supports_is_refused(self) -> None:
        @attrs.define
        class _Nothing:
            def supports(self, suite: str) -> bool:
                return False

            async def verify(
                self, message: bytes, signature: Signature, *, key: VerificationKey
            ) -> None:
                raise AssertionError("never called")

        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signatures = await _sign([signer], keyset)

        with pytest.raises(CoreException) as refused:
            await SignatureVerifier(keyset=keyset, verifiers=(_Nothing(),)).verify(
                domain=DOMAIN, payload=PAYLOAD, signatures=signatures
            )

        assert refused.value.code == "core.crypto.signature_invalid"

    async def test_a_verifier_failing_otherwise_is_not_read_as_a_bad_signature(self) -> None:
        @attrs.define
        class _Down:
            def supports(self, suite: str) -> bool:
                return True

            async def verify(
                self, message: bytes, signature: Signature, *, key: VerificationKey
            ) -> None:
                raise exc.infrastructure("verifier unreachable")

        signer = _Signer(ML65, 1)
        keyset = _keyset(_entry(signer))
        signatures = await _sign([signer], keyset)

        with pytest.raises(CoreException) as failed:
            await SignatureVerifier(keyset=keyset, verifiers=(_Down(),)).verify(
                domain=DOMAIN, payload=PAYLOAD, signatures=signatures
            )

        assert failed.value.kind is ExceptionKind.INFRASTRUCTURE

    async def test_one_signature_twice_under_two_families_is_refused(self) -> None:
        pq, classical = _Signer(ML65, 1), _Signer(ED, 2)
        keyset = _keyset(_entry(pq), _entry(classical), families=("ml-dsa", "ed25519"))
        signature = (await _sign([pq], _keyset(_entry(pq))))[0]

        await _refused(keyset, [signature, signature])

    async def test_the_set_checked_is_the_set_given_at_the_call(self) -> None:
        # The caller's list changing while a check runs changes neither the set nor the answer.
        pq, classical = _Signer(ML65, 1), _Signer(ED, 2)
        keyset = _keyset(_entry(pq), _entry(classical), families=("ml-dsa", "ed25519"))
        signatures = list(await _sign([pq, classical], keyset))
        given, checked = tuple(signatures), list[Signature]()

        @attrs.define
        class _Clearing:
            def supports(self, suite: str) -> bool:
                return True

            async def verify(
                self, message: bytes, signature: Signature, *, key: VerificationKey
            ) -> None:
                checked.append(signature)
                signatures.clear()

        await SignatureVerifier(keyset=keyset, verifiers=(_Clearing(),)).verify(
            domain=DOMAIN, payload=PAYLOAD, signatures=signatures
        )

        assert tuple(checked) == given


class TestPyCaVerifier:
    def test_it_supports_the_three_suites(self) -> None:
        verifier = PyCaVerifier()

        assert all(verifier.supports(suite) for suite in (ML65, ML87, ED))
        assert not verifier.supports("fzsig1/slh-dsa-sha2-128s")

    async def test_a_signature_of_another_suite_than_the_key_is_refused(self) -> None:
        signer = _Signer(ML65, 1)
        signature = await signer.sign(b"m")

        with pytest.raises(CoreException) as refused:
            await PyCaVerifier().verify(
                b"m", attrs.evolve(signature, suite=ED), key=signer.verification_key
            )

        assert refused.value.code == "core.crypto.signature_invalid"


class TestLoad:
    @pytest.mark.parametrize("suite", [ML65, ED])
    async def test_a_flood_of_invalid_signatures_runs_at_most_max_concurrent(
        self, suite: str
    ) -> None:
        signer = _Signer(suite, 1)
        family = "ed25519" if suite == ED else "ml-dsa"
        keyset = _keyset(_entry(signer), families=(family,))
        signature = (await _sign([signer], keyset))[0]
        forged = attrs.evolve(signature, value=bytes(len(signature.value)))
        verifier = SignatureVerifier(keyset=keyset, max_concurrent=3)
        executor = CountingExecutor()

        async def attempt() -> None:
            with pytest.raises(CoreException):
                await verifier.verify(domain=DOMAIN, payload=PAYLOAD, signatures=[forged])

        with bind_cpu_executor(executor):
            await asyncio.gather(*(attempt() for _ in range(40)))

        assert executor.peak == 3


class TestSignPayload:
    async def test_it_returns_one_signature_per_signer_in_order(self) -> None:
        pq, classical = _Signer(ML65, 1), _Signer(ED, 2)
        keyset = _keyset(_entry(pq), _entry(classical), families=("ml-dsa", "ed25519"))

        signatures = await _sign([pq, classical], keyset)

        assert [s.suite for s in signatures] == [ML65, ED]
        assert [s.key_id for s in signatures] == ["k1", "k2"]

    async def test_a_long_message_goes_through_external_mu_and_verifies_normally(self) -> None:
        signer = _MuSigner(ML87, 1, max_message_bytes=16)
        keyset = _keyset(_entry(signer))

        signatures = await _sign([signer], keyset)

        assert signer.calls == ["sign_mu"]
        await SignatureVerifier(keyset=keyset).verify(
            domain=DOMAIN, payload=PAYLOAD, signatures=signatures
        )

    async def test_the_external_mu_is_hashed_off_the_event_loop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A long message is what reaches this path, and hashing it would stall the loop.
        signer = _MuSigner(ML87, 1, max_message_bytes=16)
        keyset = _keyset(_entry(signer))
        hashed_on: list[int] = []

        def recording(key: VerificationKey, message: bytes) -> ExternalMu:
            hashed_on.append(threading.get_ident())

            return mu_for(key, message)

        monkeypatch.setattr(signing_module, "mu_for", recording)

        with bind_cpu_executor(ThreadPoolCpuExecutor(max_workers=1)):
            await _sign([signer], keyset)

        assert hashed_on and hashed_on[0] != threading.get_ident()

    async def test_a_message_that_fits_is_signed_as_it_is(self) -> None:
        signer = _MuSigner(ML65, 1, max_message_bytes=4096)

        await _sign([signer], _keyset(_entry(signer)))

        assert signer.calls == ["sign"]

    async def test_a_long_message_for_a_signer_without_mu_is_refused(self) -> None:
        signer = _Signer(ML65, 1, max_message_bytes=16)

        await _signer_refused(lambda: _sign([signer], _keyset(_entry(signer))))
        assert signer.calls == []

    @pytest.mark.parametrize(
        ("status", "window"),
        [
            ("verify_only", {}),
            ("revoked", {}),
            ("active", {"not_before": NOW + timedelta(seconds=1)}),
            ("active", {"not_after": NOW - timedelta(seconds=1)}),
        ],
        ids=["verify-only", "revoked", "before-window", "after-window"],
    )
    async def test_a_signer_whose_key_may_not_issue_is_refused_before_signing(
        self, status: KeyStatus, window: dict[str, datetime]
    ) -> None:
        signer = _Signer(ML65, 1)

        await _signer_refused(lambda: _sign([signer], _keyset(_entry(signer, status, **window))))
        assert signer.calls == []

    async def test_a_signer_missing_from_the_keyset_is_refused(self) -> None:
        listed, missing = _Signer(ML65, 1), _Signer(ED, 2)
        keyset = _keyset(_entry(listed), families=("ml-dsa",))

        await _signer_refused(lambda: _sign([listed, missing], keyset))

    async def test_a_signer_answering_for_another_key_is_refused(self) -> None:
        honest, liar = _Signer(ML65, 1), _Signer(ML65, 2, answer_as="k1")
        keyset = _keyset(_entry(honest), _entry(liar))

        await _signer_refused(lambda: _sign([liar], keyset))

    async def test_a_fresh_signature_that_does_not_verify_is_refused(self) -> None:
        signer = _Signer(ED, 1, corrupt=True)

        await _signer_refused(
            lambda: _sign([signer], _keyset(_entry(signer), families=("ed25519",)))
        )

    async def test_no_signers_is_refused(self) -> None:
        await _signer_refused(lambda: _sign([], _keyset()))

    async def test_one_failing_signer_returns_nothing(self) -> None:
        good, bad = _Signer(ML65, 1), _Signer(ED, 2, corrupt=True)
        keyset = _keyset(_entry(good), _entry(bad), families=("ml-dsa", "ed25519"))

        await _signer_refused(lambda: _sign([good, bad], keyset))

    async def test_a_failing_check_is_not_read_as_a_bad_signature(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def unavailable(*args: Any, **kwargs: Any) -> None:
            raise exc.infrastructure("backend unavailable")

        monkeypatch.setattr(PyCaVerifier, "verify", unavailable)
        signer = _Signer(ML65, 1)

        with pytest.raises(CoreException) as failed:
            await _sign([signer], _keyset(_entry(signer)))

        assert failed.value.kind is ExceptionKind.INFRASTRUCTURE
