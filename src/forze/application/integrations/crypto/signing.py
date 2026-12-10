"""Signing a payload with every signer, and verifying a signature set against a keyset.

:func:`sign_payload` frames the payload, signs it with every signer and checks each fresh
signature before returning the set. :class:`SignatureVerifier` checks a set against its own
keyset and policy. :class:`PyCaVerifier` checks ML-DSA-65, ML-DSA-87 and Ed25519 signatures
in process. Every native verification runs off the event loop (``run_cpu``), at most
``max_concurrent`` at a time per verifier.
"""

import asyncio
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Final, cast, final

import attrs
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from forze.application.contracts.crypto.signing import (
    DigitalSigningPort,
    DigitalVerificationPort,
    ExternalMuSigningPort,
    Keyset,
    KeysetEntry,
    Signature,
    VerificationKey,
    mu_for,
)
from forze.base.asyncio import run_to_completion
from forze.base.crypto import SUITE_CATALOGUE, SuiteId
from forze.base.crypto.mldsa import MlDsaParameterSet, MlDsaVerifyingKey
from forze.base.crypto.signatures import signed_message
from forze.base.exceptions import CoreException, exc
from forze.base.logging import get_logger
from forze.base.primitives import run_cpu, utcnow

# ----------------------- #

logger = get_logger("forze.crypto.signing")

_PYCA_SUITES: Final = frozenset({"fzsig1/ml-dsa-65", "fzsig1/ml-dsa-87", "fzsig1/ed25519"})
_SIGNATURE_INVALID_CODE: Final = "core.crypto.signature_invalid"
_SIGNER_REFUSED_CODE: Final = "core.crypto.signer_refused"

# ....................... #


def _signature_invalid() -> CoreException:
    return exc.authentication("Signature verification failed", code=_SIGNATURE_INVALID_CODE)


def _refused(reason: str) -> CoreException:
    # One answer at the boundary; the reason only in the log.
    logger.info("Signature set refused: %s", reason)

    return _signature_invalid()


def _signer_refused(summary: str) -> CoreException:
    return exc.configuration(summary, code=_SIGNER_REFUSED_CODE)


def _verify_natively(suite: str, public_key: bytes, signature: bytes, message: bytes) -> None:
    primitive = SUITE_CATALOGUE[SuiteId(suite)].primitive

    if primitive == "ed25519":
        try:
            Ed25519PublicKey.from_public_bytes(public_key).verify(signature, message)

        except InvalidSignature:
            raise _signature_invalid() from None

        return

    key = MlDsaVerifyingKey.from_public_bytes(cast(MlDsaParameterSet, primitive), public_key)
    key.verify(signature, message)


def _entry_for(
    keyset: Keyset,
    verifiers: Sequence[DigitalVerificationPort],
    signature: Signature,
    now: datetime,
) -> KeysetEntry:
    # Everything that needs no native call: resolution, suite, length, status, window.
    entry = keyset.find(signature.provider, signature.key_id, signature.key_version)

    if entry is None:
        raise _refused("a signature names no key in the keyset")

    if signature.suite != entry.key.suite:
        raise _refused("a signature's suite differs from its key's")

    if len(signature.value) != int(
        SUITE_CATALOGUE[SuiteId(entry.key.suite)].parameters["signature"]
    ):
        raise _refused("a signature has the wrong length for its suite")

    if not entry.verifies_at(now):
        raise _refused("a signature's key is revoked or not yet valid")

    if not any(verifier.supports(entry.key.suite) for verifier in verifiers):
        raise _refused("no verifier supports a signature's suite")

    return entry


async def _check(
    verifiers: Sequence[DigitalVerificationPort],
    message: bytes,
    signature: Signature,
    entry: KeysetEntry,
) -> None:
    verifier = next(v for v in verifiers if v.supports(entry.key.suite))

    try:
        await verifier.verify(message, signature, key=entry.key)

    except CoreException as error:
        if error.code != _SIGNATURE_INVALID_CODE:
            raise

        raise _refused("a signature does not verify") from None


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class PyCaVerifier:
    """Verifies ``fzsig1/ml-dsa-65``, ``fzsig1/ml-dsa-87`` and ``fzsig1/ed25519`` signatures
    with ``cryptography``, under the empty context, off the event loop."""

    def supports(self, suite: str) -> bool:
        """Whether *suite* is one of the three."""

        return suite in _PYCA_SUITES

    # ....................... #

    async def verify(
        self,
        message: bytes,
        signature: Signature,
        *,
        key: VerificationKey,
    ) -> None:
        """Check *signature* over *message* under *key*.

        :raises CoreException: ``authentication`` (``core.crypto.signature_invalid``) on any
            failure: an unsupported suite, a suite other than the key's, a wrong length or a
            bad signature.
        """

        if signature.suite != key.suite or not self.supports(key.suite):
            raise _signature_invalid()

        await run_cpu(_verify_natively, key.suite, key.public_key, signature.value, message)


# ....................... #


def _verifier_tuple(
    value: Iterable[DigitalVerificationPort],
) -> tuple[DigitalVerificationPort, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the field's ``__init__`` parameter."""

    return tuple(value)


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class SignatureVerifier:
    """Checks a signature set against its own keyset and policy.

    The keys and the policy come only from :attr:`keyset`. A signature's key fields only select
    an entry; an artifact's claimed trust domain or epoch is refused when it disagrees and is
    otherwise ignored. Every check reads the ambient clock
    (:func:`~forze.base.primitives.utcnow`), never a time the artifact carries.

    :raises CoreException: ``configuration`` for a :attr:`max_concurrent` below 1.
    """

    keyset: Keyset
    """The trusted keys and policy."""

    verifiers: tuple[DigitalVerificationPort, ...] = attrs.field(
        factory=lambda: (PyCaVerifier(),), converter=_verifier_tuple
    )
    """The verifiers, the first that supports a suite checks it."""

    max_concurrent: int = 4
    """The most native verifications this verifier runs at once; the rest wait."""

    _slots: asyncio.Semaphore = attrs.field(init=False, repr=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.max_concurrent < 1:
            raise exc.configuration("max_concurrent must be at least 1")

        self._slots = asyncio.Semaphore(self.max_concurrent)

    # ....................... #

    async def verify(
        self,
        *,
        domain: str,
        payload: bytes,
        signatures: Sequence[Signature],
        claimed_trust_domain: str | None = None,
        claimed_epoch: int | None = None,
    ) -> None:
        """Check *signatures* over ``signed_message(domain, payload)``.

        :param domain: The signing domain, a versioned name.
        :param payload: The exact bytes that were signed.
        :param signatures: The detached signature set.
        :param claimed_trust_domain: The trust domain the artifact claims, if it claims one.
        :param claimed_epoch: The keyset epoch the artifact claims, if it claims one.
        :raises CoreException: ``authentication`` (``core.crypto.signature_invalid``) for any
            failure: a claim that disagrees, too many signatures, a wrong length, a signature
            that names no trusted key or another suite, a revoked or not yet valid key, a bad
            signature, or an unmet policy.
        """

        keyset = self.keyset

        if claimed_trust_domain is not None and claimed_trust_domain != keyset.trust_domain:
            raise _refused("the artifact claims another trust domain")

        if claimed_epoch is not None and claimed_epoch > keyset.epoch:
            raise _refused("the artifact claims an epoch above the keyset's")

        # Matched to entries here and checked after awaits: one copy, whatever the caller does.
        signatures = tuple(signatures)
        policy = keyset.policy

        if len(signatures) > len(policy.requirements):
            raise _refused("more signatures than the policy has requirements")

        now = utcnow()
        entries = [_entry_for(keyset, self.verifiers, signature, now) for signature in signatures]

        if len({id(entry) for entry in entries}) != len(entries):
            raise _refused("two signatures by one key")

        if policy.distinct_custody and len({e.custody for e in entries}) != len(entries):
            raise _refused("two signatures under one custody")

        # Counted by the trusted entries' suites, never the signatures' own. Each suite is in one
        # family and the set is no larger than the policy, so every requirement met exactly once
        # leaves no signature unused.
        for requirement in policy.requirements:
            if sum(entry.key.suite in requirement.suites for entry in entries) != 1:
                raise _refused(f"the {requirement.family} requirement is not met exactly once")

        message = signed_message(domain, payload)

        for signature, entry in zip(signatures, entries, strict=True):
            async with self._slots:
                # A native check runs on when its caller is cancelled: the slot waits for it.
                await run_to_completion(_check(self.verifiers, message, signature, entry))


# ....................... #


async def sign_payload(
    signers: Sequence[DigitalSigningPort],
    *,
    keyset: Keyset,
    domain: str,
    payload: bytes,
) -> tuple[Signature, ...]:
    """Sign ``signed_message(domain, payload)`` with every signer, and check each signature.

    A signer signs the message itself when it fits the signer's ``max_message_bytes``, and an
    external mu computed from its key in *keyset* otherwise. Each fresh signature is verified
    against that key before the set is returned. The set comes back whole or not at all.

    :param signers: Every signer, each pinned to a key *keyset* lists as ``active``.
    :param keyset: The keyset the signatures must verify under.
    :param domain: The signing domain, a versioned name.
    :param payload: The bytes to sign.
    :returns: One signature per signer, in signer order.
    :raises CoreException: ``configuration`` (``core.crypto.signer_refused``) for no signers,
        a signer whose key the keyset does not list as ``active`` at this time, a message too
        long for a signer that cannot sign an external mu, or a fresh signature that does not
        verify under the signer's key; whatever a signer raises.
    """

    if not signers:
        raise _signer_refused("sign_payload needs at least one signer")

    message = signed_message(domain, payload)
    verifiers = (PyCaVerifier(),)
    now = utcnow()
    signatures: list[Signature] = []

    for signer in signers:
        key = signer.key
        entry = keyset.find(key.provider, key.key_id, key.version or "")

        if entry is None or entry.key.suite != signer.suite or not entry.issues_at(now):
            raise _signer_refused(
                f"The keyset lists no active {signer.suite} key {key.key_id!r} version "
                f"{key.version!r} at this time"
            )

        limit = signer.max_message_bytes

        if limit is None or len(message) <= limit:
            signature = await signer.sign(message)

        elif isinstance(signer, ExternalMuSigningPort):
            # The message is long here, so hashing it stays off the event loop.
            signature = await signer.sign_mu(await run_cpu(mu_for, entry.key, message))

        else:
            raise _signer_refused(
                f"The message is over the signer's {limit} bytes and it signs no external mu"
            )

        claimed = (signature.provider, signature.key_id, signature.key_version, signature.suite)

        try:
            if claimed != (key.provider, key.key_id, key.version, signer.suite):
                raise _refused("a signer answered for another key")

            await _check(
                verifiers, message, signature, _entry_for(keyset, verifiers, signature, now)
            )

        except CoreException as error:
            if error.code != _SIGNATURE_INVALID_CODE:
                raise

            raise _signer_refused(
                f"A fresh signature by key {key.key_id!r} does not verify under the keyset"
            ) from error

        signatures.append(signature)

    return tuple(signatures)
