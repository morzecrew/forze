"""Envelope cipher — composes a key manager and an AEAD into value crypto.

This is the provider-agnostic core of envelope encryption. It performs one async
key-management call plus one local AEAD operation per value, and emits a
self-describing :class:`~forze.base.crypto.EncryptedEnvelope` so the decrypt path
needs nothing but the ciphertext and the matching associated data.

Phase 0 generates a data key per value; data-key caching / reuse (one key per
tenant per key version) is a later optimization layered above this seam.
"""

import inspect
from collections.abc import Sequence
from typing import TYPE_CHECKING, final

import attrs

from forze.base.crypto import (
    Aead,
    CryptoPurpose,
    EncryptedEnvelope,
    ensure_algorithm,
    pack_envelope,
    unpack_envelope,
    v1_suite,
)
from forze.base.exceptions import CoreException

from .assurance import CryptoEvidence
from .deps import KeyManagementDepKey
from .ports import KeyManagementPort
from .value_objects import KeyRef

if TYPE_CHECKING:
    from forze.application.execution import WiringFinding

# ----------------------- #


def key_backend_evidence(kms: KeyManagementPort) -> tuple[CryptoEvidence, ...]:
    """The crypto evidence *kms* reports, for a component that holds it to pass on.

    A backend that reports no ``key_wrap`` record, nothing at all included, also gets a
    **presence** record: ``crypto.kms``, ``key_wrap``, its class name and the ``unobservable``
    limitation, so it reads ``unknown`` under every requirement it matches, never ``pass`` or
    ``not_applicable``.
    """

    report = getattr(kms, "crypto_evidence", None)
    records = tuple(report()) if inspect.ismethod(report) else ()

    if any(record.purpose == CryptoPurpose.KEY_WRAP for record in records):
        return records

    return (
        *records,
        CryptoEvidence(
            component=KeyManagementDepKey.name,
            purpose=CryptoPurpose.KEY_WRAP,
            implementation=type(kms).__qualname__,
            limitations=frozenset({"unobservable"}),
        ),
    )


# ....................... #


def aead_storage_evidence(
    component: str,
    aead: Aead,
    backend: Sequence[CryptoEvidence],
    *,
    chunked: bool,
) -> tuple[CryptoEvidence, ...]:
    """Records for values *aead* seals under data keys from a backend that reports *backend*.

    Each names the suite of *aead* in the chunked or whole-value format and carries the
    data-key size the backend reports in a ``key_wrap`` record, one record per size when it
    reports several and one with no size when it reports none. An AEAD outside the catalogue
    names no suite and carries the ``unobservable`` limitation, so it reads ``unknown`` under
    any storage requirement.
    """

    try:
        suite = v1_suite(aead.algorithm, chunked=chunked).id

    except CoreException:
        suite = None

    # Every size the backend reports gets its own record, so a smaller one is judged too.
    # De-duplicated in report order, never sorted: a size may be text beside a number.
    sizes = list(
        dict.fromkeys(
            record.parameters["key"]
            for record in backend
            if record.purpose == CryptoPurpose.KEY_WRAP and "key" in record.parameters
        )
    )

    return tuple(
        CryptoEvidence(
            component=component,
            purpose=CryptoPurpose.AEAD_STORAGE,
            implementation=type(aead).__qualname__,
            configured_suite=suite,
            parameters={} if size is None else {"key": size},
            # An AEAD outside the catalogue names no construction, so it cannot back a pass
            # under any storage requirement, even one that names no suite.
            limitations=frozenset() if suite else frozenset({"unobservable"}),
        )
        for size in sizes or (None,)
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class EnvelopeCipher:
    """Encrypt/decrypt opaque byte values using envelope encryption."""

    kms: KeyManagementPort
    """Key manager that generates and unwraps data-encryption keys."""

    aead: Aead
    """Local authenticated cipher applied under each data key."""

    # ....................... #

    def posture_findings(self) -> tuple["WiringFinding", ...]:
        """The key backend's own posture findings, so a production posture judges the backend
        however this cipher is wired, built ``Deps`` included."""

        report = getattr(self.kms, "posture_findings", None)

        return tuple(report()) if inspect.ismethod(report) else ()

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """A ``crypto.envelope/fzev1`` record for :attr:`aead` (see
        :func:`aead_storage_evidence`), then the key backend's own (see
        :func:`key_backend_evidence`), so both are judged however this cipher is wired."""

        backend = key_backend_evidence(self.kms)

        return (
            *aead_storage_evidence("crypto.envelope/fzev1", self.aead, backend, chunked=False),
            *backend,
        )

    # ....................... #

    async def encrypt(
        self,
        plaintext: bytes,
        *,
        key_ref: KeyRef,
        aad: bytes = b"",
    ) -> bytes:
        """Encrypt *plaintext*, returning a packed, self-describing envelope.

        :param key_ref: Key-encryption key to wrap the per-value data key under.
        :param aad: Associated data bound into the ciphertext (e.g. tenant id +
            field name); the identical value is required to decrypt.
        """

        data_key = await self.kms.generate_data_key(key_ref)

        nonce, ciphertext = self.aead.seal(
            key=data_key.plaintext,
            plaintext=plaintext,
            aad=aad,
        )

        envelope = EncryptedEnvelope(
            alg=self.aead.algorithm,
            key_id=data_key.key_id,
            key_version=data_key.key_version,
            nonce=nonce,
            wrapped_dek=data_key.wrapped,
            ciphertext=ciphertext,
        )

        return pack_envelope(envelope)

    # ....................... #

    async def decrypt(self, blob: bytes, *, aad: bytes = b"") -> bytes:
        """Decrypt a packed envelope produced by :meth:`encrypt`.

        The key-encryption key and version are read from the envelope, so values
        wrapped under a now-rotated key still decrypt.

        :param aad: Must equal the value passed to :meth:`encrypt`.
        :raises CoreException: ``validation`` for a malformed envelope, an
            algorithm mismatch between the envelope and the wired cipher, or an
            authentication failure surfaced by the AEAD on tamper / wrong ``aad``.
        """

        envelope = unpack_envelope(blob)
        ensure_algorithm(envelope, self.aead.algorithm)

        data_key = await self.kms.unwrap_data_key(
            wrapped=envelope.wrapped_dek,
            key_ref=KeyRef(key_id=envelope.key_id, version=envelope.key_version),
        )

        return self.aead.open(
            key=data_key,
            nonce=envelope.nonce,
            ciphertext=envelope.ciphertext,
            aad=aad,
        )
