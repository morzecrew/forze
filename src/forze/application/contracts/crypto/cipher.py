"""Envelope cipher — composes a key manager and an AEAD into value crypto.

This is the provider-agnostic core of envelope encryption. It performs one async
key-management call plus one local AEAD operation per value, and emits a
self-describing :class:`~forze.base.crypto.EncryptedEnvelope` so the decrypt path
needs nothing but the ciphertext and the matching associated data.

Phase 0 generates a data key per value; data-key caching / reuse (one key per
tenant per key version) is a later optimization layered above this seam.
"""

import inspect
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Final, final

import attrs

from forze.application._logger import logger
from forze.base.crypto import (
    Aead,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPurpose,
    EncryptedEnvelope,
    SuiteId,
    pack_envelope,
    unpack_envelope,
    v1_suite,
)
from forze.base.exceptions import CoreException, exc

from .assurance import CryptoEvidence, CryptoPolicy
from .deps import KeyManagementDepKey
from .ports import KeyManagementPort
from .value_objects import KeyRef

if TYPE_CHECKING:
    from forze.application.execution import WiringFinding

# ----------------------- #

_FRAMEWORK_AEADS: Final[tuple[Aead, ...]] = (AesGcmAead(), ChaCha20Poly1305Aead())
"""The framework's AEADs, the only implementations a suite read from a header can select."""


def _algorithm_mismatch(alg: str, wired: str) -> CoreException:
    return exc.validation(
        f"Value was sealed with {alg!r} but the wired cipher is {wired!r}; the matching AEAD "
        "is required to decrypt it",
        code="core.crypto.algorithm_mismatch",
        details={"envelope_alg": alg, "cipher_alg": wired},
    )


def _catalogued_suite(aead: Aead, *, chunked: bool) -> SuiteId | None:
    """The v1 suite *aead*'s label names, or ``None`` for an AEAD outside the catalogue: the
    one test of an application's own AEAD, for its evidence and for dispatch alike."""

    try:
        return v1_suite(aead.algorithm, chunked=chunked).id

    except CoreException:
        return None


def _read_table(
    dispatch: "SuiteDispatch",
) -> tuple[Mapping[str, Aead], Mapping[str, Aead]] | None:
    """The AEAD that opens each suite *dispatch* may read, keyed by the v1 label that names the
    suite, for whole values and for chunked streams; ``None`` for an AEAD outside the catalogue.

    Keyed by what a header carries, so a read finds its AEAD in one lookup; every key is a row of
    the closed v1 table, so a label outside it finds nothing."""

    if _catalogued_suite(dispatch.aead, chunked=False) is None:
        return None

    own = dispatch.aead.algorithm
    policy = dispatch.policy
    whole: dict[str, Aead] = {}
    chunked_table: dict[str, Aead] = {}

    for framework in _FRAMEWORK_AEADS:
        # The wired AEAD opens its own suites, as it always has. Any other suite is opened by
        # the framework class that implements it, never by anything an application supplies.
        opener = dispatch.aead if framework.algorithm == own else framework

        for chunked in (False, True):
            suite = v1_suite(framework.algorithm, chunked=chunked).id

            # The wired AEAD's own suites always open: it seals under them whatever the policy
            # says, so refusing them would refuse the reader's own writes.
            if framework.algorithm == own or (policy is not None and policy.permits("read", suite)):
                (chunked_table if chunked else whole)[framework.algorithm] = opener

    return MappingProxyType(whole), MappingProxyType(chunked_table)


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class SuiteDispatch:
    """Which AEAD opens a value, by the suite its header names, under a reader's policy.

    A reader (the keyring, :class:`EnvelopeCipher`) builds one from the AEAD it is wired with
    and its policy. A header's label maps through the closed v1 table to exactly one suite, the
    suite must be the wired AEAD's own or in the policy's read set, and the value is then opened
    with that suite's AEAD alone: a failed open is never retried under another suite. With no
    policy, a reader reads its own AEAD's suites only, as before. A policy whose read set leaves
    out the AEAD's own suites is warned about when the reader is built, since a later release
    refuses it at wiring.

    An AEAD whose label the table does not know keeps the single-AEAD path it always had: it
    opens values that carry its own label and nothing else, reports no suite, and is warned about
    when the reader is built, since a later release refuses it at wiring.
    """

    aead: Aead
    """The AEAD the reader is wired with, which also seals its writes."""

    policy: CryptoPolicy | None = None
    """The policy whose read set decides which other framework suites open beside the AEAD's
    own; ``None`` reads the AEAD's own only."""

    _table: tuple[Mapping[str, Aead], Mapping[str, Aead]] | None = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(_read_table, takes_self=True),
    )
    """Each readable suite's AEAD, whole-value then chunked, compiled once; ``None`` for an AEAD
    outside the catalogue."""

    whole_labels: frozenset[str] = attrs.field(
        init=False,
        eq=False,
        default=attrs.Factory(
            lambda self: frozenset(self._table[0] if self._table else (self.aead.algorithm,)),
            takes_self=True,
        ),
    )
    """The header labels of the whole-value suites this reader opens: a label outside it makes
    :meth:`aead_for` raise, so a hot path may test membership and call it only then."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self._table is None:
            logger.warning(
                "AEAD %s is outside the suite catalogue, so it keeps a single-AEAD read path and "
                "reports no suite; a later release refuses it at wiring. Wire AesGcmAead or "
                "ChaCha20Poly1305Aead, or propose the construction upstream",
                type(self.aead).__qualname__,
            )
            return

        if self.policy is None:
            return

        own = (v1_suite(self.aead.algorithm, chunked=chunked).id for chunked in (False, True))

        if unread := [suite for suite in own if not self.policy.permits("read", suite)]:
            logger.warning(
                "Crypto policy %r leaves %s out of its read set, though AEAD %s seals under "
                "them. This release still opens them; a later release refuses this at wiring. "
                "Add them to the policy's read suites",
                self.policy.name,
                ", ".join(unread),
                self.aead.algorithm,
            )

    # ....................... #

    def aead_for(self, alg: str, *, chunked: bool) -> Aead:
        """The AEAD that opens a value whose header carries *alg*, checked against the policy.

        :param alg: The AEAD label from the value's header.
        :param chunked: Whether the value is a chunked stream.
        :returns: The one AEAD that may open it.
        :raises CoreException: ``validation``: ``core.crypto.unknown_suite`` for a label
            outside the v1 table; ``core.crypto.policy_denied`` for a suite the policy does not
            let the reader read; ``core.crypto.algorithm_mismatch`` for another AEAD's suite
            when there is no policy, and for any label but its own under an AEAD outside the
            catalogue.
        """

        table = self._table

        if table is None:
            if alg != self.aead.algorithm:
                raise _algorithm_mismatch(alg, self.aead.algorithm)

            return self.aead

        opener = table[chunked].get(alg)

        if opener is not None:
            return opener

        v1_suite(alg, chunked=chunked)  # a label outside the table: unknown_suite

        if self.policy is None:
            raise _algorithm_mismatch(alg, self.aead.algorithm)

        raise exc.validation("Crypto suite not permitted", code="core.crypto.policy_denied")


# ....................... #


def key_backend_evidence(kms: KeyManagementPort) -> tuple[CryptoEvidence, ...]:
    """The crypto evidence *kms* reports, for a component that holds it to pass on.

    A backend that reports no ``key_wrap`` record, nothing at all included, also gets a
    **presence** record: ``crypto.kms.<class name>``, ``key_wrap``, its class name and the
    ``unobservable`` limitation, so it reads ``unknown`` under every requirement it matches,
    never ``pass`` or ``not_applicable``. Each shipped backend names its own records
    ``crypto.kms.<backend>`` (``aws``, ``gcp``, ``yc``, ``local``, ``vault``, ``mock``), so an
    exemption for one backend's finding names no other's.
    """

    report = getattr(kms, "crypto_evidence", None)
    records = tuple(report()) if inspect.ismethod(report) else ()

    if any(record.purpose == CryptoPurpose.KEY_WRAP for record in records):
        return records

    return (
        *records,
        CryptoEvidence(
            component=f"{KeyManagementDepKey.name}.{type(kms).__name__}",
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

    suite = _catalogued_suite(aead, chunked=chunked)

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

    policy: CryptoPolicy | None = None
    """The policy whose read set decides which other framework suites :meth:`decrypt` opens
    beside the one :attr:`aead` seals; ``None`` opens that one only, as before (see
    :class:`SuiteDispatch`)."""

    _suites: SuiteDispatch = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(lambda self: SuiteDispatch(self.aead, self.policy), takes_self=True),
    )
    """Which AEAD opens each suite :meth:`decrypt` may read."""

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
        wrapped under a now-rotated key still decrypt. The envelope's suite is checked against
        :attr:`policy` before the data key is unwrapped, and the value is opened with that
        suite's AEAD alone.

        :param aad: Must equal the value passed to :meth:`encrypt`.
        :raises CoreException: ``validation`` for a malformed envelope, a suite it may not
            read (see :meth:`SuiteDispatch.aead_for`), or an authentication failure surfaced
            by the AEAD on tamper / wrong ``aad``.
        """

        envelope = unpack_envelope(blob)
        aead = self._suites.aead_for(envelope.alg, chunked=False)

        data_key = await self.kms.unwrap_data_key(
            wrapped=envelope.wrapped_dek,
            key_ref=KeyRef(key_id=envelope.key_id, version=envelope.key_version),
        )

        return aead.open(
            key=data_key,
            nonce=envelope.nonce,
            ciphertext=envelope.ciphertext,
            aad=aad,
        )
