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

from forze.base.crypto import (
    CRYPTO_READER_GENERATION,
    SUITE_CATALOGUE,
    Aead,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPurpose,
    EncryptedEnvelope,
    SuiteDescriptor,
    SuiteId,
    fresh_nonce,
    pack_envelope,
    pack_whole_header,
    parse_envelope,
    v1_suite,
    whole_aad,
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


_ALG_FOR_PRIMITIVE: Final[dict[str, str]] = {
    "aes-256-gcm": "AES-256-GCM",
    "chacha20-poly1305": "ChaCha20-Poly1305",
}
_V1_ENCODINGS: Final = {"whole": "fzev1", "chunked": "fzec1"}
_V2_ENCODINGS: Final = {"whole": "fzev2", "chunked": "fzec2"}


def _v2_suite_id(descriptor: SuiteDescriptor) -> SuiteId:
    return SuiteId(f"{_V2_ENCODINGS[descriptor.framing]}/{descriptor.primitive}")


def _policy_names_aead(policy: CryptoPolicy | None) -> bool:
    """Whether *policy* names any AEAD-storage suite in its suites mapping."""

    if policy is None or policy.suites is None:
        return False

    return any(
        s in SUITE_CATALOGUE and SUITE_CATALOGUE[s].purpose is CryptoPurpose.AEAD_STORAGE
        for suites in policy.suites.values()
        for s in suites
    )


def _policy_is_about_other_operations(policy: CryptoPolicy | None) -> bool:
    """A policy whose suites mapping names only other operations' suites leaves the keyring's
    envelope read/issue behaviour at the wired v1 default (no row-29 refusal)."""

    if policy is None or policy.suites is None or _policy_names_aead(policy):
        return False

    return any(bool(suites) for suites in policy.suites.values())


def _opener_for(descriptor: SuiteDescriptor, wired: Aead) -> Aead:
    algorithm = _ALG_FOR_PRIMITIVE.get(descriptor.primitive)

    for framework in _FRAMEWORK_AEADS:
        if framework.algorithm == algorithm:
            return wired if wired.algorithm == algorithm else framework

    raise exc.configuration(
        f"No framework AEAD implements suite {descriptor.id}",
        code="core.crypto.aead_uncatalogued",
    )


def _read_table(
    dispatch: "SuiteDispatch",
) -> tuple[Mapping[SuiteId, Aead], Mapping[SuiteId, Aead]]:
    """The AEAD that opens each suite *dispatch* may read, keyed by suite id, whole then chunked."""

    own = dispatch.aead.algorithm
    policy = dispatch.policy
    whole: dict[SuiteId, Aead] = {}
    chunked_table: dict[SuiteId, Aead] = {}

    for framework in _FRAMEWORK_AEADS:
        opener = dispatch.aead if framework.algorithm == own else framework

        for chunked, _framing in ((False, "whole"), (True, "chunked")):
            v1_desc = v1_suite(framework.algorithm, chunked=chunked)
            v2_id = _v2_suite_id(v1_desc)
            v2_desc = SUITE_CATALOGUE[v2_id]
            candidates = (v1_desc.id, v2_desc.id)

            for suite_id in candidates:
                if policy is None or _policy_is_about_other_operations(policy):
                    permitted = framework.algorithm == own and suite_id == v1_desc.id
                else:
                    permitted = policy.permits("read", suite_id)

                if permitted:
                    (chunked_table if chunked else whole)[suite_id] = opener

    return MappingProxyType(whole), MappingProxyType(chunked_table)


def _select_issue(dispatch: "SuiteDispatch", framing: str) -> SuiteDescriptor | None:
    policy = dispatch.policy

    if policy is None or policy.suites is None or _policy_is_about_other_operations(policy):
        return v1_suite(dispatch.aead.algorithm, chunked=framing == "chunked")

    candidates = [
        SUITE_CATALOGUE[s]
        for s in policy.suites.get("issue", frozenset())
        if s in SUITE_CATALOGUE
        and SUITE_CATALOGUE[s].purpose is CryptoPurpose.AEAD_STORAGE
        and SUITE_CATALOGUE[s].framing == framing
    ]

    if len(candidates) != 1:
        if framing == "chunked" and not dispatch.require_chunked_issue and not candidates:
            return None

        raise exc.configuration(
            f"Crypto policy {policy.name!r} must name exactly one AEAD storage issue suite "
            f"framed {framing!r}, got {len(candidates)}",
            code="core.crypto.policy_declaration",
        )

    descriptor = candidates[0]

    if descriptor.reader_generation > dispatch.min_reader_generation:
        raise exc.configuration(
            f"Issue suite {descriptor.id} needs a reader generation of "
            f"{descriptor.reader_generation}, above the configured minimum "
            f"{dispatch.min_reader_generation}",
            code="core.crypto.reader_generation_low",
        )

    if not policy.permits("read", descriptor.id):
        raise exc.configuration(
            f"Crypto policy {policy.name!r} issues {descriptor.id} without reading it",
            code="core.crypto.policy_denied",
        )

    return descriptor


def _resolve_issues(
    dispatch: "SuiteDispatch",
) -> tuple[SuiteDescriptor, SuiteDescriptor | None]:
    """Validate the dispatch wiring once and resolve its whole and chunked issue suites."""

    if _catalogued_suite(dispatch.aead, chunked=False) is None:
        raise exc.configuration(
            f"AEAD {type(dispatch.aead).__qualname__} is outside the suite catalogue, so no "
            "suite names its construction. Wire AesGcmAead or ChaCha20Poly1305Aead, or "
            "propose the construction upstream",
            code="core.crypto.aead_uncatalogued",
        )

    if (
        isinstance(dispatch.min_reader_generation, bool)
        or not isinstance(dispatch.min_reader_generation, int)
        or dispatch.min_reader_generation < 1
    ):
        raise exc.configuration(
            "Keyring min_reader_generation must be a positive integer",
            code="core.crypto.policy_declaration",
        )

    if dispatch.min_reader_generation > CRYPTO_READER_GENERATION:
        raise exc.configuration(
            f"This build reads reader generation {CRYPTO_READER_GENERATION}, below the "
            f"minimum reader generation {dispatch.min_reader_generation}",
            code="core.crypto.reader_generation_low",
        )

    whole = _select_issue(dispatch, "whole")

    if whole is None:
        raise exc.internal("SuiteDispatch has no whole-value issue suite")

    return whole, _select_issue(dispatch, "chunked")


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class SuiteDispatch:
    """Which AEAD opens a value, by the suite its header names, under a reader's policy, and
    which suite the reader issues.

    A reader (the keyring, :class:`EnvelopeCipher`) builds one from the AEAD it is wired with,
    its policy and the minimum reader generation the deployment promises. A header's suite must
    be catalogued and permitted by the policy's read set; a failed open is never retried under
    another suite. With no policy, a reader reads its wired AEAD's v1 suites only. Writes use
    the policy's issue set, exactly one suite per framing, or the wired AEAD's v1 pair when the
    policy names no suites. An issue suite above :attr:`min_reader_generation` and an issue
    suite the policy does not read are refused at wiring.

    :raises CoreException: ``configuration`` ``core.crypto.aead_uncatalogued`` for an AEAD whose
        label the table does not know; ``core.crypto.reader_generation_low`` for an issue suite
        above the minimum generation or a minimum above this build's; ``core.crypto.policy_denied``
        for an issue suite outside the read set; ``core.crypto.policy_declaration`` for an issue
        set with no or several suites of one framing.
    """

    aead: Aead
    """The AEAD the reader is wired with; it also seals the reader's default v1 writes."""

    policy: CryptoPolicy | None = None
    """The policy whose read set decides which suites open and whose issue set decides which
    suite seals; ``None`` reads and writes the wired AEAD's v1 pair."""

    min_reader_generation: int = 1
    """The lowest reader generation every reader of this deployment's data runs."""

    require_chunked_issue: bool = True
    """Whether a missing chunked issue suite is refused at wiring (the keyring writes both
    formats; :class:`EnvelopeCipher` writes whole values only)."""

    _table: tuple[Mapping[SuiteId, Aead], Mapping[SuiteId, Aead]] = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(_read_table, takes_self=True),
    )
    """Each readable suite's AEAD, whole-value then chunked, compiled once."""

    _issues: tuple[SuiteDescriptor, SuiteDescriptor | None] = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(_resolve_issues, takes_self=True),
    )
    """The whole and chunked issue suites selected once at construction."""

    _readable_whole: frozenset[SuiteId] = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(lambda self: frozenset(self._table[0]), takes_self=True),
    )
    """The readable whole-value suite ids, materialized once at construction."""

    # ....................... #

    @property
    def issue_whole(self) -> SuiteDescriptor:
        return self._issues[0]

    @property
    def issue_chunked(self) -> SuiteDescriptor | None:
        return self._issues[1]

    @property
    def readable_whole(self) -> frozenset[SuiteId]:
        return self._readable_whole

    def opener_for_issue(self, descriptor: SuiteDescriptor) -> Aead:
        return _opener_for(descriptor, self.aead)

    def aead_for(self, suite_id: SuiteId | str, *, chunked: bool) -> Aead:
        """The AEAD that opens a value whose header names *suite_id*, checked against the policy.

        :raises CoreException: ``validation``: ``core.crypto.unknown_suite`` for anything not
            catalogued as an envelope suite of that framing; ``core.crypto.policy_denied`` for a
            suite the policy does not let the reader read; ``core.crypto.algorithm_mismatch`` for
            another AEAD's suite when there is no policy.
        """

        descriptor = SUITE_CATALOGUE.get(SuiteId(suite_id)) if isinstance(suite_id, str) else None

        if (
            descriptor is None
            or descriptor.purpose is not CryptoPurpose.AEAD_STORAGE
            or descriptor.framing != ("chunked" if chunked else "whole")
        ):
            raise exc.validation("Unknown crypto suite", code="core.crypto.unknown_suite")

        opener = self._table[1 if chunked else 0].get(descriptor.id)

        if opener is not None:
            return opener

        if self.policy is None:
            wired = v1_suite(self.aead.algorithm, chunked=chunked).id
            raise _algorithm_mismatch(str(descriptor.id), str(wired))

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


def key_namespace_for(kms: KeyManagementPort) -> str:
    """A short ASCII provider namespace for the key backend *kms*, for a v2 header's key_ns."""

    report = getattr(kms, "crypto_evidence", None)
    records = tuple(report()) if inspect.ismethod(report) else ()

    for record in records:
        if record.purpose is CryptoPurpose.KEY_WRAP:
            value = str(record.implementation or record.component)
            return value.encode("ascii", "replace").decode("ascii")[:128]

    return type(kms).__qualname__.encode("ascii", "replace").decode("ascii")[:128]


# ....................... #


def aead_storage_evidence(
    component: str,
    aead: Aead,
    backend: Sequence[CryptoEvidence],
    *,
    chunked: bool,
    suite: SuiteId | None = None,
) -> tuple[CryptoEvidence, ...]:
    """Records for values *aead* seals under data keys from a backend that reports *backend*.

    Each names the suite of *aead* in the chunked or whole-value format and carries the
    data-key size the backend reports in a ``key_wrap`` record, one record per size when it
    reports several and one with no size when it reports none. An AEAD outside the catalogue
    names no suite and carries the ``unobservable`` limitation, so it reads ``unknown`` under
    any storage requirement.
    """

    resolved = suite if suite is not None else _catalogued_suite(aead, chunked=chunked)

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
            configured_suite=resolved,
            parameters={} if size is None else {"key": size},
            # An AEAD outside the catalogue names no construction, so it cannot back a pass
            # under any storage requirement, even one that names no suite.
            limitations=frozenset() if resolved else frozenset({"unobservable"}),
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
    """The policy whose read set decides which suites :meth:`decrypt` opens and whose issue set
    decides which suite :meth:`encrypt` writes; ``None`` uses the wired AEAD's v1 pair."""

    min_reader_generation: int = 1
    """The lowest reader generation every reader of this deployment's data runs."""

    _suites: SuiteDispatch = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(
            lambda self: SuiteDispatch(
                self.aead,
                self.policy,
                self.min_reader_generation,
                require_chunked_issue=False,
            ),
            takes_self=True,
        ),
    )
    """Which AEAD opens each suite :meth:`decrypt` may read and which suite :meth:`encrypt` writes."""

    # ....................... #

    def posture_findings(self) -> tuple["WiringFinding", ...]:
        """The key backend's own posture findings, so a production posture judges the backend
        however this cipher is wired, built ``Deps`` included."""

        report = getattr(self.kms, "posture_findings", None)

        return tuple(report()) if inspect.ismethod(report) else ()

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """An envelope record for the whole-value issue suite, then the key backend's own."""

        backend = key_backend_evidence(self.kms)
        issue = self._suites.issue_whole
        opener = self._suites.opener_for_issue(issue)

        return (
            *aead_storage_evidence(
                f"crypto.envelope/{issue.encoding}",
                opener,
                backend,
                chunked=False,
                suite=issue.id,
            ),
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

        issue = self._suites.issue_whole
        opener = self._suites.opener_for_issue(issue)
        data_key = await self.kms.generate_data_key(key_ref)

        if issue.encoding == "fzev2":
            if len(plaintext) > int(issue.limits["max_payload"]):
                raise exc.validation(
                    "Value exceeds the suite's max_payload",
                    code="core.crypto.envelope_noncanonical",
                )

            nonce = fresh_nonce(int(issue.parameters["nonce"]))
            header = pack_whole_header(
                issue,
                key_namespace=key_namespace_for(self.kms),
                key_id=data_key.key_id,
                key_version=data_key.key_version,
                wrapped_dek=data_key.wrapped,
                nonce=nonce,
            )
            _, ciphertext = opener.seal(
                key=data_key.plaintext,
                plaintext=plaintext,
                aad=whole_aad(header, aad),
                nonce=nonce,
            )
            return header + ciphertext

        nonce, ciphertext = opener.seal(
            key=data_key.plaintext,
            plaintext=plaintext,
            aad=aad,
        )
        envelope = EncryptedEnvelope(
            alg=opener.algorithm,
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

        The envelope's suite is checked against :attr:`policy` before the data key is unwrapped,
        and the value is opened with that suite's AEAD alone.
        """

        envelope = parse_envelope(blob)
        aead = self._suites.aead_for(envelope.suite, chunked=False)
        data_key = await self.kms.unwrap_data_key(
            wrapped=envelope.wrapped_dek,
            key_ref=KeyRef(key_id=envelope.key_id, version=envelope.key_version),
        )
        open_aad = whole_aad(envelope.associated_prefix, aad) if envelope.associated_prefix else aad

        return aead.open(
            key=data_key,
            nonce=envelope.nonce,
            ciphertext=envelope.ciphertext,
            aad=open_aad,
        )
