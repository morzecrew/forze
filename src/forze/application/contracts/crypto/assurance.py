"""Crypto assurance: what a deployment requires, and what its components report.

A deployment declares **requirements** per purpose and scope, written out or as a preset,
and components report **evidence**: what they are configured with, what was negotiated,
what was verified. :func:`assess` judges every matching record against every requirement
and yields one **finding** per pair. The policy is met only when every finding passes or
does not apply. There is no score, no level and no order between presets: "post-quantum
key establishment" and "256-bit symmetric key" are not comparable.

Evidence that was only configured never stands in for evidence that was negotiated or
verified, ``unknown`` is never ``pass``, and a record reported by a test double satisfies
nothing.
"""

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Final, Literal, Protocol, final, get_args, runtime_checkable

import attrs

from forze.application._logger import logger
from forze.base.crypto import (
    REVIEW_REQUIRED,
    SUITE_CATALOGUE,
    CryptoProperty,
    CryptoPurpose,
    SuiteDescriptor,
    SuiteId,
)
from forze.base.crypto import suite as catalogued_suite
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import MappingConverter, utcnow
from forze.base.validators import require_bool_flags

from .value_objects import KeyIdentity

if TYPE_CHECKING:
    from .ports import CryptoEvidenceLedgerPort

# ----------------------- #


class CryptoScope(StrEnum):
    """The class of path a requirement covers. A key's own scope is a value, not this."""

    DEPLOYMENT = "deployment"
    """A component serving every path, such as the keyring or a key backend."""

    TENANT_STORAGE = "tenant_storage"
    MESSAGING = "messaging"
    EXTERNAL_API = "external_api"
    INTERNAL_SERVICE = "internal_service"
    ARCHIVE = "archive"
    SIGNING_ROOT = "signing_root"
    RECOVERY = "recovery"


# ....................... #


class EvidenceLevel(StrEnum):
    """How a component knows what it reports. Not ordered: each level says something else."""

    CONFIGURED = "configured"
    """Forze set it and can read it back; nothing was observed."""

    SUPPORTED = "supported"
    """The installed implementation can do it, by a capability probe."""

    NEGOTIATED = "negotiated"
    """Observed on a live exchange, such as a TLS group or a provider response."""

    VERIFIED = "verified"
    """A self-test, known-answer test, signature check or data scan proved it."""


# ....................... #


class KeyCustody(StrEnum):
    """Where key bytes live. Ranked in declaration order, for a minimum."""

    NONE = "none"
    """A test double."""

    SOFTWARE = "software"
    """Key bytes live in this process: a local key backend or a key file."""

    REMOTE = "remote"
    """The key never leaves a remote service: a cloud key backend or Vault."""

    HARDWARE = "hardware"
    """Remote and hardware-protected, as the provider's configuration claims."""


_CUSTODY_RANK: Final[Mapping[KeyCustody, int]] = MappingProxyType(
    {custody: rank for rank, custody in enumerate(KeyCustody)}
)

# ....................... #

Limitation = Literal["not_enforced", "not_verified", "unobservable"]
"""Why a record cannot back a pass. Closed: evidence carrying any other code is refused.

- ``not_enforced``: a guard the path relies on is not enforced, leaving the path unbounded:
  what was observed holds for a probe or an exchange forze did not constrain, not for the
  path's own traffic, or the record covers only the configured set while stored credentials
  may exceed it, as a passkey whose algorithm left configuration still logs in.
- ``not_verified``: the component could not check what it reports.
- ``unobservable``: the component cannot see the property on this path, such as another
  stack, a runtime without the API, or a proxy hop.
"""

_LIMITATIONS: Final[frozenset[str]] = frozenset(get_args(Limitation))

# ....................... #

REPORTED_PURPOSES: Final[frozenset[CryptoPurpose]] = frozenset({CryptoPurpose.KEM})
"""Purposes for which every framework component that uses them reports evidence.

Release-curated, like :data:`~forze.base.crypto.REVIEW_REQUIRED`: a purpose joins in the
release where its last framework component starts reporting. A requirement no record
matches does not apply when its purpose is here, and is ``unknown`` otherwise, since a
component that uses a purpose without reporting is unobservable, not absent. ``kem`` is here
because no framework component uses it yet."""

# ....................... #

CRYPTO_METRIC_LABELS: Final[frozenset[str]] = frozenset(
    {"purpose", "suite", "provider_namespace", "operation", "outcome", "plane"}
)
"""The only label keys a crypto metric may carry, each emitted as ``forze.crypto.<key>``.

Closed, so a tenant id, key id or route name never becomes a label. The keyring counters'
``forze.keyring`` and ``forze.crypto.path`` predate the set and keep their names, since
renaming them would break dashboards; every new crypto instrument uses the set."""

# ....................... #

CryptoOperation = Literal["issue", "read", "verify", "recovery"]
"""What a suite is used for. ``recovery`` is an explicit workflow only."""

FindingStatus = Literal["pass", "fail", "unknown", "not_applicable"]
"""The outcome of judging one record against one requirement."""

FindingReason = Literal[
    "satisfied",
    "legacy_until",
    "no_component",
    "no_reporter",
    "synthetic",
    "verification_failed",
    "expired",
    "level_insufficient",
    "custody_unknown",
    "custody_below_minimum",
    "no_suite",
    "unknown_suite",
    "suite_not_permitted",
    "legacy_expired",
    "parameter_mismatch",
    "property_missing",
    "not_enforced",
    "not_verified",
    "unobservable",
]
"""Why a finding has its status."""

_MODES: Final = ("report", "enforce")
_OPERATIONS: Final = get_args(CryptoOperation)

_POLICY_DECLARATION_CODE: Final = "core.crypto.policy_declaration"
_POLICY_DENIED_CODE: Final = "core.crypto.policy_denied"
_KEY_PURPOSE_MISMATCH_CODE: Final = "core.crypto.key_purpose_mismatch"
_EVIDENCE_UNKNOWN_CODE: Final = "core.crypto.evidence_unknown"

# ....................... #


def _declaration_error(summary: str) -> CoreException:
    return exc.configuration(summary, code=_POLICY_DECLARATION_CODE)


def _require_catalogued(where: str, name: str, suites: Iterable[str]) -> None:
    # The id is not echoed, here as at every other place an uncatalogued suite is refused.
    if any(suite_id not in SUITE_CATALOGUE for suite_id in suites):
        raise _declaration_error(f"{where}: {name} names a suite outside the catalogue")


def _frozen_suites(
    value: Mapping[CryptoOperation, Iterable[SuiteId]] | None,
) -> Mapping[CryptoOperation, frozenset[SuiteId]] | None:
    if value is None:
        return None

    return MappingProxyType({operation: frozenset(ids) for operation, ids in value.items()})


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoRequirement:
    """One thing a deployment requires of the components that serve one purpose.

    Requirements are independent: a policy is met when each one is, and none outweighs
    another.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for an
        uncatalogued suite, ``legacy_suites`` without ``legacy_allowed_until`` and
        ``owner``, or a naive ``legacy_allowed_until``.
    """

    id: str
    """Unique within a policy, and part of every finding's target."""

    purpose: CryptoPurpose
    """The purpose a record must have to be judged."""

    scope: CryptoScope | None = None
    """The class of path covered; ``None`` covers every scope. A record of scope
    ``deployment`` serves every path, so it matches any scope."""

    component_prefix: str | None = None
    """Judge only components whose name starts with this; ``None`` judges every component."""

    permitted_suites: frozenset[SuiteId] | None = None
    """The suites a component may use. ``None`` permits any catalogued suite of the
    requirement's purpose with the required properties; an empty set permits none. A suite
    of another purpose is never permitted."""

    required_properties: frozenset[CryptoProperty] = frozenset()
    """Properties each judged suite must have, counting the record's observed properties;
    with no judged suite, the observed properties alone."""

    required_parameters: Mapping[str, int | str] = attrs.field(
        factory=dict[str, int | str],
        converter=MappingConverter.frozen,  # type: ignore[misc]
        hash=False,  # a mapping has no hash; equality still compares it
    )
    """The value a record must report for each parameter named here, such as ``kid: set``.
    For facts that are not properties of a construction: whether a key is named, or whether
    its secret serves another purpose too. A record that does not report a parameter is not
    judged on it, since the fact does not apply to that component."""

    minimum_custody: KeyCustody | None = None
    """The lowest key custody accepted; ``None`` asks nothing of custody."""

    evidence_levels: frozenset[EvidenceLevel] = frozenset(EvidenceLevel)
    """The levels of evidence accepted. Evidence that was only configured never satisfies a
    requirement that accepts only negotiated or verified evidence."""

    legacy_suites: frozenset[SuiteId] = frozenset()
    """Suites accepted outside :attr:`permitted_suites` until :attr:`legacy_allowed_until`,
    and failed from then on. A suite cannot be in both sets."""

    legacy_allowed_until: datetime | None = None
    """When the legacy allowance lapses, timezone-aware. Required, with :attr:`owner`, when
    :attr:`legacy_suites` is set."""

    owner: str | None = None
    """Who answers for the legacy allowance."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        where = f"CryptoRequirement {self.id!r}"

        _require_catalogued(where, "permitted_suites", self.permitted_suites or ())
        _require_catalogued(where, "legacy_suites", self.legacy_suites)

        until = self.legacy_allowed_until

        if until is not None and until.utcoffset() is None:
            raise _declaration_error(f"{where}: legacy_allowed_until must be timezone-aware")

        if self.legacy_suites and (until is None or not self.owner):
            raise _declaration_error(f"{where}: legacy_suites needs legacy_allowed_until and owner")

        if self.permitted_suites and self.legacy_suites & self.permitted_suites:
            raise _declaration_error(
                f"{where}: a suite is in both permitted_suites and legacy_suites"
            )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoEvidence:
    """What one component reports about one purpose.

    Carries no key, key id, ciphertext, tenant id or credential, so it can be exported as it
    stands.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for a
        limitation outside :data:`Limitation` or a naive :attr:`observed_at` or
        :attr:`expires_at`, and ``configuration`` for a :attr:`synthetic` that is not a
        :class:`bool`.
    """

    component: str
    """``<dep key name>[:<route>]`` or a surface name, such as ``crypto.kms.vault``."""

    purpose: CryptoPurpose
    """The purpose the record is about."""

    implementation: str
    """What implements it, such as ``aws-kms``, ``forze_kms.local`` or ``pyca/cryptography``."""

    scope: CryptoScope = CryptoScope.DEPLOYMENT
    """The class of path the component serves."""

    provider_version: str | None = None
    """The implementation's version, when known."""

    level: EvidenceLevel = EvidenceLevel.CONFIGURED
    """How the component knows what it reports."""

    configured_suite: SuiteId | None = None
    """The suite the component is configured with."""

    negotiated_suite: SuiteId | None = None
    """The suite observed on a live exchange; judged instead of :attr:`configured_suite`."""

    observed_suites: Mapping[SuiteId, int] = attrs.field(
        factory=dict[SuiteId, int],
        converter=MappingConverter.frozen,  # type: ignore[misc]
    )
    """Suites seen in use, with how often. A count of zero observed nothing."""

    observed_properties: frozenset[CryptoProperty] = frozenset()
    """Properties seen, as opposed to implied by a suite."""

    custody: KeyCustody | None = None
    """Where the key bytes live; for several keys, the lowest."""

    parameters: Mapping[str, int | str] = attrs.field(
        factory=dict[str, int | str],
        converter=MappingConverter.frozen,  # type: ignore[misc]
    )
    """Sizes and choices in use, such as a data-key size, compared with each judged suite's."""

    verification: Literal["passed", "failed", "not_run"] = "not_run"
    """The outcome of the component's own check, if it ran one."""

    observed_at: datetime = attrs.field(factory=utcnow)
    """When the record was made."""

    expires_at: datetime | None = None
    """When the record stops counting; ``None`` for the life of the process, as for a record
    made at startup. :func:`assess` reads only this: a runtime observation's reporter sets it
    no later than :attr:`observed_at` plus the policy's :attr:`CryptoPolicy.evidence_ttl`."""

    limitations: frozenset[Limitation] = frozenset()
    """Why the record cannot back a pass. Any one caps a finding at ``unknown``."""

    synthetic: bool = False
    """Reported by a test double. A synthetic record never satisfies anything."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "synthetic")

        for name in ("observed_at", "expires_at"):
            moment: datetime | None = getattr(self, name)

            if moment is not None and moment.utcoffset() is None:
                raise _declaration_error(
                    f"CryptoEvidence {self.component!r}: {name} must be timezone-aware"
                )

        if not _LIMITATIONS.issuperset(self.limitations):
            raise _declaration_error(
                f"CryptoEvidence {self.component!r}: limitations takes only "
                f"{', '.join(sorted(_LIMITATIONS))}"
            )


# ....................... #


@runtime_checkable
class CryptoEvidenceSource(Protocol):
    """A module or provider that reports crypto evidence about itself."""

    def crypto_evidence(self) -> Iterable[CryptoEvidence]:
        """Return this component's evidence.

        Synchronous and free of I/O: read from configuration, never from a network call.
        """
        ...  # pragma: no cover


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoSuiteUse:
    """One suite a component is configured to use for one operation."""

    component: str
    """The component, named as its evidence names it."""

    operation: CryptoOperation
    """What the component uses the suite for."""

    suite: str
    """The suite id, which may be outside the catalogue."""


@runtime_checkable
class CryptoSuiteUser(Protocol):
    """A module or provider whose configured suites the policy's :attr:`CryptoPolicy.suites`
    must permit.

    The deps registry asks every such module and registered provider when it freezes, and
    refuses a use the policy does not permit, in either mode: :attr:`CryptoPolicy.suites`
    states what each operation may use, which :attr:`CryptoPolicy.mode` does not relax.
    """

    def crypto_suite_uses(self) -> Iterable[CryptoSuiteUse]:
        """Return each suite this component uses, and for what.

        Synchronous and free of I/O: read from configuration, as evidence is.
        """
        ...  # pragma: no cover


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoSecretUse:
    """One use of one secret by one component, for comparison across modules at the freeze.

    The secret stays in memory, compared only for equality: it is never serialized, logged
    or copied into evidence.
    """

    component: str
    """The component, named as its evidence names it."""

    purpose: str
    """The logical purpose of the secret. Uses with the same purpose may share a secret
    across modules; uses with different purposes may not."""

    secret: bytes = attrs.field(repr=False, validator=attrs.validators.min_len(1))
    """The secret bytes, equal for two uses of the same secret."""

    evidence: CryptoEvidence | None = attrs.field(default=None, repr=False)
    """The exact evidence record this secret backs. Set it when a component reports several
    records for one component; otherwise the freeze falls back to matching by
    :attr:`component`."""


# ....................... #


@runtime_checkable
class CryptoSecretUser(Protocol):
    """A module or provider whose crypto secrets the deps registry compares with those of
    every other module and provider at the freeze, so a secret shared across purposes is
    refused however the components are split across modules.

    The freeze expands the ``shared_with`` parameter of evidence records that already carry
    one; records without it report no observable sharing."""

    def crypto_secret_uses(self) -> Iterable[CryptoSecretUse]:
        """Return each secret this component uses, and for what.

        Synchronous and free of I/O: read from configuration, as evidence is.
        """
        ...  # pragma: no cover


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoFinding:
    """The outcome of judging one record, or the absence of any, against one requirement."""

    requirement: str
    """The :attr:`CryptoRequirement.id` judged."""

    status: FindingStatus
    """``pass``, ``fail``, ``unknown`` or ``not_applicable``."""

    reason: FindingReason
    """Why the finding has its status."""

    component: str | None
    """Whose record was judged; ``None`` when no record matched."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoAssessment:
    """Every finding of one policy over one set of evidence."""

    policy: str | None
    """The :attr:`CryptoPolicy.name` assessed; ``None`` when there was no policy."""

    assessed_at: datetime
    """The instant the assessment judged expiry and legacy dates against."""

    evidence: tuple[CryptoEvidence, ...]
    """The records judged, in the order given."""

    findings: tuple[CryptoFinding, ...]
    """One per requirement and matching record, or one for a requirement nothing matched;
    identical ones collapsed, sorted."""

    # ....................... #

    @property
    def satisfied(self) -> bool:
        """Whether every finding passes or does not apply.

        The only summary there is: the declared requirements are met by the reported
        evidence.
        """

        return all(finding.status in ("pass", "not_applicable") for finding in self.findings)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoPolicy:
    """A deployment's crypto requirements, and the suites each operation may use.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for an
        uncatalogued suite in :attr:`suites`, repeated requirement ids, a :attr:`mode`
        other than ``report`` or ``enforce``, or an :attr:`evidence_ttl` that is not positive.
    """

    name: str
    """``compatible/1``, or the deployment's own. A shipped preset never changes: a change
    is a new constant with a new name."""

    epoch: int = 0
    """The policy's own epoch, written in code."""

    requirements: tuple[CryptoRequirement, ...] = ()
    """The requirements, each judged on its own."""

    suites: Mapping[CryptoOperation, frozenset[SuiteId]] | None = attrs.field(
        default=None,
        converter=_frozen_suites,
    )
    """The suites each operation may use. ``None`` permits every catalogued suite outside
    :data:`~forze.base.crypto.REVIEW_REQUIRED` for ``issue``, ``read`` and ``verify``, and
    none for ``recovery``. An operation missing from the mapping may use none."""

    mode: Literal["report", "enforce"] = "enforce"
    """``enforce``: a finding that does not pass should stop the deployment. ``report``:
    such findings are only recorded, which shows the gaps before enforcing."""

    evidence_ttl: timedelta = timedelta(minutes=15)
    """The longest a runtime observation counts before the reporter must observe again; positive.
    The reporter applies it through the record's :attr:`CryptoEvidence.expires_at`;
    :func:`assess` does not read it."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        where = f"CryptoPolicy {self.name!r}"

        if self.mode not in _MODES:
            raise _declaration_error(f"{where}: mode must be 'report' or 'enforce'")

        if self.evidence_ttl <= timedelta(0):
            raise _declaration_error(f"{where}: evidence_ttl must be positive")

        ids = [requirement.id for requirement in self.requirements]

        if repeated := sorted({i for i in ids if ids.count(i) > 1}):
            raise _declaration_error(f"{where}: requirement ids repeat: {repeated}")

        for operation, allowed in (self.suites or {}).items():
            _require_catalogued(where, f"suites[{operation!r}]", allowed)

    # ....................... #

    def permits(self, operation: CryptoOperation, suite: str) -> bool:
        """Whether *operation* may use *suite*. An uncatalogued suite, or an operation outside
        the four, is never permitted.

        :param operation: ``issue``, ``read``, ``verify`` or ``recovery``.
        :param suite: The suite id.
        :returns: ``True`` when the policy lets the operation use the suite.
        """

        if suite not in SUITE_CATALOGUE or operation not in _OPERATIONS:
            return False

        if self.suites is None:
            return operation != "recovery" and suite not in REVIEW_REQUIRED

        return suite in self.suites.get(operation, frozenset())

    # ....................... #

    def require(
        self,
        operation: CryptoOperation,
        suite: str,
        *,
        key: KeyIdentity | None = None,
    ) -> SuiteDescriptor:
        """Return *suite*'s descriptor when *operation* may use it, with *key* if given.

        For readers and writers at the point of use; the assessment never calls it.

        :param operation: ``issue``, ``read``, ``verify`` or ``recovery``.
        :param suite: The suite id.
        :param key: The key the operation would use. Refused when its purpose, or its
            algorithm where known, does not match the suite.
        :returns: The descriptor.
        :raises CoreException: ``validation`` with ``core.crypto.unknown_suite``,
            ``core.crypto.policy_denied`` or ``core.crypto.key_purpose_mismatch``, under a
            fixed summary that echoes neither the suite nor the key.
        """

        descriptor = catalogued_suite(suite)

        if not self.permits(operation, suite):
            raise exc.validation("Crypto suite not permitted", code=_POLICY_DENIED_CODE)

        if key is not None and (
            key.purpose != descriptor.purpose
            or (key.algorithm is not None and key.algorithm != descriptor.primitive)
        ):
            raise exc.validation(
                "Key does not match the crypto suite",
                code=_KEY_PURPOSE_MISMATCH_CODE,
            )

        return descriptor

    # ....................... #

    def reporting(self) -> "CryptoPolicy":
        """The same policy in ``report`` mode: the step before enforcing it.

        :returns: A copy that differs only in :attr:`mode`; the name stays, so what it logs
            names the policy that will enforce.
        """

        return attrs.evolve(self, mode="report")


# ....................... #

COMPATIBLE: Final[CryptoPolicy] = CryptoPolicy(
    name="compatible/1",
    mode="report",
    requirements=(
        CryptoRequirement(
            id="aead_storage",
            purpose=CryptoPurpose.AEAD_STORAGE,
            required_properties=frozenset({CryptoProperty.KEY_256}),
        ),
        CryptoRequirement(
            id="deterministic",
            purpose=CryptoPurpose.DETERMINISTIC,
            required_properties=frozenset(
                {CryptoProperty.KEY_256, CryptoProperty.NONCE_MISUSE_RESISTANT}
            ),
        ),
        CryptoRequirement(
            id="key_wrap",
            purpose=CryptoPurpose.KEY_WRAP,
            minimum_custody=KeyCustody.SOFTWARE,
        ),
    ),
)
"""The compatible preset, in report mode.

Asks only what the constructions forze ships today already give, so what it reports is what
cannot be seen or what disagrees: a key backend that reports nothing, a purpose with no
complete reporter, a data-key size other than its suite's, a test double. A preset is a
bundle of requirements, not a level."""

# ....................... #

_KEY_256: Final = frozenset({CryptoProperty.KEY_256})
_OBSERVED_LIVE: Final = frozenset({EvidenceLevel.NEGOTIATED, EvidenceLevel.VERIFIED})

_PLAINTEXT_REFUSED: Final = CryptoRequirement(
    id="aead_storage.plaintext",
    purpose=CryptoPurpose.AEAD_STORAGE,
    component_prefix="plaintext:",
    required_properties=frozenset({CryptoProperty.PLAINTEXT_REFUSED}),
)
_DETERMINISTIC: Final = CryptoRequirement(
    id="deterministic",
    purpose=CryptoPurpose.DETERMINISTIC,
    required_properties=frozenset({CryptoProperty.KEY_256, CryptoProperty.NONCE_MISUSE_RESISTANT}),
)
_SECRETS: Final = (
    CryptoRequirement(
        id="mac",
        purpose=CryptoPurpose.MAC,
        required_properties=_KEY_256,
        # The identity plane reports these facts as parameters: a named active pepper, a
        # secret that serves no other purpose, and an HMAC issuer that names its key.
        required_parameters={"active_pepper": "named", "shared_with": "none", "kid": "set"},
    ),
    CryptoRequirement(
        id="bearer_secret",
        purpose=CryptoPurpose.BEARER_SECRET,
        required_properties=_KEY_256,
    ),
    CryptoRequirement(
        id="commitment",
        purpose=CryptoPurpose.COMMITMENT,
        required_properties=frozenset({CryptoProperty.HASH_384}),
    ),
    CryptoRequirement(
        id="password_hash",
        purpose=CryptoPurpose.PASSWORD_HASH,
        required_properties=frozenset({CryptoProperty.MEMORY_HARD}),
    ),
)

PQ_STANDARD: Final[CryptoPolicy] = CryptoPolicy(
    name="pq-standard/1",
    requirements=(
        CryptoRequirement(
            id="aead_storage",
            purpose=CryptoPurpose.AEAD_STORAGE,
            required_properties=_KEY_256,
        ),
        _PLAINTEXT_REFUSED,
        _DETERMINISTIC,
        CryptoRequirement(
            id="key_wrap",
            purpose=CryptoPurpose.KEY_WRAP,
            minimum_custody=KeyCustody.SOFTWARE,
        ),
        CryptoRequirement(
            id="kem",
            purpose=CryptoPurpose.KEM,
            required_properties=frozenset({CryptoProperty.PQ_KEM}),
        ),
        CryptoRequirement(
            id="signature",
            purpose=CryptoPurpose.SIGNATURE,
            required_properties=frozenset({CryptoProperty.PQ_SIGNATURE}),
        ),
        CryptoRequirement(
            id="transport.kex",
            purpose=CryptoPurpose.TRANSPORT,
            permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
            evidence_levels=_OBSERVED_LIVE,
        ),
        *_SECRETS,
    ),
)
"""The standard post-quantum preset, enforcing.

Asks for 256-bit keys in storage, searchable fields, MACs and bearer tokens; decoders that
refuse plaintext; a key backend that is not a test double; ML-KEM in key establishment;
ML-DSA or SLH-DSA signatures; ``x25519mlkem768`` negotiated on each TLS leg; 384-bit
commitment digests; memory-hard password hashing; and, for MACs, a named active pepper, a
secret that serves one purpose and a ``kid`` on an HMAC token issuer.

A purpose no component reports reads ``unknown``, which enforcing refuses until the component
reports or an ``Exempt`` names it; :meth:`CryptoPolicy.reporting` shows those gaps first. A
preset is a bundle of requirements, not a level."""

_HIGH: Final = (
    CryptoRequirement(
        id="aead_storage",
        purpose=CryptoPurpose.AEAD_STORAGE,
        required_properties=frozenset(
            {CryptoProperty.KEY_256, CryptoProperty.HEADER_AUTHENTICATED}
        ),
    ),
    _PLAINTEXT_REFUSED,
    _DETERMINISTIC,
    CryptoRequirement(
        id="key_wrap",
        purpose=CryptoPurpose.KEY_WRAP,
        minimum_custody=KeyCustody.REMOTE,
    ),
    CryptoRequirement(
        id="kem",
        purpose=CryptoPurpose.KEM,
        required_properties=frozenset({CryptoProperty.PQ_KEM}),
        minimum_custody=KeyCustody.REMOTE,
    ),
    CryptoRequirement(
        id="signature",
        purpose=CryptoPurpose.SIGNATURE,
        required_properties=frozenset(
            {CryptoProperty.PQ_SIGNATURE, CryptoProperty.NIST_CATEGORY_5}
        ),
        minimum_custody=KeyCustody.REMOTE,
        evidence_levels=frozenset({EvidenceLevel.VERIFIED}),
    ),
)
_HIGH_KEX: Final = CryptoRequirement(
    id="transport.kex",
    purpose=CryptoPurpose.TRANSPORT,
    # Neither group is required alone: a leg narrows to the P-384 hybrid by naming its target.
    permitted_suites=frozenset({SuiteId("x25519mlkem768"), SuiteId("secp384r1mlkem1024")}),
    evidence_levels=_OBSERVED_LIVE,
)

PQ_HIGH: Final[CryptoPolicy] = CryptoPolicy(
    name="pq-high/1",
    requirements=(*_HIGH, _HIGH_KEX, *_SECRETS),
)
"""The high post-quantum preset, enforcing.

As :data:`PQ_STANDARD`, and also: a storage envelope that authenticates its header; keys held
by a remote service for wrapping, key establishment and signing; NIST category 5 signatures
backed by ``verified`` evidence; and ``x25519mlkem768`` or ``secp384r1mlkem1024`` on a TLS
leg. The names are not an order: each preset is its own bundle."""

PQ_DIVERSE: Final[CryptoPolicy] = CryptoPolicy(
    name="pq-diverse/1",
    requirements=(
        *_HIGH,
        CryptoRequirement(
            id="signature.root",
            purpose=CryptoPurpose.SIGNATURE,
            scope=CryptoScope.SIGNING_ROOT,
            required_properties=frozenset(
                {CryptoProperty.PQ_SIGNATURE, CryptoProperty.HASH_BASED_SIGNATURE}
            ),
            minimum_custody=KeyCustody.REMOTE,
        ),
        _HIGH_KEX,
        *_SECRETS,
    ),
)
"""The diverse post-quantum preset, enforcing.

As :data:`PQ_HIGH`, and a signing root also signs with a hash-based family, so a root
signature does not rest on lattices alone. No requirement asks for a key-establishment family
other than lattices, since none is standardized yet."""

# ....................... #


def _matches(
    requirement: CryptoRequirement,
    *,
    component: str,
    purpose: CryptoPurpose,
    scope: CryptoScope,
) -> bool:
    return (
        purpose == requirement.purpose
        and (requirement.scope is None or scope in (requirement.scope, CryptoScope.DEPLOYMENT))
        and (
            requirement.component_prefix is None
            or component.startswith(requirement.component_prefix)
        )
    )


# ....................... #


def _judged_suites(record: CryptoEvidence) -> frozenset[str]:
    effective = (
        record.negotiated_suite if record.negotiated_suite is not None else record.configured_suite
    )
    observed = {suite_id for suite_id, count in record.observed_suites.items() if count > 0}

    return frozenset(observed if effective is None else {*observed, effective})


# ....................... #


def _judge(
    requirement: CryptoRequirement,
    record: CryptoEvidence,
    now: datetime,
) -> tuple[FindingStatus, FindingReason]:
    if record.synthetic:
        return "fail", "synthetic"

    if record.verification == "failed":
        return "fail", "verification_failed"

    if record.expires_at is not None and record.expires_at <= now:
        return "unknown", "expired"

    if record.level not in requirement.evidence_levels:
        return "unknown", "level_insufficient"

    if requirement.minimum_custody is not None:
        if record.custody is None:
            return "unknown", "custody_unknown"

        if _CUSTODY_RANK[record.custody] < _CUSTODY_RANK[requirement.minimum_custody]:
            return "fail", "custody_below_minimum"

    # Each suite check runs over every judged suite before the next, so which reason wins
    # does not depend on the order the suites were reported in.
    judged = _judged_suites(record)
    until = requirement.legacy_allowed_until
    live_legacy = requirement.legacy_suites if until is not None and now < until else frozenset()

    if any(suite_id not in SUITE_CATALOGUE for suite_id in judged):
        return "fail", "unknown_suite"

    descriptors = [SUITE_CATALOGUE[SuiteId(suite_id)] for suite_id in judged]

    if any(descriptor.purpose != requirement.purpose for descriptor in descriptors):
        return "fail", "suite_not_permitted"

    if judged & (requirement.legacy_suites - live_legacy):
        return "fail", "legacy_expired"

    if requirement.permitted_suites is not None:
        if not judged <= requirement.permitted_suites | live_legacy:
            return "fail", "suite_not_permitted"

        if not judged:
            return "unknown", "no_suite"

    for descriptor in descriptors:
        for name, value in descriptor.parameters.items():
            if name in record.parameters and record.parameters[name] != value:
                return "fail", "parameter_mismatch"

    for name, value in requirement.required_parameters.items():
        if name not in record.parameters:
            continue

        reported = record.parameters[name]

        # Exact: True == 1 in Python, but a flag does not meet a required number.
        if type(reported) is not type(value) or reported != value:
            return "fail", "parameter_mismatch"

    required = requirement.required_properties

    if required:
        if descriptors:
            if any(
                not required <= descriptor.properties | record.observed_properties
                for descriptor in descriptors
            ):
                return "fail", "property_missing"

        elif not record.observed_properties:
            return "unknown", "no_suite"

        elif not required <= record.observed_properties:
            return "fail", "property_missing"

    if record.limitations:
        return "unknown", min(record.limitations)

    if judged & live_legacy:
        return "pass", "legacy_until"

    return "pass", "satisfied"


# ....................... #


def _finding_order(finding: CryptoFinding) -> tuple[str, str, str, str]:
    return (finding.requirement, finding.component or "", finding.status, finding.reason)


# ....................... #


def assess(
    policy: CryptoPolicy | None,
    evidence: Iterable[CryptoEvidence],
    *,
    now: datetime,
) -> CryptoAssessment:
    """Judge *evidence* against every requirement of *policy*.

    Pure in its arguments: it reads no clock, context or setting beyond *now*. A requirement
    no record matches yields one finding: ``not_applicable`` (``no_component``) when its
    purpose is in :data:`REPORTED_PURPOSES`, ``unknown`` (``no_reporter``) otherwise. Every
    matching record yields one finding, duplicates included, so a failing record fails its
    requirement whatever the input order. A record matches when the purposes are equal, the
    requirement's scope is unset, equal to the record's or the record's is ``deployment``,
    and the component starts with the requirement's prefix when one is set.

    Each record is decided by the first check that fails: synthetic, failed verification,
    expiry, evidence level, custody, then its suites (the negotiated one, else the
    configured one, plus every observed suite with a count above zero): uncatalogued,
    of another purpose, lapsed legacy, not permitted, none while suites are named; then
    parameters (each judged suite's, then the requirement's), properties,
    and last any limitation, which caps a pass at ``unknown`` and never lifts a ``fail``.

    :param policy: The policy, or ``None`` for no requirements at all.
    :param evidence: The records to judge.
    :param now: The instant expiry and legacy dates are judged against, timezone-aware.
    :returns: The assessment; identical findings collapse to one, and findings are sorted.
    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) when
        *now* is naive.
    """

    if now.utcoffset() is None:
        raise _declaration_error("assess: now must be timezone-aware")

    # Two datetimes sharing one zone compare by wall clock, which misorders the instants of
    # a repeated hour; against UTC every date compares as an instant.
    instant = now.astimezone(UTC)
    records = tuple(evidence)
    findings: set[CryptoFinding] = set()

    for requirement in () if policy is None else policy.requirements:
        matched = [
            record
            for record in records
            if _matches(
                requirement,
                component=record.component,
                purpose=record.purpose,
                scope=record.scope,
            )
        ]

        if not matched:
            if requirement.purpose in REPORTED_PURPOSES:
                status: FindingStatus = "not_applicable"
                reason: FindingReason = "no_component"

            else:
                status, reason = "unknown", "no_reporter"

            findings.add(
                CryptoFinding(
                    requirement=requirement.id,
                    status=status,
                    reason=reason,
                    component=None,
                )
            )

        for record in matched:
            status, reason = _judge(requirement, record, instant)
            findings.add(
                CryptoFinding(
                    requirement=requirement.id,
                    status=status,
                    reason=reason,
                    component=record.component,
                )
            )

    return CryptoAssessment(
        policy=None if policy is None else policy.name,
        assessed_at=now,
        evidence=records,
        findings=tuple(sorted(findings, key=_finding_order)),
    )


# ....................... #

_REFUSALS_LOGGED: Final[set[str]] = set()
"""Components whose evidence a point of use has already logged as not passing."""


def ensure_evidence(
    policy: CryptoPolicy,
    ledger: "CryptoEvidenceLedgerPort",
    *,
    component: str,
    purpose: CryptoPurpose,
    scope: CryptoScope,
) -> None:
    """Judge *component*'s current runtime record for *purpose* at a point of use.

    Only requirements *component* matches are judged, as :func:`assess` matches a record. With
    none, the call returns. An absent record reads as expired, since the ledger forgets a
    record when it expires, and a record of another scope than *scope* (other than
    ``deployment``) reads as unknown, since it describes another class of path. A record that does not pass is logged once per component, without
    values, in either mode; only enforce mode refuses.

    :param policy: The deployment's policy.
    :param ledger: The ledger the component's reporter records into.
    :param component: The component, as its records name it.
    :param purpose: The purpose the operation needs.
    :param scope: The class of path the operation serves.
    :raises CoreException: In enforce mode, ``validation`` (``core.crypto.policy_denied``)
        when the record fails a requirement, else ``unavailable``
        (``core.crypto.evidence_unknown``) when it is absent, expired or unknown under one;
        each with a fixed summary.
    """

    requirements = [
        requirement
        for requirement in policy.requirements
        if _matches(requirement, component=component, purpose=purpose, scope=scope)
    ]

    if not requirements:
        return

    record = ledger.current(component, purpose)
    now = utcnow().astimezone(UTC)
    outcomes: set[tuple[FindingStatus, FindingReason]]

    if record is None:
        outcomes = {("unknown", "expired")}

    # A record observed on another class of path says nothing about this one; a deployment
    # record serves every path, as in matching.
    elif record.scope not in (scope, CryptoScope.DEPLOYMENT):
        outcomes = {("unknown", "no_component")}

    else:
        outcomes = {_judge(requirement, record, now) for requirement in requirements}
    failed = sorted(outcome for outcome in outcomes if outcome[0] == "fail")
    unknown = sorted(outcome for outcome in outcomes if outcome[0] == "unknown")

    if not failed and not unknown:
        return

    if component not in _REFUSALS_LOGGED:
        _REFUSALS_LOGGED.add(component)
        status, reason = (failed or unknown)[0]
        logger.warning(
            "Crypto evidence for %s (%s) is %s: %s under crypto policy %s, in %s mode",
            component,
            purpose.value,
            status,
            reason,
            policy.name,
            policy.mode,
        )

    if policy.mode == "report":
        return

    if failed:
        raise exc.validation("Crypto evidence does not meet the policy", code=_POLICY_DENIED_CODE)

    raise exc.unavailable("Crypto evidence is unknown", code=_EVIDENCE_UNKNOWN_CODE)
