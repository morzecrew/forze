"""Digital signatures: the signing and verification ports, keysets and signature policies.

A :class:`Signature` names its suite and the immutable key version that made it. That name is
only a lookup hint: a verifier takes the public key and the policy from its own
:class:`Keyset`, provisioned out of band, never from the signature or the artifact carrying it.

A :class:`SignaturePolicy` ANDs requirements, one per family (``ml-dsa``, ``slh-dsa``,
``ed25519``): a policy of two families needs one valid signature from each, from distinct
keys, never either. Every ``fzsig1`` signature uses the empty context and covers
:func:`~forze.base.crypto.signatures.signed_message` of a domain and a payload.

Message mode and external mu are separate operations. :class:`ExternalMu` has no public
constructor: :func:`mu_for` and :class:`MuHasher` build it from a public key and the message,
so a digest of the caller's choosing never reaches a signer as one through this API.
"""

from collections.abc import Awaitable, Iterable
from datetime import datetime
from typing import Final, Literal, Protocol, cast, final, get_args, runtime_checkable

import attrs

from forze.base.crypto import SUITE_CATALOGUE, CryptoPurpose, SuiteDescriptor, SuiteId
from forze.base.crypto.mldsa import MlDsaMuHasher, MlDsaParameterSet, MlDsaVerifyingKey
from forze.base.crypto.signatures import public_key_from_spki
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import str_frozenset

from .value_objects import KeyIdentity

# ----------------------- #

SignatureFamily = Literal["ml-dsa", "slh-dsa", "ed25519"]
"""A signature family: what a policy requirement names. Suites of one family share a
hardness assumption, so two of them never count as two requirements."""

KeyStatus = Literal["active", "verify_only", "revoked"]
"""``active`` keys sign and verify; ``verify_only`` keys verify old artifacts after a
rotation; ``revoked`` keys verify nothing."""

_FAMILIES: Final = frozenset(get_args(SignatureFamily))
_STATUSES: Final = frozenset(get_args(KeyStatus))
_DECLARATION_CODE: Final = "core.crypto.policy_declaration"

# ....................... #


def _declaration_error(summary: str) -> CoreException:
    return exc.configuration(summary, code=_DECLARATION_CODE)


def _family(primitive: str) -> str:
    for family in ("ml-dsa", "slh-dsa"):
        if primitive.startswith(f"{family}-"):
            return family

    return primitive


def signature_suite(suite: str) -> SuiteDescriptor:
    """The catalogued descriptor of signature *suite*, one framed as ``fzsig1``.

    :param suite: The suite id.
    :returns: The descriptor.
    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for a suite
        outside the catalogue, one whose purpose is not ``signature``, such as a MAC, or one
        framed otherwise, such as a JWS token's.
    """

    descriptor = SUITE_CATALOGUE.get(SuiteId(suite))

    # A token suite signs another input under the same primitive: never these signatures.
    if (
        descriptor is None
        or descriptor.purpose is not CryptoPurpose.SIGNATURE
        or descriptor.encoding != "fzsig1"
    ):
        # The id is not echoed, as at every other refusal of a suite outside the catalogue.
        raise _declaration_error("Not a catalogued signature suite")

    return descriptor


def _aware(name: str, value: datetime | None) -> None:
    if value is not None and value.utcoffset() is None:
        raise _declaration_error(f"{name} must be timezone-aware")


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Signature:
    """One detached signature and the key it claims. The claim is a lookup hint, not signed."""

    suite: str = attrs.field(validator=attrs.validators.instance_of(str))
    """The signature suite id; it fixes the encoding and the length of :attr:`value`."""

    provider: str = attrs.field(validator=attrs.validators.instance_of(str))
    """The key's provider namespace, as its :class:`KeyIdentity` names it."""

    key_id: str = attrs.field(validator=attrs.validators.instance_of(str))
    """The key's id in that namespace."""

    key_version: str = attrs.field(validator=attrs.validators.instance_of(str))
    """The key's immutable version; never an alias."""

    value: bytes = attrs.field(repr=False, validator=attrs.validators.instance_of(bytes))
    """The raw signature bytes."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class VerificationKey:
    """A public key, the suite it verifies and the identity of the key version.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for a suite
        that is not a catalogued signature suite, or an identity whose purpose is not
        ``signature``, whose algorithm is another suite's or whose version is unset;
        ``validation`` (``core.crypto.key_invalid``) for a key of the wrong length or type.
    """

    key: KeyIdentity
    """The key version's identity."""

    suite: str
    """The signature suite the key verifies."""

    public_key: bytes = attrs.field(repr=False)
    """The raw public key, exactly as long as the suite defines it."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        descriptor = signature_suite(self.suite)

        if self.key.purpose is not CryptoPurpose.SIGNATURE:
            raise _declaration_error("A verification key's purpose must be 'signature'")

        if self.key.algorithm not in (None, descriptor.primitive):
            raise _declaration_error("A verification key's algorithm does not match its suite")

        if self.key.version is None:
            raise _declaration_error("A verification key names an immutable version")

        size = int(descriptor.parameters["public_key"])

        if not isinstance(self.public_key, bytes):
            raise exc.validation("A public key is raw bytes", code="core.crypto.key_invalid")

        if len(self.public_key) != size:
            raise exc.validation(
                f"A {descriptor.primitive} public key is {size} raw bytes, got "
                f"{len(self.public_key)}",
                code="core.crypto.key_invalid",
            )

    # ....................... #

    @classmethod
    def from_spki(cls, spki: bytes, *, key: KeyIdentity, suite: str) -> "VerificationKey":
        """A verification key from a DER SubjectPublicKeyInfo, as a provider exports one.

        :raises CoreException: as the constructor, and ``validation``
            (``core.crypto.key_invalid``) for an SPKI that does not hold a key of *suite*.
        """

        return cls(
            key=key,
            suite=suite,
            public_key=public_key_from_spki(signature_suite(suite), spki),
        )


# ....................... #


@final
@attrs.define(frozen=True, slots=True, init=False)
class ExternalMu:
    """The 64-byte FIPS 204 external mu of a public key and a message, under the empty context.

    No public constructor: :func:`mu_for` and :class:`MuHasher` are the only builders.
    """

    value: bytes = attrs.field(repr=False)
    """The 64 bytes."""

    def __init__(self) -> None:
        raise TypeError("ExternalMu has no public constructor; use mu_for() or MuHasher")


def _external_mu(value: bytes) -> ExternalMu:
    mu = ExternalMu.__new__(ExternalMu)
    mu.__attrs_init__(value)  # pyright: ignore[reportAttributeAccessIssue]

    return mu


# ....................... #


def _mldsa_key(key: VerificationKey) -> MlDsaVerifyingKey:
    primitive = signature_suite(key.suite).primitive

    if _family(primitive) != "ml-dsa":
        raise exc.validation(
            "External mu exists only for ML-DSA keys", code="core.crypto.pq_argument_invalid"
        )

    return MlDsaVerifyingKey.from_public_bytes(cast(MlDsaParameterSet, primitive), key.public_key)


@final
class MuHasher:
    """External mu over a message fed in parts, for an ML-DSA :class:`VerificationKey`.

    :raises CoreException: ``validation`` (``core.crypto.pq_argument_invalid``) for a key of
        another family.
    """

    __slots__ = ("_hasher",)

    def __init__(self, key: VerificationKey) -> None:
        self._hasher: MlDsaMuHasher = _mldsa_key(key).mu_hasher()

    # ....................... #

    def update(self, data: bytes) -> None:
        """Feed the next part of the message."""

        self._hasher.update(data)

    # ....................... #

    def finalize(self) -> ExternalMu:
        """The mu. A hasher finalizes once."""

        return _external_mu(self._hasher.finalize())


def mu_for(key: VerificationKey, message: bytes) -> ExternalMu:
    """The external mu of *message* under ML-DSA *key*, with the empty context.

    :raises CoreException: ``validation`` (``core.crypto.pq_argument_invalid``) for a key of
        another family.
    """

    hasher = MuHasher(key)
    hasher.update(message)

    return hasher.finalize()


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class KeysetEntry:
    """A key a keyset trusts, its status and its issuance window.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for an
        unknown status, an empty custody label, a naive time, or a window that ends before it
        starts.
    """

    key: VerificationKey
    """The public key and its identity."""

    status: KeyStatus
    """See :data:`KeyStatus`."""

    custody: str
    """A label such as ``software``, ``hsm`` or ``remote-software``, compared for
    :attr:`SignaturePolicy.distinct_custody`."""

    not_before: datetime | None = None
    """Before this instant the key signs and verifies nothing."""

    not_after: datetime | None = None
    """After this instant the key signs nothing and verifies as ``verify_only``."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.status not in _STATUSES:
            raise _declaration_error(f"A keyset entry's status is one of {sorted(_STATUSES)}")

        if not self.custody:
            raise _declaration_error("A keyset entry names its custody")

        _aware("not_before", self.not_before)
        _aware("not_after", self.not_after)

        if self.not_before and self.not_after and self.not_after <= self.not_before:
            raise _declaration_error("A keyset entry's not_after must follow its not_before")

    # ....................... #

    def issues_at(self, now: datetime) -> bool:
        """Whether the key may sign at *now*: ``active`` and inside its window."""

        return (
            self.status == "active"
            and (self.not_before is None or now >= self.not_before)
            and (self.not_after is None or now <= self.not_after)
        )

    # ....................... #

    def verifies_at(self, now: datetime) -> bool:
        """Whether the key may verify at *now*: not ``revoked`` and past its ``not_before``."""

        return self.status != "revoked" and (self.not_before is None or now >= self.not_before)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SignatureRequirement:
    """One family a policy requires, and the suites of it that may meet the requirement.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for an
        unknown family, no suites, or a suite that is not a catalogued signature suite of the
        family.
    """

    family: SignatureFamily
    """The family."""

    suites: frozenset[str] = attrs.field(converter=str_frozenset)
    """The permitted suites within the family: an allowlist, any one of which meets it."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.family not in _FAMILIES:
            raise _declaration_error(f"A signature family is one of {sorted(_FAMILIES)}")

        if not self.suites:
            raise _declaration_error(f"The {self.family} requirement permits no suite")

        for suite in self.suites:
            if _family(signature_suite(suite).primitive) != self.family:
                raise _declaration_error(f"{suite!r} is not a {self.family} suite")


# ....................... #


def _requirement_tuple(value: Iterable[SignatureRequirement]) -> tuple[SignatureRequirement, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the field's ``__init__`` parameter."""

    return tuple(value)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SignaturePolicy:
    """Requirements that are ANDed: one valid signature per family, from distinct keys.

    An any-of across families cannot be expressed: "ML-DSA-65 or ML-DSA-87" is one requirement,
    "ML-DSA and SLH-DSA" two.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for no
        requirements or two of one family.
    """

    requirements: tuple[SignatureRequirement, ...] = attrs.field(converter=_requirement_tuple)
    """The requirements, each met by exactly one signature."""

    distinct_custody: bool = False
    """Whether the signing keys' custody labels must differ too."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not self.requirements:
            raise _declaration_error("A signature policy has at least one requirement")

        families = [requirement.family for requirement in self.requirements]

        if len(set(families)) != len(families):
            raise _declaration_error("A signature policy names each family once")


# ....................... #


def _keyset_entry_tuple(value: Iterable[KeysetEntry]) -> tuple[KeysetEntry, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the field's ``__init__`` parameter."""

    return tuple(value)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Keyset:
    """The keys and the policy a trust domain verifies against, at an epoch.

    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for an empty
        trust domain, a negative epoch, or two entries with one identity or one public key.
    """

    trust_domain: str
    """What the keyset is for: ``portability``, ``audit``, ..."""

    policy: SignaturePolicy
    """The policy every signature set must meet."""

    entries: tuple[KeysetEntry, ...] = attrs.field(converter=_keyset_entry_tuple)
    """The keys."""

    epoch: int = 0
    """Monotonic; a static keyset from configuration is epoch 0."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not self.trust_domain:
            raise _declaration_error("A keyset names its trust domain")

        if self.epoch < 0:
            raise _declaration_error("A keyset epoch is not negative")

        identities = {_identity(entry.key.key) for entry in self.entries}
        public_keys = {entry.key.public_key for entry in self.entries}

        if len(identities) != len(self.entries) or len(public_keys) != len(self.entries):
            raise _declaration_error("A keyset lists each key identity and public key once")

    # ....................... #

    def find(self, provider: str, key_id: str, version: str) -> KeysetEntry | None:
        """The entry whose key identity is (*provider*, *key_id*, *version*), if any."""

        wanted = (provider, key_id, version)

        return next((e for e in self.entries if _identity(e.key.key) == wanted), None)


def _identity(key: KeyIdentity) -> tuple[str, str, str | None]:
    return key.provider, key.key_id, key.version


# ....................... #


class DigitalSigningPort(Protocol):
    """Signs messages with one immutable key version, under the empty context.

    ``sign`` signs exactly the bytes given. Formats forze owns frame them first
    (:func:`~forze.base.crypto.signatures.signed_message`); a standard protocol such as JWS
    passes its own signing input.
    """

    @property
    def key(self) -> KeyIdentity:
        """The key version this signer is pinned to; purpose ``signature``."""
        ...

    @property
    def suite(self) -> str:
        """The signature suite it produces."""
        ...

    @property
    def max_message_bytes(self) -> int | None:
        """The longest message :meth:`sign` takes; ``None`` when unbounded."""
        ...

    def sign(self, message: bytes) -> Awaitable[Signature]:
        """Sign *message*."""
        ...


# ....................... #


@runtime_checkable
class ExternalMuSigningPort(DigitalSigningPort, Protocol):
    """A signer whose ML-DSA key also signs an external mu."""

    def sign_mu(self, mu: ExternalMu) -> Awaitable[Signature]:
        """Sign *mu*; the signature verifies as one over the message mu was computed from."""
        ...


# ....................... #


class DigitalVerificationPort(Protocol):
    """Checks one signature over a message under a trusted key."""

    def supports(self, suite: str) -> bool:
        """Whether this verifier checks *suite*."""
        ...

    def verify(
        self,
        message: bytes,
        signature: Signature,
        *,
        key: VerificationKey,
    ) -> Awaitable[None]:
        """Check *signature* over *message* under *key*.

        :raises CoreException: ``authentication`` (``core.crypto.signature_invalid``) on any
            failure.
        """
        ...
