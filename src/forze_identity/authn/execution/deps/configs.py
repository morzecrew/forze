"""Kernel and shared-service configuration for authn dependency factories."""

from collections import defaultdict
from collections.abc import Collection, Iterable
from typing import Final, final

import attrs

from forze.application.contracts.authn import AuthnMethod
from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoProperty,
    CryptoPurpose,
    CryptoSecretUse,
    CryptoSuiteUse,
    KeyCustody,
    SuiteId,
)
from forze.base.crypto import SUITE_CATALOGUE
from forze.base.exceptions import exc
from forze.base.primitives import StrKey, StrKeyMapping

from ...services import (
    AccessTokenConfig,
    AccessTokenService,
    ApiKeyConfig,
    ApiKeyService,
    ChallengeTokenService,
    Hs256Signer,
    InviteTokenConfig,
    InviteTokenService,
    LocalAsymmetricSigner,
    MlDsaSigner,
    PasswordConfig,
    PasswordService,
    PepperRing,
    RecoveryCodeService,
    RefreshTokenConfig,
    RefreshTokenService,
    ResetTokenConfig,
    ResetTokenService,
    RevocationStates,
    SignerPort,
    WebAuthnConfig,
)
from ...services._hmac_token import HmacTokenService, as_pepper_ring
from ...services.constants import MIN_SECRET_BYTES

# ----------------------- #

_KEY_256_BYTES: Final = 32
"""Random bytes a bearer secret needs for ``key_256``: 256 bits."""

_KEY_256: Final = frozenset({CryptoProperty.KEY_256})

_ACCESS_TOKEN_PURPOSE: Final = "authn.access_token"
"""The one logical purpose of the access token's HS256 keys: sharing among them is not reuse."""

_ACCESS_TOKEN: Final = frozenset(
    {f"{_ACCESS_TOKEN_PURPOSE}.issue", f"{_ACCESS_TOKEN_PURPOSE}.verify"}
)
"""The access token's HS256 key components, all in one purpose."""

_CHALLENGE_PURPOSE: Final = "authn.challenge_token"
"""The challenge-token purpose; the passkey handle key shares it when explicitly set."""

_WEBAUTHN_HANDLE_KEY: Final = "authn.webauthn.handle_key"
"""The component named for an explicit passkey handle key."""

_REVOCATION_STATES: Final = "authn.revocation_states"
"""The MAC key of cached revocation states: one purpose of its own."""

_IN_PROCESS: Final = (LocalAsymmetricSigner, MlDsaSigner)
"""The asymmetric signers whose private key this process holds."""

_COSE_SUITES: Final[dict[int, str]] = {
    -7: "cose/es256",
    -8: "cose/eddsa",
    -35: "cose/es384",
    -36: "cose/es512",
    -37: "cose/ps256",
    -257: "cose/rs256",
    -47: "cose/es256k",
    -48: "cose/ml-dsa-44",
    -49: "cose/ml-dsa-65",
    -50: "cose/ml-dsa-87",
}
"""The catalogued suite of each COSE algorithm fido2 verifies; any other reports no suite."""

# ....................... #


def _ring(value: bytes | PepperRing | None) -> PepperRing | None:
    return None if value is None else as_pepper_ring(value)


def _suite_for_alg(algorithm: str) -> SuiteId:
    """The suite id a JWS ``alg`` names, catalogued or not."""

    return SuiteId(f"jws/{algorithm.lower()}")


def _signer_tuple(value: Iterable[SignerPort]) -> tuple[SignerPort, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the field's ``__init__`` parameter."""

    return tuple(value)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class AuthnKernelConfig:
    """Secrets and service tuning shared across all authn routes for one module.

    Optional sections omitting secrets disable building that service; route validation
    ensures the methods enabled in :class:`~forze.application.contracts.authn.AuthnSpec`
    only reference services that were built.

    Each ``*_pepper`` takes a bare ``bytes`` or a :class:`PepperRing`, and holds a ring: a bare
    ``bytes`` becomes a ring of one unnamed pepper, whose digests are the bare hex earlier
    releases stored. A pepper's secret is at least :data:`MIN_SECRET_BYTES`.
    """

    access_token_secret: bytes | None = attrs.field(
        default=None,
        repr=False,
        validator=attrs.validators.optional(attrs.validators.min_len(MIN_SECRET_BYTES)),
    )
    """Minimum :data:`MIN_SECRET_BYTES` when set; builds the default HS256 signer, without a
    ``kid``, for token auth and token lifecycle. Ignored when :attr:`access_token_signer` is
    set."""

    access_token_signer: SignerPort | None = attrs.field(default=None, repr=False)
    """Explicit JWT signer (e.g. an asymmetric or KMS-backed BYOK signer, or an
    :class:`Hs256Signer` with a ``kid``). When set, it takes precedence over
    :attr:`access_token_secret`."""

    access_token_verifiers: tuple[SignerPort, ...] = attrs.field(
        factory=tuple,
        repr=False,
        converter=_signer_tuple,
    )
    """Extra signers whose keys are also accepted on verify (key-rotation overlap: keep the
    previous signer here until its tokens expire). A token's ``kid`` selects one; a token
    without one selects the one signer without a ``kid``, here or issuing, or the issuing
    signer when there is none. Two signers sharing a ``kid``, or two without one, are refused
    when the services are built."""

    access_token: AccessTokenConfig = attrs.field(factory=AccessTokenConfig)
    """Access token service configuration."""

    refresh_token_pepper: PepperRing | None = attrs.field(default=None, repr=False, converter=_ring)
    """Required for token lifecycle."""

    refresh_token: RefreshTokenConfig = attrs.field(factory=RefreshTokenConfig)
    """Refresh token service configuration."""

    password: PasswordConfig | None = attrs.field(default=None)
    """When set, builds a single shared :class:`~forze_authn.services.password.PasswordService`."""

    invite_token_pepper: PepperRing | None = attrs.field(default=None, repr=False, converter=_ring)
    """Required to issue/accept password provisioning invites."""

    invite_token: InviteTokenConfig = attrs.field(factory=InviteTokenConfig)
    """Password invite token service configuration."""

    reset_token_pepper: PepperRing | None = attrs.field(default=None, repr=False, converter=_ring)
    """Required for self-service password reset routes.

    Deliberately a separate pepper from ``invite_token_pepper`` so the two
    single-use token populations stay cryptographically disjoint (a leaked reset
    pepper does not compromise invites, and vice versa)."""

    reset_token: ResetTokenConfig = attrs.field(factory=ResetTokenConfig)
    """Password reset token service configuration."""

    api_key_pepper: PepperRing | None = attrs.field(default=None, repr=False, converter=_ring)
    """Required for API key authentication and API key lifecycle."""

    api_key: ApiKeyConfig = attrs.field(factory=ApiKeyConfig)
    """API key service configuration."""

    challenge_token_pepper: PepperRing | None = attrs.field(
        default=None, repr=False, converter=_ring
    )
    """Required for TOTP and passkey routes. Keys the digests of single-use challenge tokens,
    such as pending TOTP enrolments and passkey ceremonies. Its active secret also keys new
    passkey user handles and a hinted passkey login's decoy ids, unless
    :attr:`webauthn_handle_key` is set."""

    recovery_code_pepper: PepperRing | None = attrs.field(default=None, repr=False, converter=_ring)
    """Required for recovery code routes. Keys the stored digests of recovery codes."""

    webauthn_handle_key: bytes | None = attrs.field(default=None, repr=False)
    """Keys new passkey user handles and a hinted passkey login's decoy ids, at least
    :data:`MIN_SECRET_BYTES`. ``None`` keys them with the challenge pepper's active secret, so
    they move when that changes. Before rotating the challenge pepper with login hints on, set
    this to its current secret and keep it: the decoys then stay where they are. A passkey
    already registered keeps its stored handle either way."""

    revocation_states: RevocationStates | None = attrs.field(default=None)
    """When set, verify access tokens from cached revocation states, and write them through
    on every revocation. The verifier and every revoking adapter read this one value."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        handle_key = self.webauthn_handle_key

        if handle_key is not None and (
            not isinstance(handle_key, bytes) or len(handle_key) < MIN_SECRET_BYTES
        ):
            raise exc.configuration(
                f"AuthnKernelConfig.webauthn_handle_key must be at least {MIN_SECRET_BYTES} bytes"
            )

        # Refuses a state MAC key that reuses a secret the kernel can see: the plain ones, every
        # pepper of every ring, and those of its HS256 signers. A signer holding its key
        # elsewhere (asymmetric, a KMS) cannot be compared; the MAC keys are derived under a
        # label of their own, which is what makes a reused secret harmless.
        key_mac = self.revocation_states.key_mac if self.revocation_states is not None else None

        if key_mac is None:
            return

        rings = (
            self.refresh_token_pepper,
            self.invite_token_pepper,
            self.reset_token_pepper,
            self.api_key_pepper,
            self.challenge_token_pepper,
            self.recovery_code_pepper,
        )
        signers = (self.access_token_signer, *self.access_token_verifiers)
        secrets = (
            self.access_token_secret,
            handle_key,
            *(pepper.secret for ring in rings if ring is not None for pepper in ring.peppers),
            *(signer.secret for signer in signers if isinstance(signer, Hs256Signer)),
        )

        if any(key in secrets for key in (key_mac.active, *key_mac.previous)):
            raise exc.configuration(
                "RevocationStates.key_mac must not reuse another authn secret, the API key "
                "pepper above all: give the state MAC keys of their own.",
                code="authn_state_mac_key_reused",
            )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class AuthnSharedServices:
    """Services constructed once per :class:`AuthnKernelConfig`.

    Each field is optional; the corresponding kernel section gates its construction.
    Verifier dep factories pull only the services they need from this bundle.
    """

    access_svc: AccessTokenService | None
    refresh_svc: RefreshTokenService | None
    password_svc: PasswordService | None
    invite_svc: InviteTokenService | None
    reset_svc: ResetTokenService | None
    api_key_svc: ApiKeyService | None
    revocation_states: RevocationStates | None = None
    challenge_svc: ChallengeTokenService | None = None
    recovery_code_svc: RecoveryCodeService | None = None
    webauthn_handle_key: bytes | None = attrs.field(default=None, repr=False)
    """:attr:`AuthnKernelConfig.webauthn_handle_key`; ``None`` keys handles and decoys with the
    challenge pepper's active secret."""


# ....................... #


def build_authn_shared_services(kernel: AuthnKernelConfig) -> AuthnSharedServices:
    """Construct shared services from kernel configuration."""

    signer: SignerPort | None = kernel.access_token_signer

    if signer is None and kernel.access_token_secret is not None:
        signer = Hs256Signer(secret=kernel.access_token_secret)

    access_svc = (
        AccessTokenService(
            signer=signer,
            config=kernel.access_token,
            additional_verifiers=kernel.access_token_verifiers,
        )
        if signer is not None
        else None
    )

    refresh_svc = (
        RefreshTokenService(pepper=kernel.refresh_token_pepper, config=kernel.refresh_token)
        if kernel.refresh_token_pepper is not None
        else None
    )

    password_svc = PasswordService(config=kernel.password) if kernel.password is not None else None

    invite_svc = (
        InviteTokenService(pepper=kernel.invite_token_pepper, config=kernel.invite_token)
        if kernel.invite_token_pepper is not None
        else None
    )

    reset_svc = (
        ResetTokenService(pepper=kernel.reset_token_pepper, config=kernel.reset_token)
        if kernel.reset_token_pepper is not None
        else None
    )

    api_key_svc = (
        ApiKeyService(pepper=kernel.api_key_pepper, config=kernel.api_key)
        if kernel.api_key_pepper is not None
        else None
    )

    challenge_svc = (
        ChallengeTokenService(pepper=kernel.challenge_token_pepper)
        if kernel.challenge_token_pepper is not None
        else None
    )

    recovery_code_svc = (
        RecoveryCodeService(pepper=kernel.recovery_code_pepper)
        if kernel.recovery_code_pepper is not None
        else None
    )

    return AuthnSharedServices(
        access_svc=access_svc,
        refresh_svc=refresh_svc,
        password_svc=password_svc,
        invite_svc=invite_svc,
        reset_svc=reset_svc,
        api_key_svc=api_key_svc,
        revocation_states=kernel.revocation_states,
        challenge_svc=challenge_svc,
        recovery_code_svc=recovery_code_svc,
        webauthn_handle_key=kernel.webauthn_handle_key,
    )


# ....................... #


def _bearer_services(
    shared: AuthnSharedServices,
) -> tuple[tuple[str, HmacTokenService | ApiKeyService | None], ...]:
    return (
        ("authn.refresh_token", shared.refresh_svc),
        ("authn.invite_token", shared.invite_svc),
        ("authn.reset_token", shared.reset_svc),
        (_CHALLENGE_PURPOSE, shared.challenge_svc),
        ("authn.api_key", shared.api_key_svc),
    )


# ....................... #


def _peppered_services(
    shared: AuthnSharedServices,
) -> list[tuple[str, HmacTokenService | ApiKeyService | RecoveryCodeService]]:
    peppered: list[tuple[str, HmacTokenService | ApiKeyService | RecoveryCodeService]] = [
        (name, svc) for name, svc in _bearer_services(shared) if svc is not None
    ]

    if shared.recovery_code_svc is not None:
        peppered.append(("authn.recovery_codes", shared.recovery_code_svc))

    return peppered


# ....................... #


def _access_token_signers(
    shared: AuthnSharedServices,
) -> tuple[tuple[str, tuple[SignerPort, ...]], ...]:
    access = shared.access_svc

    return (
        (
            ("authn.access_token.issue", (access.signer,)),
            ("authn.access_token.verify", access.additional_verifiers),
        )
        if access is not None
        else ()
    )


# ....................... #


def authn_crypto_evidence(shared: AuthnSharedServices) -> tuple[CryptoEvidence, ...]:
    """Crypto evidence for the secrets *shared* holds, read from configuration alone.

    Each record is ``configured`` evidence, so it speaks for what is minted from now on:

    - ``bearer_secret``, one per minted token kind (``authn.refresh_token``,
      ``authn.invite_token``, ``authn.reset_token``, ``authn.challenge_token``,
      ``authn.api_key``), with the configured ``length`` and ``key_256`` when that is at least
      32 bytes. Recovery codes, typed by people, are not bearer secrets here;
    - ``mac``, one per pepper ring (the same names and ``authn.recovery_codes``): whether the
      active pepper is named, how many previous ones the ring keeps, and the other components
      holding one of its secrets, never an id or a value;
    - ``mac`` for an HMAC access-token issuer (``authn.access_token.issue``) and one per HMAC
      verifier kept beside it (``authn.access_token.verify``): whether it has a ``kid``, and for
      an :class:`Hs256Signer` the components sharing its secret, the access token's other
      signers aside. Any other HMAC signer hides its key, so its record is ``unobservable``;
    - ``signature`` for an asymmetric issuer or verifier, under the same names: its ``jws/``
      suite when catalogued, whether it has a ``kid``, and ``software`` custody for a
      :class:`LocalAsymmetricSigner` or :class:`MlDsaSigner`, whose key this process holds;
    - ``password_hash`` (``authn.password``): ``argon2id`` and its three costs;
    - ``mac`` for an explicit passkey handle key (``authn.webauthn.handle_key``) and for the
      revocation-state MAC keys (``authn.revocation_states``, with its previous-key count).

    :param shared: The services built from the kernel.
    :returns: The records, in the order above.
    """

    bearers = _bearer_services(shared)
    peppered = _peppered_services(shared)
    access_signers = _access_token_signers(shared)
    holders: defaultdict[bytes, set[str]] = defaultdict(set)

    for name, svc in peppered:
        for pepper in svc.pepper.peppers:
            holders[pepper.secret].add(name)

    for name, signers in access_signers:
        for signer in signers:
            if isinstance(signer, Hs256Signer):
                holders[signer.secret].add(name)

    def shared_with(own: Collection[str], secrets: Iterable[bytes]) -> str:
        others = {name for secret in secrets for name in holders[secret]} - set(own)

        return ",".join(sorted(others)) or "none"

    records = [
        CryptoEvidence(
            component=name,
            purpose=CryptoPurpose.BEARER_SECRET,
            implementation=type(svc).__qualname__,
            parameters={"length": svc.config.length},
            observed_properties=_KEY_256 if svc.config.length >= _KEY_256_BYTES else frozenset(),
        )
        for name, svc in bearers
        if svc is not None
    ]
    records.extend(
        CryptoEvidence(
            component=name,
            purpose=CryptoPurpose.MAC,
            implementation=type(svc).__qualname__,
            parameters={
                "algorithm": "hmac-sha256",
                "active_pepper": "unnamed" if svc.pepper.active.id is None else "named",
                "previous_peppers": len(svc.pepper.previous),
                "shared_with": shared_with({name}, (p.secret for p in svc.pepper.peppers)),
            },
            # Every pepper is at least MIN_SECRET_BYTES, 32, by construction.
            observed_properties=_KEY_256,
        )
        for name, svc in peppered
    )

    def signer_record(component: str, signer: SignerPort) -> CryptoEvidence:
        suite = _suite_for_alg(signer.algorithm)
        parameters: dict[str, str] = {
            "algorithm": suite,
            "kid": "unset" if signer.kid is None else "set",
        }

        if isinstance(signer, Hs256Signer):
            return CryptoEvidence(
                component=component,
                purpose=CryptoPurpose.MAC,
                implementation=type(signer).__qualname__,
                parameters={
                    **parameters,
                    "shared_with": shared_with(_ACCESS_TOKEN, (signer.secret,)),
                },
                observed_properties=_KEY_256,
            )

        if signer.algorithm.startswith("HS"):
            return CryptoEvidence(
                component=component,
                purpose=CryptoPurpose.MAC,
                implementation=type(signer).__qualname__,
                parameters=parameters,
                limitations=frozenset({"unobservable"}),
            )

        return CryptoEvidence(
            component=component,
            purpose=CryptoPurpose.SIGNATURE,
            implementation=type(signer).__qualname__,
            configured_suite=suite if suite in SUITE_CATALOGUE else None,
            custody=KeyCustody.SOFTWARE if isinstance(signer, _IN_PROCESS) else None,
            parameters=parameters,
        )

    records.extend(
        signer_record(name, signer) for name, signers in access_signers for signer in signers
    )

    if shared.password_svc is not None:
        costs = shared.password_svc.config
        records.append(
            CryptoEvidence(
                component="authn.password",
                purpose=CryptoPurpose.PASSWORD_HASH,
                implementation=type(shared.password_svc).__qualname__,
                parameters={
                    "algorithm": "argon2id",
                    "time_cost": costs.time_cost,
                    "memory_cost": costs.memory_cost,
                    "parallelism": costs.parallelism,
                },
                observed_properties=frozenset({CryptoProperty.MEMORY_HARD}),
            )
        )

    if shared.webauthn_handle_key is not None:
        records.append(
            CryptoEvidence(
                component=_WEBAUTHN_HANDLE_KEY,
                purpose=CryptoPurpose.MAC,
                implementation="WebAuthnAdapter",
                parameters={
                    "algorithm": "hmac-sha256",
                    "shared_with": shared_with(
                        {_WEBAUTHN_HANDLE_KEY, _CHALLENGE_PURPOSE},
                        (shared.webauthn_handle_key,),
                    ),
                },
                observed_properties=_KEY_256,
            )
        )

    states = shared.revocation_states

    if states is not None and states.key_mac is not None:
        records.append(
            CryptoEvidence(
                component=_REVOCATION_STATES,
                purpose=CryptoPurpose.MAC,
                implementation="RevocationStates",
                parameters={
                    "algorithm": "hmac-sha256",
                    "previous_keys": len(states.key_mac.previous),
                    "shared_with": shared_with(
                        {_REVOCATION_STATES},
                        (states.key_mac.active, *states.key_mac.previous),
                    ),
                },
                observed_properties=_KEY_256,
            )
        )

    return tuple(records)


# ....................... #


def authn_secret_uses(
    shared: AuthnSharedServices,
    records: Collection[CryptoEvidence] | None = None,
) -> tuple[CryptoSecretUse, ...]:
    """The secrets behind :func:`authn_crypto_evidence`, so the deps registry compares them
    across every authn module of the runtime.

    Peppers and HMAC access-token keys name their component and logical purpose: every
    ``authn.access_token.issue`` and ``authn.access_token.verify`` shares one purpose, while
    each token kind is a purpose of its own. An explicit passkey handle key shares the
    challenge purpose, and revocation-state MAC keys share none.

    :param shared: The services built from the kernel.
    :param records: The records from :func:`authn_crypto_evidence`, when already built; each
        use names the record it backs.
    :returns: One use per secret, never logged or copied into evidence.
    """

    all_records = authn_crypto_evidence(shared) if records is None else tuple(records)
    index = sum(1 for _, svc in _bearer_services(shared) if svc is not None)
    uses: list[CryptoSecretUse] = []

    for name, svc in _peppered_services(shared):
        record = all_records[index]
        index += 1
        uses.extend(
            CryptoSecretUse(
                component=name,
                purpose=name,
                secret=pepper.secret,
                evidence=record,
            )
            for pepper in svc.pepper.peppers
        )

    for name, signers in _access_token_signers(shared):
        for signer in signers:
            record = all_records[index]
            index += 1

            if isinstance(signer, Hs256Signer):
                uses.append(
                    CryptoSecretUse(
                        component=name,
                        purpose=_ACCESS_TOKEN_PURPOSE,
                        secret=signer.secret,
                        evidence=record,
                    )
                )

    if shared.password_svc is not None:
        index += 1

    if shared.webauthn_handle_key is not None:
        record = all_records[index]
        index += 1
        uses.append(
            CryptoSecretUse(
                component=_WEBAUTHN_HANDLE_KEY,
                purpose=_CHALLENGE_PURPOSE,
                secret=shared.webauthn_handle_key,
                evidence=record,
            )
        )

    states = shared.revocation_states

    if states is not None and states.key_mac is not None:
        record = all_records[index]
        uses.extend(
            CryptoSecretUse(
                component=_REVOCATION_STATES,
                purpose=_REVOCATION_STATES,
                secret=key,
                evidence=record,
            )
            for key in (states.key_mac.active, *states.key_mac.previous)
        )

    return tuple(uses)


# ....................... #


def authn_suite_uses(shared: AuthnSharedServices) -> tuple[CryptoSuiteUse, ...]:
    """The suites the access token uses, for the policy to permit: the issuing signer's to
    issue and to verify the tokens it issued, and each signer's in ``access_token_verifiers``
    to verify.

    :param shared: The services built from the kernel.
    :returns: The uses, none without an access-token service.
    """

    access = shared.access_svc

    if access is None:
        return ()

    issuing = _suite_for_alg(access.signer.algorithm)

    return (
        CryptoSuiteUse(component="authn.access_token.issue", operation="issue", suite=issuing),
        CryptoSuiteUse(component="authn.access_token.issue", operation="verify", suite=issuing),
        *(
            CryptoSuiteUse(
                component="authn.access_token.verify",
                operation="verify",
                suite=_suite_for_alg(verifier.algorithm),
            )
            for verifier in access.additional_verifiers
        ),
    )


# ....................... #


def webauthn_crypto_evidence(config: WebAuthnConfig) -> tuple[CryptoEvidence, ...]:
    """``signature`` evidence for passkeys, read from *config* alone: one record per relying
    party and COSE algorithm accepted for new passkeys, ``authn.webauthn.<rp_id>``, with its
    ``cose/`` suite and the COSE id. The authenticator holds the key, so custody is not known.

    Each record carries ``not_enforced``: configuration guards new passkeys only, while a
    stored passkey keeps the algorithm it was registered with and still logs in after that
    algorithm leaves :attr:`WebAuthnConfig.algorithms`, since login verifies the stored key
    and its stored algorithm. A listing's ``alg`` names stored credentials beyond the
    configured set.

    :param config: The passkey configuration.
    :returns: The records, relying party by relying party, in the configured order.
    """

    return tuple(
        CryptoEvidence(
            component=f"authn.webauthn.{rp.rp_id}",
            purpose=CryptoPurpose.SIGNATURE,
            implementation="fido2",
            configured_suite=SuiteId(suite) if (suite := _COSE_SUITES.get(alg)) else None,
            parameters={"cose_alg": alg},
            limitations=frozenset({"not_enforced"}),
        )
        for rp in config.relying_parties
        for alg in config.algorithms
    )


# ....................... #


def validate_route_methods(
    shared: AuthnSharedServices,
    methods: frozenset[AuthnMethod],
    *,
    skip_password_service: bool = False,
    skip_api_key_service: bool = False,
    skip_token_service: bool = False,
) -> None:
    """Ensure each enabled method has the matching service in ``shared``; a method whose
    verifier the route overrides needs none."""

    if not methods:
        msg = "AuthnSpec.enabled_methods must contain at least one credential family"
        raise exc.internal(msg)

    if "password" in methods and shared.password_svc is None and not skip_password_service:
        msg = "'password' method requires kernel.password"
        raise exc.internal(msg)

    if "api_key" in methods and shared.api_key_svc is None and not skip_api_key_service:
        msg = "'api_key' method requires kernel.api_key_pepper"
        raise exc.internal(msg)

    if "token" in methods and shared.access_svc is None and not skip_token_service:
        msg = "'token' method requires kernel.access_token_secret or access_token_signer"
        raise exc.internal(msg)

    if "webauthn" in methods and shared.challenge_svc is None:
        raise exc.internal("'webauthn' method requires kernel.challenge_token_pepper")


# ....................... #


def validate_shared_matches_route_sets(
    *,
    shared: AuthnSharedServices,
    authn: StrKeyMapping[frozenset[AuthnMethod]],
    token_lifecycle: Collection[StrKey],
    password_lifecycle: Collection[StrKey],
    api_key_lifecycle: Collection[StrKey],
    password_account_provisioning: Collection[StrKey],
    password_reset: Collection[StrKey] = (),
    reauthentication: Collection[StrKey] = (),
    totp: Collection[StrKey] = (),
    recovery_codes: Collection[StrKey] = (),
    webauthn: Collection[StrKey] = (),
    mfa: Collection[StrKey] = (),
    password_verifier_overrides: Collection[StrKey] | None = None,
    api_key_verifier_overrides: Collection[StrKey] | None = None,
    token_verifier_overrides: Collection[StrKey] | None = None,
    knowledge_factor_overrides: Collection[StrKey] | None = None,
) -> None:
    """Fail fast when routes require kernel sections that were not configured."""

    password_override_routes = frozenset(password_verifier_overrides or ())
    api_key_override_routes = frozenset(api_key_verifier_overrides or ())
    token_override_routes = frozenset(token_verifier_overrides or ())
    # A reauthentication route checks the password account only without its own factor.
    account_rechecks = frozenset(reauthentication) - frozenset(knowledge_factor_overrides or ())

    for route, methods in authn.items():
        validate_route_methods(
            shared,
            methods,
            skip_password_service=route in password_override_routes,
            skip_api_key_service=route in api_key_override_routes,
            skip_token_service=route in token_override_routes,
        )

    if token_lifecycle:
        if shared.access_svc is None:
            msg = "token_lifecycle routes require kernel.access_token_secret or access_token_signer"

            raise exc.internal(msg)

        if shared.refresh_svc is None:
            msg = "token_lifecycle routes require kernel.refresh_token_pepper"

            raise exc.internal(msg)

    if (
        password_lifecycle or password_account_provisioning or account_rechecks
    ) and shared.password_svc is None:
        msg = (
            "password_lifecycle / password_account_provisioning / reauthentication routes "
            "require kernel.password (a reauthentication route with a knowledge_factors entry "
            "does not)"
        )

        raise exc.internal(msg)

    if password_reset:
        if shared.password_svc is None:
            msg = "password_reset routes require kernel.password"

            raise exc.internal(msg)

        if shared.reset_svc is None:
            msg = "password_reset routes require kernel.reset_token_pepper"

            raise exc.internal(msg)

    if api_key_lifecycle and shared.api_key_svc is None:
        msg = "api_key_lifecycle routes require kernel.api_key_pepper"

        raise exc.internal(msg)

    if totp and shared.challenge_svc is None:
        raise exc.internal("totp routes require kernel.challenge_token_pepper")

    if mfa and shared.challenge_svc is None:
        raise exc.internal("mfa routes require kernel.challenge_token_pepper")

    if recovery_codes and shared.recovery_code_svc is None:
        raise exc.internal("recovery_codes routes require kernel.recovery_code_pepper")

    if webauthn and shared.challenge_svc is None:
        raise exc.internal("webauthn routes require kernel.challenge_token_pepper")
