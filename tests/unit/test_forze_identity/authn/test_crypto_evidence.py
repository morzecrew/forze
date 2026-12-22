"""The authn module's crypto evidence: token lengths, peppers, the access-token issuer and
password costs, judged only by a policy that asks for them."""

from __future__ import annotations

import base64
import hashlib
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from cryptography.hazmat.primitives.asymmetric import ec
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    COMPATIBLE,
    PQ_DIVERSE,
    PQ_HIGH,
    PQ_STANDARD,
    CryptoEvidence,
    CryptoPolicy,
    CryptoProperty,
    CryptoPurpose,
    CryptoRequirement,
    EvidenceLevel,
    KeyCustody,
    KeyRef,
    StaticKeyDirectory,
    SuiteId,
    assess,
)
from forze.application.contracts.deps import Deps
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import (
    CryptoDepsModule,
    DepsRegistry,
    Exempt,
    ProductionPosture,
    build_runtime,
)
from forze.application.execution.deps import registry as registry_module
from forze.base.crypto import SUITE_CATALOGUE
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.exceptions import CoreException
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig, Pepper, PepperRing
from forze_identity.authn.execution.deps.configs import (
    _COSE_SUITES,  # pyright: ignore[reportPrivateUsage]
    build_authn_shared_services,
)
from forze_identity.authn.services import (
    ApiKeyConfig,
    Hs256Signer,
    InviteTokenConfig,
    LocalAsymmetricSigner,
    MlDsaSigner,
    PasswordConfig,
    RefreshTokenConfig,
    ResetTokenConfig,
    WebAuthnConfig,
    WebAuthnRelyingParty,
)
from forze_identity.builtin.local import (
    ConfigurableLocalApiKeyVerifier,
    LocalIdentityConfig,
    local_identity_deps,
)
from forze_kms.local import LocalKeyManagement

pytestmark = pytest.mark.unit

# ----------------------- #

BEARER = CryptoPurpose.BEARER_SECRET
MAC = CryptoPurpose.MAC
PASSWORD = CryptoPurpose.PASSWORD_HASH
KEY_256 = frozenset({CryptoProperty.KEY_256})


def _secret(label: str) -> bytes:
    return hashlib.sha256(label.encode()).digest()


REFRESH, INVITE, RESET, API_KEY = (_secret(n) for n in ("refresh", "invite", "reset", "api"))
CHALLENGE, RECOVERY, ACCESS = (_secret(n) for n in ("challenge", "recovery", "access"))

_FLOOR = CryptoRequirement(
    id="bearer_secret", purpose=BEARER, required_properties=frozenset({CryptoProperty.KEY_256})
)


def _gate(ctx: Any, spec: Any) -> Any:
    raise AssertionError("not called")


def _kernel(**fields: Any) -> AuthnKernelConfig:
    secrets: dict[str, Any] = {
        "access_token_secret": ACCESS,
        "refresh_token_pepper": REFRESH,
        "invite_token_pepper": INVITE,
        "reset_token_pepper": RESET,
        "api_key_pepper": API_KEY,
        "challenge_token_pepper": CHALLENGE,
        "recovery_code_pepper": RECOVERY,
        "password": PasswordConfig(),
    }

    return AuthnKernelConfig(**(secrets | fields))


def _module(kernel: AuthnKernelConfig | None = None, **fields: Any) -> AuthnDepsModule:
    return AuthnDepsModule(
        kernel=kernel if kernel is not None else _kernel(),
        authn={"main": frozenset({"token", "api_key"})},
        eligibility=_gate,
        **fields,
    )


def _evidence(*wiring: AuthnDepsModule | Deps) -> tuple[CryptoEvidence, ...]:
    """What the freeze collects from *wiring*, modules and built ``Deps`` alike."""

    registry = DepsRegistry.from_modules(*(w for w in wiring if isinstance(w, AuthnDepsModule)))
    frozen = registry.with_deps(*(w for w in wiring if isinstance(w, Deps))).freeze()

    assert frozen.crypto_assessment is not None

    return frozen.crypto_assessment.evidence


def _by_key(records: tuple[CryptoEvidence, ...]) -> dict[tuple[str, CryptoPurpose], CryptoEvidence]:
    return {(record.component, record.purpose): record for record in records}


def _findings(
    records: tuple[CryptoEvidence, ...], *requirements: CryptoRequirement
) -> dict[str | None, tuple[str, str]]:
    policy = CryptoPolicy(name="app/1", requirements=requirements)
    assessment = assess(policy, records, now=datetime.now(UTC))

    return {f.component: (f.status, f.reason) for f in assessment.findings}


class _Signer:
    """A signer of the application's own, whose key the kernel cannot see."""

    def __init__(self, algorithm: str, kid: str | None = "k1") -> None:
        self.algorithm = algorithm
        self.kid = kid

    async def sign(self, signing_input: bytes) -> bytes:
        raise AssertionError("not called")

    async def verification_key(self) -> Any:
        raise AssertionError("not called")

    async def public_jwk(self) -> dict[str, Any] | None:
        raise AssertionError("not called")


class _AppVerifier:
    """A verifier factory of the application's own, which reports nothing about itself."""

    def __call__(self, ctx: Any, spec: Any) -> Any:
        raise AssertionError("not called")


class _ReportingVerifier:
    """Registered as the class itself, its ``crypto_evidence`` is unbound, so the freeze never
    polls it: it reports nothing, and the module must not count on it."""

    def __init__(self, ctx: Any, spec: Any) -> None:
        raise AssertionError("not called")

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        raise AssertionError("not called")


_MINE = (
    CryptoEvidence(
        component="authn.api_key.mine",
        purpose=BEARER,
        implementation="Mine",
        limitations=frozenset({"unobservable"}),
    ),
)


class _StaticReporter(_AppVerifier):
    @staticmethod
    def crypto_evidence() -> tuple[CryptoEvidence, ...]:
        return _MINE


class _ClassReporter(_AppVerifier):
    @classmethod
    def crypto_evidence(cls) -> tuple[CryptoEvidence, ...]:
        return _MINE


class _FieldReporter(_AppVerifier):
    def __init__(self) -> None:
        self.crypto_evidence = lambda: _MINE


class _Proxy(_AppVerifier):
    """Forwards every attribute to the factory it wraps, its ``crypto_evidence`` included,
    which stays bound to that factory."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _Settings(BaseModel):
    env: str | None = None


# ....................... #


def test_the_default_kernel_reports_every_secret_it_holds() -> None:
    records = _evidence(_module())

    assert [(r.component, r.purpose) for r in records] == [
        ("authn.refresh_token", BEARER),
        ("authn.invite_token", BEARER),
        ("authn.reset_token", BEARER),
        ("authn.challenge_token", BEARER),
        ("authn.api_key", BEARER),
        ("authn.refresh_token", MAC),
        ("authn.invite_token", MAC),
        ("authn.reset_token", MAC),
        ("authn.challenge_token", MAC),
        ("authn.api_key", MAC),
        ("authn.recovery_codes", MAC),
        ("authn.access_token.issue", MAC),
        ("authn.password", PASSWORD),
    ]

    for record in records:
        assert record.level is EvidenceLevel.CONFIGURED
        assert record.limitations == frozenset()
        assert not record.synthetic
        assert record.configured_suite is None

    by_key = _by_key(records)

    for name, implementation in (
        ("refresh_token", "RefreshTokenService"),
        ("invite_token", "InviteTokenService"),
        ("reset_token", "ResetTokenService"),
        ("challenge_token", "ChallengeTokenService"),
        ("api_key", "ApiKeyService"),
    ):
        bearer = by_key[(f"authn.{name}", BEARER)]
        pepper = by_key[(f"authn.{name}", MAC)]

        assert bearer.implementation == pepper.implementation == implementation
        assert bearer.parameters == {"length": 32}
        assert bearer.observed_properties == KEY_256
        assert pepper.parameters == {
            "algorithm": "hmac-sha256",
            "active_pepper": "unnamed",
            "previous_peppers": 0,
            "shared_with": "none",
        }
        assert pepper.observed_properties == KEY_256

    assert by_key[("authn.recovery_codes", MAC)].implementation == "RecoveryCodeService"

    issuer = by_key[("authn.access_token.issue", MAC)]

    assert issuer.implementation == "Hs256Signer"
    assert issuer.parameters == {"algorithm": "jws/hs256", "kid": "unset", "shared_with": "none"}
    assert issuer.observed_properties == KEY_256

    password = by_key[("authn.password", PASSWORD)]

    assert password.implementation == "PasswordService"
    assert password.parameters == {
        "algorithm": "argon2id",
        "time_cost": 2,
        "memory_cost": 102_400,
        "parallelism": 8,
    }
    assert password.observed_properties == frozenset({CryptoProperty.MEMORY_HARD})


@pytest.mark.parametrize(
    ("length", "expected"),
    [
        (16, ("unknown", "no_suite")),
        (31, ("unknown", "no_suite")),
        (32, ("pass", "satisfied")),
        (48, ("pass", "satisfied")),
    ],
)
def test_a_length_under_32_bytes_never_passes_a_256_bit_requirement(
    length: int, expected: tuple[str, str]
) -> None:
    kernel = _kernel(
        refresh_token=RefreshTokenConfig(length=length),
        invite_token=InviteTokenConfig(length=length),
        reset_token=ResetTokenConfig(length=length),
        api_key=ApiKeyConfig(length=length),
    )

    assert _findings(_evidence(_module(kernel)), _FLOOR) == {
        "authn.refresh_token": expected,
        "authn.invite_token": expected,
        "authn.reset_token": expected,
        "authn.api_key": expected,
        # Takes no kernel setting: minted at 32 bytes.
        "authn.challenge_token": ("pass", "satisfied"),
    }


def test_the_reported_length_is_the_random_bytes_each_token_carries() -> None:
    # A length per kind, so a record reporting another kind's length fails too.
    kernel = _kernel(
        refresh_token=RefreshTokenConfig(length=48),
        invite_token=InviteTokenConfig(length=40),
        reset_token=ResetTokenConfig(length=36),
        api_key=ApiKeyConfig(length=44, prefix="sk"),
    )
    shared = build_authn_shared_services(kernel)

    assert shared.refresh_svc is not None
    assert shared.invite_svc is not None
    assert shared.reset_svc is not None
    assert shared.challenge_svc is not None
    assert shared.api_key_svc is not None

    prefixed = shared.api_key_svc.generate_key()

    assert isinstance(prefixed, tuple)

    minted = {
        "authn.refresh_token": shared.refresh_svc.generate_token(),
        "authn.invite_token": shared.invite_svc.generate_token(),
        "authn.reset_token": shared.reset_svc.generate_token(),
        "authn.challenge_token": shared.challenge_svc.generate_token(),
        "authn.api_key": prefixed[1],
    }
    reported = {
        r.component: r.parameters["length"]
        for r in _evidence(_module(kernel))
        if r.purpose is BEARER
    }

    assert reported == {
        name: len(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
        for name, token in minted.items()
    }
    assert reported == {
        "authn.refresh_token": 48,
        "authn.invite_token": 40,
        "authn.reset_token": 36,
        "authn.challenge_token": 32,
        "authn.api_key": 44,
    }


def test_recovery_codes_report_their_pepper_and_no_bearer_secret() -> None:
    records = _evidence(_module())

    assert [r.purpose for r in records if r.component == "authn.recovery_codes"] == [MAC]


def test_a_named_ring_reports_its_shape_and_no_id() -> None:
    kernel = _kernel(
        refresh_token_pepper=PepperRing(
            active=Pepper(secret=_secret("refresh-2"), id="refresh-zeta"),
            previous=(Pepper(secret=REFRESH), Pepper(secret=_secret("r1"), id="refresh-omega")),
        ),
        invite_token_pepper=PepperRing(active=Pepper(secret=INVITE, id="invite-kappa")),
    )
    records = _evidence(_module(kernel))
    by_key = _by_key(records)

    assert by_key[("authn.refresh_token", MAC)].parameters == {
        "algorithm": "hmac-sha256",
        "active_pepper": "named",
        "previous_peppers": 2,
        "shared_with": "none",
    }
    assert by_key[("authn.invite_token", MAC)].parameters["active_pepper"] == "named"
    assert by_key[("authn.invite_token", MAC)].parameters["previous_peppers"] == 0

    text = repr(records) + str(records)

    for pepper_id in ("refresh-zeta", "refresh-omega", "invite-kappa"):
        assert pepper_id not in text


def test_a_secret_shared_across_purposes_names_the_components_and_no_value() -> None:
    kernel = _kernel(
        invite_token_pepper=REFRESH,
        access_token_secret=CHALLENGE,
        access_token_verifiers=(Hs256Signer(secret=API_KEY, kid="old"),),
    )
    records = _evidence(_module(kernel))
    shared = {
        r.component: r.parameters["shared_with"] for r in records if "shared_with" in r.parameters
    }

    assert shared == {
        "authn.refresh_token": "authn.invite_token",
        "authn.invite_token": "authn.refresh_token",
        "authn.reset_token": "none",
        "authn.challenge_token": "authn.access_token.issue",
        "authn.api_key": "authn.access_token.verify",
        "authn.recovery_codes": "none",
        "authn.access_token.issue": "authn.challenge_token",
        "authn.access_token.verify": "authn.api_key",
    }

    text = repr(records) + str(records)

    for secret in (REFRESH, CHALLENGE, API_KEY):
        assert secret.hex() not in text
        assert repr(secret) not in text


def test_the_handle_key_and_a_ring_s_own_peppers_are_not_shared_secrets() -> None:
    # Naming the challenge secret in use, keeping its handle key, and an HS256 rotation that
    # keeps the issuing secret under a second kid: none of them shares across purposes.
    kernel = _kernel(
        challenge_token_pepper=PepperRing(
            active=Pepper(secret=CHALLENGE, id="c1"), previous=(Pepper(secret=CHALLENGE),)
        ),
        webauthn_handle_key=CHALLENGE,
        access_token_secret=None,
        access_token_signer=Hs256Signer(secret=ACCESS, kid="h2"),
        access_token_verifiers=(Hs256Signer(secret=ACCESS),),
    )

    assert {
        r.parameters["shared_with"]
        for r in _evidence(_module(kernel))
        if "shared_with" in r.parameters
    } == {"none"}


def test_the_hs256_issuer_reports_its_kid_and_an_asymmetric_one_no_mac() -> None:
    named = _kernel(
        access_token_secret=None, access_token_signer=Hs256Signer(secret=ACCESS, kid="h2")
    )
    asymmetric = _kernel(access_token_secret=None, access_token_signer=_Signer("RS256"))

    issuer = _by_key(_evidence(_module(named)))[("authn.access_token.issue", MAC)]

    assert issuer.parameters == {"algorithm": "jws/hs256", "kid": "set", "shared_with": "none"}
    assert [
        r.purpose
        for r in _evidence(_module(asymmetric))
        if r.component == "authn.access_token.issue"
    ] == [CryptoPurpose.SIGNATURE]


def test_an_hmac_signer_that_hides_its_key_reads_unknown() -> None:
    kernel = _kernel(access_token_secret=None, access_token_signer=_Signer("HS512", kid=None))
    records = _evidence(_module(kernel))
    issuer = _by_key(records)[("authn.access_token.issue", MAC)]

    assert issuer.implementation == "_Signer"
    assert issuer.parameters == {"algorithm": "jws/hs512", "kid": "unset"}
    assert issuer.limitations == frozenset({"unobservable"})
    assert issuer.observed_properties == frozenset()

    for requirement in (
        CryptoRequirement(id="mac", purpose=MAC),
        CryptoRequirement(id="mac", purpose=MAC, required_properties=KEY_256),
    ):
        assert _findings(records, requirement)["authn.access_token.issue"][0] == "unknown"


def test_each_hmac_verifier_reports_and_one_that_hides_its_key_reads_unknown() -> None:
    kernel = _kernel(
        access_token_secret=None,
        access_token_signer=Hs256Signer(secret=ACCESS, kid="new"),
        access_token_verifiers=(
            Hs256Signer(secret=REFRESH, kid="old"),
            # A one-byte key, say: the kernel cannot tell.
            _Signer("HS256", kid="app"),
            _Signer("RS256", kid="rsa"),
        ),
    )
    records = _evidence(_module(kernel))
    verify = [r for r in records if r.component == "authn.access_token.verify" and r.purpose is MAC]

    assert [
        (r.purpose, r.implementation, r.parameters, r.limitations, r.observed_properties)
        for r in verify
    ] == [
        (
            MAC,
            "Hs256Signer",
            {"algorithm": "jws/hs256", "kid": "set", "shared_with": "authn.refresh_token"},
            frozenset(),
            KEY_256,
        ),
        (
            MAC,
            "_Signer",
            {"algorithm": "jws/hs256", "kid": "set"},
            frozenset({"unobservable"}),
            frozenset(),
        ),
    ]
    assert _by_key(records)[("authn.access_token.issue", MAC)].parameters["shared_with"] == "none"

    assessment = assess(
        CryptoPolicy(
            name="app/1",
            requirements=(CryptoRequirement(id="mac", purpose=MAC, required_properties=KEY_256),),
        ),
        records,
        now=datetime.now(UTC),
    )

    assert not assessment.satisfied
    assert {
        f.status for f in assessment.findings if f.component == "authn.access_token.verify"
    } == {"pass", "unknown"}


def test_an_overriding_verifier_reads_unknown_never_pass() -> None:
    local = ConfigurableLocalApiKeyVerifier(
        config=LocalIdentityConfig.from_mapping(
            {"api_keys": {"k" * 32: {"principal_id": "550e8400-e29b-41d4-a716-446655440000"}}}
        )
    )
    module = AuthnDepsModule(
        kernel=_kernel(),
        authn={
            "main": frozenset({"token", "api_key", "password"}),
            "partner": frozenset({"api_key"}),
            "demo": frozenset({"api_key"}),
            "beta": frozenset({"api_key"}),
        },
        # Out of order: the records come sorted by route.
        api_key_verifiers={"partner": _AppVerifier(), "demo": local, "beta": _ReportingVerifier},
        password_verifiers={"main": _AppVerifier()},
        eligibility=_gate,
    )
    records = _evidence(module)
    presence = [r for r in records if ":" in r.component]

    # The local factory reports itself when it is polled, so it gets no presence record.
    assert [(r.component, r.purpose) for r in presence] == [
        ("authn.api_key:beta", BEARER),
        ("authn.api_key:partner", BEARER),
        ("authn.password:main", PASSWORD),
    ]
    assert [r.implementation for r in presence[1:]] == ["_AppVerifier", "_AppVerifier"]

    for record in presence:
        assert record.limitations == frozenset({"unobservable"})
        assert record.observed_properties == frozenset()

    findings = _findings(
        records,
        _FLOOR,
        CryptoRequirement(
            id="password_hash",
            purpose=PASSWORD,
            required_properties=frozenset({CryptoProperty.MEMORY_HARD}),
        ),
    )

    assert findings["authn.api_key:partner"][0] == "unknown"
    assert findings["authn.password:main"][0] == "unknown"
    assert findings["authn.api_key"] == findings["authn.password"] == ("pass", "satisfied")


def test_a_token_verifier_override_reads_unknown_never_pass() -> None:
    module = AuthnDepsModule(
        kernel=_kernel(),
        authn={"main": frozenset({"token"}), "partner": frozenset({"token"})},
        token_verifiers={"partner": _AppVerifier()},
        # An override of token verification needs its own resolver; any factory does here.
        resolvers={"partner": _AppVerifier()},
        eligibility=_gate,
    )
    records = _evidence(module)

    assert [
        (r.component, r.purpose, r.implementation, r.limitations, r.observed_properties)
        for r in records
        if ":" in r.component
    ] == [
        (
            "authn.access_token.verify:partner",
            MAC,
            "_AppVerifier",
            frozenset({"unobservable"}),
            frozenset(),
        )
    ]

    findings = _findings(
        records, CryptoRequirement(id="mac", purpose=MAC, required_properties=KEY_256)
    )

    assert findings["authn.access_token.verify:partner"][0] == "unknown"
    assert findings["authn.access_token.issue"] == ("pass", "satisfied")


@pytest.mark.parametrize(
    "factory",
    [
        _StaticReporter(),
        _ClassReporter(),
        _FieldReporter(),
        _Proxy(
            ConfigurableLocalApiKeyVerifier(
                config=LocalIdentityConfig.from_mapping(
                    {"api_keys": {"k" * 32: {"principal_id": str(UUID(int=7))}}}
                )
            )
        ),
    ],
    ids=["staticmethod", "classmethod", "field", "proxy"],
)
def test_an_override_the_freeze_does_not_poll_gets_a_presence_record(factory: Any) -> None:
    module = AuthnDepsModule(
        kernel=_kernel(),
        authn={"main": frozenset({"api_key"}), "partner": frozenset({"api_key"})},
        api_key_verifiers={"partner": factory},
        eligibility=_gate,
    )
    frozen = DepsRegistry.from_modules(module).freeze()

    assert frozen.crypto_assessment is not None

    records = frozen.crypto_assessment.evidence

    # Its crypto_evidence is not a method bound to it, so the freeze never asks it.
    assert "authn.api_key.mine" not in {r.component for r in records}
    assert "authn.api_key.local" not in {r.component for r in records}
    assert _findings(records, _FLOOR)["authn.api_key:partner"] == ("unknown", "no_suite")


def test_the_local_preset_s_keys_read_unknown() -> None:
    config = LocalIdentityConfig.from_mapping(
        {"api_keys": {"k" * 32: {"principal_id": str(UUID(int=7))}}}
    )
    as_deps = DepsRegistry.from_deps(local_identity_deps(config)).freeze()
    as_module = DepsRegistry.from_modules(
        AuthnDepsModule(
            kernel=AuthnKernelConfig(),
            authn={"main": frozenset({"api_key"})},
            api_key_verifiers={"main": ConfigurableLocalApiKeyVerifier(config=config)},
            eligibility=_gate,
        )
    ).freeze()

    for frozen in (as_deps, as_module):
        assert frozen.crypto_assessment is not None

        records = tuple(
            r for r in frozen.crypto_assessment.evidence if r.component.startswith("authn.")
        )

        assert [(r.component, r.purpose, r.limitations) for r in records] == [
            ("authn.api_key.local", BEARER, frozenset({"unobservable"}))
        ]
        assert _findings(records, _FLOOR) == {"authn.api_key.local": ("unknown", "no_suite")}


@pytest.mark.parametrize(
    "shape",
    ["modules", "deps", "modules_then_deps", "deps_then_modules"],
)
def test_a_requirement_reads_the_same_however_the_module_is_wired(shape: str) -> None:
    main = AuthnDepsModule(
        kernel=AuthnKernelConfig(api_key_pepper=API_KEY),
        authn={"main": frozenset({"api_key"})},
        eligibility=_gate,
    )
    # Its key verifier is the application's, which reports nothing.
    partner = AuthnDepsModule(
        kernel=AuthnKernelConfig(),
        authn={"partner": frozenset({"api_key"})},
        api_key_verifiers={"partner": _AppVerifier()},
        eligibility=_gate,
    )
    registry = {
        "modules": lambda: DepsRegistry.from_modules(main, partner),
        "deps": lambda: DepsRegistry.from_deps(main(), partner()),
        "modules_then_deps": lambda: DepsRegistry.from_modules(main).with_deps(partner()),
        "deps_then_modules": lambda: DepsRegistry.from_deps(main()).with_modules(partner),
    }[shape]()
    frozen = registry.freeze()

    assert frozen.crypto_assessment is not None

    records = frozen.crypto_assessment.evidence

    # Each record once: the module reports nothing beside the Deps it builds.
    assert sorted((r.component, r.purpose) for r in records) == [
        ("authn.api_key", BEARER),
        ("authn.api_key", MAC),
        ("authn.api_key:partner", BEARER),
    ]
    assert _findings(records, _FLOOR) == {
        "authn.api_key": ("pass", "satisfied"),
        "authn.api_key:partner": ("unknown", "no_suite"),
    }


def _hardened(**fields: Any) -> AuthnKernelConfig:
    """Named peppers, one secret per purpose, and an HS256 issuer with a kid."""

    def ring(label: str) -> PepperRing:
        return PepperRing(active=Pepper(secret=_secret(label), id=label))

    hardened: dict[str, Any] = {
        "refresh_token_pepper": ring("refresh"),
        "invite_token_pepper": ring("invite"),
        "reset_token_pepper": ring("reset"),
        "api_key_pepper": ring("api"),
        "challenge_token_pepper": ring("challenge"),
        "recovery_code_pepper": ring("recovery"),
        "access_token_secret": None,
        "access_token_signer": Hs256Signer(secret=ACCESS, kid="a1"),
    }

    return _kernel(**(hardened | fields))


def _strict_secrets(
    kernel: AuthnKernelConfig, policy: CryptoPolicy = PQ_STANDARD
) -> dict[str, set[tuple[str, str]]]:
    """A strict preset's findings on the module's purposes, by status and reason."""

    assessment = assess(policy, _evidence(_module(kernel)), now=datetime.now(UTC))
    findings: dict[str, set[tuple[str, str]]] = {}

    for f in assessment.findings:
        if f.requirement in ("mac", "bearer_secret", "password_hash"):
            findings.setdefault(f"{f.status}: {f.reason}", set()).add(
                (f.requirement, f.component or "")
            )

    return findings


def test_the_strict_presets_pass_named_single_purpose_secrets() -> None:
    assert set(_strict_secrets(_hardened())) == {"pass: satisfied"}


@pytest.mark.parametrize(
    ("fields", "failing"),
    [
        ({"reset_token_pepper": RESET}, {"authn.reset_token"}),
        # Naming a pepper on a fleet: the named one waits in previous.
        (
            {
                "reset_token_pepper": PepperRing(
                    active=Pepper(secret=RESET), previous=(Pepper(secret=RESET, id="reset"),)
                )
            },
            {"authn.reset_token"},
        ),
        (
            {"invite_token_pepper": PepperRing(active=Pepper(secret=REFRESH, id="invite"))},
            {"authn.refresh_token", "authn.invite_token"},
        ),
        ({"access_token_signer": Hs256Signer(secret=ACCESS)}, {"authn.access_token.issue"}),
        # The old secret kept kid-less for an HS256 rotation's overlap fails too.
        (
            {"access_token_verifiers": (Hs256Signer(secret=_secret("access-0")),)},
            {"authn.access_token.verify"},
        ),
    ],
    ids=["unnamed_pepper", "staged_ring", "shared_secret", "no_kid", "kidless_verifier"],
)
def test_the_strict_presets_fail_each_fact_reported_as_a_parameter(
    fields: dict[str, Any], failing: set[str]
) -> None:
    # The preset names the reporter's parameters as text, so this binds the two together.
    findings = _strict_secrets(_hardened(**fields))

    assert set(findings) == {"pass: satisfied", "fail: parameter_mismatch"}
    assert findings["fail: parameter_mismatch"] == {("mac", c) for c in failing}


@pytest.mark.parametrize("length", [16, 31])
@pytest.mark.parametrize("policy", [PQ_STANDARD, PQ_HIGH, PQ_DIVERSE], ids=lambda p: p.name)
def test_each_strict_preset_holds_a_short_token_at_unknown(
    policy: CryptoPolicy, length: int
) -> None:
    kernel = _hardened(
        refresh_token=RefreshTokenConfig(length=length),
        invite_token=InviteTokenConfig(length=length),
        reset_token=ResetTokenConfig(length=length),
        api_key=ApiKeyConfig(length=length),
    )
    findings = _strict_secrets(kernel, policy)

    # The challenge token takes no length and recovery codes report no bearer secret.
    assert set(findings) == {"pass: satisfied", "unknown: no_suite"}
    assert findings["unknown: no_suite"] == {
        ("bearer_secret", f"authn.{kind}")
        for kind in ("refresh_token", "invite_token", "reset_token", "api_key")
    }


def test_an_enforcing_strict_preset_refuses_each_fact_naming_no_value(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    freeze_log = MagicMock()
    monkeypatch.setattr(registry_module, "_logger", freeze_log)

    crypto = CryptoDepsModule(
        kms=LocalKeyManagement(keys={"k1": _secret("master")}),
        directory=StaticKeyDirectory(KeyRef(key_id="k1")),
        required_crypto=PQ_STANDARD,
    )
    # What the keyring alone leaves to exempt, so only the module's findings remain.
    posture = ProductionPosture(
        settings=_Settings(env="production"),
        environment="env",
        exempt=tuple(
            Exempt(target=target, reason="not the authn module's")
            for target in (
                "crypto:aead_storage.plaintext:plaintext:*",
                "crypto:commitment",
                "crypto:deterministic",
                "crypto:signature",
                "crypto:transport.kex",
            )
        ),
    )

    build_runtime((_module(_hardened()), crypto), posture=posture)

    # A 16-byte refresh token, one secret in the refresh and invite peppers, an unnamed reset
    # pepper and a kid-less issuer.
    kernel = _hardened(
        refresh_token=RefreshTokenConfig(length=16),
        refresh_token_pepper=PepperRing(active=Pepper(secret=REFRESH, id="zq-refresh")),
        invite_token_pepper=PepperRing(active=Pepper(secret=REFRESH, id="zq-invite")),
        reset_token_pepper=RESET,
        access_token_signer=Hs256Signer(secret=ACCESS),
    )

    with pytest.raises(CoreException) as caught:
        build_runtime((_module(kernel), crypto), posture=posture)

    refused = {
        line.removeprefix("  - ")
        for line in caught.value.summary.splitlines()
        if line.startswith("  - ")
    }

    assert refused == {
        f"crypto:{target} under crypto policy pq-standard/1"
        for target in (
            "bearer_secret:authn.refresh_token: unknown: no_suite",
            "mac:authn.refresh_token: fail: parameter_mismatch",
            "mac:authn.invite_token: fail: parameter_mismatch",
            "mac:authn.reset_token: fail: parameter_mismatch",
            "mac:authn.access_token.issue: fail: parameter_mismatch",
        )
    }

    captured = capsys.readouterr()
    texts = (
        caught.value.summary,
        repr(caught.value.details),
        repr(freeze_log.mock_calls),
        captured.out,
        captured.err,
    )
    values = ["zq-refresh", "zq-invite"]

    for secret in (REFRESH, RESET, ACCESS):
        values += [secret.hex(), repr(secret), base64.urlsafe_b64encode(secret).decode()]

    for value in values:
        for text in texts:
            assert value not in text


def test_a_module_with_no_route_reports_nothing() -> None:
    assert _evidence(AuthnDepsModule(kernel=_kernel())) == ()
    assert _evidence(AuthnDepsModule()) == ()


@pytest.mark.parametrize("policy", [None, COMPATIBLE], ids=["no_policy", "compatible"])
def test_the_freeze_keeps_the_records_and_the_runtime_refuses_shared_secrets_by_default(
    policy: CryptoPolicy | None,
) -> None:
    # A 16-byte refresh token and API key, one secret in two peppers, unnamed peppers and a
    # kid-less HS256 issuer: the freeze records them all, and the runtime refuses only the
    # shared secret by default; the rest wait for a policy that asks.
    module = _module(
        _kernel(
            refresh_token=RefreshTokenConfig(length=16),
            api_key=ApiKeyConfig(length=16),
            invite_token_pepper=REFRESH,
        )
    )
    crypto = CryptoDepsModule(
        kms=LocalKeyManagement(keys={"k1": _secret("master")}),
        directory=StaticKeyDirectory(KeyRef(key_id="k1")),
        required_crypto=policy,
    )
    frozen = DepsRegistry.from_modules(module, crypto).freeze()

    assert frozen.crypto_assessment is not None
    assert frozen.posture_findings == ()
    assert [
        (r.component, r.purpose, r.parameters)
        for r in frozen.crypto_assessment.evidence
        if r.component.startswith("authn.")
    ] == [(r.component, r.purpose, r.parameters) for r in _evidence(module)]
    assert not [
        f for f in frozen.crypto_assessment.findings if (f.component or "").startswith("authn.")
    ]

    with pytest.raises(CoreException) as refused:
        build_runtime(
            (module, crypto),
            posture=ProductionPosture(settings=_Settings(env="production"), environment="env"),
        )

    assert refused.value.code == "core.crypto.shared_secret_reused"


# ....................... #

SIGNATURE = CryptoPurpose.SIGNATURE
_ML_DSA = MlDsaSigner(signing_key=MlDsaSigningKey.from_seed("ml-dsa-65", bytes(32)), kid="m1")


def _es256(kid: str | None = "e1") -> LocalAsymmetricSigner:
    return LocalAsymmetricSigner(
        private_key=ec.generate_private_key(ec.SECP256R1()), algorithm="ES256", kid=kid
    )


def _crypto(policy: CryptoPolicy) -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=LocalKeyManagement(keys={"k1": _secret("master")}),
        directory=StaticKeyDirectory(KeyRef(key_id="k1")),
        required_crypto=policy,
    )


def _suites(issue: str, *verify: str) -> CryptoPolicy:
    return CryptoPolicy(
        name="app/1",
        suites={
            "issue": frozenset({SuiteId(issue)}),
            "verify": frozenset({SuiteId(issue), *map(SuiteId, verify)}),
        },
    )


def _refusal(
    module: AuthnDepsModule, policy: CryptoPolicy, *, built: bool = False
) -> CoreException:
    registry = (
        DepsRegistry.from_modules(_crypto(policy)).with_deps(module())
        if built
        else DepsRegistry.from_modules(module, _crypto(policy))
    )

    with pytest.raises(CoreException) as caught:
        registry.freeze()

    return caught.value


def test_asymmetric_signers_report_their_suite_kid_and_custody() -> None:
    kernel = _kernel(
        access_token_secret=None,
        access_token_signer=_ML_DSA,
        access_token_verifiers=(_es256(kid=None), _Signer("PS256")),
    )
    records = [r for r in _evidence(_module(kernel)) if r.purpose is SIGNATURE]

    assert [
        (r.component, r.implementation, r.configured_suite, r.custody, r.parameters)
        for r in records
    ] == [
        (
            "authn.access_token.issue",
            "MlDsaSigner",
            "jws/ml-dsa-65",
            KeyCustody.SOFTWARE,
            {"algorithm": "jws/ml-dsa-65", "kid": "set"},
        ),
        (
            "authn.access_token.verify",
            "LocalAsymmetricSigner",
            "jws/es256",
            KeyCustody.SOFTWARE,
            {"algorithm": "jws/es256", "kid": "unset"},
        ),
        # A signer of the application's own: its custody and an uncatalogued suite unknown.
        (
            "authn.access_token.verify",
            "_Signer",
            None,
            None,
            {"algorithm": "jws/ps256", "kid": "set"},
        ),
    ]
    assert all(r.level is EvidenceLevel.CONFIGURED and not r.limitations for r in records)


@pytest.mark.parametrize(
    ("signer", "status"),
    [(_ML_DSA, ("pass", "satisfied")), (_es256(), ("fail", "property_missing"))],
    ids=["ml-dsa", "es256"],
)
def test_only_ml_dsa_meets_the_strict_preset_s_signature_requirement(
    signer: Any, status: tuple[str, str]
) -> None:
    (signature,) = [r for r in PQ_STANDARD.requirements if r.id == "signature"]
    kernel = _kernel(access_token_secret=None, access_token_signer=signer)

    assert _findings(_evidence(_module(kernel)), signature)["authn.access_token.issue"] == status


def test_a_classical_suite_reads_legacy_where_the_requirement_names_it() -> None:
    kernel = _kernel(
        access_token_secret=None, access_token_signer=_ML_DSA, access_token_verifiers=(_es256(),)
    )
    requirement = CryptoRequirement(
        id="signature",
        purpose=SIGNATURE,
        permitted_suites=frozenset({SuiteId("jws/ml-dsa-65")}),
        legacy_suites=frozenset({SuiteId("jws/es256")}),
        legacy_allowed_until=datetime(2099, 1, 1, tzinfo=UTC),
        owner="identity",
    )
    findings = _findings(_evidence(_module(kernel)), requirement)

    assert findings["authn.access_token.issue"] == ("pass", "satisfied")
    assert findings["authn.access_token.verify"] == ("pass", "legacy_until")


@pytest.mark.parametrize("built", [False, True], ids=["module", "built_deps"])
@pytest.mark.parametrize("mode", ["enforce", "report"])
def test_a_policy_that_does_not_permit_the_issuing_suite_refuses_wiring(
    mode: str, built: bool
) -> None:
    policy = CryptoPolicy(
        name="app/1",
        mode=mode,  # type: ignore[arg-type]
        suites={"issue": frozenset({SuiteId("jws/ml-dsa-65")})},
    )
    refused = _refusal(_module(), policy, built=built)

    assert refused.code == "core.crypto.policy_denied"
    assert "jws/hs256 for issue, which authn.access_token.issue uses" in refused.summary


def test_a_verifier_outside_the_verify_set_refuses_wiring_until_the_policy_permits_it() -> None:
    kernel = _kernel(
        access_token_secret=None, access_token_signer=_ML_DSA, access_token_verifiers=(_es256(),)
    )
    refused = _refusal(_module(kernel), _suites("jws/ml-dsa-65"))

    assert refused.code == "core.crypto.policy_denied"
    assert "jws/es256 for verify, which authn.access_token.verify uses" in refused.summary

    DepsRegistry.from_modules(
        _module(kernel), _crypto(_suites("jws/ml-dsa-65", "jws/es256"))
    ).freeze()


def test_the_issuing_suite_must_also_be_in_the_verify_set() -> None:
    # The service verifies the tokens it issues with the issuing signer.
    policy = CryptoPolicy(
        name="app/1",
        suites={"issue": frozenset({SuiteId("jws/hs256")}), "verify": frozenset()},
    )
    refused = _refusal(_module(), policy)

    assert "jws/hs256 for verify, which authn.access_token.issue uses" in refused.summary


def test_the_passkey_suite_table_is_the_set_fido2_verifies() -> None:
    cose = pytest.importorskip("fido2.cose")

    assert set(_COSE_SUITES) == set(cose.CoseKey.supported_algorithms())
    assert all(SuiteId(suite) in SUITE_CATALOGUE for suite in _COSE_SUITES.values())


def test_an_uncatalogued_suite_is_refused_under_any_policy_and_never_named() -> None:
    kernel = _kernel(access_token_secret=None, access_token_signer=_Signer("PS256"))
    refused = _refusal(_module(kernel), COMPATIBLE)

    assert refused.code == "core.crypto.policy_denied"
    assert "a suite outside the catalogue for issue" in refused.summary
    assert "ps256" not in refused.summary.lower()

    # Without a policy, nothing refuses it.
    DepsRegistry.from_modules(_module(kernel)).freeze()


def test_passkeys_report_each_relying_party_s_algorithms() -> None:
    config = WebAuthnConfig(
        rp_id="example.com",
        rp_name="Example",
        origins={"https://app.example.com"},
        algorithms=(-49, -7, -257),
        extra_relying_parties=(
            WebAuthnRelyingParty(rp_id="example.org", origins={"https://app.example.org"}),
        ),
    )
    passkeys = AuthnDepsModule(
        kernel=_kernel(),
        authn={"main": frozenset({"token", "webauthn"})},
        eligibility=_gate,
        webauthn_config=config,
    )
    stub: dict[str, Any] = dict.fromkeys(
        ("authn_challenges", "authn_webauthn_credentials"), lambda ctx, spec: None
    )
    documents = Deps.routed({DocumentQueryDepKey: stub, DocumentCommandDepKey: stub})
    records = [
        r for r in _evidence(passkeys, documents) if r.component.startswith("authn.webauthn.")
    ]

    assert [(r.component, r.configured_suite, r.parameters) for r in records] == [
        ("authn.webauthn.example.com", "cose/ml-dsa-65", {"cose_alg": -49}),
        ("authn.webauthn.example.com", "cose/es256", {"cose_alg": -7}),
        ("authn.webauthn.example.com", "cose/rs256", {"cose_alg": -257}),
        ("authn.webauthn.example.org", "cose/ml-dsa-65", {"cose_alg": -49}),
        ("authn.webauthn.example.org", "cose/es256", {"cose_alg": -7}),
        ("authn.webauthn.example.org", "cose/rs256", {"cose_alg": -257}),
    ]
    assert all(r.purpose is SIGNATURE and r.custody is None for r in records)

    # A module with no passkey route reports none, even with the configuration set.
    assert not [
        r
        for r in _evidence(_module(webauthn_config=config))
        if r.component.startswith("authn.webauthn.")
    ]


def test_passkey_records_carry_not_enforced_and_never_pass() -> None:
    # A passkey registered under -7 still logs in after -7 leaves the configuration; the
    # records report only new passkeys' configured algorithms, so they can never pass.
    config = WebAuthnConfig(
        rp_id="example.com",
        rp_name="Example",
        origins={"https://app.example.com"},
        algorithms=(-8,),
    )
    passkeys = AuthnDepsModule(
        kernel=_kernel(),
        authn={"main": frozenset({"token", "webauthn"})},
        eligibility=_gate,
        webauthn_config=config,
    )
    stub: dict[str, Any] = dict.fromkeys(
        ("authn_challenges", "authn_webauthn_credentials"), lambda ctx, spec: None
    )
    documents = Deps.routed({DocumentQueryDepKey: stub, DocumentCommandDepKey: stub})
    records = [
        r for r in _evidence(passkeys, documents) if r.component.startswith("authn.webauthn.")
    ]

    assert [r.limitations for r in records] == [frozenset({"not_enforced"})]
    requirement = CryptoRequirement(
        id="passkey_signature",
        purpose=SIGNATURE,
        permitted_suites=frozenset({SuiteId("cose/eddsa")}),
    )
    findings = _findings(tuple(records), requirement)
    assert list(findings) == ["authn.webauthn.example.com"]
    status, reason = findings["authn.webauthn.example.com"]
    assert status == "unknown"
    assert reason == "not_enforced"
