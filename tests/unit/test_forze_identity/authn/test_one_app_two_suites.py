"""One app, two suites: an authn module per audience, merged in one registry.

Machine clients log in on one route and get ML-DSA access tokens; browsers log in on another and
get a classical token a cookie can carry. Each route is an ``AuthnDepsModule`` of its own, with
its own signer, and the two merge in one ``DepsRegistry`` beside the documents they share. The
one thing two modules cannot both set is ``source_limit``: it registers the application's own
``SourceLimitDepKey``, of which a registry holds one.
"""

from __future__ import annotations

import base64
import json
from ipaddress import ip_address
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnSpec,
    PasswordCredentials,
    SourceLimitDepKey,
)
from forze.application.contracts.authz import PrincipalRegistryDepKey
from forze.application.contracts.counter import CounterDepKey
from forze.application.contracts.crypto import KeyringDepKey
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution import Deps, DepsRegistry, ExecutionContext
from forze.application.execution.operations import run_operation
from forze.application.integrations.authn import (
    ConfigurableSourceLimit,
    LockoutConfig,
    SourceLimitConfig,
)
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.exceptions import CoreException
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    ConfigurableLoggingAuthnEventSink,
)
from forze_identity.authn.application.specs import (
    api_key_account_spec,
    challenge_spec,
    password_account_spec,
    password_reset_spec,
    recovery_code_set_spec,
    session_spec,
    totp_credential_spec,
    webauthn_credential_spec,
)
from forze_identity.authn.services import (
    LocalAsymmetricSigner,
    MlDsaSigner,
    PasswordConfig,
    SignerPort,
    TotpConfig,
    WebAuthnConfig,
    jwks_document,
)
from forze_identity.authz.application.specs import policy_principal_spec
from forze_identity.authz.domain.models.policy_principal import CreatePolicyPrincipalCmd
from forze_identity.authz.execution.deps.deps import ConfigurablePrincipalRegistry
from forze_kits.aggregates.authn import AuthnKernelOp, AuthnLoginRequestDTO, build_authn_registry
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.execution.factories import (
    ConfigurableMockCounter,
    ConfigurableMockDocument,
    mock_journal_txmanager,
)
from tests.support.second_factor_conformance import keyring

pytest.importorskip("jwt")
pytest.importorskip("argon2")

pytestmark = pytest.mark.unit

# ----------------------- #

MACHINE = AuthnSpec(name="machine", enabled_methods=frozenset({"token", "password"}))
BROWSER = AuthnSpec(name="browser", enabled_methods=frozenset({"token", "password"}))

ML_DSA = MlDsaSigner(signing_key=MlDsaSigningKey.from_seed("ml-dsa-65", bytes(32)), kid="m1")
ES256 = LocalAsymmetricSigner(
    private_key=ec.generate_private_key(ec.SECP256R1()), algorithm="ES256", kid="e1"
)

_SPECS = (
    session_spec,
    policy_principal_spec,
    api_key_account_spec,
    password_account_spec,
    password_reset_spec,
    challenge_spec,
    totp_credential_spec,
    recovery_code_set_spec,
    webauthn_credential_spec,
)


def _module(
    spec: AuthnSpec, signer: SignerPort, *, verifiers: tuple[SignerPort, ...] = (), **extra: Any
) -> AuthnDepsModule:
    """The route's own module, wired as an app wires its token routes."""

    route = spec.name
    kernel = AuthnKernelConfig(
        access_token_signer=signer,
        access_token_verifiers=verifiers,
        refresh_token_pepper=b"p" * 32,
        reset_token_pepper=b"r" * 32,
        challenge_token_pepper=b"c" * 32,
        recovery_code_pepper=b"q" * 32,
        password=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1),
    )

    return AuthnDepsModule(
        kernel=kernel,
        authn={route: spec.enabled_methods},
        authz_route="authz",
        principal_deactivation={route},
        token_lifecycle={route},
        password_lifecycle={route},
        password_account_provisioning={route},
        password_reset={route},
        **{key: {route} if value == "own route" else value for key, value in extra.items()},
    )


def _registry(*modules: AuthnDepsModule) -> DepsRegistry:
    """*modules* and the documents, counter and keyring they share."""

    mock = MockDepsModule()
    document = ConfigurableMockDocument(module=mock)
    names = {spec.name for spec in _SPECS}
    shared = Deps.routed(
        {
            DocumentQueryDepKey: dict.fromkeys(names, document),
            DocumentCommandDepKey: dict.fromkeys(names, document),
            PrincipalRegistryDepKey: {"authz": ConfigurablePrincipalRegistry()},
        }
    ).merge(
        Deps.plain(
            {
                MockStateDepKey: mock.state,
                CounterDepKey: ConfigurableMockCounter(module=mock),
                TransactionManagerDepKey: mock_journal_txmanager,
                KeyringDepKey: keyring(),
            }
        )
    )

    return DepsRegistry.from_modules(*modules).with_deps(shared)


def _context(*modules: AuthnDepsModule) -> ExecutionContext:
    return ExecutionContext(deps=_registry(*modules).freeze().resolve())


async def _login(ctx: ExecutionContext, spec: AuthnSpec, login: str) -> str:
    principal = await ctx.doc.command(policy_principal_spec).create(
        CreatePolicyPrincipalCmd(kind="user")
    )
    await ctx.authn.password_account_provisioning(spec).register_with_password(
        principal.id, PasswordCredentials(login=login, password="pw-1")
    )
    response = await run_operation(
        build_authn_registry(spec).freeze(),
        spec.default_namespace.key(AuthnKernelOp.PASSWORD_LOGIN),
        AuthnLoginRequestDTO(login=login, password="pw-1"),
        ctx,
    )

    assert response.access_token is not None
    return response.access_token


async def _authenticates(ctx: ExecutionContext, spec: AuthnSpec, token: str) -> bool:
    try:
        await ctx.authn.authn(spec).authenticate_with_token(AccessTokenCredentials(token=token))

    except CoreException as error:
        assert error.code == "invalid_access_token"
        return False

    return True


def _alg(token: str) -> str:
    header = token.split(".")[0]
    return json.loads(base64.urlsafe_b64decode(header + "=" * (-len(header) % 4)))["alg"]


# ....................... #


async def test_two_modules_merge_and_each_route_issues_its_own_suite() -> None:
    ctx = _context(_module(MACHINE, ML_DSA), _module(BROWSER, ES256))

    machine = await _login(ctx, MACHINE, "robot")
    browser = await _login(ctx, BROWSER, "alice")

    assert (_alg(machine), _alg(browser)) == ("ML-DSA-65", "ES256")
    assert await _authenticates(ctx, MACHINE, machine)
    assert await _authenticates(ctx, BROWSER, browser)
    # A route verifies only the keys its own module holds.
    assert not await _authenticates(ctx, MACHINE, browser)
    assert not await _authenticates(ctx, BROWSER, machine)


async def test_a_route_reads_the_other_suite_once_its_module_lists_that_signer() -> None:
    ctx = _context(_module(MACHINE, ML_DSA, verifiers=(ES256,)), _module(BROWSER, ES256))

    assert await _authenticates(ctx, MACHINE, await _login(ctx, BROWSER, "alice"))


async def test_one_jwks_document_serves_both_modules() -> None:
    # The classical signer twice, as the machine module also lists it among its verifiers.
    document = await jwks_document(ES256, ML_DSA, ES256)

    assert [(key["kty"], key["kid"]) for key in document["keys"]] == [("EC", "e1"), ("AKP", "m1")]


async def test_one_jwks_document_refuses_a_kid_two_modules_share() -> None:
    # Each module checks only its own signers; the document both share is where they meet.
    classical = LocalAsymmetricSigner(
        private_key=ec.generate_private_key(ec.SECP256R1()), algorithm="ES256", kid="m1"
    )

    with pytest.raises(CoreException) as refused:
        await jwks_document(classical, ML_DSA)

    assert "m1" in refused.value.summary


@pytest.mark.parametrize(
    "extra",
    [
        {"lockout": LockoutConfig(threshold=3)},
        {"events": ConfigurableLoggingAuthnEventSink()},
        {"eligibility": "allow_all"},
        {
            "totp": "own route",
            "recovery_codes": "own route",
            "totp_config": TotpConfig(issuer="Forze"),
            "lockout": LockoutConfig(threshold=3),
        },
        {
            "webauthn": "own route",
            "webauthn_config": WebAuthnConfig(
                rp_id="example.com", rp_name="Example", origins={"https://app.example.com"}
            ),
            "lockout": LockoutConfig(threshold=3),
        },
    ],
    ids=["lockout", "events", "allow-all", "second-factors", "passkeys"],
)
async def test_two_modules_merge_with_the_same_route_features(extra: dict[str, Any]) -> None:
    ctx = _context(_module(MACHINE, ML_DSA, **extra), _module(BROWSER, ES256, **extra))

    assert _alg(await _login(ctx, MACHINE, "robot")) == "ML-DSA-65"
    assert _alg(await _login(ctx, BROWSER, "alice")) == "ES256"


def test_two_modules_with_limiters_of_their_own_conflict() -> None:
    limit = SourceLimitConfig()

    _registry(_module(MACHINE, ML_DSA), _module(BROWSER, ES256, source_limit=limit)).freeze()

    with pytest.raises(CoreException, match="Conflicting plain dependencies: authn_source_limit"):
        _registry(
            _module(MACHINE, ML_DSA, source_limit=limit),
            _module(BROWSER, ES256, source_limit=limit),
        ).freeze()


async def test_two_modules_share_one_source_limit() -> None:
    limit = ConfigurableSourceLimit(config=SourceLimitConfig(threshold=2))
    ctx = _context(
        _module(MACHINE, ML_DSA, source_limit=limit), _module(BROWSER, ES256, source_limit=limit)
    )
    wrong = PasswordCredentials(login="nobody", password="wrong")
    codes: list[str] = []

    with ctx.inv_ctx.bind_client_address(ip_address("203.0.113.7")):
        for spec in (MACHINE, BROWSER, MACHINE):
            try:
                await ctx.authn.authn(spec).authenticate_with_password(wrong)

            except CoreException as error:
                codes.append(error.code)

    # One budget for the source across both audiences: the third failure is over it.
    assert codes == ["invalid_credentials", "invalid_credentials", "source_limited"]
    assert ctx.deps.provide(SourceLimitDepKey) is limit
