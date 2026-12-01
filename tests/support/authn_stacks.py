"""The two stacks the authn kit runs on in unit tests.

The identity plane's real adapters on mock documents, and the mock token lifecycle. Both run
on the mock's journal transaction manager, which rolls documents and identity state back with
a failed transaction, as a database would.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from forze.application.contracts.authz import PrincipalRegistryDepKey
from forze.application.contracts.counter import CounterDepKey
from forze.application.contracts.crypto import KeyringDepKey
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution import Deps, ExecutionContext
from forze.application.integrations.authn import LockoutConfig
from forze.testing import context_from_deps
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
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
from forze_identity.authn.services import PasswordConfig, TotpConfig, WebAuthnConfig
from forze_identity.authz.application.specs import policy_principal_spec
from forze_identity.authz.domain.models.policy_principal import CreatePolicyPrincipalCmd
from forze_identity.authz.execution.deps.deps import ConfigurablePrincipalRegistry
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.execution.factories import (
    ConfigurableMockCounter,
    ConfigurableMockDocument,
    mock_journal_txmanager,
)
from tests.support.second_factor_conformance import keyring

# ----------------------- #

AUTHN_ROUTE = "main"
"""The authn route both stacks wire."""

AUTHN_KERNEL = AuthnKernelConfig(
    access_token_secret=b"k" * 32,
    refresh_token_pepper=b"p" * 32,
    api_key_pepper=b"a" * 32,
    reset_token_pepper=b"r" * 32,
    challenge_token_pepper=b"c" * 32,
    recovery_code_pepper=b"q" * 32,
    password=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1),
)
"""The identity stack's kernel: HS256 access tokens signed with ``b"k" * 32``."""


TOTP_CONFIG = TotpConfig(issuer="Forze")
"""The identity stack's TOTP: sealed by the stack's keyring, throttled by its lockout."""

WEBAUTHN_CONFIG = WebAuthnConfig(
    rp_id="example.com", rp_name="Example", origins={"https://app.example.com"}
)
"""The identity stack's passkeys, throttled by its lockout."""


def identity_authn_context(
    *extra: Deps,
    tx: bool = True,
    second_factors: bool = False,
    routed_keyring: bool = False,
    passkeys: bool = False,
    **module: Any,
) -> ExecutionContext:
    """The identity plane's adapters over mock documents, the mock counter and the journal
    transaction manager, plus *extra*. With *second_factors*, TOTP and recovery codes too,
    sealed by a keyring and throttled by a lockout; the keyring is registered for the route
    alone with *routed_keyring*, plainly otherwise. With *passkeys*, the route also logs in with
    a passkey, throttled by the same lockout. *module* adds or overrides ``AuthnDepsModule``
    fields."""

    mock = MockDepsModule()
    document = ConfigurableMockDocument(module=mock)
    names = {
        spec.name
        for spec in (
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
    }
    factors: dict[str, object] = (
        {
            "totp": {AUTHN_ROUTE},
            "recovery_codes": {AUTHN_ROUTE},
            "totp_config": TOTP_CONFIG,
            "lockout": LockoutConfig(threshold=3),
        }
        if second_factors
        else {}
    )

    if passkeys:
        factors |= {
            "webauthn": {AUTHN_ROUTE},
            "webauthn_config": WEBAUTHN_CONFIG,
            "lockout": LockoutConfig(threshold=3),
        }

    methods = frozenset({"token", "password", *(("webauthn",) if passkeys else ())})
    deps = (
        AuthnDepsModule(
            **{
                "kernel": AUTHN_KERNEL,
                "authn": {AUTHN_ROUTE: methods},
                "authz_route": AUTHN_ROUTE,
                "principal_deactivation": {AUTHN_ROUTE},
                "token_lifecycle": {AUTHN_ROUTE},
                "password_lifecycle": {AUTHN_ROUTE},
                "password_account_provisioning": {AUTHN_ROUTE},
                "password_reset": {AUTHN_ROUTE},
                **factors,
                **module,
            }
        )()
        .merge(
            Deps.routed(
                {
                    DocumentQueryDepKey: dict.fromkeys(names, document),
                    DocumentCommandDepKey: dict.fromkeys(names, document),
                    PrincipalRegistryDepKey: {AUTHN_ROUTE: ConfigurablePrincipalRegistry()},
                }
            )
        )
        .merge(
            Deps.plain(
                {MockStateDepKey: mock.state, CounterDepKey: ConfigurableMockCounter(module=mock)}
            )
        )
    )

    if second_factors:
        deps = deps.merge(
            Deps.routed({KeyringDepKey: {AUTHN_ROUTE: keyring()}})
            if routed_keyring
            else Deps.plain({KeyringDepKey: keyring()})
        )

    if tx:
        deps = deps.merge(Deps.plain({TransactionManagerDepKey: mock_journal_txmanager}))

    return context_from_deps(deps, *extra)


def mock_authn_context(*extra: Deps, **module: Any) -> ExecutionContext:
    """The mock token lifecycle, plus *extra* (winning over the mock's own registrations).
    *module* sets ``MockDepsModule`` fields."""

    return context_from_deps(MockDepsModule(**module)(), *extra)


async def stack_principal(ctx: ExecutionContext) -> UUID:
    """A principal the stack admits: a policy principal on the identity stack, any id on the mock."""

    if ctx.deps.exists(PrincipalRegistryDepKey, route=AUTHN_ROUTE):
        created = await ctx.doc.command(policy_principal_spec).create(
            CreatePolicyPrincipalCmd(kind="user")
        )
        return created.id

    return uuid4()
