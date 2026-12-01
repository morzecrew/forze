"""How AuthnDepsModule wires passkeys, what it refuses at startup, and the passkey login through
the orchestrator: lockout, events, eligibility and the deactivation cascade."""

from __future__ import annotations

from typing import Any

import attrs
import pytest

pytest.importorskip("fido2")

from forze.application.contracts.authn import (
    AuthnDepKey,
    AuthnEvent,
    AuthnEventKind,
    AuthnEventSink,
    AuthnEventSinkDepKey,
    AuthnSpec,
    PasswordCredentials,
    WebAuthnAssertionCredentials,
    WebAuthnCeremonyDepKey,
    WebAuthnCredentialLifecycleDepKey,
    credential_digest,
)
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import Deps, DepsRegistry, ExecutionContext
from forze.application.integrations.authn import LockoutConfig
from forze.application.integrations.authn.orchestrator import webauthn_lockout_key
from forze.base.exceptions import CoreException, ExceptionKind
from forze.testing import context_from_deps
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_identity.authn.adapters.webauthn import WebAuthnAdapter
from forze_identity.authn.adapters.webauthn_credentials import (
    WebAuthnCredentialLifecycleAdapter,
)
from forze_identity.authn.application.specs import challenge_spec, webauthn_credential_spec
from forze_identity.authn.services.webauthn import b64url
from forze_identity.authz.application.specs import policy_principal_spec
from forze_identity.authz.domain.models.policy_principal import UpdatePolicyPrincipalCmd
from tests.support.authn_stacks import (
    AUTHN_ROUTE,
    WEBAUTHN_CONFIG,
    identity_authn_context,
    stack_principal,
)
from tests.support.webauthn_conformance import authenticator, outcome, register

pytestmark = pytest.mark.unit

# ----------------------- #

_SPEC = AuthnSpec(name=AUTHN_ROUTE, enabled_methods=frozenset({"token", "password", "webauthn"}))


@attrs.define
class _Sink(AuthnEventSink):
    events: list[AuthnEvent] = attrs.field(factory=list)

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)


def _stack() -> tuple[ExecutionContext, _Sink]:
    sink = _Sink()
    ctx = identity_authn_context(
        Deps.routed({AuthnEventSinkDepKey: {AUTHN_ROUTE: lambda ctx, spec: sink}}),
        passkeys=True,
    )

    return ctx, sink


def _ceremonies(ctx: ExecutionContext) -> WebAuthnAdapter:
    adapter = ctx.deps.resolve_configurable(ctx, WebAuthnCeremonyDepKey, _SPEC, route=AUTHN_ROUTE)
    assert isinstance(adapter, WebAuthnAdapter)

    return adapter


async def _passkey_login(ctx: ExecutionContext, device: Any) -> Any:
    ceremony = await _ceremonies(ctx).begin_login(None)
    credentials = WebAuthnAssertionCredentials(
        ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
    )

    return await ctx.deps.resolve_configurable(
        ctx, AuthnDepKey, _SPEC, route=AUTHN_ROUTE
    ).authenticate_with_webauthn(credentials)


# ....................... #


class TestTheLogin:
    async def test_a_passkey_logs_in_through_the_orchestrator(self) -> None:
        ctx, sink = _stack()
        principal = await stack_principal(ctx)
        device = authenticator()
        await register(_ceremonies(ctx), device, principal)

        result = await _passkey_login(ctx, device)

        assert result.identity.principal_id == principal
        assert result.identity.context is not None
        assert result.identity.context.amr == frozenset({"hwk", "mfa"})
        succeeded = [e for e in sink.events if e.kind is AuthnEventKind.LOGIN_SUCCEEDED]
        assert len(succeeded) == 1
        assert succeeded[0].details["method"] == "webauthn"
        assert succeeded[0].details["credential"] == credential_digest(_raw_id(device))

    async def test_failures_lock_the_passkey_and_are_reported(self) -> None:
        ctx, sink = _stack()
        principal = await stack_principal(ctx)
        device = authenticator()
        await register(_ceremonies(ctx), device, principal)
        device.corrupt_signature = True

        for _ in range(3):
            assert await outcome(_passkey_login(ctx, device)) == "invalid_credentials"

        device.corrupt_signature = False
        assert await outcome(_passkey_login(ctx, device)) == "login_locked"
        assert [e.kind for e in sink.events][-4:] == [
            AuthnEventKind.LOGIN_FAILED,
            AuthnEventKind.LOGIN_FAILED,
            AuthnEventKind.LOGIN_FAILED,
            AuthnEventKind.LOGIN_LOCKED,
        ]
        assert all(e.login_digest is None for e in sink.events)

    async def test_failed_password_logins_cannot_lock_a_passkey(self) -> None:
        ctx, _ = _stack()
        principal = await stack_principal(ctx)
        device = authenticator()
        await register(_ceremonies(ctx), device, principal)
        authn = ctx.deps.resolve_configurable(ctx, AuthnDepKey, _SPEC, route=AUTHN_ROUTE)

        for login in (f"webauthn:{_raw_id(device)}", _raw_id(device)):
            for _ in range(3):
                assert (
                    await outcome(
                        authn.authenticate_with_password(
                            PasswordCredentials(login=login, password=_raw_id(device))
                        )
                    )
                    == "invalid_credentials"
                )

        assert await outcome(_passkey_login(ctx, device)) == "passed"

    async def test_the_lockout_key_is_its_own_and_keeps_case(self) -> None:
        assert webauthn_lockout_key("AbC") != webauthn_lockout_key("abc")
        assert len(webauthn_lockout_key("\ud800")) == 64

    async def test_deactivating_the_principal_closes_its_passkeys(self) -> None:
        ctx, _ = _stack()
        principal = await stack_principal(ctx)
        device = authenticator()
        await register(_ceremonies(ctx), device, principal)

        await ctx.authn.principal_deactivation(_SPEC).deactivate(principal)

        assert await outcome(_passkey_login(ctx, device)) == "invalid_credentials"
        lifecycle = ctx.deps.resolve_configurable(
            ctx, WebAuthnCredentialLifecycleDepKey, _SPEC, route=AUTHN_ROUTE
        )
        assert [info.is_active for info in await lifecycle.list_principal(principal)] == [False]

    async def test_an_ineligible_principal_is_refused_with_an_active_passkey(self) -> None:
        ctx, _ = _stack()
        principal = await stack_principal(ctx)
        device = authenticator()
        await register(_ceremonies(ctx), device, principal)
        row = await ctx.doc.query(policy_principal_spec).get(principal)
        await ctx.doc.command(policy_principal_spec).update(
            principal, row.rev, UpdatePolicyPrincipalCmd(is_active=False)
        )

        # As for a password: the gate's own refusal, after the passkey itself passed.
        with pytest.raises(CoreException) as caught:
            await _passkey_login(ctx, device)

        assert caught.value.kind is ExceptionKind.AUTHENTICATION

    def test_the_lifecycle_is_built(self) -> None:
        ctx, _ = _stack()
        lifecycle = ctx.deps.resolve_configurable(
            ctx, WebAuthnCredentialLifecycleDepKey, _SPEC, route=AUTHN_ROUTE
        )

        assert isinstance(lifecycle, WebAuthnCredentialLifecycleAdapter)


def _raw_id(device: Any) -> str:
    return b64url(next(iter(device.credentials)))


# ....................... #

_PEPPER = {"challenge_token_pepper": b"c" * 32}


def _module(**kwargs: Any) -> AuthnDepsModule:
    kernel = kwargs.pop("kernel", AuthnKernelConfig(access_token_secret=b"k" * 32, **_PEPPER))
    kwargs.setdefault("authn", {AUTHN_ROUTE: frozenset({"token"})})

    return AuthnDepsModule(kernel=kernel, **kwargs)


def _documents(*, passkeys: bool = True) -> Deps:
    """Stand-in document ports: the policy principals, and the passkey stores unless not."""

    stores = (challenge_spec.name, webauthn_credential_spec.name) if passkeys else ()

    def stub(ctx: Any, spec: Any) -> None:
        return None

    routes: dict[Any, Any] = {
        DocumentQueryDepKey: dict.fromkeys((policy_principal_spec.name, *stores), stub)
    }

    if stores:
        routes[DocumentCommandDepKey] = dict.fromkeys(stores, stub)

    return Deps.routed(routes)


def test_a_passkey_only_route_is_throttled() -> None:
    deps = _module(
        authn={AUTHN_ROUTE: frozenset({"webauthn"})},
        webauthn_config=WEBAUTHN_CONFIG,
        lockout=LockoutConfig(threshold=2),
    )()
    documents = _documents()
    factory = context_from_deps(deps, documents).deps.provide(AuthnDepKey, route=AUTHN_ROUTE)

    assert factory.lockout == LockoutConfig(threshold=2)  # type: ignore[attr-defined]


class TestRefusals:
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"webauthn": {AUTHN_ROUTE}},
            {"authn": {AUTHN_ROUTE: frozenset({"webauthn"})}},
        ],
    )
    def test_passkeys_without_their_config(self, kwargs: dict[str, Any]) -> None:
        with pytest.raises(CoreException) as caught:
            _module(**kwargs)

        assert caught.value.code == "webauthn_config_missing"

    def test_an_algorithm_the_verifier_cannot_check_refuses_the_module(self) -> None:
        config = attrs.evolve(WEBAUTHN_CONFIG, algorithms=(-7, -65535))

        with pytest.raises(CoreException) as caught:
            _module(webauthn={AUTHN_ROUTE}, webauthn_config=config)

        assert caught.value.code == "webauthn_config_invalid"

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"webauthn": {AUTHN_ROUTE}},
            {"authn": {AUTHN_ROUTE: frozenset({"webauthn"})}},
        ],
    )
    def test_passkeys_without_the_challenge_pepper(self, kwargs: dict[str, Any]) -> None:
        module = _module(
            kernel=AuthnKernelConfig(access_token_secret=b"k" * 32),
            webauthn_config=WEBAUTHN_CONFIG,
            **kwargs,
        )

        with pytest.raises(CoreException) as caught:
            module()

        assert "challenge_token_pepper" in caught.value.summary

    @pytest.mark.parametrize(
        ("kwargs", "provider"),
        [
            ({"webauthn": {AUTHN_ROUTE}}, "authn_webauthn_ceremony"),
            ({"webauthn": {AUTHN_ROUTE}}, "authn_webauthn_credential_lifecycle"),
            ({"authn": {AUTHN_ROUTE: frozenset({"webauthn"})}}, "authn_webauthn_verifier"),
        ],
    )
    def test_passkeys_without_their_documents_refuse_the_boot(
        self, kwargs: dict[str, Any], provider: str
    ) -> None:
        registry = DepsRegistry.from_modules(
            _module(webauthn_config=WEBAUTHN_CONFIG, **kwargs),
            lambda: _documents(passkeys=False),
        )

        with pytest.raises(CoreException) as caught:
            registry.freeze()

        assert caught.value.code == "dependency_requirement_unbound"
        unbound = (
            f"'{provider}' on route '{AUTHN_ROUTE}' resolves 'document_query' on route "
            f"'{webauthn_credential_spec.name}'"
        )
        assert unbound in caught.value.summary

    def test_hints_without_the_password_accounts_refuse_the_boot(self) -> None:
        documents = _documents()
        hinted = attrs.evolve(WEBAUTHN_CONFIG, login_hints=True)
        registry = DepsRegistry.from_modules(
            _module(webauthn={AUTHN_ROUTE}, webauthn_config=hinted), lambda: documents
        )

        with pytest.raises(CoreException) as caught:
            registry.freeze()

        assert caught.value.code == "dependency_requirement_unbound"
        assert "login_hints" in caught.value.summary

        DepsRegistry.from_modules(
            _module(webauthn={AUTHN_ROUTE}, webauthn_config=WEBAUTHN_CONFIG), lambda: documents
        ).freeze()
