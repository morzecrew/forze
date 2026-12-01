"""How AuthnDepsModule wires TOTP and recovery codes, and what it refuses."""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from forze.application.contracts.authn import (
    AuthnSpec,
    MfaDepKey,
    MfaPolicy,
    RecoveryCodesDepKey,
    TotpLifecycleDepKey,
)
from forze.application.contracts.document import DocumentQueryDepKey
from forze.application.execution import Deps, DepsRegistry
from forze.application.integrations.authn import LockoutConfig
from forze.base.exceptions import CoreException
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig, StateMacKeys
from forze_identity.authn.adapters.mfa import MfaAdapter
from forze_identity.authn.adapters.recovery_codes import RecoveryCodesAdapter
from forze_identity.authn.adapters.totp import TotpAdapter
from forze_identity.authn.application.specs import totp_credential_spec
from forze_identity.authn.services import RevocationStates, TotpConfig
from forze_identity.authz.application.specs import policy_principal_spec
from tests.support.authn_stacks import AUTHN_ROUTE, identity_authn_context
from tests.support.second_factor_conformance import enrol, frozen_clock

pytestmark = pytest.mark.unit

# ----------------------- #

_SPEC = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=frozenset({"token", "password"}),
    mfa=MfaPolicy(factors=frozenset({"totp", "recovery_code"})),
)
_PEPPERS = {"challenge_token_pepper": b"c" * 32, "recovery_code_pepper": b"q" * 32}


def _module(**kwargs: Any) -> AuthnDepsModule:
    kernel = kwargs.pop("kernel", AuthnKernelConfig(access_token_secret=b"k" * 32, **_PEPPERS))
    kwargs.setdefault("authn", {AUTHN_ROUTE: frozenset({"token"})})

    return AuthnDepsModule(kernel=kernel, **kwargs)


def _refusal(build: Any) -> CoreException:
    with pytest.raises(CoreException) as caught:
        build()

    return caught.value


# ....................... #


class TestTheBuiltAdapters:
    def test_totp_is_sealed_by_the_keyring_and_throttled_by_the_lockout(self) -> None:
        ctx = identity_authn_context(second_factors=True)
        adapter = ctx.deps.resolve_configurable(ctx, TotpLifecycleDepKey, _SPEC, route=AUTHN_ROUTE)

        assert isinstance(adapter, TotpAdapter)
        assert adapter.cipher is not None
        assert adapter.lockout is not None
        assert adapter.lockout.config.threshold == 3
        assert adapter.pa_qry is not None

    def test_a_keyring_registered_for_the_route_alone_seals(self) -> None:
        # The boot check accepts a keyring on the route, so the build must find it there too.
        ctx = identity_authn_context(second_factors=True, routed_keyring=True)
        adapter = ctx.deps.resolve_configurable(ctx, TotpLifecycleDepKey, _SPEC, route=AUTHN_ROUTE)

        assert isinstance(adapter, TotpAdapter)
        assert adapter.cipher is not None

    def test_recovery_codes_are_built(self) -> None:
        ctx = identity_authn_context(second_factors=True)
        adapter = ctx.deps.resolve_configurable(ctx, RecoveryCodesDepKey, _SPEC, route=AUTHN_ROUTE)

        assert isinstance(adapter, RecoveryCodesAdapter)

    async def test_deactivating_a_principal_deactivates_its_totp(self) -> None:
        ctx = identity_authn_context(second_factors=True)
        principal = uuid4()
        adapter = ctx.deps.resolve_configurable(ctx, TotpLifecycleDepKey, _SPEC, route=AUTHN_ROUTE)

        with frozen_clock() as clock:
            await enrol(adapter, principal, clock.instant)

        from forze_identity.authn.adapters.credential_deactivation import (
            AuthnCredentialDeactivationHelper,
        )

        await AuthnCredentialDeactivationHelper(
            totp_qry=ctx.doc.query(totp_credential_spec),
            totp_cmd=ctx.doc.command(totp_credential_spec),
        ).deactivate_all(principal)

        row = await ctx.doc.query(totp_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert row is not None and not row.is_active


class TestRefusals:
    def test_totp_without_the_challenge_pepper(self) -> None:
        kernel = AuthnKernelConfig(access_token_secret=b"k" * 32, recovery_code_pepper=b"q" * 32)
        error = _refusal(
            _module(
                kernel=kernel,
                totp={AUTHN_ROUTE},
                totp_config=TotpConfig(issuer="F", acknowledge_no_lockout=True),
            )
        )

        assert "challenge_token_pepper" in error.summary

    def test_recovery_codes_without_their_pepper(self) -> None:
        kernel = AuthnKernelConfig(access_token_secret=b"k" * 32, challenge_token_pepper=b"c" * 32)
        error = _refusal(_module(kernel=kernel, recovery_codes={AUTHN_ROUTE}))

        assert "recovery_code_pepper" in error.summary

    def test_totp_without_its_config(self) -> None:
        with pytest.raises(CoreException) as caught:
            _module(totp={AUTHN_ROUTE})

        assert "totp_config" in caught.value.summary

    def test_totp_without_a_lockout_unless_acknowledged(self) -> None:
        with pytest.raises(CoreException) as caught:
            _module(totp={AUTHN_ROUTE}, totp_config=TotpConfig(issuer="F"))

        assert caught.value.code == "totp_lockout_missing"

        _module(totp={AUTHN_ROUTE}, totp_config=TotpConfig(issuer="F"), lockout=LockoutConfig())
        _module(totp={AUTHN_ROUTE}, totp_config=TotpConfig(issuer="F", acknowledge_no_lockout=True))

    def test_totp_without_a_keyring_refuses_the_boot_unless_acknowledged(self) -> None:
        documents = Deps.routed(
            {DocumentQueryDepKey: {policy_principal_spec.name: lambda ctx, spec: None}}
        )
        config = TotpConfig(issuer="F", acknowledge_no_lockout=True)
        sealed = DepsRegistry.from_modules(
            _module(totp={AUTHN_ROUTE}, totp_config=config), lambda: documents
        )

        with pytest.raises(CoreException) as caught:
            sealed.freeze()

        assert caught.value.code == "dependency_requirement_unbound"
        assert "acknowledge_plaintext" in caught.value.summary

        plaintext = TotpConfig(issuer="F", acknowledge_no_lockout=True, acknowledge_plaintext=True)
        DepsRegistry.from_modules(
            _module(totp={AUTHN_ROUTE}, totp_config=plaintext), lambda: documents
        ).freeze()

    def test_the_new_peppers_join_the_state_mac_key_refusal(self) -> None:
        for field in _PEPPERS:
            secret = b"s" * 32

            with pytest.raises(CoreException) as caught:
                AuthnKernelConfig(
                    **{field: secret},
                    revocation_states=RevocationStates(
                        route="states",
                        ttl=timedelta(minutes=5),
                        key_mac=StateMacKeys(active=secret),
                    ),
                )

            assert caught.value.code == "authn_state_mac_key_reused"


# ....................... #

_MFA_SPEC = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=frozenset({"token", "password"}),
    mfa=MfaPolicy(mode="optional", factors=frozenset({"totp", "recovery_code"})),
)


_MFA_TOTP: dict[str, Any] = {
    "totp": {AUTHN_ROUTE},
    "totp_config": TotpConfig(issuer="Forze", acknowledge_no_lockout=True),
}
"""The TOTP every multi-factor route needs."""


class TestTheMultiFactorLogin:
    def test_an_mfa_route_checks_the_routes_totp_and_recovery_codes(self) -> None:
        ctx = identity_authn_context(second_factors=True, mfa={AUTHN_ROUTE})
        adapter = ctx.deps.resolve_configurable(ctx, MfaDepKey, _MFA_SPEC, route=AUTHN_ROUTE)

        assert isinstance(adapter, MfaAdapter)
        assert adapter.policy == _MFA_SPEC.mfa
        assert isinstance(adapter.totp, TotpAdapter)
        assert isinstance(adapter.recovery_codes, RecoveryCodesAdapter)
        assert adapter.lockout is not None and adapter.lockout.config.threshold == 3

    def test_no_mfa_route_registers_nothing(self) -> None:
        ctx = identity_authn_context(second_factors=True)

        assert not ctx.deps.exists(MfaDepKey, route=AUTHN_ROUTE)

    def test_a_route_without_totp_refuses_the_module(self) -> None:
        error = _refusal(
            lambda: _module(
                mfa={AUTHN_ROUTE}, token_lifecycle={AUTHN_ROUTE}, lockout=LockoutConfig()
            )
        )

        assert error.code == "mfa_factor_unwired"

    def test_a_policy_offering_unwired_recovery_codes_refuses_the_build(self) -> None:
        ctx = identity_authn_context(second_factors=True, mfa={AUTHN_ROUTE}, recovery_codes=None)

        with pytest.raises(CoreException) as caught:
            ctx.deps.resolve_configurable(ctx, MfaDepKey, _MFA_SPEC, route=AUTHN_ROUTE)

        assert caught.value.code == "mfa_factor_unwired"

    def test_without_a_lockout_unless_acknowledged(self) -> None:
        routes = {"mfa": {AUTHN_ROUTE}, "token_lifecycle": {AUTHN_ROUTE}, **_MFA_TOTP}

        with pytest.raises(CoreException) as caught:
            _module(**routes)

        assert caught.value.code == "mfa_lockout_missing"

        _module(**routes, acknowledge_no_lockout=True)
        _module(**routes, lockout=LockoutConfig())

    def test_a_route_without_a_token_lifecycle(self) -> None:
        with pytest.raises(CoreException) as caught:
            _module(mfa={AUTHN_ROUTE}, lockout=LockoutConfig(), **_MFA_TOTP)

        assert caught.value.code == "mfa_token_lifecycle_missing"

    def test_without_the_challenge_pepper(self) -> None:
        kernel = AuthnKernelConfig(
            access_token_secret=b"k" * 32, refresh_token_pepper=b"p" * 32
        )
        error = _refusal(
            _module(
                kernel=kernel,
                mfa={AUTHN_ROUTE},
                token_lifecycle={AUTHN_ROUTE},
                lockout=LockoutConfig(),
                **_MFA_TOTP,
            )
        )

        assert "challenge_token_pepper" in error.summary
