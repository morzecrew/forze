"""The key behind new passkey user handles and a hinted login's decoys.

Without ``webauthn_handle_key`` it is the challenge pepper's active secret, as in earlier
releases. Set to that secret, it keeps the handles and decoys where they were while the challenge
pepper rotates; and a rotation with login hints on and no key is refused at wiring.
"""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import UUID

import attrs
import pytest

pytest.importorskip("fido2")

from forze.application.contracts.authn import AuthnIdentity, AuthnSpec, WebAuthnCeremonyDepKey
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze.testing import context_from_deps
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig, Pepper, PepperRing
from forze_identity.authn.adapters.challenge_store import AuthnChallengeStore
from forze_identity.authn.adapters.webauthn import WebAuthnAdapter
from forze_identity.authn.application.specs import challenge_spec, password_account_spec
from forze_identity.authn.services import ChallengeTokenService
from forze_mock import MockDepsModule
from tests.support.authn_stacks import (
    AUTHN_KERNEL,
    AUTHN_ROUTE,
    WEBAUTHN_CONFIG,
    identity_authn_context,
)
from tests.support.webauthn_conformance import CONFIG, webauthn_adapter
from tests.unit.test_forze_identity.authn.test_pepper_rings import (
    DECOYS_SHA256,
    HANDLE,
    LEGACY,
    NEW,
)

pytestmark = pytest.mark.unit

# ----------------------- #

ROTATED = PepperRing(active=Pepper(secret=NEW, id="c2"), previous=(Pepper(secret=LEGACY),))
"""The challenge pepper mid-rotation away from LEGACY."""

PRINCIPAL = UUID(int=7)


def _adapter(ctx: ExecutionContext, ring: bytes | PepperRing, **kwargs: Any) -> WebAuthnAdapter:
    challenges = AuthnChallengeStore(
        token_svc=ChallengeTokenService(pepper=ring),
        qry=ctx.doc.query(challenge_spec),
        cmd=ctx.doc.command(challenge_spec),
    )

    return webauthn_adapter(
        ctx,
        config=attrs.evolve(CONFIG, login_hints=True),
        pa_qry=ctx.doc.query(password_account_spec),
        challenges=challenges,
        **kwargs,
    )


async def _keyed(adapter: WebAuthnAdapter) -> tuple[str, str]:
    """A new principal's user handle, and the SHA-256 of the decoys listed for ``alice``."""

    registration = await adapter.begin_registration(AuthnIdentity(principal_id=PRINCIPAL))
    login = await adapter.begin_login("alice")
    ids = [item["id"] for item in login.options["allowCredentials"]]

    return registration.options["user"]["id"], hashlib.sha256("|".join(ids).encode()).hexdigest()


# ....................... #


async def test_without_a_handle_key_handles_and_decoys_are_as_before() -> None:
    ctx = context_from_deps(MockDepsModule()())

    assert await _keyed(_adapter(ctx, LEGACY)) == (HANDLE, DECOYS_SHA256)


async def test_a_handle_key_keeps_handles_and_decoys_through_a_rotation() -> None:
    ctx = context_from_deps(MockDepsModule()())

    assert await _keyed(_adapter(ctx, ROTATED, handle_key=LEGACY)) == (HANDLE, DECOYS_SHA256)
    # Without one, the rotation would move both.
    moved = await _keyed(_adapter(ctx, ROTATED))
    assert moved[0] != HANDLE and moved[1] != DECOYS_SHA256


async def test_the_module_hands_the_kernels_handle_key_to_the_adapter() -> None:
    kernel = attrs.evolve(AUTHN_KERNEL, challenge_token_pepper=ROTATED, webauthn_handle_key=LEGACY)
    ctx = identity_authn_context(passkeys=True, kernel=kernel)
    spec = AuthnSpec(name=AUTHN_ROUTE, enabled_methods=frozenset({"token", "password", "webauthn"}))
    adapter = ctx.deps.resolve_configurable(ctx, WebAuthnCeremonyDepKey, spec, route=AUTHN_ROUTE)
    assert isinstance(adapter, WebAuthnAdapter)

    registration = await adapter.begin_registration(AuthnIdentity(principal_id=PRINCIPAL))

    assert registration.options["user"]["id"] == HANDLE


# ....................... #


def _module(ring: bytes | PepperRing, *, hints: bool, key: bytes | None) -> AuthnDepsModule:
    return AuthnDepsModule(
        kernel=AuthnKernelConfig(
            access_token_secret=b"k" * 32, challenge_token_pepper=ring, webauthn_handle_key=key
        ),
        authn={AUTHN_ROUTE: frozenset({"token"})},
        webauthn={AUTHN_ROUTE},
        webauthn_config=attrs.evolve(WEBAUTHN_CONFIG, login_hints=hints),
    )


def test_rotating_the_challenge_pepper_with_hints_on_needs_a_handle_key() -> None:
    with pytest.raises(CoreException) as caught:
        _module(ROTATED, hints=True, key=None)

    assert caught.value.code == "webauthn_handle_key_missing"
    assert "webauthn_handle_key" in caught.value.summary


@pytest.mark.parametrize(
    ("ring", "hints", "key"),
    [
        (ROTATED, True, LEGACY),
        (ROTATED, False, None),
        (PepperRing(active=Pepper(secret=NEW, id="c2")), True, None),
        (LEGACY, True, None),
    ],
    ids=["key-set", "hints-off", "no-previous", "bare-bytes"],
)
def test_a_handle_key_is_needed_only_mid_rotation_with_hints_on(
    ring: bytes | PepperRing, hints: bool, key: bytes | None
) -> None:
    _module(ring, hints=hints, key=key)


@pytest.mark.parametrize("key", [b"", b"k" * 31, "k" * 32, bytearray(b"k" * 32)])
def test_a_handle_key_under_the_secret_minimum_or_not_bytes_is_refused(key: Any) -> None:
    ctx = context_from_deps(MockDepsModule()())

    with pytest.raises(CoreException) as refused:
        _adapter(ctx, LEGACY, handle_key=key)

    assert refused.value.kind.value == "configuration"
