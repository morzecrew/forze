"""Shared authn secrets are compared across every module of the runtime."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from forze.application.execution import DepsRegistry, build_runtime
from forze.base.exceptions import CoreException
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_identity.authn.services import (
    Hs256Signer,
    Pepper,
    PepperRing,
    RevocationStates,
    StateMacKeys,
)

pytestmark = pytest.mark.unit

ACCESS = b"a" * 32
REFRESH = b"r" * 32
INVITE = b"i" * 32
API_KEY = b"k" * 32
RESET = b"e" * 32
CHALLENGE = b"c" * 32
RECOVERY = b"q" * 32
SHARED = b"s" * 32
OLD = b"o" * 32


def _gate(ctx: Any, spec: Any) -> Any:
    raise AssertionError("not called")


def _module(route: str, **fields: Any) -> AuthnDepsModule:
    secrets: dict[str, Any] = {
        "access_token_secret": ACCESS,
        "refresh_token_pepper": REFRESH,
        "api_key_pepper": API_KEY,
        "reset_token_pepper": RESET,
        "challenge_token_pepper": CHALLENGE,
        "recovery_code_pepper": RECOVERY,
    }

    return AuthnDepsModule(
        kernel=AuthnKernelConfig(**(secrets | fields)),
        authn={route: frozenset({"token"})},
        eligibility=_gate,
    )


def _refused(*modules: AuthnDepsModule) -> CoreException:
    with pytest.raises(CoreException) as caught:
        build_runtime(modules)

    assert caught.value.code == "core.crypto.shared_secret_reused"
    return caught.value


def test_a_secret_shared_across_modules_for_two_purposes_is_refused() -> None:
    first = _module("one", refresh_token_pepper=REFRESH)
    second = _module("two", refresh_token_pepper=INVITE, invite_token_pepper=REFRESH)

    caught = _refused(first, second)

    assert "authn.refresh_token" in caught.summary
    assert "authn.invite_token" in caught.summary


@pytest.mark.parametrize(
    ("first_fields", "second_fields", "first_name", "second_name"),
    [
        (
            {"api_key_pepper": SHARED},
            {"reset_token_pepper": SHARED},
            "authn.api_key",
            "authn.reset_token",
        ),
        (
            {"recovery_code_pepper": SHARED},
            {"challenge_token_pepper": SHARED},
            "authn.recovery_codes",
            "authn.challenge_token",
        ),
        (
            {"access_token_secret": SHARED},
            {"invite_token_pepper": SHARED},
            "authn.access_token.issue",
            "authn.invite_token",
        ),
    ],
)
def test_every_secret_kind_is_compared_across_modules(
    first_fields: dict[str, Any],
    second_fields: dict[str, Any],
    first_name: str,
    second_name: str,
) -> None:
    caught = _refused(_module("one", **first_fields), _module("two", **second_fields))

    assert first_name in caught.summary
    assert second_name in caught.summary


def test_a_previous_pepper_is_compared_across_modules() -> None:
    ring = PepperRing(active=Pepper(secret=SHARED, id="new"), previous=(Pepper(secret=OLD),))
    first = _module("one", refresh_token_pepper=ring)
    second = _module("two", invite_token_pepper=OLD)

    caught = _refused(first, second)

    assert "authn.refresh_token" in caught.summary
    assert "authn.invite_token" in caught.summary


def test_built_deps_are_compared_across_modules() -> None:
    first = _module("one", refresh_token_pepper=REFRESH)
    second = _module("two", refresh_token_pepper=INVITE, invite_token_pepper=REFRESH)

    with pytest.raises(CoreException) as caught:
        build_runtime(deps=(first(), second()))

    assert caught.value.code == "core.crypto.shared_secret_reused"


def test_the_same_secret_for_one_purpose_across_modules_is_allowed() -> None:
    first = _module("one", refresh_token_pepper=REFRESH)
    second = _module("two", refresh_token_pepper=REFRESH, invite_token_pepper=INVITE)

    build_runtime((first, second))


@pytest.mark.parametrize(
    ("first_fields", "second_fields"),
    [
        (
            {"access_token_secret": SHARED},
            {"access_token_secret": SHARED},
        ),
        (
            {"access_token_signer": Hs256Signer(secret=SHARED, kid="old")},
            {
                "access_token_secret": ACCESS,
                "access_token_verifiers": (Hs256Signer(secret=SHARED, kid="old"),),
            },
        ),
    ],
    ids=["issuer-to-issuer", "issuer-to-verifier"],
)
def test_the_access_token_keys_share_one_purpose_across_modules(
    first_fields: dict[str, Any], second_fields: dict[str, Any]
) -> None:
    build_runtime((_module("one", **first_fields), _module("two", **second_fields)))


def test_only_the_shared_verifier_record_inherits_cross_module_sharing() -> None:
    first = _module(
        "one",
        access_token_verifiers=(
            Hs256Signer(secret=SHARED, kid="shared"),
            Hs256Signer(secret=OLD, kid="isolated"),
        ),
    )
    second = _module("two", refresh_token_pepper=SHARED)
    frozen = DepsRegistry.from_modules(first, second).freeze()
    assessment = frozen.crypto_assessment

    assert assessment is not None
    assert [
        record.parameters["shared_with"]
        for record in assessment.evidence
        if record.component == "authn.access_token.verify"
    ] == ["authn.refresh_token", "none"]


def test_the_webauthn_handle_key_is_compared_across_modules() -> None:
    caught = _refused(
        _module("one", webauthn_handle_key=SHARED),
        _module("two", refresh_token_pepper=SHARED),
    )

    assert "authn.webauthn.handle_key" in caught.summary
    assert "authn.refresh_token" in caught.summary


def test_the_webauthn_handle_key_shares_the_challenge_purpose_across_modules() -> None:
    build_runtime(
        (
            _module("one", webauthn_handle_key=SHARED),
            _module("two", challenge_token_pepper=SHARED),
        )
    )


def test_revocation_state_mac_keys_are_compared_across_modules() -> None:
    states = RevocationStates(
        route="states",
        ttl=timedelta(minutes=5),
        key_mac=StateMacKeys(active=SHARED),
    )
    caught = _refused(
        _module("one", revocation_states=states),
        _module("two", refresh_token_pepper=SHARED),
    )

    assert "authn.revocation_states" in caught.summary
    assert "authn.refresh_token" in caught.summary


def test_previous_revocation_state_mac_keys_are_compared_across_modules() -> None:
    states = RevocationStates(
        route="states",
        ttl=timedelta(minutes=5),
        key_mac=StateMacKeys(active=OLD, previous=(SHARED,)),
    )
    caught = _refused(
        _module("one", revocation_states=states),
        _module("two", refresh_token_pepper=SHARED),
    )

    assert "authn.revocation_states" in caught.summary
    assert "authn.refresh_token" in caught.summary


def test_handle_key_and_revocation_state_mac_keys_are_compared_across_modules() -> None:
    states = RevocationStates(
        route="states",
        ttl=timedelta(minutes=5),
        key_mac=StateMacKeys(active=SHARED),
    )
    caught = _refused(
        _module("one", webauthn_handle_key=SHARED),
        _module("two", revocation_states=states),
    )

    assert "authn.webauthn.handle_key" in caught.summary
    assert "authn.revocation_states" in caught.summary


def test_handle_key_and_refresh_pepper_are_compared_within_a_module() -> None:
    caught = _refused(_module("one", webauthn_handle_key=SHARED, refresh_token_pepper=SHARED))

    assert "authn.webauthn.handle_key" in caught.summary
    assert "authn.refresh_token" in caught.summary


def test_the_webauthn_handle_key_shares_the_challenge_purpose_with_a_previous_pepper() -> None:
    ring = PepperRing(active=Pepper(secret=CHALLENGE, id="new"), previous=(Pepper(secret=OLD),))
    build_runtime(
        (
            _module("one", webauthn_handle_key=OLD),
            _module("two", challenge_token_pepper=ring),
        )
    )
