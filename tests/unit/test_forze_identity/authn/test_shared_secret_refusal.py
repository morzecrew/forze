"""Secrets shared across authn purposes are refused by default when the runtime is built."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    COMPATIBLE,
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.execution import CryptoDepsModule, ProductionPosture, build_runtime
from forze.base.exceptions import CoreException
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig, Pepper, PepperRing
from forze_identity.authn.services import Hs256Signer
from forze_kms.local import LocalKeyManagement

pytestmark = pytest.mark.unit

# ----------------------- #

REFRESH = b"r" * 32
INVITE = b"i" * 32
ACCESS = b"k" * 32
API_KEY = b"a" * 32
RESET = b"e" * 32
CHALLENGE = b"c" * 32
RECOVERY = b"q" * 32


def _gate(ctx: Any, spec: Any) -> Any:
    raise AssertionError("not called")


def _module(**fields: Any) -> AuthnDepsModule:
    secrets: dict[str, Any] = {
        "access_token_secret": ACCESS,
        "refresh_token_pepper": REFRESH,
        "invite_token_pepper": INVITE,
        "reset_token_pepper": RESET,
        "api_key_pepper": API_KEY,
        "challenge_token_pepper": CHALLENGE,
        "recovery_code_pepper": RECOVERY,
    }

    return AuthnDepsModule(
        kernel=AuthnKernelConfig(**(secrets | fields)),
        authn={"main": frozenset({"token"})},
        eligibility=_gate,
    )


def _refused(*modules: Any) -> CoreException:
    with pytest.raises(CoreException) as caught:
        build_runtime(modules)

    return caught.value


class _Settings(BaseModel):
    env: str | None = None


def _crypto(policy: CryptoPolicy) -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=LocalKeyManagement(keys={"k1": b"m" * 32}),
        directory=StaticKeyDirectory(KeyRef(key_id="k1")),
        required_crypto=policy,
    )


_PRODUCTION = ProductionPosture(settings=_Settings(env="production"), environment="env")
_DEV = ProductionPosture(
    settings=_Settings(env="dev"),
    environment="env",
    non_production=frozenset({"dev"}),
)


# ....................... #


def test_two_peppers_sharing_a_secret_are_refused_by_default() -> None:
    refused = _refused(_module(invite_token_pepper=REFRESH))

    assert refused.code == "core.crypto.shared_secret_reused"
    assert "authn.refresh_token" in refused.summary
    assert "authn.invite_token" in refused.summary
    assert REFRESH.hex() not in refused.summary


def test_a_pepper_and_an_hs256_secret_sharing_a_secret_are_refused_by_default() -> None:
    refused = _refused(_module(access_token_secret=CHALLENGE))

    assert refused.code == "core.crypto.shared_secret_reused"
    assert "authn.access_token.issue" in refused.summary
    assert "authn.challenge_token" in refused.summary


def test_an_hs256_verifier_sharing_a_pepper_is_refused_by_default() -> None:
    refused = _refused(
        _module(access_token_verifiers=(Hs256Signer(secret=API_KEY, kid="old"),))
    )

    assert refused.code == "core.crypto.shared_secret_reused"
    assert "authn.access_token.verify" in refused.summary
    assert "authn.api_key" in refused.summary


@pytest.mark.parametrize("policy", [None, COMPATIBLE], ids=["no_policy", "compatible"])
def test_a_non_strict_deployment_is_refused_too(policy: Any) -> None:
    crypto = (
        _crypto(policy)
        if policy is not None
        else None
    )
    modules = (_module(invite_token_pepper=REFRESH),) + ((crypto,) if crypto else ())

    refused = _refused(*modules)

    assert refused.code == "core.crypto.shared_secret_reused"


def test_a_narrow_requirement_does_not_leave_uncovered_shared_records_unrefused() -> None:
    policy = CryptoPolicy(
        name="app/1",
        requirements=(
            CryptoRequirement(
                id="api-key-mac",
                purpose=CryptoPurpose.MAC,
                component_prefix="authn.api_key",
                required_parameters={"shared_with": "none"},
            ),
        ),
    )

    with pytest.raises(CoreException) as caught:
        build_runtime((_module(invite_token_pepper=REFRESH), _crypto(policy)), posture=_PRODUCTION)

    assert caught.value.code == "core.crypto.shared_secret_reused"
    assert "authn.refresh_token" in caught.value.summary
    assert "authn.invite_token" in caught.value.summary


def test_a_requirement_covering_the_shared_records_still_owns_the_refusal() -> None:
    policy = CryptoPolicy(
        name="app/1",
        requirements=(
            CryptoRequirement(
                id="mac",
                purpose=CryptoPurpose.MAC,
                component_prefix="authn.",
                required_parameters={"shared_with": "none"},
            ),
        ),
    )

    with pytest.raises(CoreException) as caught:
        build_runtime((_module(invite_token_pepper=REFRESH), _crypto(policy)), posture=_PRODUCTION)

    assert caught.value.code == "production_posture_refused"
    assert "crypto:mac:authn.refresh_token: fail: parameter_mismatch" in caught.value.summary


@pytest.mark.parametrize("posture", [None, _DEV], ids=["no-posture", "non-production"])
def test_an_enforcing_policy_without_an_enforcing_posture_still_refuses_shared_secrets(
    posture: ProductionPosture | None,
) -> None:
    policy = CryptoPolicy(
        name="app/1",
        requirements=(
            CryptoRequirement(
                id="mac",
                purpose=CryptoPurpose.MAC,
                required_parameters={"shared_with": "none"},
            ),
        ),
    )

    with pytest.raises(CoreException) as caught:
        build_runtime((_module(invite_token_pepper=REFRESH), _crypto(policy)), posture=posture)

    assert caught.value.code == "core.crypto.shared_secret_reused"
    assert "authn.refresh_token" in caught.value.summary


def test_sharing_within_one_purpose_or_with_the_handle_key_is_allowed() -> None:
    # Naming the challenge secret in use, keeping its handle key, and an HS256 overlap keeping
    # the issuing secret under a second kid: none shares across purposes.
    module = _module(
        challenge_token_pepper=PepperRing(
            active=Pepper(secret=CHALLENGE, id="c1"), previous=(Pepper(secret=CHALLENGE),)
        ),
        webauthn_handle_key=CHALLENGE,
        access_token_secret=None,
        access_token_signer=Hs256Signer(secret=ACCESS, kid="h2"),
        access_token_verifiers=(Hs256Signer(secret=ACCESS),),
    )

    build_runtime(module)
