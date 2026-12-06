"""Unit tests for LocalApiKeyVerifier."""

from __future__ import annotations

from uuid import UUID

import pytest

from forze.application.contracts.authn import ApiKeyCredentials
from forze.base.exceptions import CoreException, ExceptionKind
from forze_identity.authn.domain.constants import ISSUER_FORZE_LOCAL_API_KEY
from forze_identity.builtin.local import (
    LocalApiKeyEntry,
    LocalApiKeyVerifier,
    LocalIdentityConfig,
)

pytestmark = pytest.mark.unit

_PID = UUID("550e8400-e29b-41d4-a716-446655440000")


@pytest.mark.asyncio
async def test_verify_api_key_match() -> None:
    config = LocalIdentityConfig.from_mapping(
        {"api_keys": {"secret": {"principal_id": str(_PID)}}},
    )
    verifier = LocalApiKeyVerifier(config=config)

    assertion = await verifier.verify_api_key(ApiKeyCredentials(key="secret"))

    assert assertion.issuer == ISSUER_FORZE_LOCAL_API_KEY
    assert assertion.subject == str(_PID)


@pytest.mark.asyncio
async def test_verify_api_key_miss() -> None:
    config = LocalIdentityConfig.from_mapping(
        {"api_keys": {"secret": {"principal_id": str(_PID)}}},
    )
    verifier = LocalApiKeyVerifier(config=config)

    with pytest.raises(CoreException, match="Invalid API key"):
        await verifier.verify_api_key(ApiKeyCredentials(key="wrong"))


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["pässwörd-ключ", "\ud800", "secret\udfff"])
async def test_verify_api_key_non_ascii_is_clean_authentication_error(key: str) -> None:
    """Non-ASCII input, a lone surrogate included, must yield a clean 401, not an encoding
    error or a TypeError from compare_digest."""

    config = LocalIdentityConfig.from_mapping(
        {"api_keys": {"secret": {"principal_id": str(_PID)}}},
    )
    verifier = LocalApiKeyVerifier(config=config)

    with pytest.raises(CoreException, match="Invalid API key"):
        await verifier.verify_api_key(ApiKeyCredentials(key=key))


def test_a_configured_key_with_a_lone_surrogate_is_refused_at_configuration() -> None:
    with pytest.raises(CoreException) as refused:
        LocalIdentityConfig.from_mapping(
            {"api_keys": {"sec\ud800ret": {"principal_id": str(_PID)}}},
        )

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert "\ud800" not in str(refused.value)


@pytest.mark.asyncio
async def test_a_lone_surrogate_key_built_into_the_config_never_authenticates() -> None:
    config = LocalIdentityConfig(
        api_keys={"sec\ud800ret": LocalApiKeyEntry(principal_id=_PID)},
    )
    verifier = LocalApiKeyVerifier(config=config)

    with pytest.raises(CoreException, match="Invalid API key"):
        await verifier.verify_api_key(ApiKeyCredentials(key="sec\ud800ret"))
