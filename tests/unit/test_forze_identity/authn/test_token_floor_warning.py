"""Warn-then-raise step 1: lengths under 32 bytes warn that ``MIN_TOKEN_BYTES`` moves 16 to 32."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.base.exceptions import CoreException
from forze_identity.authn.services import (
    ApiKeyConfig,
    ApiKeyService,
    ChallengeTokenConfig,
    InviteTokenConfig,
    RefreshTokenConfig,
    RefreshTokenService,
    ResetTokenConfig,
)
from forze_identity.authn.services import (
    _hmac_token as hmac_token_module,
)

pytestmark = pytest.mark.unit

# ----------------------- #

CONFIGS = (
    ApiKeyConfig,
    ChallengeTokenConfig,
    InviteTokenConfig,
    RefreshTokenConfig,
    ResetTokenConfig,
)


@pytest.fixture
def warnings(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    spy = MagicMock()
    monkeypatch.setattr(hmac_token_module, "logger", spy)

    return spy


def _detail(call: Any) -> str:
    return call.kwargs["detail"]


# ....................... #


@pytest.mark.parametrize("config", CONFIGS, ids=lambda c: c.__name__)
@pytest.mark.parametrize("length", [16, 17, 31])
def test_a_configured_length_under_32_warns_naming_the_move(
    config: type, length: int, warnings: MagicMock
) -> None:
    assert config(length=length).length == length

    warnings.warning.assert_called_once()
    detail = _detail(warnings.warning.call_args)

    assert "MIN_TOKEN_BYTES" in detail
    assert "16" in detail and "32" in detail
    assert "warn-then-raise" in detail
    assert "later release" in detail


@pytest.mark.parametrize("config", CONFIGS, ids=lambda c: c.__name__)
def test_the_shipped_default_of_32_does_not_warn(config: type, warnings: MagicMock) -> None:
    config()

    warnings.warning.assert_not_called()


def test_a_length_under_the_current_floor_still_raises_without_warning(
    warnings: MagicMock,
) -> None:
    with pytest.raises(CoreException, match="must be at least 16"):
        RefreshTokenConfig(length=15)

    warnings.warning.assert_not_called()


def test_minting_under_32_warns_for_a_hardcoded_short_config(warnings: MagicMock) -> None:
    config = RefreshTokenConfig(length=16)
    warnings.warning.reset_mock()
    service = RefreshTokenService(pepper=b"p" * 32, config=config)
    warnings.warning.reset_mock()

    service.generate_token()

    warnings.warning.assert_called_once()
    detail = _detail(warnings.warning.call_args)

    assert "MIN_TOKEN_BYTES" in detail and "16" in detail and "32" in detail


def test_generating_an_api_key_under_32_warns(warnings: MagicMock) -> None:
    config = ApiKeyConfig(length=16)
    warnings.warning.reset_mock()
    service = ApiKeyService(pepper=b"a" * 32, config=config)
    warnings.warning.reset_mock()

    service.generate_key()

    warnings.warning.assert_called_once()
    assert "MIN_TOKEN_BYTES" in _detail(warnings.warning.call_args)


def test_minting_at_32_does_not_warn(warnings: MagicMock) -> None:
    RefreshTokenService(pepper=b"p" * 32).generate_token()
    ApiKeyService(pepper=b"a" * 32).generate_key()

    warnings.warning.assert_not_called()


class _CustomConfig:
    def __init__(self, length: int) -> None:
        self.length = length
        self.prefix = None


@pytest.mark.parametrize("length", [8, 15, 0])
def test_a_custom_config_under_the_floor_is_refused_when_minting(
    length: int, warnings: MagicMock
) -> None:
    with pytest.raises(CoreException, match="must be at least 16"):
        RefreshTokenService(pepper=b"p" * 32, config=_CustomConfig(length)).generate_token()

    with pytest.raises(CoreException, match="must be at least 16"):
        ApiKeyService(pepper=b"a" * 32, config=_CustomConfig(length)).generate_key()

    warnings.warning.assert_not_called()


def test_a_custom_config_at_16_still_mints_and_warns(warnings: MagicMock) -> None:
    token = RefreshTokenService(pepper=b"p" * 32, config=_CustomConfig(16)).generate_token()
    key = ApiKeyService(pepper=b"a" * 32, config=_CustomConfig(16)).generate_key()

    assert token and key
    assert warnings.warning.call_count == 2
