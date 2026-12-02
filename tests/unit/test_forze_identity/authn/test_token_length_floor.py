"""Every minted token or key carries at least 16 random bytes, whatever its config says."""

import pytest

from forze.base.exceptions import CoreException
from forze_identity.authn.services import (
    ApiKeyConfig,
    ChallengeTokenConfig,
    InviteTokenConfig,
    RefreshTokenConfig,
    ResetTokenConfig,
)

# ----------------------- #

CONFIGS = (
    ApiKeyConfig,
    ChallengeTokenConfig,
    InviteTokenConfig,
    RefreshTokenConfig,
    ResetTokenConfig,
)


@pytest.mark.parametrize("config", CONFIGS, ids=lambda c: c.__name__)
def test_a_length_of_16_bytes_is_the_floor(config: type) -> None:
    assert config(length=16).length == 16

    for short in (15, 0):
        with pytest.raises(CoreException, match=f"{config.__name__}.length must be at least 16"):
            config(length=short)

    for odd in (True, 32.0, "32"):
        with pytest.raises(CoreException, match=f"{config.__name__}.length must be an integer"):
            config(length=odd)
