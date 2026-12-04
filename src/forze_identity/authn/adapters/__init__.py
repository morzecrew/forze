"""Lifecycle and provisioning adapters.

The pre-refactor :class:`AuthnAdapter` was decomposed into separate verifier
implementations under :mod:`forze_authn.verifiers` and an orchestrator under
:mod:`forze_authn.orchestrator`.
"""

from .api_key_lifecycle import ApiKeyLifecycleAdapter
from .knowledge_factor import PasswordAccountKnowledgeFactor
from .password_lifecycle import PasswordLifecycleAdapter
from .password_provisioning import PasswordAccountProvisioningAdapter
from .password_reset import PasswordResetAdapter
from .principal_deactivation import PrincipalDeactivationAdapter
from .principal_eligibility import (
    AdmittedTokenEligibilityAdapter,
    AllowAllPrincipalEligibilityAdapter,
    PolicyPrincipalEligibilityAdapter,
)
from .reauthentication import ReauthenticationAdapter
from .token_lifecycle import TokenLifecycleAdapter

# ----------------------- #

__all__ = [
    "ApiKeyLifecycleAdapter",
    "PasswordAccountKnowledgeFactor",
    "PasswordAccountProvisioningAdapter",
    "PasswordLifecycleAdapter",
    "PasswordResetAdapter",
    "AllowAllPrincipalEligibilityAdapter",
    "AdmittedTokenEligibilityAdapter",
    "PolicyPrincipalEligibilityAdapter",
    "PrincipalDeactivationAdapter",
    "ReauthenticationAdapter",
    "TokenLifecycleAdapter",
]
