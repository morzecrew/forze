"""Shared authn integration helpers (port composition over the authn contracts)."""

from .lockout import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LOCKOUT_COUNTER_ROUTE,
    LOCKOUT_TTL_SKEW,
    LockoutConfig,
    LoginLockoutGuard,
    settle_success,
)
from .orchestrator import AuthnOrchestrator, webauthn_lockout_key
from .sinks import LoggingAuthnEventSink
from .source_limit import (
    SOURCE_LIMITED_CODE,
    SOURCE_LIMITED_MSG,
    ConfigurableSourceLimit,
    SourceLimitConfig,
    SourceLimiter,
    login_backstops,
    mark_familiar,
    pair_lockout_key,
    source_attempt,
)

__all__ = [
    "AuthnOrchestrator",
    "ConfigurableSourceLimit",
    "LOCKED_LOGIN_CODE",
    "LOCKED_LOGIN_MSG",
    "LOCKOUT_COUNTER_ROUTE",
    "LOCKOUT_TTL_SKEW",
    "LockoutConfig",
    "LoggingAuthnEventSink",
    "LoginLockoutGuard",
    "SOURCE_LIMITED_CODE",
    "SOURCE_LIMITED_MSG",
    "SourceLimitConfig",
    "SourceLimiter",
    "login_backstops",
    "mark_familiar",
    "pair_lockout_key",
    "settle_success",
    "source_attempt",
    "webauthn_lockout_key",
]
