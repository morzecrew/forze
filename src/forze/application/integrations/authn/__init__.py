"""Shared authn integration helpers (port composition over the authn contracts)."""

from .lockout import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LOCKOUT_COUNTER_ROUTE,
    LOCKOUT_TTL_SKEW,
    LockoutConfig,
    LoginLockoutGuard,
)
from .orchestrator import AuthnOrchestrator, webauthn_lockout_key
from .sinks import LoggingAuthnEventSink

__all__ = [
    "AuthnOrchestrator",
    "LOCKED_LOGIN_CODE",
    "LOCKED_LOGIN_MSG",
    "LOCKOUT_COUNTER_ROUTE",
    "LOCKOUT_TTL_SKEW",
    "LockoutConfig",
    "LoggingAuthnEventSink",
    "LoginLockoutGuard",
    "webauthn_lockout_key",
]
