"""The transport floor: a policy every outbound leg is judged against, the facts one leg
reports, and the guard that judges it where its client is created."""

from .guard import (
    CHAIN_OFF,
    DEFAULT_TRANSPORT_GUARD,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    LOCAL_MISMATCH,
    LOCAL_UNDECLARED,
    NOT_JUDGED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TransportGuard,
    TransportGuardDepKey,
    judging_guards,
    transport_guard_of,
)
from .policy import (
    Channel,
    LocalLeg,
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
    env_proxied_schemes,
    env_proxy_set,
    is_loopback_host,
    url_leg,
)

# ----------------------- #

__all__ = [
    "CHAIN_OFF",
    "DEFAULT_TRANSPORT_GUARD",
    "FLOOR_BELOW",
    "HOSTNAME_OFF",
    "LOCAL_MISMATCH",
    "LOCAL_UNDECLARED",
    "NOT_JUDGED",
    "PLAINTEXT",
    "TRANSPORT_REFUSED",
    "UNDETERMINED",
    "Channel",
    "LocalLeg",
    "TlsFloor",
    "TransportGuard",
    "TransportGuardDepKey",
    "TransportLeg",
    "TransportPolicy",
    "channel_of",
    "env_proxied_schemes",
    "env_proxy_set",
    "is_loopback_host",
    "transport_guard_of",
    "judging_guards",
    "url_leg",
]
