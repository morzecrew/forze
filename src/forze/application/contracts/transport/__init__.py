"""The transport floor: a policy every outbound leg is judged against, the facts one leg
reports, and the guard that judges it where its client is created."""

from .guard import (
    CHAIN_OFF,
    DEFAULT_TRANSPORT_GUARD,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    KEX_UNMET,
    LOCAL_MISMATCH,
    LOCAL_UNDECLARED,
    NOT_JUDGED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TransportGuard,
    TransportGuardDepKey,
    building_tenant_client,
    judging_guards,
    transport_guard_of,
)
from .kex import HYBRID_GROUPS, group_readable, kex_capable
from .policy import (
    Channel,
    LocalLeg,
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
    env_proxied_schemes,
    env_proxy_set,
    env_proxy_snapshot,
    is_loopback_host,
    url_leg,
)

# isort: split
# Last: it reads the crypto contracts, which reach back here for the guard.
from .evidence import TransportEvidence

# ----------------------- #

__all__ = [
    "CHAIN_OFF",
    "DEFAULT_TRANSPORT_GUARD",
    "FLOOR_BELOW",
    "HOSTNAME_OFF",
    "HYBRID_GROUPS",
    "KEX_UNMET",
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
    "TransportEvidence",
    "TransportGuardDepKey",
    "TransportLeg",
    "TransportPolicy",
    "channel_of",
    "env_proxied_schemes",
    "env_proxy_set",
    "env_proxy_snapshot",
    "is_loopback_host",
    "group_readable",
    "kex_capable",
    "transport_guard_of",
    "judging_guards",
    "url_leg",
    "building_tenant_client",
]
