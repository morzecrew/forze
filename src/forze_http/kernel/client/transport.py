"""The transport leg an httpx client opens to one URL, read without I/O."""

import ssl

import certifi

from forze.application.contracts.transport import TransportGuard, TransportLeg, url_leg

# ----------------------- #


def policy_verify(guard: TransportGuard) -> ssl.SSLContext | None:
    """The context a forze-built httpx client verifies with, or ``None`` to keep httpx's own.

    Built only when the policy asks for one, a CA file or a TLS 1.3 floor; otherwise the default
    handshake already meets it and is left alone. It starts from httpx's own anchors, certifi's
    bundle, so adopting the policy changes none unless it names a CA file.
    """

    if not guard.policy.asks_for_context:
        return None

    return guard.policy.client_context(driver_cafile=certifi.where())


def leg(url: str, *, target: str, guard: TransportGuard, injected: bool) -> TransportLeg:
    """The leg to *url* from an httpx client, *injected* with a transport or built by forze."""

    return url_leg(url, target=target, kind="http", policy=guard.policy, injected=injected)
