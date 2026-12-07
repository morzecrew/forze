"""The transport leg an httpx client opens to one URL, read without I/O."""

import ssl

import httpx

from forze.application.contracts.transport import TransportGuard, TransportLeg, url_leg

# ----------------------- #


def policy_verify(guard: TransportGuard) -> ssl.SSLContext | None:
    """The context a forze-built httpx client verifies with, or ``None`` to keep httpx's own.

    Built only when the policy asks for one, a CA file or a TLS 1.3 floor; otherwise the default
    handshake already meets it and is left alone. It starts from what httpx itself trusts,
    ``SSL_CERT_FILE`` or ``SSL_CERT_DIR`` and then certifi's bundle, so adopting the policy changes
    no anchor unless it names a CA file.
    """

    if not guard.policy.asks_for_context:
        return None

    return guard.policy.client_context(driver_default=httpx.create_ssl_context)


def leg(
    url: str,
    *,
    target: str,
    guard: TransportGuard,
    injected: bool,
    proxied_schemes: frozenset[str] | None = None,
) -> TransportLeg:
    """The leg to *url* from an httpx client, *injected* with a transport or built by forze,
    with the proxy schemes an open client kept (see :func:`url_leg`)."""

    return url_leg(
        url,
        target=target,
        kind="http",
        policy=guard.policy,
        injected=injected,
        proxied_schemes=proxied_schemes,
        driver_default=httpx.create_ssl_context,
    )
