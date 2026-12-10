"""The transport leg the Meilisearch SDK opens to one URL, read without I/O."""

import ssl

import httpx2

from forze.application.contracts.transport import TransportLeg, TransportPolicy, url_leg

# ----------------------- #


def verify(policy: TransportPolicy) -> ssl.SSLContext | bool:
    """What the SDK's httpx2 client verifies with: the policy's context where the policy asks
    for one, a CA file or a TLS 1.3 floor, else ``True``, httpx2's own.

    The policy's context starts from what httpx2 trusts, ``SSL_CERT_FILE`` or ``SSL_CERT_DIR``
    and then the system's store, so adopting the policy changes no anchor unless it names a CA
    file.
    """

    if not policy.asks_for_context:
        return True

    return policy.client_context(driver_default=httpx2.create_ssl_context)


def leg(url: str, *, target: str, policy: TransportPolicy) -> TransportLeg:
    """The leg to the Meilisearch *url*: ``https`` verified on httpx2's context (TLS 1.2) or the
    policy's (see :func:`verify`), ``http`` plaintext. The SDK's client reads environment
    proxies, which the leg records."""

    return url_leg(
        url,
        target=target,
        kind="search",
        policy=policy,
        driver_default=httpx2.create_ssl_context,
    )
