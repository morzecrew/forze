"""Admits an identity plane outbound leg before its client opens."""

import ssl
from collections.abc import Callable

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    url_leg,
)

# ----------------------- #


def admit_url(
    url: str,
    *,
    target: str,
    guard: TransportGuard | None,
    injected: bool,
    driver_default: Callable[[], ssl.SSLContext],
) -> ssl.SSLContext | None:
    """Admit the leg to *url*, and return the context the client verifies with.

    :param url: The destination.
    :param target: What the leg is judged and exempted under, ``forze_identity:<component>``.
    :param guard: The guard; ``None`` reports and never refuses.
    :param injected: Whether the client was handed a transport forze did not build.
    :param driver_default: Builds a new context trusting what the client library trusts by
        default, which a policy-built context keeps unless the policy names a CA file.
    :returns: A policy-built context when the policy asks for one and forze builds the
        transport, else ``None``, which keeps the library's default handshake.
    :raises CoreException: ``configuration``, code ``core.transport.refused``, when the guard
        refuses the leg.
    """

    guard = guard or DEFAULT_TRANSPORT_GUARD
    guard.admit(
        url_leg(
            url,
            target=target,
            kind="identity",
            policy=guard.policy,
            injected=injected,
            driver_default=driver_default,
        )
    )

    if injected or not guard.policy.asks_for_context:
        return None

    return guard.policy.client_context(driver_default=driver_default)
