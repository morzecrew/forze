"""Admits an identity plane outbound leg before its client opens."""

import ssl
from collections.abc import Callable
from weakref import WeakKeyDictionary

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportPolicy,
    url_leg,
)

# ----------------------- #

_HELD: WeakKeyDictionary[TransportGuard, dict[tuple[str, TransportPolicy], ssl.SSLContext]] = (
    WeakKeyDictionary()
)
"""Each strict target's context, per guard and the policy it was built under: a client built per
call runs on the one whose handshake was probed, instead of probing a new one each time."""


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
    policy = guard.policy_for(target)
    leg = url_leg(
        url,
        target=target,
        kind="identity",
        policy=policy,
        injected=injected,
        driver_default=driver_default,
    )

    if policy.kex_groups is None:
        guard.admit(leg)

        if injected or not policy.asks_for_context:
            return None

        return policy.client_context(driver_default=driver_default)

    context = None

    if not injected:
        held = _HELD.setdefault(guard, {})
        context = held.get((target, policy))

        if context is None:
            context = held[target, policy] = policy.client_context(driver_default=driver_default)

    guard.admit(leg, context=context)

    return context
