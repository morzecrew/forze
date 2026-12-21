"""The transport leg aiokafka opens for one cluster, read without network I/O."""

import ssl
from collections.abc import Hashable, Set
from functools import partial
from typing import Final

import attrs
from aiokafka.conn import collect_hosts

from forze.application.contracts.transport import (
    KEX_UNMET,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze.base.exceptions import CoreException, exc

from .client.value_objects import TLS_PROTOCOLS, KafkaConfig

# ----------------------- #

_ENCRYPTED: Final = {"SSL": True, "SASL_SSL": True, "PLAINTEXT": False, "SASL_PLAINTEXT": False}


def context(config: KafkaConfig, policy: TransportPolicy) -> ssl.SSLContext | None:
    """The client context for ``SSL`` and ``SASL_SSL``; ``None`` for the plaintext protocols.

    It verifies the broker's chain and hostname against ``ssl_cafile`` when it is set, else the
    policy's ``ca_file``, else the system trust store, with the policy's TLS 1.3 floor where it
    asks for one. The bootstrap and every broker it discovers share it.

    :raises CoreException: ``configuration`` when the CA file cannot be loaded.
    """

    if config.security_protocol not in TLS_PROTOCOLS:
        return None

    default = partial(ssl.create_default_context, cafile=config.ssl_cafile)

    try:
        if not policy.asks_for_context:
            return default()

        # The config's own CA file is set, so the policy's does not replace it.
        base = attrs.evolve(policy, ca_file=None) if config.ssl_cafile is not None else policy

        return base.client_context(driver_default=default)

    # The policy's own CA file raises ``configuration`` from the policy.
    except OSError as error:  # ssl.SSLError included
        raise exc.configuration(
            "Kafka ssl_cafile cannot be loaded as a PEM CA certificate file",
            details={"ssl_cafile": config.ssl_cafile, "error": str(error)},
        ) from error


def leg(
    bootstrap_servers: str, config: KafkaConfig, *, target: str, policy: TransportPolicy
) -> TransportLeg:
    """The leg to the cluster *bootstrap_servers* names, held by its first server (see
    :func:`_legs`)."""

    return _legs(bootstrap_servers, config, target=target, policy=policy)[0]


def _legs(
    bootstrap_servers: str, config: KafkaConfig, *, target: str, policy: TransportPolicy
) -> tuple[TransportLeg, ...]:
    """The leg to the cluster *bootstrap_servers* names, once per bootstrap server in the order
    listed: each is the leg's host in turn, as the client tries them.

    Always a network leg: the client goes on to every broker the cluster advertises, wherever it
    is, so a loopback bootstrap does not make the leg local. ``SSL`` and ``SASL_SSL`` verify the
    chain and the hostname with a TLS 1.2 floor, or the policy's floor where it asks for a
    context; ``PLAINTEXT`` and ``SASL_PLAINTEXT`` are plaintext, and any other protocol is
    undetermined. A list that names no server is one leg with no host.
    """

    try:
        servers = [
            (host or None, port)
            for host, port, _ in collect_hosts(bootstrap_servers, randomize=False)
        ]

    except ValueError:
        servers = []

    encrypted = _ENCRYPTED.get(config.security_protocol)
    policy_context = bool(encrypted) and policy.asks_for_context

    return tuple(
        TransportLeg(
            target=target,
            kind="broker",
            host=host,
            channel="tcp",
            encrypted=encrypted,
            verifies_chain=encrypted or None,
            verifies_hostname=encrypted or None,
            min_tls=(policy.min_tls if policy_context else TlsFloor.TLS1_2) if encrypted else None,
            stack="python-ssl",
            policy_context=policy_context,
            port=port,
            # A context forze builds trusts the policy's CA file alone where it names one.
            accepts_context=config.ssl_cafile is None or policy.ca_file is None,
            driver_default=partial(ssl.create_default_context, cafile=config.ssl_cafile),
        )
        for host, port in servers or [(None, None)]
    )


def admit(
    guard: TransportGuard,
    bootstrap_servers: str,
    config: KafkaConfig,
    *,
    target: str,
    policy: TransportPolicy,
    context: ssl.SSLContext | None,
    owner: Hashable | None = None,
    anchored: bool = True,
    skip: Set[tuple[str, int | None]] = frozenset(),
) -> TransportLeg:
    """Admit the leg to the cluster *bootstrap_servers* names on the first server *guard*
    admits, trying each in the order listed, and return that server's leg.

    Only a key exchange the guard finds short moves on to the next server: any other refusal
    holds for every server alike and is raised at once. A strict client so waits for at most
    one probe per server. A server whose probe completes no handshake, down or silent, leaves no
    evidence on the target; one that handshakes short of the requirement stays in its record.

    :raises CoreException: ``configuration``, code ``core.transport.refused``, with the rule
        ``key exchange requirement unmet``, when no server passes. Its ``servers`` detail holds
        what each one's handshake showed short of a pass, by the order listed and never by host.
    :param owner: The direct client that owns the admitted evidence, if any.
    :param anchored: Whether the guard's policy trusts the CA the driver's context was built
        with. ``False`` leaves each probe unable to vouch for that context.
    :param skip: Bootstrap server origins already probed for this admission: each keeps its
        place in the refusal's ``servers`` detail without being probed again.
    """

    legs = _legs(bootstrap_servers, config, target=target, policy=policy)
    if not anchored:
        legs = tuple(attrs.evolve(each, accepts_context=False) for each in legs)
    shortfalls: list[str | None] = []
    refusal: CoreException | None = None

    for each in legs:
        origin = (each.host or "", each.port)

        if origin in skip:
            evidence = guard.evidence
            shortfalls.append(
                None
                if evidence is None or context is None
                else evidence.shortfall(each.target, origin, context) or "not_verified"
            )
            continue

        try:
            guard.admit(each, context=context, alternative=True, owner=owner)
            return each

        except CoreException as error:
            if error.code != TRANSPORT_REFUSED or (error.details or {}).get("rules") != [KEX_UNMET]:
                raise

            refusal = error

        evidence = guard.evidence
        # A server that completed no handshake left no evidence to read: it was not verified.
        shortfalls.append(
            None
            if evidence is None or context is None
            else evidence.shortfall(each.target, origin, context) or "not_verified"
        )

    raise exc.configuration(
        f"Transport to {target!r} refused: key exchange requirement unmet on every bootstrap "
        "server. Fix the leg's TLS settings, or exempt it with Exempt(target=..., reason=...). "
        "Values are never shown.",
        code=TRANSPORT_REFUSED,
        details={"target": target, "rules": [KEX_UNMET], "servers": shortfalls},
    ) from refusal
