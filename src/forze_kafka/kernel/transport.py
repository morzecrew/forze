"""The transport leg aiokafka opens for one cluster, read without network I/O."""

import ssl
from functools import partial
from typing import Final

import attrs
from aiokafka.conn import collect_hosts

from forze.application.contracts.transport import TlsFloor, TransportLeg, TransportPolicy
from forze.base.exceptions import exc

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

    except OSError as error:  # ssl.SSLError included
        source = "Kafka ssl_cafile" if config.ssl_cafile is not None else "The policy's CA file"

        raise exc.configuration(
            f"{source} cannot be loaded as a PEM CA certificate file",
            details={"ssl_cafile": config.ssl_cafile or policy.ca_file, "error": str(error)},
        ) from error


def leg(
    bootstrap_servers: str, config: KafkaConfig, *, target: str, policy: TransportPolicy
) -> TransportLeg:
    """The leg to the cluster *bootstrap_servers* names.

    Always a network leg: the client goes on to every broker the cluster advertises, wherever it
    is, so a loopback bootstrap does not make the leg local. ``SSL`` and ``SASL_SSL`` verify the
    chain and the hostname with a TLS 1.2 floor, or the policy's floor where it asks for a
    context; ``PLAINTEXT`` and ``SASL_PLAINTEXT`` are plaintext, and any other protocol is
    undetermined. The first bootstrap server is the leg's host.
    """

    try:
        first = collect_hosts(bootstrap_servers, randomize=False)[0]
        host, port = first[0] or None, first[1]

    except (ValueError, IndexError):
        host, port = None, None

    encrypted = _ENCRYPTED.get(config.security_protocol)
    policy_context = bool(encrypted) and policy.asks_for_context

    return TransportLeg(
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
