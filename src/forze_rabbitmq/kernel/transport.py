"""The transport leg aio-pika opens for one AMQP URL, read without I/O."""

import ssl
from base64 import b64decode
from collections.abc import Mapping
from typing import Final

from yarl import URL

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)
from forze.base.exceptions import exc

# ----------------------- #

_PORTS: Final = {"amqp": 5672, "amqps": 5671}

_CA_OPTIONS: Final = ("cafile", "capath", "cadata")
_TLS_OPTIONS: Final = (*_CA_OPTIONS, "certfile", "keyfile", "no_verify_ssl")
"""The query options aiormq builds its own context from. It ignores all of them when it is
handed a context, so the policy's is handed over only where the URL sets none."""


def _parse(url: str) -> URL:
    try:
        return URL(url)

    except ValueError:
        raise exc.configuration(
            "An AMQP URL does not parse; its text is not shown.", code="rabbitmq_dsn_invalid"
        ) from None


def _takes_policy_context(parsed: URL, policy: TransportPolicy) -> bool:
    query = parsed.query
    # ``no_verify_ssl=0`` asks for verification, which the policy's context does too.
    sets_tls = any(name in query for name in _TLS_OPTIONS if name != "no_verify_ssl")

    return (
        policy.asks_for_context
        and parsed.scheme == "amqps"
        and not sets_tls
        and query.get("no_verify_ssl", "0") == "0"
    )


def _driver_default(query: Mapping[str, str]) -> ssl.SSLContext:
    """The verifying context aiormq builds from the URL when it is handed none."""

    cadata = query.get("cadata")
    built = ssl.create_default_context(
        ssl.Purpose.SERVER_AUTH,
        cafile=query.get("cafile"),
        capath=query.get("capath"),
        cadata=b64decode(cadata) if cadata else None,
    )

    if certfile := query.get("certfile"):
        built.load_cert_chain(certfile, query.get("keyfile"))

    return built


def context(url: str, policy: TransportPolicy) -> ssl.SSLContext | None:
    """The policy-built context for an ``amqps`` *url*, where the policy asks for one and the URL
    sets no TLS option; ``None`` leaves aiormq to build its own from the URL."""

    return policy.client_context() if _takes_policy_context(_parse(url), policy) else None


def leg(url: str, *, target: str, policy: TransportPolicy) -> TransportLeg:
    """The leg to the broker *url* names.

    ``amqps`` verifies the chain and the hostname on Python's default context (TLS 1.2), or on
    the policy's (see :func:`context`), unless ``no_verify_ssl`` is set to anything but ``0``,
    which aiormq reads as verification off. ``amqp`` is plaintext, and any other scheme is
    undetermined.

    :raises CoreException: ``configuration`` when *url* does not parse, without its text.
    """

    parsed = _parse(url)
    query = dict(parsed.query)
    scheme, host = parsed.scheme, parsed.host
    policy_context = _takes_policy_context(parsed, policy)
    encrypted = {"amqps": True, "amqp": False}.get(scheme)
    verified: bool | None = None
    min_tls: TlsFloor | None = None

    if encrypted:
        verified = query.get("no_verify_ssl", "0") == "0"
        min_tls = policy.min_tls if policy_context else TlsFloor.TLS1_2

    # A context forze builds trusts the policy's CA file alone where it names one, without the
    # anchors or the client certificate the driver takes from the URL, so it makes the driver's
    # handshake only where the driver takes the policy's context too, or there is no such file.
    replaced = policy.ca_file is not None and not policy_context

    return TransportLeg(
        target=target,
        kind="broker",
        host=host,
        channel=channel_of(host) if host else "tcp",
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=min_tls,
        stack="python-ssl",
        policy_context=policy_context,
        port=parsed.explicit_port or _PORTS.get(scheme),
        accepts_context=bool(verified) and not replaced,
        driver_default=lambda: _driver_default(query),
    )
