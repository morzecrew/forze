"""The transport leg gcloud-aio-bigquery opens to the BigQuery API, read without network I/O."""

from typing import Final
from urllib.parse import urlsplit

import aiohttp

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)

# ----------------------- #

DEFAULT_API_ROOT: Final = "https://www.googleapis.com/bigquery/v2"
"""The root jobs and tables are sent to when no emulator replaces it."""

_PORTS: Final = {"https": 443, "http": 80}


def leg(api_root: str | None, *, target: str, policy: TransportPolicy) -> TransportLeg:
    """The leg to *api_root*, or to :data:`DEFAULT_API_ROOT` when it is ``None``.

    The client always runs on a session forze builds (see :func:`session`), so ``https``
    verifies the chain and the hostname with a TLS 1.2 floor, or on the policy's context where it
    asks for one, an emulator's root included: an emulator only goes without credentials.
    ``http`` is plaintext, and an address without a scheme is read as ``http``, as the emulator
    check reads it. The session reads no proxy from the environment, so the leg is never
    proxied.

    :param api_root: ``BIGQUERY_EMULATOR_HOST``, or ``None`` for the service itself.
    :param target: What the leg is judged and exempted under.
    :param policy: The policy the leg is judged under.
    :returns: The leg, carrying the host and never the path.
    """

    root = api_root or DEFAULT_API_ROOT

    try:
        parts = urlsplit(root if "://" in root else f"http://{root}")
        scheme, host = parts.scheme, parts.hostname
        port = parts.port or _PORTS.get(scheme)

    except ValueError:
        scheme, host, port = "", None, None

    encrypted = {"https": True, "http": False}.get(scheme)
    policy_context = bool(encrypted) and policy.asks_for_context
    verified = True if encrypted else None

    return TransportLeg(
        target=target,
        kind="analytics",
        host=host,
        channel=channel_of(host) if host else "tcp",
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=(policy.min_tls if policy_context else TlsFloor.TLS1_2) if encrypted else None,
        stack="python-ssl",
        policy_context=policy_context,
        port=port,
        accepts_context=bool(encrypted),
    )


def session(judged: TransportLeg, policy: TransportPolicy) -> aiohttp.ClientSession:
    """The HTTP session jobs, tables and token requests run on: on the policy's context where
    the leg takes it, else on aiohttp's verifying default. The caller closes it.
    """

    if not judged.policy_context:
        return aiohttp.ClientSession()

    return aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=policy.client_context()))
