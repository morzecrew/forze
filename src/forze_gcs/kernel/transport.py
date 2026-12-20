"""The transport leg gcloud-aio-storage opens to the storage API, read without network I/O."""

import ssl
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

DEFAULT_API_ROOT: Final = "https://www.googleapis.com"
"""The root gcloud-aio-storage sends to when no emulator replaces it."""

_PORTS: Final = {"https": 443, "http": 80}

_SESSION_TIMEOUT: Final = 10.0
"""Seconds, as gcloud-aio-storage's own session waits."""


def leg(
    api_root: str | None, *, api_is_dev: bool, target: str, policy: TransportPolicy
) -> TransportLeg:
    """The leg to *api_root*, or to :data:`DEFAULT_API_ROOT` when it is ``None``.

    ``https`` verifies the chain and the hostname with a TLS 1.2 floor, or on the policy's
    context where it asks for one (see :func:`session`); an emulator (*api_is_dev*) verifies
    neither. ``http`` is plaintext, and an address without a scheme is read as ``http``, as the
    emulator check reads it. The session reads no proxy from the environment, so the leg is
    never proxied.
    """

    root = api_root or DEFAULT_API_ROOT

    try:
        parts = urlsplit(root if "://" in root else f"http://{root}")
        scheme, host = parts.scheme, parts.hostname
        port = parts.port or _PORTS.get(scheme)

    except ValueError:
        scheme, host, port = "", None, None

    encrypted = {"https": True, "http": False}.get(scheme)
    policy_context = bool(encrypted) and not api_is_dev and policy.asks_for_context
    verified = (not api_is_dev) if encrypted else None

    return TransportLeg(
        target=target,
        kind="storage",
        host=host,
        channel=channel_of(host) if host else "tcp",
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=(policy.min_tls if policy_context else TlsFloor.TLS1_2) if encrypted else None,
        stack="python-ssl",
        policy_context=policy_context,
        port=port,
        accepts_context=not api_is_dev,
    )


def context(judged: TransportLeg, policy: TransportPolicy) -> ssl.SSLContext | None:
    """The context the storage client's session runs on where the leg takes the policy's;
    ``None`` leaves gcloud-aio-storage to its own."""

    return policy.client_context() if judged.policy_context else None


def session(context: ssl.SSLContext | None) -> aiohttp.ClientSession | None:
    """The HTTP session the storage client runs on, over *context*; ``None`` for no context
    leaves gcloud-aio-storage to open its own. The caller closes it: the storage client does not
    close a session it is handed.
    """

    if context is None:
        return None

    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=context),
        timeout=aiohttp.ClientTimeout(total=_SESSION_TIMEOUT),
    )
