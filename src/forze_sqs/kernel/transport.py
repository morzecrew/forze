"""The transport leg aiobotocore opens to an SQS endpoint, read without network I/O."""

import os
from collections.abc import Mapping
from typing import Final
from urllib.parse import urlsplit

import botocore.session
from botocore.exceptions import BotoCoreError

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    channel_of,
    env_proxy_set,
)

# ----------------------- #

_PORTS: Final = {"https": 443, "http": 80}


def verifies() -> bool | None:
    """Whether a client given no ``verify`` checks the endpoint's certificate, as botocore
    decides: ``AWS_CA_BUNDLE`` or the profile's ``ca_bundle``, else ``REQUESTS_CA_BUNDLE``, else
    ``True``. One of them set but empty turns verification off. ``None`` where the shared config
    file cannot be read.
    """

    try:
        bundle: object = botocore.session.Session().get_config_variable("ca_bundle")

    except BotoCoreError:
        return None

    if bundle is None:
        bundle = os.environ.get("REQUESTS_CA_BUNDLE", True)

    return bool(bundle)


def leg(endpoint: str, *, target: str, proxies: Mapping[str, str] | None = None) -> TransportLeg:
    """The leg to *endpoint*.

    ``https`` is TLS, its chain and hostname verified through the verifying HTTP session unless
    botocore's ``verify`` turns verification off (see :func:`verifies`), with a TLS 1.2 floor.
    No policy context reaches aiobotocore, so a TLS 1.3 policy floor is below the leg's.
    ``http`` is plaintext, and any other scheme is undetermined. A proxy the client's
    ``proxies`` names for the scheme, or else the environment's, carries the leg.
    """

    try:
        parts = urlsplit(endpoint)
        scheme, host = parts.scheme, parts.hostname
        port = parts.port or _PORTS.get(scheme)

    except ValueError:
        scheme, host, port = "", None, None

    if proxies is not None:
        proxied = bool(proxies.get(scheme))

    else:
        proxied = scheme in _PORTS and env_proxy_set(scheme)

    encrypted = {"https": True, "http": False}.get(scheme)
    verified = verifies() if encrypted else None

    return TransportLeg(
        target=target,
        kind="broker",
        host=host,
        channel="tcp" if proxied or not host else channel_of(host),
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=TlsFloor.TLS1_2 if encrypted else None,
        stack="python-ssl",
        policy_context=False,
        proxied=proxied,
        port=port,
    )
