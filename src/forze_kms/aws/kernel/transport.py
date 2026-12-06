"""The transport leg aiobotocore opens to AWS KMS, read without network I/O."""

import os
from typing import cast
from urllib.parse import urlsplit

import botocore.session
from botocore.configprovider import ConfiguredEndpointProvider
from botocore.exceptions import BotoCoreError

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    channel_of,
    env_proxy_set,
)

# ----------------------- #


def _configured_endpoint() -> str | None:
    """The KMS endpoint botocore configures for a client given none, with botocore's own
    resolver: ``AWS_ENDPOINT_URL_KMS``, ``AWS_ENDPOINT_URL``, then the active profile's
    ``services`` section and ``endpoint_url`` in the shared config file, none of them where
    ``ignore_configured_endpoint_urls`` is set. ``""``, which names no scheme, where that file
    cannot be read.
    """

    try:
        session = botocore.session.Session()

        if session.get_config_variable("ignore_configured_endpoint_urls"):
            return None

        provider = ConfiguredEndpointProvider(
            full_config=session.full_config,
            scoped_config=session.get_scoped_config(),
            client_name="kms",
        )

        return cast(str | None, provider.provide())

    except BotoCoreError:
        return ""


def endpoint_url(endpoint: str | None, region_name: str | None) -> str | None:
    """The URL the client sends to: *endpoint*, else the configured one, else the regional one.

    ``None`` when no region names the regional endpoint either.
    """

    if endpoint is not None:
        return endpoint

    configured = _configured_endpoint()

    if configured is not None:
        return configured

    region = region_name or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")

    return f"https://kms.{region}.amazonaws.com" if region else None


def leg(endpoint: str | None, region_name: str | None, *, target: str) -> TransportLeg:
    """The leg to the KMS endpoint.

    An ``https`` endpoint is encrypted and its chain verified on Python's ``ssl`` with a TLS 1.2
    floor. Whether the hostname is checked is not shown by aiobotocore's settings, so it is
    undetermined, and so is the chain through an environment proxy. A region-less endpoint is
    regional ``https`` all the same.
    """

    url = endpoint_url(endpoint, region_name)
    scheme, host = "https", None

    if url is not None:
        try:
            parts = urlsplit(url)
            scheme, host = parts.scheme, parts.hostname

        except ValueError:
            scheme = ""

    proxied = scheme in ("http", "https") and env_proxy_set(scheme)
    encrypted = {"https": True, "http": False}.get(scheme)

    return TransportLeg(
        target=target,
        kind="kms",
        host=host,
        channel="tcp" if proxied or not host else channel_of(host),
        encrypted=encrypted,
        verifies_chain=None if proxied or not encrypted else True,
        verifies_hostname=None,
        min_tls=TlsFloor.TLS1_2 if encrypted else None,
        stack="python-ssl",
        policy_context=False,
        proxied=proxied,
    )
