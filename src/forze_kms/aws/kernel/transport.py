"""The transport leg aiobotocore opens to AWS KMS, read without I/O."""

import os
from urllib.parse import urlsplit

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    channel_of,
    env_proxy_set,
)

# ----------------------- #


def endpoint_url(endpoint: str | None, region_name: str | None) -> str | None:
    """The URL the client sends to: *endpoint*, else the environment's, else the regional one.

    botocore reads ``AWS_ENDPOINT_URL_KMS`` and then ``AWS_ENDPOINT_URL`` unless
    ``AWS_IGNORE_CONFIGURED_ENDPOINT_URLS`` is true. An endpoint in the shared config file is
    not read here. ``None`` when no region names the regional endpoint either.
    """

    if endpoint is not None:
        return endpoint

    if os.environ.get("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "").lower() != "true":
        configured = os.environ.get("AWS_ENDPOINT_URL_KMS") or os.environ.get("AWS_ENDPOINT_URL")

        if configured:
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
