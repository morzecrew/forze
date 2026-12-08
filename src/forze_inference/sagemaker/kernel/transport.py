"""The transport leg aiobotocore opens to the SageMaker runtime, read without network I/O."""

import os
from typing import Final, cast
from urllib.parse import urlsplit

import botocore.session
from aiobotocore.httpsession import AIOHTTPSession
from botocore.config import Config as AioConfig
from botocore.configprovider import ConfiguredEndpointProvider
from botocore.exceptions import BotoCoreError

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    channel_of,
    env_proxy_set,
)

from .http_session import http_session_cls

# ----------------------- #

_PORTS: Final = {"https": 443, "http": 80}


def _configured_endpoint(config: AioConfig | None) -> str | None:
    """The runtime endpoint botocore configures for a client given none, with botocore's own
    resolver: ``AWS_ENDPOINT_URL_SAGEMAKER_RUNTIME``, ``AWS_ENDPOINT_URL``, then the active
    profile's ``services`` section and ``endpoint_url`` in the shared config file, none of them
    where ``ignore_configured_endpoint_urls`` is set: on *config*, else in the environment or
    that file. ``""``, which names no scheme, where that file cannot be read.
    """

    try:
        session = botocore.session.Session()
        ignore = getattr(config, "ignore_configured_endpoint_urls", None)

        if ignore is None:
            ignore = session.get_config_variable("ignore_configured_endpoint_urls")

        if ignore:
            return None

        provider = ConfiguredEndpointProvider(
            full_config=session.full_config,
            scoped_config=session.get_scoped_config(),
            client_name="sagemaker-runtime",
        )

        return cast(str | None, provider.provide())

    except BotoCoreError:
        return ""


def _configured_region() -> str | None:
    """The region botocore gives a client named none: ``AWS_DEFAULT_REGION``, else the active
    profile's ``region`` in the shared config file. ``None`` where that file cannot be read.
    """

    try:
        return cast(str | None, botocore.session.Session().get_config_variable("region"))

    except BotoCoreError:
        return None


def endpoint_url(
    endpoint: str | None, region_name: str | None, config: AioConfig | None = None
) -> str | None:
    """The URL the client sends to: *endpoint*, else the configured one, else the regional one.

    ``None`` when no region names the regional endpoint either.
    """

    if endpoint is not None:
        return endpoint

    configured = _configured_endpoint(config)

    if configured is not None:
        return configured

    region = region_name or _configured_region()

    return f"https://runtime.sagemaker.{region}.amazonaws.com" if region else None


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


def leg(
    endpoint: str | None,
    region_name: str | None,
    *,
    target: str,
    config: AioConfig | None = None,
) -> TransportLeg:
    """The leg to the runtime endpoint.

    ``https`` is TLS, its chain and hostname verified through the verifying HTTP session unless
    botocore's ``verify`` turns verification off (see :func:`verifies`), with a TLS 1.2 floor.
    A session class of the caller's own, named in *config*, leaves both undetermined. No policy
    context reaches aiobotocore, so a TLS 1.3 policy floor is below the leg's. ``http`` is
    plaintext, and any other scheme is undetermined; a region-less endpoint is regional
    ``https`` all the same. A proxy the *config*'s ``proxies`` name for the scheme, or else the
    environment's, carries the leg.
    """

    proxies = getattr(config, "proxies", None)
    own_session = getattr(config, "http_session_cls", AIOHTTPSession) not in (
        AIOHTTPSession,
        http_session_cls(),
    )

    url = endpoint_url(endpoint, region_name, config)
    scheme, host, port = "https", None, None

    if url is not None:
        try:
            parts = urlsplit(url)
            scheme, host, port = parts.scheme, parts.hostname, parts.port

        except ValueError:
            scheme = ""

    if proxies is not None:
        proxied = bool(proxies.get(scheme))

    else:
        proxied = scheme in _PORTS and env_proxy_set(scheme)

    encrypted = {"https": True, "http": False}.get(scheme)
    verified = None if own_session or not encrypted else verifies()

    return TransportLeg(
        target=target,
        kind="inference",
        host=host,
        channel="tcp" if proxied or not host else channel_of(host),
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=TlsFloor.TLS1_2 if encrypted else None,
        stack="python-ssl",
        policy_context=False,
        proxied=proxied,
        port=port or _PORTS.get(scheme),
    )
