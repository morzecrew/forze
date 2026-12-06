from collections.abc import Mapping
from datetime import timedelta
from typing import Any, final

import attrs
from aiobotocore.config import AioConfig
from pydantic import SecretStr

from forze.application.integrations.storage.client import (
    ObjectStorageHead,
    ObjectStorageListedObject,
)
from forze.base.exceptions import exc
from forze.base.serialization.pydantic import pydantic_secret_converter

from .http_session import PinnedSessionAioConfig, http_session_cls

# ----------------------- #

S3Head = ObjectStorageHead
S3ListedObject = ObjectStorageListedObject

# ....................... #

_DEFAULT_RETRIES: Mapping[str, Any] = {"max_attempts": 3, "mode": "adaptive"}

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class S3Config:
    """S3 optional configuration (botocore config).

    *region_name* is optional: when ``None``, no region reaches the botocore
    config and botocore's chain resolves it (``AWS_REGION`` /
    ``AWS_DEFAULT_REGION``, shared profile, IMDS). With no region resolvable
    anywhere, botocore's ``NoRegionError`` surfaces through the normal error
    mapping. :meth:`S3Client.create_bucket` uses the chain-**resolved** region
    of the live client for its ``LocationConstraint`` when no region is
    configured here.

    *signature_version* defaults to ``s3v4``. Left to botocore, a client with no region
    resolvable signs presigned URLs with the legacy SigV2 query auth, which AWS regions
    opened since 2014 refuse and some S3-compatible servers read as an anonymous request.
    """

    region_name: str | None = None
    signature_version: str | None = None
    user_agent: str | None = None
    user_agent_extra: str | None = None
    connect_timeout: timedelta | None = None
    read_timeout: timedelta | None = None
    parameter_validation: bool | None = None
    max_pool_connections: int | None = None
    proxies: Mapping[str, str] | None = None
    proxies_config: Mapping[str, Any] | None = None
    s3: Mapping[str, Any] | None = None
    retries: Mapping[str, Any] | None = None
    client_cert: str | tuple[str, str] | None = None
    inject_host_prefix: bool | None = None
    use_dualstack_endpoint: bool | None = None
    use_fips_endpoint: bool | None = None
    ignore_configured_endpoint_urls: bool | None = None
    tcp_keepalive: bool | None = None
    request_min_compression_size_bytes: int | None = None

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.connect_timeout is not None and self.connect_timeout.total_seconds() <= 0:
            raise exc.configuration("Connect timeout must be positive")

        if self.read_timeout is not None and self.read_timeout.total_seconds() <= 0:
            raise exc.configuration("Read timeout must be positive")

    # ....................... #

    def to_aio_config(self) -> AioConfig:
        """Build the ``aiobotocore`` client config, connecting through :func:`http_session_cls`."""

        params = attrs.asdict(self, filter=lambda _attr, value: value is not None)
        params["retries"] = params.get("retries") or dict(_DEFAULT_RETRIES)
        params.setdefault("signature_version", "s3v4")

        for key in ("connect_timeout", "read_timeout"):
            val = params.get(key)

            if isinstance(val, timedelta):
                params[key] = val.total_seconds()

        return PinnedSessionAioConfig(http_session_cls=http_session_cls(), **params)


# ....................... #


@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class S3ConnectionOpts:
    """S3 connection options.

    Static credentials are optional: when both *access_key_id* and
    *secret_access_key* are ``None``, the client defers to botocore's default
    credential chain (environment variables, shared config/credentials files,
    container/instance roles). Providing only one of the two is rejected.

    *session_token* goes with a temporary key pair (STS ``AssumeRole`` and stores
    that copy it) and is refused without the pair: it cannot sign alone, and the
    chain would pair it with credentials it does not belong to. It is not
    refreshed; once it expires, calls fail with the store's ``ExpiredToken``.
    """

    endpoint: str
    access_key_id: str | None = attrs.field(default=None, repr=False)
    secret_access_key: SecretStr | None = attrs.field(
        default=None,
        repr=False,
        converter=attrs.converters.optional(pydantic_secret_converter),
    )
    session_token: SecretStr | None = attrs.field(
        default=None,
        repr=False,
        converter=attrs.converters.optional(pydantic_secret_converter),
    )
    config: AioConfig | None = attrs.field(default=None, repr=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if (self.access_key_id is None) != (self.secret_access_key is None):
            raise exc.configuration(
                "S3 static credentials require both access_key_id and "
                "secret_access_key; provide both or neither (credential chain)"
            )

        if self.session_token is not None and self.access_key_id is None:
            raise exc.configuration(
                "S3 session_token requires access_key_id and secret_access_key; "
                "a session token cannot sign without its key pair"
            )

        if self.session_token is not None and not self.session_token.get_secret_value().strip():
            raise exc.configuration(
                "S3 session_token is blank; pass the token issued with the key pair, or None"
            )
