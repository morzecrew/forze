"""The ``aiobotocore`` HTTP session an AWS client connects through.

forze_s3, forze_sqs, forze_kms.aws and forze_inference.sagemaker each carry an identical copy,
since no integration package imports another.
"""

import ssl
from typing import Any, Self

import aiobotocore
from aiobotocore.config import AioConfig
from aiobotocore.httpsession import AIOHTTPSession
from aiohttp import ClientRequest, TCPConnector
from botocore.config import Config
from botocore.httpsession import (
    InvalidProxiesConfigError,
    ProxyConfiguration,
    create_urllib3_context,
    get_cert_path,
)

from forze.base.exceptions import exc

# ----------------------- #

_STOCK_SESSION_FROM = (3, 9)
"""The ``aiobotocore`` release from which the stock session is used unchanged.

:class:`VerifyingAIOHTTPSession` is written against the synchronous ``_create_connector``
of ``aiobotocore`` 2.13 through 3.7.
"""

_UNSUPPORTED = (3, 8)
"""The ``aiobotocore`` release line neither session serves."""

_PROXY_HOOK = "_update_proxy_auth_header_and_build_proxy_req"
"""The aiohttp connector method :class:`_ProxyTLSConnector` overrides, present from aiohttp 3.13.3."""

# ....................... #


class _ProxyTLSConnector(TCPConnector):
    """A connector that opens an HTTPS proxy's TLS with its own context, apart from the endpoint's."""

    def __init__(self, *args: Any, proxy_ssl: ssl.SSLContext | None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.__proxy_ssl = proxy_ssl

    def _update_proxy_auth_header_and_build_proxy_req(self, req: ClientRequest) -> ClientRequest:
        proxy_req = super()._update_proxy_auth_header_and_build_proxy_req(req)

        if self.__proxy_ssl is not None:
            proxy_req._ssl = self.__proxy_ssl

        return proxy_req


# ....................... #


class VerifyingAIOHTTPSession(AIOHTTPSession):
    """An ``AIOHTTPSession`` that checks the endpoint's certificate and hostname.

    With ``verify`` set, the endpoint's TLS requires a certificate that chains to the CA
    bundle ``verify`` names (botocore's bundle for ``True``) and names the host, directly
    and through a proxy alike. An HTTPS proxy's own TLS is checked the same way, also
    trusting ``proxy_ca_bundle``, and presents ``proxy_client_cert`` rather than the
    endpoint's ``client_cert``. With ``verify`` false the stock session runs unchanged.
    """

    # Set by ``AIOHTTPSession.__init__``; its stubs declare none of them.
    _verify: bool | str
    _cert_file: str | None
    _key_file: str | None
    _max_pool_connections: int
    _connector_args: dict[str, Any]
    _proxy_config: ProxyConfiguration

    # ....................... #

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Build the session as ``AIOHTTPSession`` does.

        :raises CoreException: ``configuration`` when the installed aiohttp is older than
            3.13.3, whose connector lacks the method an HTTPS proxy's own context needs.
        """

        if not hasattr(TCPConnector, _PROXY_HOOK):
            raise exc.configuration(
                "The AWS clients' HTTP session needs aiohttp 3.13.3 or later",
                code="aws_http_session_unsupported",
            )

        super().__init__(*args, **kwargs)

    # ....................... #

    def _create_connector(self, proxy_url: str | None) -> TCPConnector:
        if not self._verify:
            return super()._create_connector(proxy_url)  # type: ignore[misc]

        endpoint_ssl = self.__verify_context()

        if self._cert_file:
            endpoint_ssl.load_cert_chain(self._cert_file, self._key_file)

        return _ProxyTLSConnector(
            limit=self._max_pool_connections,
            ssl=endpoint_ssl,
            proxy_ssl=self.__proxy_context() if proxy_url else None,
            **self._connector_args,
        )

    # ....................... #

    def __verify_context(self) -> ssl.SSLContext:
        context = create_urllib3_context()
        context.check_hostname = True
        ca_certs = get_cert_path(self._verify)  # type: ignore[arg-type]

        if ca_certs:
            context.load_verify_locations(ca_certs)

        return context

    # ....................... #

    def __proxy_context(self) -> ssl.SSLContext:
        settings = self._proxy_config.settings
        ca_bundle = settings.get("proxy_ca_bundle")
        client_cert = settings.get("proxy_client_cert")
        context = self.__verify_context()

        try:
            if ca_bundle is not None:
                context.load_verify_locations(cafile=ca_bundle)

            if isinstance(client_cert, tuple):
                context.load_cert_chain(client_cert[0], keyfile=client_cert[1])

            elif isinstance(client_cert, str):
                context.load_cert_chain(client_cert)

        except OSError as e:
            raise InvalidProxiesConfigError(error=e) from e

        return context


# ....................... #


class PinnedSessionAioConfig(AioConfig):
    """An ``AioConfig`` whose :meth:`merge` keeps its ``http_session_cls`` and ``connector_args``."""

    def __init__(
        self,
        *,
        http_session_cls: type[AIOHTTPSession],
        connector_args: dict[str, Any] | None = None,
        **options: Any,
    ) -> None:
        super().__init__(
            connector_args=connector_args, http_session_cls=http_session_cls, **options
        )
        self.__session_cls = http_session_cls
        self.__connector_args = connector_args

    def merge(self, other_config: Config) -> Self:
        """Return this config with *other_config*'s options over it, as the same class.

        :param other_config: The config whose options take precedence, except the session
            class and connector arguments.
        :returns: A new config with this config's session class and connector arguments,
            whatever either config records for them.
        """

        options = {
            **self._user_provided_options,  # type: ignore[attr-defined]
            **other_config._user_provided_options,  # type: ignore[attr-defined]
            "http_session_cls": self.__session_cls,
            "connector_args": self.__connector_args,
        }

        return type(self)(**options)


# ....................... #


def http_session_cls() -> type[AIOHTTPSession]:
    """Return the HTTP session class for the installed ``aiobotocore``.

    :returns: :class:`VerifyingAIOHTTPSession`, or the stock ``AIOHTTPSession`` from the
        release :data:`_STOCK_SESSION_FROM` names.
    :raises CoreException: ``configuration`` on ``aiobotocore`` 3.8.
    """

    installed = tuple(int(part) for part in aiobotocore.__version__.split(".")[:2])

    if installed >= _STOCK_SESSION_FROM:
        return AIOHTTPSession

    if installed == _UNSUPPORTED:
        raise exc.configuration(
            "The AWS clients do not support aiobotocore 3.8; install 3.9 or later",
            code="aws_http_session_unsupported",
        )

    return VerifyingAIOHTTPSession
