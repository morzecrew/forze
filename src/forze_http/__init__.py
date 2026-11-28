"""Outbound HTTP integration for Forze."""

from forze_http.adapters.http_transport import HttpServiceTransport
from forze_http.execution.deps.configs import HttpAuthConfig, HttpServiceConfig
from forze_http.execution.deps.factories import http_service_transport
from forze_http.execution.deps.keys import HttpClientDepKey
from forze_http.execution.deps.module import HttpDepsModule
from forze_http.execution.lifecycle.pool import http_lifecycle_step
from forze_http.kernel.client import (
    HttpClient,
    HttpClientPort,
    HttpConfig,
    HttpRoutingCredentials,
    RetryAfterHeader,
    RoutedHttpClient,
)
from forze_http.observability import instrument_http_clients

from .settings import HttpSettings

# ----------------------- #

__all__ = [
    "HttpClient",
    "HttpClientDepKey",
    "HttpClientPort",
    "HttpConfig",
    "HttpSettings",
    "HttpDepsModule",
    "HttpServiceConfig",
    "HttpServiceTransport",
    "HttpAuthConfig",
    "HttpRoutingCredentials",
    "RetryAfterHeader",
    "RoutedHttpClient",
    "http_lifecycle_step",
    "http_service_transport",
    "instrument_http_clients",
]
