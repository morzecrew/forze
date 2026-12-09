"""The transport leg redis-py opens for one URL, read without I/O."""

import ssl
from collections.abc import Mapping
from typing import Any, Final

from redis.asyncio.connection import parse_url

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)
from forze.base.exceptions import exc

# ----------------------- #

_VERSIONS: Final = {
    ssl.TLSVersion.MINIMUM_SUPPORTED: TlsFloor.TLS1_0,
    ssl.TLSVersion.SSLv3: TlsFloor.TLS1_0,
    ssl.TLSVersion.TLSv1: TlsFloor.TLS1_0,
    ssl.TLSVersion.TLSv1_1: TlsFloor.TLS1_1,
    ssl.TLSVersion.TLSv1_2: TlsFloor.TLS1_2,
    ssl.TLSVersion.TLSv1_3: TlsFloor.TLS1_3,
    ssl.TLSVersion.MAXIMUM_SUPPORTED: TlsFloor.TLS1_3,
}

_CA_OPTIONS: Final = ("ssl_ca_certs", "ssl_ca_path", "ssl_ca_data")
_FLAG_OPTIONS: Final = ("ssl_include_verify_flags", "ssl_exclude_verify_flags")


def _parse(url: str) -> tuple[str, dict[str, Any]]:
    """``(scheme, options)``; refused without the URL's text, which may hold the password."""

    scheme = url.partition("://")[0].lower()

    try:
        # redis-py refuses any other scheme.
        return scheme, dict(parse_url(url))

    except ValueError:
        raise exc.configuration(
            "A Redis URL does not parse; its text is not shown.", code="redis_url_invalid"
        ) from None


def leg(url: str, *, target: str, options: Mapping[str, Any] | None = None) -> TransportLeg:
    """The leg redis-py opens for *url* and the client *options* beside it, which the URL's
    own options override, as redis-py applies them.

    ``rediss`` verifies the chain and the hostname unless ``ssl_cert_reqs=none`` or
    ``ssl_check_hostname=false`` says otherwise, on Python's default context (TLS 1.2) unless
    ``ssl_min_version`` sets a floor. A verify-flag option makes the chain undetermined.

    :param url: A ``redis://``, ``rediss://`` or ``unix://`` URL.
    :param target: What the leg is judged and exempted under.
    :param options: Client options forze passes beside the URL.
    :raises CoreException: ``configuration`` when *url* does not parse, without its text.
    """

    scheme, parsed = _parse(url)
    settings = {**(options or {}), **parsed}

    if scheme == "unix":
        return TransportLeg(
            target=target,
            kind="cache",
            host=settings.get("path") or None,
            channel="unix",
            encrypted=False,
            verifies_chain=None,
            verifies_hostname=None,
            min_tls=None,
            stack="python-ssl",
            policy_context=False,
        )

    host = settings.get("host") or "localhost"
    chain: bool | None = None
    hostname: bool | None = None
    min_tls: TlsFloor | None = None

    if scheme == "rediss":
        reqs = settings.get("ssl_cert_reqs", "required")
        # redis-py takes an ``ssl.VerifyMode`` as well as its name.
        named = reqs.name.removeprefix("CERT_") if isinstance(reqs, ssl.VerifyMode) else reqs
        requirement = str(named).lower()
        chain = {"none": False, "optional": True, "required": True}.get(requirement)

        # A verify flag can loosen what the chain check accepts; redis-py applies none it reads
        # as unset (``None``, empty).
        if chain and any(settings.get(name) for name in _FLAG_OPTIONS):
            chain = None

        # redis-py checks no hostname without a certificate requirement.
        check = settings.get("ssl_check_hostname", True)
        hostname = False if requirement == "none" else check if isinstance(check, bool) else None
        version = settings.get("ssl_min_version")
        min_tls = TlsFloor.TLS1_2 if version is None else _floor(version)

    return TransportLeg(
        target=target,
        kind="cache",
        host=host,
        channel=channel_of(host),
        encrypted=scheme == "rediss",
        verifies_chain=chain,
        verifies_hostname=hostname,
        min_tls=min_tls,
        stack="python-ssl",
        policy_context=False,
    )


def _floor(version: object) -> TlsFloor | None:
    if not isinstance(version, int):
        return None

    try:
        return _VERSIONS.get(ssl.TLSVersion(version))

    except ValueError:
        return None


def client_options(url: str, policy: TransportPolicy) -> dict[str, Any]:
    """Client options that fill in what *policy* asks for and a ``rediss`` *url* leaves unset:
    ``ssl_ca_certs`` from a CA file, which redis-py adds to the system's anchors, and
    ``ssl_min_version`` from a TLS 1.3 floor.

    :returns: Keyword arguments for the pool; empty without a request or off TLS.
    """

    if not policy.asks_for_context:
        return {}

    scheme, parsed = _parse(url)

    if scheme != "rediss":
        return {}

    fills: dict[str, Any] = {}

    if policy.ca_file is not None and not any(name in parsed for name in _CA_OPTIONS):
        fills["ssl_ca_certs"] = policy.ca_file

    if policy.min_tls is TlsFloor.TLS1_3 and "ssl_min_version" not in parsed:
        fills["ssl_min_version"] = ssl.TLSVersion.TLSv1_3

    return fills
