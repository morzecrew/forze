"""The transport leg libpq opens for one connection string, read without I/O.

libpq reads a setting from the connection string first, then from a service file, then from
its ``PG*`` environment variable. The service file is not read here: a setting that only a
service file could supply is unknown, never assumed.
"""

import os
from typing import Final

import psycopg
from psycopg import pq
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from forze.application.contracts.transport import (
    Channel,
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)
from forze.base.exceptions import exc

# ----------------------- #

_ENV: Final = {
    "host": "PGHOST",
    "hostaddr": "PGHOSTADDR",
    "sslmode": "PGSSLMODE",
    "sslrootcert": "PGSSLROOTCERT",
    "ssl_min_protocol_version": "PGSSLMINPROTOCOLVERSION",
}

_VERSIONS: Final = {
    "TLSv1": TlsFloor.TLS1_0,
    "TLSv1.1": TlsFloor.TLS1_1,
    "TLSv1.2": TlsFloor.TLS1_2,
    "TLSv1.3": TlsFloor.TLS1_3,
}

# sslmode: (encrypted, verifies_chain, verifies_hostname). ``require`` verifies the chain only
# when a root certificate file exists, which is not read here.
_MODES: Final[dict[str, tuple[bool | None, bool | None, bool | None]]] = {
    "disable": (False, None, None),
    "allow": (None, False, False),
    "prefer": (None, False, False),
    "require": (True, None, False),
    "verify-ca": (True, True, False),
    "verify-full": (True, True, True),
}

_UNKNOWN: Final = object()


def _settings(dsn: str) -> tuple[dict[str, str], bool]:
    try:
        parsed = conninfo_to_dict(dsn)

    except psycopg.Error:
        # psycopg quotes the text around the fault, which may be the password.
        raise exc.configuration(
            "A Postgres connection string does not parse; its text is not shown.",
            code="postgres_dsn_invalid",
        ) from None

    params = {key: value for key, value in parsed.items() if value}
    service = bool(params.get("service") or os.environ.get("PGSERVICE"))

    return {key: str(value) for key, value in params.items()}, service


def _setting(params: dict[str, str], service: bool, name: str) -> object:
    """The value libpq will use: the string's, else unknown under a service, else the variable's."""

    if name in params:
        return params[name]

    if service:
        return _UNKNOWN

    return os.environ.get(_ENV[name]) or None


def _channel(hosts: object) -> tuple[str | None, Channel]:
    # libpq's default host on this platform is a Unix socket directory.
    if hosts is None:
        return None, "unix"

    if not isinstance(hosts, str):
        return None, "tcp"

    # "@name" is an abstract Unix socket.
    channels = {
        "unix" if host.startswith("@") else channel_of(host) for host in hosts.split(",") if host
    } or {"unix"}

    return hosts, channels.pop() if len(channels) == 1 else "tcp"


def leg(dsn: str, *, target: str) -> TransportLeg:
    """The leg libpq opens for *dsn*: its effective ``sslmode`` (``prefer`` when unset), its
    hosts (a socket directory is a Unix leg, which libpq never encrypts), and its TLS floor.

    :param dsn: A conninfo string or URI.
    :param target: What the leg is judged and exempted under.
    :raises CoreException: ``configuration`` when *dsn* does not parse, without its text.
    """

    params, service = _settings(dsn)
    address = _setting(params, service, "hostaddr")
    host, channel = _channel(address if address is not None else _setting(params, service, "host"))
    encrypted: bool | None = False
    chain: bool | None = None
    hostname: bool | None = None
    min_tls: TlsFloor | None = None

    if channel != "unix":
        mode = _setting(params, service, "sslmode")
        encrypted, chain, hostname = _MODES.get(
            "prefer" if mode is None else mode if isinstance(mode, str) else "",
            (None, None, None),
        )

        if encrypted is not False:
            version = _setting(params, service, "ssl_min_protocol_version")

            if version is None:
                # libpq 14 and later default to TLS 1.2.
                min_tls = TlsFloor.TLS1_2 if pq.version() >= 140000 else None

            elif isinstance(version, str):
                min_tls = _VERSIONS.get(version)

    return TransportLeg(
        target=target,
        kind="database",
        host=host,
        channel=channel,
        encrypted=encrypted,
        verifies_chain=chain,
        verifies_hostname=hostname,
        min_tls=min_tls,
        stack="libpq",
        policy_context=False,
    )


def apply(dsn: str, policy: TransportPolicy) -> str:
    """*dsn* with what *policy* asks for and libpq would leave unset: ``sslrootcert`` from a CA
    file, ``ssl_min_protocol_version`` from a TLS 1.3 floor.

    A value the string, the environment or a service file may set is kept, a weaker one included,
    so the leg reports it. Without a request *dsn* is returned unchanged.
    """

    if not policy.asks_for_context:
        return dsn

    params, service = _settings(dsn)
    fills: dict[str, str] = {}

    if policy.ca_file is not None and _setting(params, service, "sslrootcert") is None:
        fills["sslrootcert"] = policy.ca_file

    if (
        policy.min_tls is TlsFloor.TLS1_3
        and _setting(params, service, "ssl_min_protocol_version") is None
    ):
        fills["ssl_min_protocol_version"] = "TLSv1.3"

    return make_conninfo(dsn, **fills) if fills else dsn
