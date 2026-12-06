"""The transport leg libpq opens for one connection string, read without I/O.

libpq reads a setting from the connection string first, then from a service file, then from
its ``PG*`` environment variable. The service file is not read here: a setting that only a
service file could supply is unknown, never assumed.
"""

import os
from functools import cache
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
    "gssencmode": "PGGSSENCMODE",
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

    # An explicitly empty value is kept: it is set, so libpq does not read the variable.
    params = {key: str(value) for key, value in parsed.items() if value is not None}
    service = bool(params.get("service") or os.environ.get("PGSERVICE"))

    return params, service


def _setting(params: dict[str, str], service: bool, name: str) -> object:
    """The value libpq will use: the string's, else unknown under a service, else the variable's."""

    if name in params:
        return params[name]

    if service:
        return _UNKNOWN

    return os.environ.get(_ENV[name]) or None


def _is_socket(name: str) -> bool:
    """Whether libpq reaches host *name* over a Unix socket: empty, a path, or ``@name``."""

    return not name or name.startswith(("/", "@"))


def _channel(hosts: object, addresses: object) -> tuple[str | None, Channel | None, bool]:
    """``(host, channel, mixed)`` for the hosts libpq tries in turn.

    Each host is judged with its own ``hostaddr`` entry: a set address is a TCP connection to
    it, else an empty host is libpq's default Unix socket directory, a path or ``@name`` is a
    Unix socket, and a name is a network host. ``mixed`` is a list holding a Unix socket and a
    network host, which no single local-leg declaration covers.

    Where a service file may set either, the channel is ``tcp`` when it is TCP whatever the file
    sets, and ``None``, undetermined, when it may be a Unix socket, over which libpq ignores
    ``sslmode``.
    """

    shown = next((value for value in (hosts, addresses) if isinstance(value, str) and value), None)
    addrs = addresses.split(",") if isinstance(addresses, str) and addresses else []

    if hosts is _UNKNOWN and not (addrs and all(addrs)):
        return shown, None, False

    if addresses is _UNKNOWN:
        names = hosts.split(",") if isinstance(hosts, str) else [""]

        # An address the file adds is TCP, and a network host without one is TCP too.
        return shown, (None if any(map(_is_socket, names)) else "tcp"), False

    # Every host has an address of its own here, so its name decides nothing.
    names = hosts.split(",") if isinstance(hosts, str) else [""]
    channels: set[Channel] = set()

    # With addresses, libpq tries one host per address and refuses a list of another length.
    for index in range(len(addrs) or len(names)):
        address = addrs[index] if index < len(addrs) else ""
        name = names[index] if index < len(names) else ""

        if address:
            channels.add(channel_of(address))

        else:
            channels.add("unix" if _is_socket(name) else channel_of(name))

    if "unix" in channels and len(channels) > 1:
        return shown, "tcp", True

    return shown, channels.pop() if len(channels) == 1 else "tcp", False


@cache
def _default_gssencmode() -> str:
    """libpq's own ``gssencmode`` default, ``prefer`` in a build with GSSAPI, read without I/O."""

    for option in pq.Conninfo.get_defaults():
        if option.keyword == b"gssencmode" and option.compiled is not None:
            return option.compiled.decode()

    return "disable"


def _gss_possible(params: dict[str, str], service: bool) -> bool:
    """Whether libpq may encrypt with GSSAPI, which it prefers to TLS whatever ``sslmode``
    says: the ``gssencmode`` in effect, or one a service file may set, is not ``disable``."""

    mode = _setting(params, service, "gssencmode")

    return (_default_gssencmode() if mode is None else mode) != "disable"


def leg(dsn: str, *, target: str) -> TransportLeg:
    """The leg libpq opens for *dsn*: its effective ``sslmode`` (``prefer`` when unset, or
    ``verify-full`` when ``sslrootcert`` is ``system`` on libpq 16 and later), its
    hosts (a socket directory is a Unix leg, which libpq never encrypts), and its TLS floor.

    Its TLS facts are undetermined where a service file may make it a Unix socket. Where GSSAPI
    encryption may carry it in place of TLS, whether it is TLS is undetermined, and the TLS it
    asks for keeps its facts.

    :param dsn: A conninfo string or URI.
    :param target: What the leg is judged and exempted under.
    :raises CoreException: ``configuration`` when *dsn* does not parse, without its text.
    """

    params, service = _settings(dsn)
    host, channel, mixed = _channel(
        _setting(params, service, "host"), _setting(params, service, "hostaddr")
    )
    encrypted: bool | None = False
    chain: bool | None = None
    hostname: bool | None = None
    min_tls: TlsFloor | None = None

    if channel is None:
        encrypted = None

    # A list with a Unix socket in it may connect in plaintext, and no declaration covers it.
    elif channel != "unix" and not mixed:
        mode = _setting(params, service, "sslmode")

        if mode is None:
            # libpq 16 and later default to verify-full with the system's roots.
            system = _setting(params, service, "sslrootcert") == "system"
            mode = "verify-full" if system and pq.version() >= 160000 else "prefer"

        encrypted, chain, hostname = _MODES.get(
            mode if isinstance(mode, str) else "", (None, None, None)
        )

        if encrypted is not False:
            version = _setting(params, service, "ssl_min_protocol_version")

            if version is None:
                # libpq 14 and later default to TLS 1.2.
                min_tls = TlsFloor.TLS1_2 if pq.version() >= 140000 else None

            elif isinstance(version, str):
                min_tls = _VERSIONS.get(version)

        # libpq prefers GSSAPI encryption to TLS whatever sslmode says. The TLS asked for keeps
        # its facts, so a declared local leg is still held to them.
        if _gss_possible(params, service):
            encrypted = None

    return TransportLeg(
        target=target,
        kind="database",
        host=host,
        channel=channel or "tcp",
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
