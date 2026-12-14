"""The transport legs a DuckDB instance opens, read without I/O.

DuckDB opens them itself, with its own TLS (``httpfs`` and the ``postgres`` extension's libpq),
and takes no context forze builds: no leg here runs on the policy's context.
"""

import os
from collections.abc import Iterable, Mapping
from itertools import zip_longest
from typing import Any, Final
from urllib.parse import urlsplit

import attrs
from pydantic import BaseModel

from forze.application.contracts.transport import (
    Channel,
    TlsFloor,
    TransportLeg,
    channel_of,
    env_proxy_set,
)

from .credentials import GcsSecretPayload, S3SecretPayload
from .sources import CsvSource, DeltaSource, DuckDbSource, IcebergSource, JsonSource, ParquetSource

# ----------------------- #

DEFAULT_EXTENSION_REPOSITORY: Final = "http://extensions.duckdb.org"
"""Where ``INSTALL`` downloads from unless ``custom_extension_repository`` names another
repository. DuckDB fetches ``httpfs`` from it over plain HTTP."""

_IMPLEMENTATION: Final = "httpfs_client_implementation"
_VERIFICATION: Final = "enable_server_cert_verification"
_PROXY: Final = "http_proxy"

_PORTS: Final = {"http": 80, "https": 443}

# sslmode: (encrypted, verifies_chain, verifies_hostname), as libpq reads it. ``prefer``, the
# default, falls back to plaintext where the server refuses TLS or the handshake fails.
_PG_MODES: Final[dict[str, tuple[bool | None, bool | None, bool | None]]] = {
    "disable": (False, None, None),
    "allow": (None, False, False),
    "prefer": (None, False, False),
    "require": (True, None, False),
    "verify-ca": (True, True, False),
    "verify-full": (True, True, True),
}

_PG_VERSIONS: Final = {
    "TLSv1": TlsFloor.TLS1_0,
    "TLSv1.1": TlsFloor.TLS1_1,
    "TLSv1.2": TlsFloor.TLS1_2,
    "TLSv1.3": TlsFloor.TLS1_3,
}

# ....................... #


@attrs.frozen
class Httpfs:
    """What ``httpfs`` does on every HTTP(S) leg of one instance, read from its connect-time
    settings and the statements it runs."""

    verifies: bool | None
    """Whether an HTTPS leg verifies the peer's chain and hostname. The default client (curl)
    always does, whatever ``enable_server_cert_verification`` says; ``httplib`` only with that
    setting on. ``None`` when a statement names either setting."""

    proxy: bool
    """Whether a ``http_proxy`` setting may carry the legs, as the environment's proxy does."""


def _settings(connect_config: Mapping[str, Any] | None) -> dict[str, Any]:
    # DuckDB reads a setting's name in any case.
    return {str(name).lower(): value for name, value in (connect_config or {}).items()}


def httpfs(connect_config: Mapping[str, Any] | None, statements: Iterable[str] = ()) -> Httpfs:
    """Read :class:`Httpfs` from *connect_config* and the raw *statements* the instance runs.

    :param connect_config: The options passed to ``duckdb.connect``.
    :param statements: SQL forze does not compile: a setting one of them names is not read.
    """

    config = _settings(connect_config)
    sql = "\n".join(statements).lower()
    verification = config.get(_VERIFICATION, False)
    verifies: bool | None = True

    if _IMPLEMENTATION in sql or _VERIFICATION in sql:
        verifies = None

    elif str(config.get(_IMPLEMENTATION, "default")).lower() == "httplib":
        # A string DuckDB would parse as a flag is not read here.
        verifies = verification if isinstance(verification, bool) else None

    return Httpfs(verifies=verifies, proxy=bool(config.get(_PROXY)) or _PROXY in sql)


# ....................... #


def http_leg(url: str, *, target: str, kind: str, settings: Httpfs) -> TransportLeg:
    """The leg ``httpfs`` opens to an ``http``/``https`` *url*.

    HTTPS accepts TLS 1.2 and up on either client. Any other scheme, or a URL that does not
    parse, is undetermined.
    """

    try:
        parts = urlsplit(url)
        scheme, host = parts.scheme, parts.hostname
        port = _PORTS.get(scheme) if parts.port is None else parts.port

    except ValueError:
        scheme, host, port = "", None, None

    encrypted = {"https": True, "http": False}.get(scheme)
    proxied = encrypted is not None and (settings.proxy or env_proxy_set(scheme))
    verifies = settings.verifies if encrypted else None

    return TransportLeg(
        target=target,
        kind=kind,
        host=host,
        channel="tcp" if proxied or not host else channel_of(host),
        encrypted=encrypted,
        verifies_chain=verifies,
        verifies_hostname=verifies,
        min_tls=TlsFloor.TLS1_2 if encrypted else None,
        stack="duckdb",
        policy_context=False,
        proxied=proxied,
        port=port,
    )


def extension_leg(
    connect_config: Mapping[str, Any] | None, *, target: str, settings: Httpfs
) -> TransportLeg | None:
    """The leg ``INSTALL`` opens to the extension repository, ``None`` for a local directory,
    named by a path or a ``file:`` URI."""

    repository = str(
        _settings(connect_config).get("custom_extension_repository") or DEFAULT_EXTENSION_REPOSITORY
    )

    # DuckDB reads a file: URI from the local filesystem, whatever host it names.
    if "://" not in repository or repository.lower().startswith("file:"):
        return None

    return http_leg(repository, target=target, kind="extensions", settings=settings)


def store_leg(payload: BaseModel, *, target: str, settings: Httpfs) -> TransportLeg:
    """The leg to the object store a typed credential *payload* names.

    S3 reaches ``endpoint`` (``s3.amazonaws.com`` by default) over HTTPS unless ``use_ssl`` is
    off; an endpoint carrying a scheme of its own is undetermined. GCS reaches
    ``storage.googleapis.com`` over HTTPS.
    """

    url = ""

    if isinstance(payload, GcsSecretPayload):
        url = "https://storage.googleapis.com"

    elif isinstance(payload, S3SecretPayload):
        endpoint = payload.endpoint or "s3.amazonaws.com"
        scheme = "http" if payload.use_ssl is False else "https"
        url = "" if "://" in endpoint else f"{scheme}://{endpoint}"

    return http_leg(url, target=target, kind="storage", settings=settings)


def source_leg(source: str | DuckDbSource, *, target: str, settings: Httpfs) -> TransportLeg | None:
    """The leg a typed source with an ``http(s)`` path opens; ``None`` for any other source.

    A raw scan expression is not read. A Delta table is read by the ``delta`` extension's own
    client, so its leg's TLS facts are undetermined.
    """

    if isinstance(source, (ParquetSource, CsvSource, JsonSource)):
        path = source.path

    elif isinstance(source, IcebergSource):
        path = source.metadata_path

    elif isinstance(source, DeltaSource):
        path = source.table_path

    else:
        return None

    if not path.startswith(("http://", "https://")):
        return None

    leg = http_leg(path, target=target, kind="http", settings=settings)

    if isinstance(source, DeltaSource) and leg.encrypted:
        return attrs.evolve(leg, verifies_chain=None, verifies_hostname=None, min_tls=None)

    return leg


def _is_socket(name: str) -> bool:
    """Whether libpq reaches host *name* over a Unix socket: empty, a path, or ``@name``."""

    return not name or name.startswith(("/", "@"))


def _pg_channel(hosts: str, addresses: str | None, service: bool) -> tuple[Channel | None, bool]:
    """``(channel, mixed)`` for the hosts libpq tries in turn, each with its own
    ``hostaddr`` entry: a set address is a TCP connection to it, else an empty host, a path or
    ``@name`` is a Unix socket, and a name a network host. ``mixed`` is a list holding a Unix
    socket and a network host, which no single local-leg declaration covers.

    Under a *service*, whose file may set ``hostaddr``, the channel is ``tcp`` where every host
    is a network host, and ``None``, undetermined, where one may be a Unix socket."""

    names = hosts.split(",")

    if service:
        return (None if any(map(_is_socket, names)) else "tcp"), False

    channels: set[Channel] = {
        channel_of(address) if address else "unix" if _is_socket(name) else channel_of(name)
        for address, name in zip_longest(
            addresses.split(",") if addresses else [], names, fillvalue=""
        )
    }

    if "unix" in channels and len(channels) > 1:
        return "tcp", True

    return channels.pop() if len(channels) == 1 else "tcp", False


def metadata_leg(host: str, port: int, *, target: str) -> TransportLeg:
    """The leg the ``postgres`` extension's libpq opens to a DuckLake's metadata database.

    The extension sets no ``sslmode``: libpq reads ``PGSSLMODE``, else ``prefer``, and its floor
    from ``PGSSLMINPROTOCOLVERSION``, else TLS 1.2. It sets no ``hostaddr`` either, so libpq
    connects to ``PGHOSTADDR`` where it is set, over TCP, whatever *host* names. A *host* list
    is tried in turn: one holding a Unix socket and a network host may connect in plaintext.

    libpq reads each of these settings from the service file ``PGSERVICE`` names before its
    variable. That file is not read here, so under a service each is undetermined.
    """

    service = bool(os.environ.get("PGSERVICE"))
    channel, mixed = _pg_channel(host, os.environ.get("PGHOSTADDR"), service)
    mode = None if service else os.environ.get("PGSSLMODE") or "prefer"
    encrypted, chain, hostname = _PG_MODES.get(mode or "", (None, None, None))

    version = os.environ.get("PGSSLMINPROTOCOLVERSION")
    floor = None if service else TlsFloor.TLS1_2 if version is None else _PG_VERSIONS.get(version)

    if channel == "unix" or mixed:
        # libpq never encrypts a Unix socket, which a mixed list may connect over.
        encrypted, chain, hostname = False, None, None

    return TransportLeg(
        target=target,
        kind="database",
        host=host,
        channel=channel or "tcp",
        encrypted=encrypted,
        verifies_chain=chain,
        verifies_hostname=hostname,
        min_tls=None if encrypted is False else floor,
        stack="libpq",
        policy_context=False,
        port=None if channel == "unix" else port,
    )


def vended_store_leg(*, target: str) -> TransportLeg:
    """The leg to the store an Iceberg catalog vends credentials for: its endpoint comes from
    the catalog when a table loads, so nothing about it is known before."""

    return TransportLeg(
        target=target,
        kind="storage",
        host=None,
        channel="tcp",
        encrypted=None,
        verifies_chain=None,
        verifies_hostname=None,
        min_tls=None,
        stack="duckdb",
        policy_context=False,
    )
