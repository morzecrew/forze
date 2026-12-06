"""The transport leg pymongo opens for one connection string, read without I/O.

A ``mongodb+srv`` host is never resolved here. Its options are client-wide, so one leg covers
every member of a replica set, and the TXT record of an SRV name may carry no TLS option.
"""

from typing import Any, Final

from pymongo.errors import ConfigurationError
from pymongo.uri_parser_shared import split_hosts, split_options

from forze.application.contracts.transport import (
    Channel,
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)
from forze.base.exceptions import exc

# ----------------------- #

_SRV: Final = "mongodb+srv://"
_PLAIN: Final = "mongodb://"

_TLS_FILES: Final = (
    "tlscertificatekeyfile",
    "tlscertificatekeyfilepassword",
    "tlscafile",
    "tlscrlfile",
)
_TLS_FLAGS: Final = (
    "tlsallowinvalidcertificates",
    "tlsallowinvalidhostnames",
    "tlsdisableocspendpointcheck",
)


def _parse(uri: str) -> tuple[bool, list[str], Any]:
    """``(srv, hosts, options)``; refused without the string's text, which holds the password."""

    srv = uri.startswith(_SRV)

    try:
        if not srv and not uri.startswith(_PLAIN):
            raise ValueError

        rest = uri[len(_SRV if srv else _PLAIN) :]
        authority, _, tail = rest.partition("/")
        hosts = authority.rpartition("@")[2]
        query = tail.partition("?")[2]
        # Unvalidated: validation opens a named CA file, and a leg is read without I/O.
        options = split_options(query, validate=False) if query else {}
        nodes = [hosts] if srv else [host for host, _ in split_hosts(hosts)]

    except (ConfigurationError, ValueError):
        raise exc.configuration(
            "A MongoDB connection string does not parse; its text is not shown.",
            code="mongo_uri_invalid",
        ) from None

    return srv, nodes, options


def _flag(options: Any, name: str, default: bool | None) -> bool | None:
    """A boolean option as pymongo reads it; a value it would refuse is unknown."""

    value = options.get(name)

    if value is None:
        return default

    return {"true": True, "false": False}.get(str(value).lower())


def _tls(options: Any, srv: bool) -> bool | None:
    """Whether pymongo turns TLS on: ``tls`` when it is set; otherwise on when a TLS file option
    is set or a TLS flag is set to false, as pymongo implies it, and on for ``mongodb+srv``."""

    if options.get("tls") is not None:
        return _flag(options, "tls", srv)

    if any(options.get(name) for name in _TLS_FILES):
        return True

    if any(_flag(options, name, None) is False for name in _TLS_FLAGS):
        return True

    return srv


def leg(uri: str, *, target: str) -> TransportLeg:
    """The leg pymongo opens for *uri*: ``tls`` (on by default for ``mongodb+srv``, and implied by
    the TLS options pymongo reads that way), and what
    ``tlsInsecure``, ``tlsAllowInvalidCertificates`` and ``tlsAllowInvalidHostnames`` turn off.

    The async client verifies on Python's ``ssl``, whose floor is TLS 1.2; pymongo has no
    option that raises it.

    :param uri: A ``mongodb://`` or ``mongodb+srv://`` connection string.
    :param target: What the leg is judged and exempted under.
    :raises CoreException: ``configuration`` when *uri* does not parse, without its text.
    """

    srv, nodes, options = _parse(uri)
    tls = _tls(options, srv)
    channels = {channel_of(node) for node in nodes}
    # A resolved SRV name is a list of remote hosts.
    channel: Channel = "tcp" if srv or len(channels) != 1 else channels.pop()
    encrypted: bool | None = tls
    chain: bool | None = None
    hostname: bool | None = None

    if tls:
        # Whether pymongo wraps a Unix socket in TLS is not something its options show.
        encrypted = None if channel == "unix" else True
        no_chain = _flag(options, "tlsallowinvalidcertificates", False)
        no_hostname = _flag(options, "tlsallowinvalidhostnames", False)
        chain = None if no_chain is None else not no_chain

        # Without chain verification pymongo checks no hostname either.
        if no_chain:
            hostname = False

        elif no_chain is not None and no_hostname is not None:
            hostname = not no_hostname

    return TransportLeg(
        target=target,
        kind="database",
        host=",".join(nodes),
        channel=channel,
        encrypted=encrypted,
        verifies_chain=chain,
        verifies_hostname=hostname,
        min_tls=TlsFloor.TLS1_2 if tls else None,
        stack="python-ssl",
        policy_context=False,
    )


def client_options(uri: str, policy: TransportPolicy) -> dict[str, Any]:
    """Client options that fill in what *policy* asks for and *uri* leaves unset: ``tlsCAFile``
    from a CA file, on a TLS leg only, since a TLS option alone turns TLS on.

    :returns: Keyword arguments for the client; empty without a request.
    """

    if policy.ca_file is None:
        return {}

    srv, _, options = _parse(uri)

    if not _tls(options, srv) or "tlscafile" in options:
        return {}

    return {"tlsCAFile": policy.ca_file}
