"""The transport leg pymongo opens for one connection string, read without I/O.

A ``mongodb+srv`` host is never resolved here. Its options are client-wide, so one leg covers
every member of a replica set, and the TXT record of an SRV name may carry no TLS option.
"""

from typing import Any, Final

from pymongo.common import validate_boolean_or_string, validate_non_negative_integer
from pymongo.errors import ConfigurationError
from pymongo.uri_parser_shared import _check_options, _validate_uri, split_options

from forze.application.contracts.transport import (
    Channel,
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)
from forze.base.exceptions import exc

# ----------------------- #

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


_TOPOLOGY: Final = {
    "directconnection": validate_boolean_or_string,
    "loadbalanced": validate_boolean_or_string,
    "srvmaxhosts": validate_non_negative_integer,
}
"""The options pymongo's topology checks read, each with the validator its client applies."""


def _topology(options: Any) -> dict[str, Any]:
    """The values pymongo's topology checks see from its client: validated, so ``false`` is
    false, and dropped where invalid, as the client drops them with a warning. Unvalidated, any
    value, ``false`` included, is set to them."""

    checked: dict[str, Any] = {"replicaset": options.get("replicaset")}

    for name, validate in _TOPOLOGY.items():
        if (value := options.get(name)) is not None:
            try:
                checked[name] = validate(name, value)

            except (TypeError, ValueError):
                continue

    return checked


def _check_topology(srv: bool, nodes: list[Any], options: Any) -> None:
    """pymongo's own checks of the hosts against the topology options, on validated values."""

    checked = _topology(options)

    if srv and checked.get("directconnection"):
        raise ConfigurationError("directConnection=true with an SRV string")

    if not srv and (
        options.get("srvservicename") is not None
        or options.get("srvallowedhostssuffix") is not None
        or checked.get("srvmaxhosts")
    ):
        raise ConfigurationError("An SRV option without an SRV string")

    _check_options(nodes, checked)


def _parse(uri: str) -> tuple[bool, list[str], Any]:
    """``(srv, hosts, options)``, split by pymongo's own parser so the leg reads the string as the
    driver does; refused without the string's text, which holds the password, where the driver
    refuses it."""

    try:
        # Unvalidated: validation opens a named CA file, and a leg is read without I/O. An SRV
        # name is not resolved here either. pymongo splits the options off at the first "?";
        # parsed apart, they reach its topology checks validated, as its client hands them.
        head, _, query = uri.partition("?")
        parsed = _validate_uri(head, validate=False)
        options = split_options(query, validate=False) if query else parsed["options"]
        srv = parsed["fqdn"] is not None
        _check_topology(srv, parsed["nodelist"], options)

    except (ConfigurationError, ValueError):
        raise exc.configuration(
            "A MongoDB connection string does not parse; its text is not shown.",
            code="mongo_uri_invalid",
        ) from None

    nodes = [str(host) for host, _ in parsed["nodelist"]]

    return srv, nodes, options


def _flag(options: Any, name: str, default: bool | None) -> bool | None:
    """A boolean option as pymongo reads it: exactly ``true`` or ``false``. pymongo drops any
    other spelling, ``TRUE`` included, with a warning, so such a value is unknown."""

    value = options.get(name)

    if value is None:
        return default

    return {"true": True, "false": False}.get(str(value))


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
    The channel is the seed's only with ``directConnection=true`` or ``loadBalanced=true``;
    otherwise pymongo also connects to the members the seed names, so it is ``tcp``.

    The async client verifies on Python's ``ssl``, whose floor is TLS 1.2; pymongo has no
    option that raises it.

    :param uri: A ``mongodb://`` or ``mongodb+srv://`` connection string.
    :param target: What the leg is judged and exempted under.
    :raises CoreException: ``configuration`` when *uri* does not parse, without its text.
    """

    srv, nodes, options = _parse(uri)
    tls = _tls(options, srv)
    channels = {channel_of(node) for node in nodes}
    # Unless the connection is direct or load balanced, pymongo goes on to the members a seed
    # names, wherever they are; a resolved SRV name is a list of remote hosts.
    seed_only = _flag(options, "directconnection", False) or _flag(options, "loadbalanced", False)
    channel: Channel = "tcp" if srv or not seed_only or len(channels) != 1 else min(channels)
    encrypted: bool | None = tls
    chain: bool | None = None
    hostname: bool | None = None

    if tls:
        # Whether pymongo wraps a Unix socket in TLS is not something its options show.
        encrypted = None if "unix" in channels else True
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
    :raises CoreException: ``configuration`` when the CA file it fills cannot be loaded.
    """

    if policy.ca_file is None:
        return {}

    srv, _, options = _parse(uri)

    if not _tls(options, srv) or "tlscafile" in options:
        return {}

    # pymongo loads the file itself and raises a bare OSError where it cannot.
    policy.client_context()

    return {"tlsCAFile": policy.ca_file}
