"""The client address of a request: the direct peer, or the address named by proxies the app
trusts.

:func:`client_address` starts from the peer and, while the current hop is a trusted proxy,
takes the **rightmost** remaining entry of the forwarded header as the next hop. A client can
only add entries on the left, which the walk never reaches while hops are trusted, so a client
never chooses its own address. The first untrusted hop is the client; if every hop is trusted,
the leftmost is.
"""

import functools
from collections.abc import Iterable
from ipaddress import (
    IPv4Address,
    IPv4Network,
    IPv6Address,
    IPv6Network,
    collapse_addresses,
    ip_address,
    ip_network,
)
from typing import Final, final

import attrs
from starlette.types import Scope

from forze.base.exceptions import exc
from forze.base.logging import Logger
from forze.base.validators import require_bool_flags

# ----------------------- #

FORWARDED_FOR_HEADER: Final = "X-Forwarded-For"
"""Default header a trusted proxy names the client in."""

UNIX_PEER: Final = "unix"
"""The ``trusted_proxies`` entry that trusts a peer with no address (a Unix socket)."""

_logger = Logger("fastapi.client_address")

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class TrustedProxies:
    """The proxies whose forwarded header counts, parsed once from their networks."""

    networks: tuple[IPv4Network | IPv6Network, ...] = ()
    """Networks of trusted proxy peers."""

    unix: bool = False
    """Whether a peer with no address (a Unix socket) is a trusted proxy."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "unix")

    # ....................... #

    @classmethod
    def parse(cls, entries: Iterable[str]) -> "TrustedProxies":
        """Parse networks (``"10.0.0.0/8"``, ``"fd00::/8"``, a bare address) and ``"unix"``.

        An IPv4-mapped entry (``"::ffff:10.0.0.0/104"``) is read as its IPv4 network, since a
        mapped peer is compared as IPv4.

        :raises CoreException: ``configuration`` — ``source_trust_all_refused`` for entries that
            together trust every IPv4 or every IPv6 peer (``0.0.0.0/0``, ``::/0``, or halves
            that add up to one), ``source_trust_invalid`` for an entry that is not a network.
        """

        networks: list[IPv4Network | IPv6Network] = []
        unix = False

        for entry in entries:
            if entry == UNIX_PEER:
                unix = True
                continue

            try:
                network = ip_network(entry)

            except ValueError as error:
                raise exc.configuration(
                    f"trusted_proxies entry {entry!r} is not a network or {UNIX_PEER!r}",
                    code="source_trust_invalid",
                ) from error

            networks.append(_unmapped(network))

        # Trusting every peer lets every client name its own address.
        v4 = collapse_addresses(n for n in networks if isinstance(n, IPv4Network))
        v6 = collapse_addresses(n for n in networks if isinstance(n, IPv6Network))

        for covered in (v4, v6):
            if any(n.prefixlen == 0 for n in covered):
                raise exc.configuration(
                    "trusted_proxies trusts every peer, so any client could choose its own "
                    "address: name the proxies' own networks.",
                    code="source_trust_all_refused",
                )

        return cls(networks=tuple(networks), unix=unix)

    # ....................... #

    def trusts(self, hop: IPv4Address | IPv6Address | None) -> bool:
        """Whether *hop* is a trusted proxy; ``None`` is a peer with no address."""

        if hop is None:
            return self.unix

        return any(hop in network for network in self.networks)

    def trusts_peer(self, scope: Scope) -> bool:
        """Whether the request's immediate peer, ``scope["client"]``, is a trusted proxy. A peer
        that is not an IP address (Starlette's ``TestClient`` reports ``"testclient"``) is not."""

        peer = scope.get("client")

        if peer is None:
            return self.trusts(None)

        hop = _address(str(peer[0]))

        return hop is not None and self.trusts(hop)


# ....................... #

_MAPPED: Final = IPv6Network("::ffff:0:0/96")


def _unmapped(network: IPv4Network | IPv6Network) -> IPv4Network | IPv6Network:
    """*network* as IPv4 when it lies inside the IPv4-mapped range, as a peer is unmapped."""

    if isinstance(network, IPv6Network) and network.subnet_of(_MAPPED):
        mapped = network.network_address.ipv4_mapped

        if mapped is not None:
            return IPv4Network((mapped, network.prefixlen - 96))

    return network


@functools.cache
def _warn_malformed() -> None:
    _logger.warning(
        "A trusted proxy forwarded a malformed client address, so the request has none; "
        "check the proxy's forwarded header"
    )


@functools.cache
def _warn_private_peer() -> None:
    _logger.warning(
        "The peer is a loopback or private address and no trusted_proxies are set: behind a "
        "proxy every client shares its address. Name the proxy in trusted_proxies."
    )


# ....................... #


def _address(value: str) -> IPv4Address | IPv6Address | None:
    """*value* as an address, IPv4-mapped unwrapped and a zone id dropped; ``None`` if not one."""

    try:
        address = ip_address(value)

    except ValueError:
        return None

    if isinstance(address, IPv6Address):
        if address.ipv4_mapped is not None:
            return address.ipv4_mapped

        if address.scope_id:
            return IPv6Address(int(address))

    return address


def _entry(entry: str) -> IPv4Address | IPv6Address | None:
    """One forwarded entry, which may carry a port (``198.51.100.7:4711``,
    ``[2001:db8::1]:443``)."""

    entry = entry.strip()

    if entry.startswith("["):
        host, _, rest = entry[1:].partition("]")

        if rest and not (rest.startswith(":") and rest[1:].isdigit()):
            return None

        return _address(host)

    if entry.count(":") == 1:
        host, _, port = entry.partition(":")

        return _address(host) if port.isdigit() else None

    return _address(entry)


# ....................... #


def client_address(
    scope: Scope,
    trusted: TrustedProxies,
    *,
    forwarded_header: str = FORWARDED_FOR_HEADER,
) -> IPv4Address | IPv6Address | None:
    """The client address of an HTTP request, or ``None`` when it has none.

    The peer is ``scope["client"]``; one that is not an IP address (Starlette's ``TestClient``
    reports ``"testclient"``) gives no address. Every instance of *forwarded_header* is joined
    and split on commas, and the walk takes entries from the right while the current hop is
    trusted. A malformed entry where an address is needed gives no address, never the proxy's,
    and a warning once per process. With no trusted proxies a loopback or private peer warns
    once per process, since a proxy in front would make every client share its address.
    """

    peer = scope.get("client")

    if peer is None:
        hop = None

    else:
        hop = _address(str(peer[0]))

        if hop is None:
            return None

        if not trusted.networks and not trusted.unix and (hop.is_loopback or hop.is_private):
            _warn_private_peer()

    if not trusted.trusts(hop):
        return hop

    name = forwarded_header.lower().encode("latin-1")
    entries = ",".join(
        value.decode("latin-1") for key, value in scope.get("headers", ()) if key.lower() == name
    ).split(",")

    if entries == [""]:
        return hop

    while entries:
        hop = _entry(entries.pop())

        if hop is None:
            _warn_malformed()
            return None

        if not trusted.trusts(hop):
            return hop

    return hop
