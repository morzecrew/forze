"""The transport leg the Neo4j driver opens for one URI, read without I/O."""

from typing import Any, Final
from urllib.parse import urlsplit

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)

# ----------------------- #

_SCHEMES: Final[dict[str, tuple[str, bool, bool | None]]] = {
    "bolt": ("bolt", False, None),
    "neo4j": ("neo4j", False, None),
    "http": ("http", False, None),
    "bolt+s": ("bolt", True, True),
    "neo4j+s": ("neo4j", True, True),
    "https": ("http", True, True),
    "bolt+ssc": ("bolt", True, False),
    "neo4j+ssc": ("neo4j", True, False),
}
"""Each scheme the driver takes: its plain form, whether it is TLS, whether it verifies."""

_PORTS: Final = {"http": 80, "https": 443}
"""Default ports off Bolt, whose default is 7687."""


def _scheme(uri: str) -> str:
    return uri.partition(":")[0].strip().lower()


def _takes_policy_context(scheme: str, policy: TransportPolicy) -> bool:
    return policy.asks_for_context and _SCHEMES.get(scheme, ("", False, None))[2] is True


def connect(uri: str, policy: TransportPolicy) -> tuple[str, dict[str, Any]]:
    """The URI the driver is given and the options beside it.

    A verifying TLS scheme under a policy that asks for a context, a CA file or a TLS 1.3 floor,
    runs as its plain scheme on the policy's context: the driver takes ``ssl_context`` with the
    plain schemes alone. Any other URI is given as it is, with no options.
    """

    scheme = _scheme(uri)

    if not _takes_policy_context(scheme, policy):
        return uri, {}

    plain = _SCHEMES[scheme][0] + uri[uri.index(":") :]

    return plain, {"encrypted": True, "ssl_context": policy.client_context()}


def leg(uri: str, *, target: str, policy: TransportPolicy) -> TransportLeg:
    """The leg to the server *uri* names.

    ``+s`` schemes and ``https`` verify the chain and the hostname against the system's anchors
    on TLS 1.2, or on the policy's context (see :func:`connect`); ``+ssc`` schemes are TLS with
    verification off; ``bolt``, ``neo4j`` and ``http`` are plaintext, and any other scheme is
    undetermined. A ``neo4j`` scheme routes: the server it names hands the driver the cluster's
    members, so a loopback host there is not local.
    """

    scheme = _scheme(uri)
    known = scheme in _SCHEMES
    plain, encrypted, verified = _SCHEMES.get(scheme, ("", None, None))

    try:
        parts = urlsplit(uri)
        host = parts.hostname
        port = _PORTS.get(scheme, 7687) if parts.port is None else parts.port

        # The driver connects to localhost where the URI names no host.
        if known and not host:
            host = "localhost"

    except ValueError:
        host, port = None, None

    policy_context = _takes_policy_context(scheme, policy)
    min_tls: TlsFloor | None = None

    if encrypted:
        min_tls = policy.min_tls if policy_context else TlsFloor.TLS1_2

    return TransportLeg(
        target=target,
        kind="graph",
        host=host,
        channel="tcp" if plain == "neo4j" or not host else channel_of(host),
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=min_tls,
        stack="python-ssl",
        policy_context=policy_context,
        port=port if known else None,
        accepts_context=verified is True,
    )
