"""A deployment's transport floor, and the facts one network leg reports against it."""

import ssl
from collections.abc import Callable, Iterable, Sequence
from enum import StrEnum
from ipaddress import ip_address
from typing import Final, Literal, final
from urllib.parse import urlsplit
from urllib.request import getproxies

import attrs

from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

from .kex import hold, openssl_groups

# ----------------------- #

Channel = Literal["tcp", "loopback", "unix"]
"""How a leg reaches its peer: over the network, to this machine's loopback, or a Unix socket."""

_CHANNELS: Final = frozenset({"tcp", "loopback", "unix"})
_DECLARATION_CODE: Final = "transport_policy_declaration"
_DEFAULT_PORTS: Final = {"https": 443, "http": 80}


class TlsFloor(StrEnum):
    """The lowest TLS version a leg may negotiate.

    1.0 and 1.1 describe a leg whose settings allow them; a policy cannot ask for them.
    """

    TLS1_0 = "1.0"
    TLS1_1 = "1.1"
    TLS1_2 = "1.2"
    TLS1_3 = "1.3"


_FLOOR_RANK: Final = {
    TlsFloor.TLS1_0: -2,
    TlsFloor.TLS1_1: -1,
    TlsFloor.TLS1_2: 0,
    TlsFloor.TLS1_3: 1,
}

_FLOOR_VERSION: Final = {
    TlsFloor.TLS1_2: ssl.TLSVersion.TLSv1_2,
    TlsFloor.TLS1_3: ssl.TLSVersion.TLSv1_3,
}


def floor_below(floor: TlsFloor, required: TlsFloor) -> bool:
    """Whether *floor* allows a version older than *required* does."""

    return _FLOOR_RANK[floor] < _FLOOR_RANK[required]


# ....................... #


def is_loopback_host(host: str) -> bool:
    """Whether *host* names the local machine.

    Parsed rather than matched against a list of spellings: ``127.0.0.2`` is as loopback as
    ``127.0.0.1``. A non-address host is loopback only when it is literally ``localhost``;
    what a name resolves to is not something a config can know.
    """

    if host == "localhost":
        return True

    try:
        return ip_address(host).is_loopback

    except ValueError:
        return False


def env_proxied_schemes() -> frozenset[str]:
    """The schemes :func:`env_proxy_set` holds for now, to keep with a client built now."""

    return frozenset(scheme for scheme in ("http", "https") if env_proxy_set(scheme))


def env_proxy_snapshot() -> tuple[tuple[str, str], ...]:
    """The proxy endpoints :func:`env_proxy_set` reads for now, to keep with a client built now.

    Covers the schemes httpx reads from the environment (``http``, ``https`` and ``all``),
    endpoints included; ``NO_PROXY`` is not consulted, as in :func:`env_proxy_set`.
    """

    proxies = getproxies()

    return tuple(
        (scheme, proxies[scheme]) for scheme in ("http", "https", "all") if proxies.get(scheme)
    )


def env_proxy_set(scheme: str) -> bool:
    """Whether an environment proxy (``HTTP_PROXY``, ``ALL_PROXY``, …) is set for *scheme*,
    which httpx's default ``trust_env``, and urllib's default opener, may send a request through.

    A loopback destination is exempt only while the request stays on the machine. ``NO_PROXY``
    is not consulted: libraries match its entries differently, so a host one of them excludes
    another may still send through the proxy. With a proxy set, a loopback destination counts
    as remote.
    """

    proxies = getproxies()

    return bool(proxies.get(scheme) or proxies.get("all"))


def channel_of(host: str) -> Channel:
    """The channel a leg to *host* uses: a path is a Unix socket, then loopback, then tcp."""

    if host.startswith("/"):
        return "unix"

    return "loopback" if is_loopback_host(host) else "tcp"


# ....................... #


def _require_text(owner: object, *names: str) -> None:
    for name in names:
        value = getattr(owner, name)

        if not isinstance(value, str) or not value.strip():
            raise exc.configuration(
                f"{type(owner).__name__}.{name} must be non-blank text.",
                code=_DECLARATION_CODE,
            )


def _require_channel(owner: object, value: object, allowed: frozenset[str]) -> None:
    if value not in allowed:
        raise exc.configuration(
            f"{type(owner).__name__}.channel must be one of {sorted(allowed)}, got {value!r}.",
            code=_DECLARATION_CODE,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class LocalLeg:
    """A plaintext leg to a sidecar on this machine, declared and reviewed.

    Both statements are required and cannot be blank, as an
    :class:`~forze.application.execution.Exempt` reason cannot: the reviewer of the deployment
    reads who can open the socket and how the peer is known.
    """

    target: str
    """The leg it covers, as :attr:`TransportLeg.target`."""

    channel: Literal["loopback", "unix"]
    """The channel the leg uses. A leg on another channel does not match, a tcp leg included."""

    reachable_by: str
    """Who can open the socket, such as ``the pod's containers``."""

    attested_by: str
    """How the peer is known, such as ``image digest pinned in the pod spec``."""

    def __attrs_post_init__(self) -> None:
        _require_text(self, "target", "reachable_by", "attested_by")
        _require_channel(self, self.channel, frozenset({"loopback", "unix"}))


# ....................... #


def _local_legs(value: Iterable[LocalLeg]) -> tuple[LocalLeg, ...]:
    return tuple(value)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TransportPolicy:
    """The transport floor every outbound leg is judged against.

    Report mode by default: each finding is a warning, logged once per target. With
    :attr:`enforce` set, a finding refuses the leg in production unless the posture exempts its
    target.
    """

    enforce: bool = False
    """Refuse findings in production instead of logging them."""

    min_tls: TlsFloor = attrs.field(default=TlsFloor.TLS1_2, converter=TlsFloor)
    """The lowest TLS version a leg may negotiate: 1.2 or 1.3."""

    ca_file: str | None = None
    """Trust anchors for contexts this policy builds. ``None`` keeps each driver's default."""

    local: tuple[LocalLeg, ...] = attrs.field(default=(), converter=_local_legs)
    """Plaintext legs to a sidecar on this machine that production admits."""

    kex_groups: tuple[str, ...] | None = attrs.field(default=None, alias="_kex_groups")
    """The hybrid suite ids every context this policy builds is held to, TLS 1.3 only. Set
    only on the copy :meth:`TransportGuard.policy_for` gives a strict leg; ``None`` keeps the
    default groups."""

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "enforce")

        if self.min_tls not in _FLOOR_VERSION:
            raise exc.configuration(
                "TransportPolicy.min_tls must be TLS 1.2 or 1.3.", code=_DECLARATION_CODE
            )

        if self.ca_file is not None:
            _require_text(self, "ca_file")

        if any(not isinstance(leg, LocalLeg) for leg in self.local):
            raise exc.configuration(
                "TransportPolicy.local takes LocalLeg declarations.", code=_DECLARATION_CODE
            )

        targets = [leg.target for leg in self.local]

        if len(set(targets)) != len(targets):
            raise exc.configuration(
                "TransportPolicy.local declares a target twice; one leg has one declaration.",
                code=_DECLARATION_CODE,
            )

    # ....................... #

    @property
    def asks_for_context(self) -> bool:
        """Whether a leg needs a context this policy builds: a CA file, a TLS 1.3 floor, or
        key-exchange groups.

        Without any, a driver's default handshake already meets the policy and is left alone.
        """

        return (
            self.ca_file is not None
            or self.min_tls is TlsFloor.TLS1_3
            or self.kex_groups is not None
        )

    def local_leg(self, target: str) -> LocalLeg | None:
        """The declaration covering *target*, if any."""

        return next((leg for leg in self.local if leg.target == target), None)

    def client_context(
        self,
        *,
        driver_default: Callable[[], ssl.SSLContext] = ssl.create_default_context,
        groups: Sequence[str] | None = None,
    ) -> ssl.SSLContext:
        """A new client context, built for one leg and never shared across legs.

        Starts from :attr:`ca_file` alone when it is set, else from the driver's own default, and
        only tightens it: the chain and the hostname are verified, and the minimum version is
        raised to :attr:`min_tls` when the default is lower. No module default is changed.

        :param driver_default: Builds a new context trusting what the leg's driver trusts by
            default, so adopting the policy changes no anchor unless :attr:`ca_file` is set. The
            default, :func:`ssl.create_default_context`, is the system store.
        :param groups: Hybrid key-exchange suite ids, such as ``x25519mlkem768``: the context
            then offers those groups only, and TLS 1.3 only. ``None`` takes :attr:`kex_groups`,
            and without them keeps the default groups.
        :returns: The context.
        :raises CoreException: ``configuration`` for a suite id outside the hybrid groups, or
            where this runtime cannot restrict groups (see :func:`kex_capable`); or when
            :attr:`ca_file` cannot be loaded as a PEM CA certificate file.
        """

        groups = self.kex_groups if groups is None else groups

        # Checked before anything is built: a list this runtime cannot hold raises first.
        if groups is not None:
            openssl_groups(groups)

        if self.ca_file is None:
            context = driver_default()

        else:
            try:
                context = ssl.create_default_context(cafile=self.ca_file)

            # ssl.SSLError is an OSError; a NUL in the path is a ValueError.
            except (OSError, ValueError) as error:
                raise exc.configuration(
                    "TransportPolicy.ca_file cannot be loaded as a PEM CA certificate file.",
                    code=_DECLARATION_CODE,
                    details={"ca_file": self.ca_file, "error": str(error)},
                ) from error

        context.verify_mode = ssl.CERT_REQUIRED
        context.check_hostname = True
        floor = _FLOOR_VERSION[self.min_tls]

        if context.minimum_version < floor:
            context.minimum_version = floor

        if groups is not None:
            hold(context, groups)

        return context


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TransportLeg:
    """What one leg will do on the wire, read from its effective settings.

    Carries no secret, no userinfo, no URL path and no query string. ``None`` in a fact means it
    cannot be told from the settings.
    """

    target: str
    """What an ``Exempt`` and a :class:`LocalLeg` match: ``<package>:<step or client>``, or
    ``http_service:<name>`` for a declared HTTP service."""

    kind: str
    """What the leg reaches: ``http``, ``database``, ``cache``, ``kms``, …"""

    host: str | None
    """The peer's host, a Unix socket path, or ``None`` when the settings do not say."""

    channel: Channel
    """How the leg reaches its peer."""

    encrypted: bool | None
    """Whether the leg runs TLS."""

    verifies_chain: bool | None
    """Whether the peer's certificate chain is verified."""

    verifies_hostname: bool | None
    """Whether the peer's certificate is checked against its host."""

    min_tls: TlsFloor | None
    """The lowest TLS version the leg accepts, the driver's default included."""

    stack: str
    """The TLS implementation: ``python-ssl``, ``libpq``, ``grpc-core``, …"""

    policy_context: bool
    """Whether the handshake runs on :meth:`TransportPolicy.client_context`."""

    proxied: bool = False
    """Whether the first hop is an egress proxy rather than the peer."""

    port: int | None = None
    """The peer's TCP port, or ``None`` when the settings do not say."""

    accepts_context: bool = False
    """Whether the driver's handshake can run on a context forze builds, so a probe on such a
    context measures the handshake the driver makes. Its key exchange is otherwise unobservable."""

    driver_default: Callable[[], ssl.SSLContext] = attrs.field(
        default=ssl.create_default_context, eq=False, repr=False
    )
    """Builds a new context trusting what the driver trusts by default, as
    :meth:`TransportPolicy.client_context` takes it: a probe of the leg trusts the same anchors.
    The default, :func:`ssl.create_default_context`, is the system store."""

    def __attrs_post_init__(self) -> None:
        _require_text(self, "target", "kind", "stack")
        _require_channel(self, self.channel, _CHANNELS)
        require_bool_flags(self, "policy_context", "proxied", "accepts_context")
        require_bool_flags(self, "encrypted", "verifies_chain", "verifies_hostname", optional=True)

        if self.min_tls is not None and not isinstance(self.min_tls, TlsFloor):
            raise exc.configuration(
                "TransportLeg.min_tls must be a TlsFloor or None.", code=_DECLARATION_CODE
            )


# ....................... #


def url_leg(
    url: str,
    *,
    target: str,
    kind: str,
    policy: TransportPolicy,
    injected: bool = False,
    proxied_schemes: frozenset[str] | None = None,
    driver_default: Callable[[], ssl.SSLContext] = ssl.create_default_context,
) -> TransportLeg:
    """The leg to an ``http``/``https`` *url* over Python's ``ssl``, read without I/O.

    A client that is not *injected* verifies with Python's default context, or with
    :meth:`TransportPolicy.client_context` when the policy asks for one: the caller hands that
    context to the handshake whenever the leg says ``policy_context``. An injected transport is
    one forze did not build, so an ``https`` leg over it is undetermined; ``http`` is plaintext
    whatever carries it, and any other scheme, or a URL that does not parse, is undetermined.
    A client forze builds reads environment proxies, so the leg records whether one carries it;
    a loopback host then is not local.

    :param url: The destination.
    :param target: What the leg is judged and exempted under.
    :param kind: What the leg reaches.
    :param policy: The policy the leg is judged under.
    :param injected: Whether the client was handed a transport forze did not build.
    :param proxied_schemes: The schemes an environment proxy carried when the client was built,
        which it keeps; ``None`` reads the environment now, for a client about to be built.
    :param driver_default: Builds a new context trusting what the client library trusts by
        default (see :attr:`TransportLeg.driver_default`).
    :returns: The leg, carrying the host and never the path, query or userinfo.
    """

    try:
        parts = urlsplit(url)
        scheme, host = parts.scheme, parts.hostname
        # As given, 0 included: the client connects to it, so a probe must not go elsewhere.
        port = _DEFAULT_PORTS.get(scheme) if parts.port is None else parts.port

    except ValueError:
        scheme, host, port = "", None, None

    policy_context = not injected and policy.asks_for_context
    proxied = (
        not injected
        and scheme in ("http", "https")
        and (env_proxy_set(scheme) if proxied_schemes is None else scheme in proxied_schemes)
    )
    encrypted: bool | None = None
    verified: bool | None = None
    min_tls: TlsFloor | None = None

    if scheme == "http":
        encrypted = False

    elif scheme == "https" and not injected:
        encrypted = verified = True
        # Python's default client context negotiates TLS 1.2 and up.
        min_tls = policy.min_tls if policy_context else TlsFloor.TLS1_2

    return TransportLeg(
        target=target,
        kind=kind,
        host=host,
        channel="tcp" if proxied or not host else channel_of(host),
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=min_tls,
        stack="python-ssl",
        policy_context=policy_context,
        proxied=proxied,
        port=port,
        accepts_context=not injected,
        driver_default=driver_default,
    )
