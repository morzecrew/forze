"""Which key-exchange group protected a TLS leg: the groups a context can be held to, whether
this runtime can hold one to them, and what one handshake shows."""

from __future__ import annotations

import platform
import ssl
from collections.abc import Iterable, Mapping
from datetime import datetime
from functools import cache
from types import MappingProxyType
from typing import TYPE_CHECKING, Final, Literal, final
from weakref import WeakKeyDictionary

import attrs

from forze.base.exceptions import exc

if TYPE_CHECKING:
    from ..crypto import Limitation

# ----------------------- #

HYBRID_GROUPS: Final[Mapping[str, str]] = MappingProxyType(
    {
        "x25519mlkem768": "X25519MLKEM768",
        "secp256r1mlkem768": "SecP256r1MLKEM768",
        "secp384r1mlkem1024": "SecP384r1MLKEM1024",
    }
)
"""The hybrid key-exchange suite ids a context can be held to, with their OpenSSL group names.

Closed, and changed only by a release: a classical group is never in it, so a context held to
these groups cannot settle on a classical one."""

DEFAULT_PROBE_GROUPS: Final[tuple[str, ...]] = ("x25519mlkem768",)
"""What a probe offers when no requirement names hybrid groups for its leg."""

_GROUPS_CODE: Final = "transport_policy_declaration"

_HELD: WeakKeyDictionary[ssl.SSLContext, tuple[str, ...]] = WeakKeyDictionary()
"""Each context forze held to hybrid groups, with their suite ids: read from the context a
handshake ran on, never from a configured string."""

# ....................... #


def hold(context: ssl.SSLContext, suites: Iterable[str]) -> None:
    """Hold *context* to *suites*' groups, TLS 1.3 only, with no session ticket, and remember
    that it is.

    :raises CoreException: As :func:`openssl_groups`.
    """

    suites = tuple(suites)
    # Named first: a runtime without `set_groups` then raises the configuration error.
    groups = openssl_groups(suites)
    context.set_groups(groups)  # type: ignore[attr-defined, unused-ignore]
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    # A client resumes only a session handed to it; it asks for no ticket either.
    context.options |= ssl.OP_NO_TICKET
    _HELD[context] = suites


def held_groups(context: object) -> tuple[str, ...] | None:
    """The suite ids *context* was held to by :func:`hold`, while it still verifies the peer's
    chain and hostname; ``None`` for any other."""

    if not isinstance(context, ssl.SSLContext):
        return None

    # A held context whose verification was turned off since vouches for nothing.
    if context.verify_mode != ssl.CERT_REQUIRED or not context.check_hostname:
        return None

    return _HELD.get(context)


def openssl_groups(suites: Iterable[str]) -> str:
    """The OpenSSL group list for *suites*, for :meth:`ssl.SSLContext.set_groups`.

    :param suites: Hybrid suite ids from :data:`HYBRID_GROUPS`.
    :returns: Their OpenSSL names, colon-separated, in the order given.
    :raises CoreException: ``configuration`` for an empty list, a suite outside
        :data:`HYBRID_GROUPS` (not echoed), or a runtime that cannot restrict groups.
    """

    names = [HYBRID_GROUPS.get(suite) for suite in suites]

    if not names or None in names:
        raise exc.configuration(
            f"A key-exchange group list takes hybrid suite ids only: {', '.join(HYBRID_GROUPS)}.",
            code=_GROUPS_CODE,
        )

    if not kex_capable():
        raise exc.configuration(
            "This runtime cannot restrict TLS key-exchange groups: it needs Python 3.15 or "
            "later linked against OpenSSL 3.5 or later.",
            code=_GROUPS_CODE,
        )

    return ":".join(name for name in names if name is not None)


def group_readable() -> bool:
    """Whether this runtime reads the group a handshake negotiated (Python 3.15 and later),
    whatever groups its OpenSSL offers."""

    return hasattr(ssl.SSLObject, "group")


@cache
def kex_capable() -> bool:
    """Whether this runtime can hold a context to hybrid groups and read the group negotiated.

    Found by doing it, on a scratch context, never from a version string: a build that names
    the API but links an OpenSSL without the groups reports what it can actually do.
    """

    if not group_readable():
        return False

    try:
        ssl.create_default_context().set_groups(HYBRID_GROUPS["x25519mlkem768"])  # type: ignore[attr-defined, unused-ignore]

    except (AttributeError, ValueError, ssl.SSLError):
        return False

    return True


@cache
def opportunistic() -> bool:
    """Whether this runtime's OpenSSL offers hybrid groups by default while forze can neither
    hold a context to them nor read which group was negotiated."""

    return not kex_capable() and ssl.OPENSSL_VERSION_INFO >= (3, 5)


@cache
def runtime_version() -> str:
    """The TLS stack Python's ``ssl`` runs on: the interpreter and the OpenSSL ``_ssl`` links,
    never the one a cryptography package bundles."""

    return f"{platform.python_implementation()} {platform.python_version()}; {ssl.OPENSSL_VERSION}"


# ....................... #

Verification = Literal["passed", "failed", "not_run"]


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class KexObservation:
    """What one source saw of a leg's key exchange, at one moment."""

    verification: Verification
    """``passed`` for a completed, verified, unresumed TLS 1.3 handshake; ``failed`` for one
    the peer refused, that ran TLS 1.2, or whose certificate did not verify on a strict leg's
    context; ``not_run`` when nothing was settled."""

    observed_at: datetime
    """When it was seen."""

    negotiated: str | None = None
    """The group negotiated, as a suite id; ``None`` when none was observed."""

    limitations: frozenset[Limitation] = frozenset()
    """Why it cannot back a pass."""

    handshake: bool = True
    """Whether a handshake was observed, as opposed to read from the leg's settings."""

    route: str | None = None
    """``proxied`` or ``local_gateway`` where the leg's bytes take a hop forze cannot see past."""


def handshake_observation(
    tls: ssl.SSLObject | ssl.SSLSocket, *, at: datetime, enforced: bool = False
) -> KexObservation:
    """What a completed handshake shows. On a leg whose own handshakes forze does not hold to
    a group list it is always ``not_enforced``, so it never passes; the group it names still
    counts against a requirement's permitted suites, so a classical one fails there.

    :param tls: The connection, after its handshake.
    :param at: When it completed.
    :param enforced: Whether the handshake ran on the leg's own context, held to permitted
        hybrid groups only: only then can it back a pass.
    """

    group = getattr(tls, "group", None)
    negotiated = group() if callable(group) else None
    negotiated = negotiated.lower() if isinstance(negotiated, str) else None

    if tls.version() != "TLSv1.3":
        return KexObservation(verification="failed", negotiated=negotiated, observed_at=at)

    if tls.session_reused:
        return KexObservation(
            verification="not_run",
            negotiated=negotiated,
            limitations=frozenset({"not_verified"}),
            observed_at=at,
        )

    if negotiated is None:
        return KexObservation(
            verification="passed", limitations=frozenset({"unobservable"}), observed_at=at
        )

    return KexObservation(
        verification="passed",
        negotiated=negotiated,
        limitations=frozenset() if enforced else frozenset({"not_enforced"}),
        observed_at=at,
    )
