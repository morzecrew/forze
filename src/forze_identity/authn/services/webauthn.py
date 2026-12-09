"""Passkeys: the relying-party configuration and the encodings around it, without fido2."""

import base64
import hashlib
import hmac
import ipaddress
import re
from collections.abc import Iterable
from datetime import timedelta
from typing import Final, Literal, NoReturn, get_args
from urllib.parse import urlsplit
from uuid import UUID

import attrs
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

# ----------------------- #

Requirement = Literal["required", "preferred", "discouraged"]
"""A WebAuthn ``userVerification`` or ``residentKey`` requirement."""

MAX_CREDENTIAL_ID_BYTES: Final = 1023
"""The longest credential id WebAuthn allows."""

MAX_PUBLIC_KEY_BYTES: Final = 4096
"""The longest COSE public key a registration stores, in CBOR bytes. An ML-DSA-87 key, the
largest a listed algorithm makes, takes about 2,600."""

_MIN_DECOY_BYTES: Final = 16
_MAX_CEREMONY: Final = timedelta(minutes=15)
_DEFAULT_PORTS: Final = {"https": 443, "http": 80}
_HOST_LABEL: Final = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")

# ....................... #


def _refuse(message: str) -> NoReturn:
    raise exc.configuration(message, code="webauthn_config_invalid")


def _origins(value: Iterable[str]) -> frozenset[str]:
    # A bare string is one origin spelled wrong, not an iterable of one-letter origins.
    if isinstance(value, str):
        _refuse("WebAuthnConfig.origins takes a collection of origins, not one string")

    return frozenset(value)


def _check_rp_id(rp_id: str) -> None:
    if not rp_id.isascii():
        _refuse(f"WebAuthnConfig.rp_id {rp_id!r} is not ASCII: give its punycode form")

    try:
        ipaddress.ip_address(rp_id)

    except ValueError:
        pass

    else:
        _refuse(f"WebAuthnConfig.rp_id {rp_id!r} is an IP address, which browsers refuse")

    # A browser reads a host whose last label is a number as an IPv4 address (127.1, 0x7f.1).
    if re.fullmatch(r"[0-9]+|0x[0-9a-f]*", rp_id.rsplit(".", 1)[-1]):
        _refuse(f"WebAuthnConfig.rp_id {rp_id!r} reads as an IP address, which browsers refuse")

    if "." not in rp_id and rp_id != "localhost":
        _refuse(f"WebAuthnConfig.rp_id {rp_id!r} has no dot, and only 'localhost' may")

    if len(rp_id) > 253 or not all(_HOST_LABEL.fullmatch(label) for label in rp_id.split(".")):
        _refuse(f"WebAuthnConfig.rp_id {rp_id!r} is not a lowercase host name")


def _check_origin(origin: str, rp_id: str) -> None:
    try:
        parts = urlsplit(origin)
        port = parts.port

    except ValueError:
        _refuse(f"WebAuthnConfig origin {origin!r} has an invalid port")

    host = parts.hostname or ""
    canonical = f"{parts.scheme}://{host}" + (f":{port}" if port is not None else "")

    # The browser reports an origin in exactly this form, so any other spelling never matches.
    if origin != canonical or parts.username is not None:
        _refuse(f"WebAuthnConfig origin {origin!r} is not scheme://host[:port] in lowercase")

    if port in (0, _DEFAULT_PORTS.get(parts.scheme)):
        _refuse(f"WebAuthnConfig origin {origin!r} names a port the browser never reports")

    if parts.scheme != "https" and not (parts.scheme == "http" and host == "localhost"):
        _refuse(f"WebAuthnConfig origin {origin!r} is not https, nor http://localhost")

    if host != rp_id and not host.endswith("." + rp_id):
        _refuse(f"WebAuthnConfig origin {origin!r} is neither rp_id {rp_id!r} nor under it")

    # A percent escape or a non-ASCII letter: the browser rewrites it, so it never matches.
    if not all(_HOST_LABEL.fullmatch(label) for label in host.split(".")):
        _refuse(f"WebAuthnConfig origin {origin!r} has a host that is not a lowercase host name")


def _check_ceremony_time(name: str, value: timedelta) -> None:
    if not isinstance(value, timedelta) or not timedelta(0) < value <= _MAX_CEREMONY:  # pyright: ignore[reportUnnecessaryIsInstance]
        _refuse(f"WebAuthnConfig.{name} must be a positive timedelta of at most 15 minutes")


def _check_origins(origins: frozenset[str], rp_id: str) -> None:
    if not origins:
        _refuse(f"The origins of relying party {rp_id!r} must name at least one origin")

    for origin in sorted(origins):
        _check_origin(origin, rp_id)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnRelyingParty:
    """A relying party a passkey configuration serves: its id and the origins a ceremony for it
    may come from. A passkey registered at one works only at that one."""

    rp_id: str
    """The relying party id, checked as :attr:`WebAuthnConfig.rp_id` is."""

    origins: frozenset[str] = attrs.field(converter=_origins)
    """The exact origins of its pages, each :attr:`rp_id` or under it, as
    :attr:`WebAuthnConfig.origins` are; at least one."""

    rp_name: str | None = None
    """The name the authenticator shows; ``None`` takes the configuration's
    :attr:`~WebAuthnConfig.rp_name`."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        _check_rp_id(self.rp_id)
        _check_origins(self.origins, self.rp_id)

        if self.rp_name == "":
            _refuse(f"The rp_name of relying party {self.rp_id!r} must not be empty")


# ....................... #


def _relying_party_tuple(
    value: Iterable[WebAuthnRelyingParty],
) -> tuple[WebAuthnRelyingParty, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the field's ``__init__`` parameter."""

    return tuple(value)


def _int_tuple(value: Iterable[int]) -> tuple[int, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the fields' ``__init__`` parameters."""

    return tuple(value)


@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnConfig:
    """The relying party's passkey configuration, refused at construction when a browser could
    never accept it.

    :attr:`rp_id`, :attr:`rp_name` and :attr:`origins` describe the **primary** relying party,
    which a passkey stored without a relying party belongs to; :attr:`extra_relying_parties` add
    others, sharing every other setting. A ceremony picks the one whose origins hold the page's
    origin (:meth:`relying_party`).

    A public suffix as ``rp_id`` (``co.uk``) is not detected without the Public Suffix List; a
    browser refuses it, so it can never authenticate anyone. The COSE algorithms are checked
    against the verifier when the passkey adapter is wired.
    """

    rp_id: str
    """The relying party id: the registrable domain the passkeys are scoped to, or
    ``localhost``."""

    rp_name: str
    """The name the authenticator shows."""

    origins: frozenset[str] = attrs.field(converter=_origins)
    """The exact origins a ceremony may come from, ``https://host[:port]`` (or
    ``http://localhost[:port]``), each ``rp_id`` or a subdomain of it."""

    user_verification: Requirement = "required"
    """Whether the authenticator must verify the user (PIN, biometric); ``required`` refuses an
    assertion without it."""

    attestation: Literal["none"] = "none"
    """Attestation conveyance; only ``none``."""

    resident_key: Requirement = "preferred"
    """Whether new passkeys should be discoverable; ``required`` for usernameless login."""

    algorithms: tuple[int, ...] = attrs.field(default=(-7, -8, -257), converter=_int_tuple)
    """COSE algorithms accepted for new passkeys, in preference order: ES256, EdDSA, RS256."""

    timeout: timedelta = timedelta(minutes=5)
    """How long the browser waits for the user, sent in the options."""

    challenge_ttl: timedelta = timedelta(minutes=5)
    """How long a ceremony can be answered."""

    max_credentials: int = 10
    """The most active passkeys a principal may hold at one relying party."""

    login_hints: bool = False
    """Allow a login to name the account whose passkeys the options list. Off by default, since
    the list then shows that a login has a passkey unless every real id has a length in
    :attr:`decoy_id_lengths`, and the decoys are keyed by the login as typed: an account's
    username and email list the same real ids among different decoys, so comparing the two
    answers singles the real ids out whatever their lengths."""

    decoy_id_lengths: tuple[int, ...] = attrs.field(default=(16, 32, 48, 64), converter=_int_tuple)
    """Lengths, in bytes, of the decoy ids that pad a hinted login's list; set them to the
    lengths your authenticators' credential ids have."""

    extra_relying_parties: tuple[WebAuthnRelyingParty, ...] = attrs.field(
        default=(), converter=_relying_party_tuple
    )
    """Relying parties served beside the primary, each with its own id and origins. An id may
    appear once, the primary's included, and an origin under one relying party alone."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "login_hints")

        _check_rp_id(self.rp_id)

        if not self.rp_name:
            _refuse("WebAuthnConfig.rp_name must not be empty")

        if not self.origins:
            _refuse("WebAuthnConfig.origins must name at least one origin")

        for origin in sorted(self.origins):
            _check_origin(origin, self.rp_id)

        self._check_relying_parties()

        for name in ("user_verification", "resident_key"):
            if getattr(self, name) not in get_args(Requirement):
                _refuse(f"WebAuthnConfig.{name} must be one of {get_args(Requirement)}")

        if self.attestation != "none":
            _refuse("WebAuthnConfig.attestation must be 'none': attestation is not verified")

        if not self.algorithms or not all(
            type(alg) is int  # pyright: ignore[reportUnnecessaryComparison]
            for alg in self.algorithms
        ):
            _refuse("WebAuthnConfig.algorithms must name at least one COSE algorithm id")

        _check_ceremony_time("timeout", self.timeout)
        _check_ceremony_time("challenge_ttl", self.challenge_ttl)

        if type(self.max_credentials) is not int or self.max_credentials < 1:  # pyright: ignore[reportUnnecessaryComparison]
            _refuse("WebAuthnConfig.max_credentials must be an integer of at least 1")

        if not self.decoy_id_lengths or not all(
            type(length) is int and _MIN_DECOY_BYTES <= length <= MAX_CREDENTIAL_ID_BYTES  # pyright: ignore[reportUnnecessaryComparison]
            for length in self.decoy_id_lengths
        ):
            _refuse("WebAuthnConfig.decoy_id_lengths must hold integers from 16 to 1023 bytes")

    def _check_relying_parties(self) -> None:
        if not all(isinstance(rp, WebAuthnRelyingParty) for rp in self.extra_relying_parties):  # pyright: ignore[reportUnnecessaryIsInstance]
            _refuse("WebAuthnConfig.extra_relying_parties takes WebAuthnRelyingParty values")

        ids: set[str] = set()
        origins: set[str] = set()

        for rp in self.relying_parties:
            if rp.rp_id in ids:
                _refuse(f"WebAuthnConfig names relying party {rp.rp_id!r} twice")

            # The origin picks the relying party, so one listed twice could mean either.
            for origin in sorted(rp.origins & origins):
                _refuse(f"WebAuthnConfig lists origin {origin!r} under two relying parties")

            ids.add(rp.rp_id)
            origins |= rp.origins

    # ....................... #

    @property
    def primary(self) -> WebAuthnRelyingParty:
        """The primary relying party: :attr:`rp_id`, :attr:`origins` and :attr:`rp_name`."""

        return WebAuthnRelyingParty(rp_id=self.rp_id, origins=self.origins, rp_name=self.rp_name)

    @property
    def relying_parties(self) -> tuple[WebAuthnRelyingParty, ...]:
        """Every relying party served, the primary first."""

        return (self.primary, *self.extra_relying_parties)

    def relying_party(self, origin: str | None) -> WebAuthnRelyingParty:
        """The relying party a ceremony begun from the page at *origin* is for.

        With no extra relying parties it is the primary, and *origin* is not read. Otherwise
        it is the one whose origins list *origin* exactly. *origin* only selects: the answer to
        the ceremony is still checked against the relying party picked here.

        :raises CoreException: ``validation`` (``webauthn_origin_required``) for no origin
            (``None``, empty, or the ``null`` of an opaque origin); ``validation``
            (``webauthn_origin_unknown``) for one no relying party lists.
        """

        if not self.extra_relying_parties:
            return self.primary

        if origin in (None, "", "null"):
            raise exc.validation(
                "A passkey ceremony needs the origin of the page it is for",
                code="webauthn_origin_required",
            )

        for rp in self.relying_parties:
            if origin in rp.origins:
                return rp

        raise exc.validation("No relying party serves this origin", code="webauthn_origin_unknown")

    def by_id(self, rp_id: str) -> WebAuthnRelyingParty | None:
        """The relying party with *rp_id*, or ``None`` when none is served."""

        return next((rp for rp in self.relying_parties if rp.rp_id == rp_id), None)


# ....................... #


def b64url(raw: bytes) -> str:
    """Unpadded base64url, as WebAuthn's JSON spells binary values."""

    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def b64url_decode(value: str) -> bytes:
    """Decode unpadded base64url, refusing any spelling but the canonical one.

    :raises ValueError: for anything else, a non-string included.
    """

    if not isinstance(value, str):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise ValueError("not a string")

    raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))

    if b64url(raw) != value:
        raise ValueError("not canonical base64url")

    return raw


# ....................... #


def _keyed(pepper: bytes, label: str, login: str, *extra: bytes) -> bytes:
    message = f"{label}:{login}".encode("utf-8", "surrogatepass")

    return hmac.new(pepper, b"|".join((message, *extra)), hashlib.sha256).digest()


def user_handle(pepper: bytes, rp_id: str, principal_id: UUID) -> str:
    """A user handle for the principal at the relying party: an HMAC of both ids under the
    pepper, so it says nothing and two relying parties cannot match their handles."""

    return b64url(_keyed(pepper, "user-handle", f"{rp_id}:{principal_id}"))


def hinted_credential_ids(
    pepper: bytes,
    login: str,
    real: list[str],
    *,
    count: int,
    lengths: tuple[int, ...],
    rp_id: str | None = None,
) -> list[str]:
    """The ``allowCredentials`` ids of a hinted login: *real* padded with decoys to *count*, in an
    order keyed by *login*. Past *count*, which concurrent registrations can overrun, only the
    first *count* real ids are listed, so the list's length still says nothing.

    Decoy ``i`` is keyed by the pepper, the login and the slot, stretched with HKDF to a length
    chosen from *lengths* the same way, so every answer for one login is the same across calls
    and processes whether it holds a real id or not.

    :param rp_id: An extra relying party's id, added to every key, so two relying parties never
        share a decoy and comparing their answers singles out no real id; ``None`` for the
        primary, whose keys stay as they were before relying parties were told apart.
    """

    scope = "" if rp_id is None else f"{rp_id}:"
    real = real[:count]
    decoys = []

    for slot in range(count - len(real)):
        pick = _keyed(pepper, f"decoy-length:{scope}{slot}", login)
        length = lengths[int.from_bytes(pick[:4], "big") % len(lengths)]
        hkdf = HKDF(algorithm=hashes.SHA256(), length=length, salt=None, info=b"forze:webauthn")
        decoys.append(b64url(hkdf.derive(_keyed(pepper, f"decoy:{scope}{slot}", login))))

    order = "decoy-order" if rp_id is None else f"decoy-order:{rp_id}"

    return sorted(
        [*real, *decoys],
        key=lambda cid: _keyed(pepper, order, login, cid.encode("ascii")),
    )
