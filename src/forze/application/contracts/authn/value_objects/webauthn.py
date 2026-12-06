from collections.abc import Mapping
from datetime import datetime
from typing import Any

import attrs

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnCeremony:
    """A started passkey ceremony: the token naming its server-side challenge, and the options
    the browser passes to ``navigator.credentials.create()`` or ``.get()``."""

    ceremony_id: str = attrs.field(repr=False)
    """Single-use token naming the challenge; pass it back with the browser's response."""

    options: Mapping[str, Any]
    """``PublicKeyCredentialCreationOptionsJSON`` or ``PublicKeyCredentialRequestOptionsJSON``."""


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnAssertionCredentials:
    """A passkey assertion: the ceremony it answers and the browser's response to ``.get()``."""

    ceremony_id: str = attrs.field(repr=False)
    """The token of the ceremony the assertion answers."""

    credential: Mapping[str, Any]
    """The browser's ``PublicKeyCredential`` JSON (``AuthenticationResponseJSON``)."""


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnRegistrationCredentials:
    """A new passkey: the ceremony it answers and the browser's response to ``.create()``."""

    ceremony_id: str = attrs.field(repr=False)
    """The token of the ceremony the registration answers."""

    credential: Mapping[str, Any]
    """The browser's ``PublicKeyCredential`` JSON (``RegistrationResponseJSON``)."""


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnCredentialInfo:
    """Non-secret descriptor of a registered passkey, for listing and management."""

    credential_id: str
    """The credential id, base64url; names the passkey to rename or revoke it."""

    label: str | None = None
    """Optional human label."""

    created_at: datetime
    """When the passkey was registered."""

    last_used_at: datetime | None = None
    """When it last passed a login, or ``None``."""

    backup_eligible: bool
    """Whether the authenticator reported the key as one that can be synced (``swk``)."""

    backup_state: bool
    """Whether the authenticator last reported the key as synced."""

    transports: tuple[str, ...] = ()
    """Transports the browser reported at registration (``internal``, ``usb``, ``hybrid``, …)."""

    is_active: bool = True
    """Whether the passkey is still usable (revocation flips this off)."""

    rp_id: str | None = None
    """The relying party the passkey works at, the primary's for one registered before relying
    parties were recorded; ``None`` only where the primary is not known to the adapter."""

    alg: int | None = None
    """The COSE algorithm of the passkey's key, as registered: -7 ES256, -8 EdDSA, -257 RS256,
    -48, -49 and -50 ML-DSA-44, -65 and -87. ``None`` where an implementation does not report
    it."""
