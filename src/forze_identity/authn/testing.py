"""A software passkey authenticator for tests: ES256 credentials, the browser's JSON, and a knob
for each check a relying party makes.

It encodes CBOR and COSE with its own small encoder over ``cryptography``, never with fido2: a
parser and an encoder from one library could share a mistake and still agree with each other.
"""

import base64
import hashlib
import json
from collections.abc import Mapping
from typing import Any, Literal
from urllib.parse import urlsplit

import attrs
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec

from forze.base.primitives import secure_random_bytes

# ----------------------- #

_UP, _UV, _BE, _BS, _AT = 0x01, 0x04, 0x08, 0x10, 0x40
"""Authenticator data flags (W3C WebAuthn §6.1)."""


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _unb64(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def _head(major: int, length: int) -> bytes:
    if length < 24:
        return bytes([major << 5 | length])

    for info, size in ((24, 1), (25, 2), (26, 4), (27, 8)):
        if length < 1 << (8 * size):
            return bytes([major << 5 | info]) + length.to_bytes(size, "big")

    raise ValueError("CBOR length out of range")


def cbor_encode(value: object) -> bytes:
    """Canonical CBOR (CTAP2's form) of ints, bytes, text, lists, maps, booleans and ``None``;
    map keys sorted by major type, then encoded length, then bytewise."""

    match value:
        case bool():
            return b"\xf5" if value else b"\xf4"

        case None:
            return b"\xf6"

        case int():
            return _head(0, value) if value >= 0 else _head(1, -1 - value)

        case bytes():
            return _head(2, len(value)) + value

        case str():
            data = value.encode()
            return _head(3, len(data)) + data

        case list() | tuple():
            return _head(4, len(value)) + b"".join(cbor_encode(item) for item in value)  # pyright: ignore[reportUnknownVariableType]

        case dict():
            items = sorted(
                ((cbor_encode(k), cbor_encode(v)) for k, v in value.items()),  # pyright: ignore[reportUnknownVariableType]
                key=lambda kv: (kv[0][0] >> 5, len(kv[0]), kv[0]),
            )
            return _head(5, len(items)) + b"".join(k + v for k, v in items)

        case _:
            raise TypeError(f"Cannot encode {type(value).__name__} as CBOR")


# ....................... #


@attrs.define(slots=True, kw_only=True)
class SoftwareCredential:
    """A credential the authenticator holds."""

    credential_id: bytes
    key: ec.EllipticCurvePrivateKey = attrs.field(repr=False)
    rp_id: str
    user_handle: bytes = attrs.field(repr=False)
    sign_count: int = 0
    discoverable: bool = True
    """Whether a login without ``allowCredentials`` can select it."""


@attrs.define(slots=True, kw_only=True)
class SoftwareAuthenticator:
    """Answers ``create(options)`` and ``get(options)`` with the JSON a browser would send.

    Every knob is a plain attribute, so a test sets it between ceremonies: the flags, the
    counter, the origin and RP id it reports, a corrupted signature, and overrides merged into
    the client data before it is signed.
    """

    origin: str
    """The origin of the page, which the browser reports in the client data. As a browser does,
    it refuses options whose RP id is neither this origin's host nor a parent of it, without a
    Public Suffix List."""

    rp_id: str | None = None
    """The RP id hashed into the authenticator data; ``None`` takes the one the options name."""

    user_present: bool = True
    user_verified: bool = True
    backup_eligible: bool = False
    backup_state: bool = False

    counter: Literal["increment", "fixed", "zero"] = "increment"
    """``increment`` adds one per signature, ``fixed`` repeats the credential's count, ``zero``
    always reports 0, as a synced passkey does. A registration reports the count as it stands."""

    discoverable: bool = True
    """Whether it can create discoverable credentials. When not, its credentials sign only for
    options that list their id, and options requiring a discoverable one are refused."""

    corrupt_signature: bool = False
    """Flip a bit of the signature."""

    client_data: dict[str, Any] = attrs.field(factory=dict[str, Any])
    """Members merged into the client data before it is signed (``type``, ``challenge``,
    ``crossOrigin``, …)."""

    attestation_format: str = "none"
    attestation_statement: dict[str, Any] = attrs.field(factory=dict[str, Any])
    algorithm: int = -7
    """The algorithm the COSE key claims; the key itself is always P-256."""

    credential_id_length: int = 16
    """Length of the id of each credential it creates."""

    credential_id: bytes | None = None
    """The id the next created credential takes, then cleared; random when ``None``."""

    credentials: dict[bytes, SoftwareCredential] = attrs.field(
        factory=dict[bytes, SoftwareCredential]
    )
    """The credentials created so far, by id."""

    # ....................... #

    def create(self, options: Mapping[str, Any]) -> dict[str, Any]:
        """Answer ``PublicKeyCredentialCreationOptionsJSON`` with a ``RegistrationResponseJSON``.

        :raises ValueError: as a browser refuses: the origin cannot use the options' RP id, it
            holds a credential the options exclude, or the options require a discoverable
            credential it cannot create.
        """

        rp_id = self._usable_rp_id(options["rp"]["id"])
        excluded = {_unb64(item["id"]) for item in options.get("excludeCredentials", [])}

        if any(
            held.rp_id == rp_id
            for held in self.credentials.values()
            if held.credential_id in excluded
        ):
            raise ValueError("InvalidStateError: the authenticator holds an excluded credential")

        selection = options.get("authenticatorSelection", {})
        # Without residentKey, the legacy requireResidentKey decides, and false is discouraged.
        resident = selection.get("residentKey") or (
            "required" if selection.get("requireResidentKey") is True else "discouraged"
        )

        if resident == "required" and not self.discoverable:
            raise ValueError("NotAllowedError: the authenticator cannot create a discoverable one")

        credential = SoftwareCredential(
            credential_id=(
                self.credential_id
                if self.credential_id is not None
                else secure_random_bytes(self.credential_id_length)
            ),
            key=ec.generate_private_key(ec.SECP256R1()),
            rp_id=rp_id,
            user_handle=_unb64(options["user"]["id"]),
            discoverable=self.discoverable and resident != "discouraged",
        )
        # A discoverable credential replaces the one held for the same account at the RP.
        if credential.discoverable:
            for held in list(self.credentials.values()):
                if held.discoverable and (held.rp_id, held.user_handle) == (
                    rp_id,
                    credential.user_handle,
                ):
                    del self.credentials[held.credential_id]

        self.credentials[credential.credential_id] = credential
        self.credential_id = None

        public = credential.key.public_key().public_numbers()
        cose = {
            1: 2,
            3: self.algorithm,
            -1: 1,
            -2: public.x.to_bytes(32, "big"),
            -3: public.y.to_bytes(32, "big"),
        }
        attested = (
            bytes(16)
            + len(credential.credential_id).to_bytes(2, "big")
            + credential.credential_id
            + cbor_encode(cose)
        )
        auth_data = self._authenticator_data(rp_id, credential, attested)
        attestation = cbor_encode(
            {
                "fmt": self.attestation_format,
                "attStmt": self.attestation_statement,
                "authData": auth_data,
            }
        )
        client_data = self._client_data("webauthn.create", options["challenge"])
        cid = _b64(credential.credential_id)

        return {
            "id": cid,
            "rawId": cid,
            "type": "public-key",
            "response": {
                "clientDataJSON": _b64(client_data),
                "attestationObject": _b64(attestation),
                "transports": ["internal"],
            },
            "clientExtensionResults": {},
            "authenticatorAttachment": "platform",
        }

    # ....................... #

    def get(self, options: Mapping[str, Any]) -> dict[str, Any]:
        """Answer ``PublicKeyCredentialRequestOptionsJSON`` with an
        ``AuthenticationResponseJSON``, signed by the first held credential the options allow:
        one they list, or with no list, a discoverable one.

        :raises ValueError: when the origin cannot use the options' RP id, as a browser refuses.
        """

        rp_id = self._usable_rp_id(options["rpId"])
        allowed = {_unb64(item["id"]) for item in options.get("allowCredentials", [])}
        credential = next(
            (
                held
                for held in self.credentials.values()
                if held.rp_id == rp_id
                and (held.credential_id in allowed if allowed else held.discoverable)
            ),
            None,
        )

        if credential is None:
            raise LookupError(f"No credential for {rp_id!r} that the options allow")

        auth_data = self._authenticator_data(rp_id, credential)
        client_data = self._client_data("webauthn.get", options["challenge"])
        signature = credential.key.sign(
            auth_data + hashlib.sha256(client_data).digest(), ec.ECDSA(hashes.SHA256())
        )

        if self.corrupt_signature:
            signature = signature[:-1] + bytes([signature[-1] ^ 0x01])

        cid = _b64(credential.credential_id)

        return {
            "id": cid,
            "rawId": cid,
            "type": "public-key",
            "response": {
                "clientDataJSON": _b64(client_data),
                "authenticatorData": _b64(auth_data),
                "signature": _b64(signature),
                "userHandle": _b64(credential.user_handle),
            },
            "clientExtensionResults": {},
        }

    # ....................... #

    def _usable_rp_id(self, rp_id: str) -> str:
        host = urlsplit(self.origin).hostname or ""

        if host != rp_id and not host.endswith("." + rp_id):
            raise ValueError(f"SecurityError: {self.origin!r} cannot use RP id {rp_id!r}")

        return rp_id

    def _client_data(self, kind: str, challenge: str) -> bytes:
        data = {"type": kind, "challenge": challenge, "origin": self.origin, "crossOrigin": False}

        return json.dumps({**data, **self.client_data}, separators=(",", ":")).encode()

    def _authenticator_data(
        self,
        rp_id: str,
        credential: SoftwareCredential,
        attested: bytes = b"",
    ) -> bytes:
        flags = (
            (_UP if self.user_present else 0)
            | (_UV if self.user_verified else 0)
            | (_BE if self.backup_eligible else 0)
            | (_BS if self.backup_state else 0)
            | (_AT if attested else 0)
        )

        # A signature advances the count; a registration signs nothing.
        if self.counter == "increment" and not attested:
            credential.sign_count += 1

        count = 0 if self.counter == "zero" else credential.sign_count
        rp_id_hash = hashlib.sha256((self.rp_id or rp_id).encode()).digest()

        return rp_id_hash + bytes([flags]) + count.to_bytes(4, "big") + attested
