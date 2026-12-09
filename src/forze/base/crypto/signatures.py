"""The signed-message framing, the id of a key forze holds, and SPKI public keys.

Every ``fzsig1/*`` signature covers a framed message, never a bare payload::

    "FZSG" | 0x01 | u8 len(domain) | domain (ASCII, 1-255 bytes) | payload

The domain is a versioned name such as ``forze.audit.checkpoint/v1``, so a signature made for
one domain never verifies as one for another. The FIPS 204 context stays empty in every suite;
the domain is what separates uses. The exact key and signature sizes of each suite are its
catalogue parameters (``public_key``, ``signature``, ``seed``).
"""

import hashlib
from typing import Final

from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric import ed25519, mldsa
from cryptography.hazmat.primitives.serialization import load_der_public_key

from ..exceptions import CoreException, exc
from .suites import CryptoPurpose, SuiteDescriptor

# ----------------------- #

SIGNED_MESSAGE_MAGIC: Final = b"FZSG"
"""The first bytes of every signed message."""

MAX_DOMAIN_SIZE: Final = 255
"""The longest domain, in bytes."""

_FRAMING_VERSION: Final = 1

_SPKI_OVERHEAD: Final = 64
"""More than any SPKI wrapper adds to a raw signature key; longer input is refused unparsed."""

_PublicKey = mldsa.MLDSA65PublicKey | mldsa.MLDSA87PublicKey | ed25519.Ed25519PublicKey

_PUBLIC_KEY_TYPES: Final[dict[str, type[_PublicKey]]] = {
    "ml-dsa-65": mldsa.MLDSA65PublicKey,
    "ml-dsa-87": mldsa.MLDSA87PublicKey,
    "ed25519": ed25519.Ed25519PublicKey,
}

# ....................... #


def _key_invalid(summary: str) -> CoreException:
    return exc.validation(summary, code="core.crypto.key_invalid")


# ....................... #


def signed_message(domain: str, payload: bytes) -> bytes:
    """Frame *payload* under *domain*: the exact bytes a ``fzsig1`` signature covers.

    ``signed_message(domain, b"")`` is the prefix, for a caller feeding a payload in parts.

    :param domain: A versioned ASCII name, 1 to 255 bytes.
    :param payload: The bytes to sign.
    :returns: The framed message.
    :raises CoreException: ``configuration`` (``core.crypto.signature_domain_invalid``) for a
        domain that is empty, longer than 255 bytes or not ASCII.
    """

    if not (domain.isascii() and 0 < len(domain) <= MAX_DOMAIN_SIZE):
        raise exc.configuration(
            f"A signature domain is 1 to {MAX_DOMAIN_SIZE} ASCII characters",
            code="core.crypto.signature_domain_invalid",
        )

    return b"".join(
        (
            SIGNED_MESSAGE_MAGIC,
            bytes((_FRAMING_VERSION, len(domain))),
            domain.encode("ascii"),
            payload,
        )
    )


# ....................... #


def local_key_id(suite: str, public_key: bytes) -> str:
    """The id of a key forze holds itself: full lowercase hex SHA-256 of
    ``suite | 0x00 | raw public key``.

    :param suite: The signature suite id.
    :param public_key: The raw public key.
    :returns: 64 hex characters.
    """

    return hashlib.sha256(suite.encode("ascii") + b"\x00" + public_key).hexdigest()


# ....................... #


def public_key_from_spki(suite: SuiteDescriptor, spki: bytes) -> bytes:
    """The raw public key of *suite* held in a DER SubjectPublicKeyInfo.

    :param suite: A catalogued signature suite.
    :param spki: The DER SubjectPublicKeyInfo.
    :returns: The raw key.
    :raises CoreException: ``validation`` (``core.crypto.key_invalid``) for a suite that is not
        a signature suite this release loads, an oversized input, or an SPKI that does not
        hold a key of the suite.
    """

    expected = _PUBLIC_KEY_TYPES.get(suite.primitive)

    if suite.purpose is not CryptoPurpose.SIGNATURE or expected is None:
        raise _key_invalid("Not a signature suite with a public key this release loads")

    if len(spki) > int(suite.parameters["public_key"]) + _SPKI_OVERHEAD:
        raise _key_invalid(f"Too long for the SPKI of a {suite.primitive} public key")

    try:
        key = load_der_public_key(spki)

    except (ValueError, UnsupportedAlgorithm) as error:
        raise _key_invalid(f"Not a {suite.primitive} public key or its SPKI") from error

    if not isinstance(key, expected):
        raise _key_invalid(f"The SPKI does not hold a {suite.primitive} public key")

    return key.public_bytes_raw()
