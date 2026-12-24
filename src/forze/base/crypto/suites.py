"""Purpose-scoped crypto suites: the closed catalogue of constructions forze knows.

A **suite id** names one immutable construction — primitive, encoding, framing, what the
associated data binds, exact sizes — and never changes meaning. Each suite has a closed
``u16`` wire code, unique and never reused, with 0 reserved. The catalogue is compiled into
the framework and only a release changes it: there is no registration API and no way for an
application to declare a descriptor, so nothing read from data can select a construction
the framework does not ship.

A descriptor states facts about a construction, never a strength rating, and carries no
lifecycle: whether a deployment may issue or read a suite is its policy's decision, and
whether a release considers a suite reviewed is :data:`REVIEW_REQUIRED`.
"""

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import Final, Literal, NewType, final

import attrs

from ..exceptions import CoreException, exc
from ..primitives import MappingConverter

# ----------------------- #


class CryptoPurpose(StrEnum):
    """What a use of cryptography is for. Closed: a new member is a framework change."""

    AEAD_STORAGE = "aead_storage"
    """Whole-value and chunked envelopes."""

    DETERMINISTIC = "deterministic"
    """Searchable equality encryption."""

    KEY_WRAP = "key_wrap"
    """A data key under a key backend's key-encryption key."""

    KEM = "kem"
    """Public-key key establishment."""

    SIGNATURE = "signature"
    """Publicly verifiable signatures."""

    MAC = "mac"
    """Shared-key authentication."""

    KDF = "kdf"
    """A standalone key derivation."""

    PASSWORD_HASH = "password_hash"  # nosec B105 # skipcq: SCT-A000
    """Password hashing."""

    COMMITMENT = "commitment"
    """A digest, keyed or not, relied on against an adversary."""

    BEARER_SECRET = "bearer_secret"  # nosec B105 # skipcq: SCT-A000
    """Random bearer tokens and keys. A nonce takes the purpose it serves."""

    TRANSPORT = "transport"
    """A TLS leg."""


# ....................... #

SuiteId = NewType("SuiteId", str)
"""Lowercase ASCII, at most 64 characters, ``[a-z0-9][a-z0-9.-]*(/[a-z0-9][a-z0-9.-]*)?``.

Compared byte for byte and never normalized: ``FZEV1/AES-256-GCM`` is unknown, not lowered."""

CRYPTO_READER_GENERATION: Final[int] = 2
"""The envelope suites this build can read: v1 and v2 (RFC 0104 P2)."""

# ....................... #


class CryptoProperty(StrEnum):
    """A fact about a construction, not a strength rating."""

    KEY_256 = "key_256"
    """A symmetric key or random secret of at least 256 bits."""

    HASH_384 = "hash_384"
    """A commitment digest of at least 384 bits."""

    NONCE_MISUSE_RESISTANT = "nonce_misuse_resistant"
    """Reusing a nonce, or using none, reveals only whether two plaintexts are equal."""

    HEADER_AUTHENTICATED = "header_authenticated"
    """Every wire header byte is bound into the AEAD."""

    MEMORY_HARD = "memory_hard"
    """Password hashing that costs memory as well as time."""

    PQ_KEM = "pq_kem"
    """Key establishment includes an ML-KEM share."""

    PQ_SIGNATURE = "pq_signature"
    """An ML-DSA or SLH-DSA signature."""

    HASH_BASED_SIGNATURE = "hash_based_signature"
    """An SLH-DSA signature: a family that does not rest on lattices."""

    NIST_CATEGORY_5 = "nist_category_5"
    """Parameters at NIST security category 5."""

    PUBLICLY_VERIFIABLE = "publicly_verifiable"
    """Anyone holding the public key can verify."""

    PLAINTEXT_REFUSED = "plaintext_refused"
    """A decoder refuses a value that is not ciphertext. Observed, never implied by a suite."""


# ....................... #

Leakage = Literal["length", "equality"]
"""What a construction's output reveals by construction."""

KeyRole = Literal[
    "data_key",
    "wrapping_key",
    "root_secret",
    "kem_keypair",
    "signing_keypair",
    "mac_key",
    "peer",
]
"""The role of the key a construction is used with."""

# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SuiteDescriptor:
    """One immutable wire construction.

    Lifecycle — which suites a deployment issues, reads or has retired — is policy, never a
    field here, so a descriptor never has to change after it ships.
    """

    id: SuiteId
    """The suite id: see :data:`SuiteId` for the grammar."""

    code: int
    """The closed ``u16`` wire code: unique, never reused; 0 is reserved."""

    purpose: CryptoPurpose
    """What the construction is for."""

    primitive: str
    """The primitive, lowercase: ``aes-256-gcm``, ``aes-256-siv``, ``x25519mlkem768``."""

    encoding: str
    """The wire encoding the construction is framed in: ``fzev1``, ``fzec1``, ``tls13-group``."""

    framing: str
    """How a value is framed: ``whole``, ``chunked``, ``field``, ``handshake``."""

    transcript: str
    """What the associated data or signature input binds: ``caller-aad``, ``key-ref``, ..."""

    key_role: KeyRole
    """The role of the key the construction is used with."""

    reader_generation: int
    """The forze reader generation that first reads this suite."""

    parameters: Mapping[str, int | str] = attrs.field(
        factory=dict[str, int | str],
        converter=MappingConverter.frozen,  # type: ignore[misc]
    )
    """Exact sizes in bytes and fixed choices: key, nonce, tag, salt, derivation."""

    limits: Mapping[str, int] = attrs.field(
        factory=dict[str, int],
        converter=MappingConverter.frozen,  # type: ignore[misc]
    )
    """Bounds a parser enforces before allocating: header, chunk, chunk count, recipients."""

    properties: frozenset[CryptoProperty] = frozenset()
    """Facts about the construction a requirement can ask for."""

    leakage: frozenset[Leakage] = frozenset()
    """What the output reveals by construction."""


# ....................... #

_AEAD_SIZES: Final[Mapping[str, int | str]] = {"key": 32, "nonce": 12, "tag": 16}


def _v1_aead(code: int, encoding: str, framing: str, primitive: str) -> SuiteDescriptor:
    # The v1 formats bind no header byte into the AEAD: the associated data is the caller's
    # (for a chunk, together with its index and final flag).
    transcript = "caller-aad" if framing == "whole" else "caller-aad+chunk-index+final"

    return SuiteDescriptor(
        id=SuiteId(f"{encoding}/{primitive}"),
        code=code,
        purpose=CryptoPurpose.AEAD_STORAGE,
        primitive=primitive,
        encoding=encoding,
        framing=framing,
        transcript=transcript,
        key_role="data_key",
        reader_generation=1,
        parameters=_AEAD_SIZES,
        properties=frozenset({CryptoProperty.KEY_256}),
        leakage=frozenset({"length"}),
    )


_V2_LIMITS_WHOLE: Final[Mapping[str, int]] = {
    "max_header": 2048,
    "key_ns": 128,
    "key_id": 512,
    "key_version": 64,
    "wrapped_dek": 1024,
    "max_payload": 16 << 20,
}
_V2_LIMITS_CHUNKED: Final[Mapping[str, int]] = {
    "max_header": 2048,
    "key_ns": 128,
    "key_id": 512,
    "key_version": 64,
    "wrapped_dek": 1024,
    "max_chunk_size": 64 << 20,
    "max_frames": 81920,
}


def _v2_aead(code: int, encoding: str, framing: str, primitive: str) -> SuiteDescriptor:
    # Both v2 formats authenticate every byte before the payload: the whole value as one AAD,
    # a chunk together with its index and final flag.
    transcript = "header+aad" if framing == "whole" else "header+aad+chunk-index+final"

    return SuiteDescriptor(
        id=SuiteId(f"{encoding}/{primitive}"),
        code=code,
        purpose=CryptoPurpose.AEAD_STORAGE,
        primitive=primitive,
        encoding=encoding,
        framing=framing,
        transcript=transcript,
        key_role="data_key",
        reader_generation=2,
        parameters=_AEAD_SIZES,
        limits=_V2_LIMITS_WHOLE if framing == "whole" else _V2_LIMITS_CHUNKED,
        properties=frozenset({CryptoProperty.KEY_256, CryptoProperty.HEADER_AUTHENTICATED}),
        leakage=frozenset({"length"}),
    )


def _tls_group(code: int, name: str, *, hybrid: bool) -> SuiteDescriptor:
    # A TLS group keeps its IANA name, lowercased: that registry already names a complete
    # construction. Cataloguing a group permits nothing; it lets a leg be judged by name.
    return SuiteDescriptor(
        id=SuiteId(name),
        code=code,
        purpose=CryptoPurpose.TRANSPORT,
        primitive=name,
        encoding="tls13-group",
        framing="handshake",
        transcript="handshake",
        key_role="peer",
        reader_generation=1,
        properties=frozenset({CryptoProperty.PQ_KEM}) if hybrid else frozenset(),
    )


def _fzsig1(
    code: int,
    primitive: str,
    public_key: int,
    signature: int,
    *properties: CryptoProperty,
) -> SuiteDescriptor:
    # A detached signature over the FZSG framing of a domain and a payload, always under the
    # empty context. The seed is the private key's only stored form.
    return SuiteDescriptor(
        id=SuiteId(f"fzsig1/{primitive}"),
        code=code,
        purpose=CryptoPurpose.SIGNATURE,
        primitive=primitive,
        encoding="fzsig1",
        framing="detached",
        transcript="domain+payload",
        key_role="signing_keypair",
        reader_generation=1,
        parameters={"public_key": public_key, "signature": signature, "seed": 32, "context": 0},
        properties=frozenset({CryptoProperty.PUBLICLY_VERIFIABLE, *properties}),
    )


_ML_DSA_SIZES: Final[Mapping[str, tuple[int, int]]] = {
    "ml-dsa-44": (1312, 2420),
    "ml-dsa-65": (1952, 3309),
    "ml-dsa-87": (2592, 4627),
}
"""FIPS 204's public-key and signature lengths per parameter set."""


def _token_signature(code: int, encoding: str, name: str, primitive: str) -> SuiteDescriptor:
    # A signature over an identity token: a JWS's ASCII signing input, or a WebAuthn
    # assertion's authenticator data and client-data hash. ML-DSA signs either with the empty
    # context; its lengths are fixed, a classical suite's are left to its verifier.
    properties = {CryptoProperty.PUBLICLY_VERIFIABLE}
    parameters: dict[str, int | str] = {}

    if primitive in _ML_DSA_SIZES:
        public_key, signature = _ML_DSA_SIZES[primitive]
        parameters = {"public_key": public_key, "signature": signature, "context": 0}
        properties.add(CryptoProperty.PQ_SIGNATURE)

        if primitive == "ml-dsa-87":
            properties.add(CryptoProperty.NIST_CATEGORY_5)

    jws = encoding == "jws-compact"

    return SuiteDescriptor(
        id=SuiteId(f"{'jws' if jws else 'cose'}/{name}"),
        code=code,
        purpose=CryptoPurpose.SIGNATURE,
        primitive=primitive,
        encoding=encoding,
        framing="compact" if jws else "assertion",
        transcript="header+payload" if jws else "authenticator-data+client-data-hash",
        key_role="signing_keypair",
        reader_generation=1,
        parameters=parameters,
        properties=frozenset(properties),
    )


# Append-only. A code is allocated in catalogue order and never reused; an entry is never
# edited once released, because its id is a promise that it means one construction.
_SUITES: Final[tuple[SuiteDescriptor, ...]] = (
    _v1_aead(1, "fzev1", "whole", "aes-256-gcm"),
    _v1_aead(2, "fzev1", "whole", "chacha20-poly1305"),
    _v1_aead(3, "fzec1", "chunked", "aes-256-gcm"),
    _v1_aead(4, "fzec1", "chunked", "chacha20-poly1305"),
    SuiteDescriptor(
        id=SuiteId("fzsiv1/aes-256-siv"),
        code=5,
        purpose=CryptoPurpose.DETERMINISTIC,
        primitive="aes-256-siv",
        encoding="fzsiv1",
        framing="field",
        # No associated data: tenant and field are bound by deriving the key from them.
        transcript="none",
        key_role="root_secret",
        reader_generation=1,
        parameters={"key": 64, "kdf": "hkdf-sha256"},
        properties=frozenset({CryptoProperty.KEY_256, CryptoProperty.NONCE_MISUSE_RESISTANT}),
        leakage=frozenset({"equality", "length"}),
    ),
    SuiteDescriptor(
        id=SuiteId("kms/local-v2"),
        code=6,
        purpose=CryptoPurpose.KEY_WRAP,
        primitive="aes-256-gcm",
        encoding="kms-local-v2",
        framing="whole",
        transcript="key-ref",
        key_role="wrapping_key",
        reader_generation=1,
        parameters={"master": 32, "salt": 32, "nonce": 12},
        properties=frozenset({CryptoProperty.KEY_256}),
    ),
    _tls_group(7, "x25519", hybrid=False),
    _tls_group(8, "secp256r1", hybrid=False),
    _tls_group(9, "secp384r1", hybrid=False),
    _tls_group(10, "x25519mlkem768", hybrid=True),
    _tls_group(11, "secp256r1mlkem768", hybrid=True),
    _tls_group(12, "secp384r1mlkem1024", hybrid=True),
    _fzsig1(13, "ml-dsa-65", 1952, 3309, CryptoProperty.PQ_SIGNATURE),
    _fzsig1(
        14, "ml-dsa-87", 2592, 4627, CryptoProperty.PQ_SIGNATURE, CryptoProperty.NIST_CATEGORY_5
    ),
    _fzsig1(15, "ed25519", 32, 64),
    # A JWS access token under each algorithm forze's own signers issue.
    SuiteDescriptor(
        id=SuiteId("jws/hs256"),
        code=16,
        purpose=CryptoPurpose.MAC,
        primitive="hmac-sha256",
        encoding="jws-compact",
        framing="compact",
        transcript="header+payload",
        key_role="mac_key",
        reader_generation=1,
    ),
    _token_signature(17, "jws-compact", "rs256", "rsa-pkcs1v15-sha256"),
    _token_signature(18, "jws-compact", "rs384", "rsa-pkcs1v15-sha384"),
    _token_signature(19, "jws-compact", "rs512", "rsa-pkcs1v15-sha512"),
    _token_signature(20, "jws-compact", "es256", "ecdsa-p256-sha256"),
    _token_signature(21, "jws-compact", "es384", "ecdsa-p384-sha384"),
    _token_signature(22, "jws-compact", "es512", "ecdsa-p521-sha512"),
    _token_signature(23, "jws-compact", "eddsa", "eddsa"),
    _token_signature(24, "jws-compact", "ml-dsa-44", "ml-dsa-44"),
    _token_signature(25, "jws-compact", "ml-dsa-65", "ml-dsa-65"),
    _token_signature(26, "jws-compact", "ml-dsa-87", "ml-dsa-87"),
    # A passkey assertion under each COSE algorithm the passkey verifier accepts.
    _token_signature(27, "cose", "es256", "ecdsa-p256-sha256"),
    _token_signature(28, "cose", "eddsa", "eddsa"),
    _token_signature(29, "cose", "es384", "ecdsa-p384-sha384"),
    _token_signature(30, "cose", "es512", "ecdsa-p521-sha512"),
    _token_signature(31, "cose", "ps256", "rsa-pss-sha256"),
    _token_signature(32, "cose", "rs256", "rsa-pkcs1v15-sha256"),
    _token_signature(33, "cose", "es256k", "ecdsa-secp256k1-sha256"),
    _token_signature(34, "cose", "ml-dsa-44", "ml-dsa-44"),
    _token_signature(35, "cose", "ml-dsa-65", "ml-dsa-65"),
    _token_signature(36, "cose", "ml-dsa-87", "ml-dsa-87"),
    _v2_aead(37, "fzev2", "whole", "aes-256-gcm"),
    _v2_aead(38, "fzev2", "whole", "chacha20-poly1305"),
    _v2_aead(39, "fzec2", "chunked", "aes-256-gcm"),
    _v2_aead(40, "fzec2", "chunked", "chacha20-poly1305"),
)

SUITE_CATALOGUE: Final[Mapping[SuiteId, SuiteDescriptor]] = MappingProxyType(
    {descriptor.id: descriptor for descriptor in _SUITES}
)
"""Every suite this release knows, by id. Append-only; changed only by a release."""

_BY_CODE: Final[Mapping[int, SuiteDescriptor]] = MappingProxyType(
    {descriptor.code: descriptor for descriptor in _SUITES}
)

REVIEW_REQUIRED: Final[frozenset[SuiteId]] = frozenset()
"""Catalogued suites this release does not consider reviewed for production.

Release-curated status, not a descriptor field: a release removes an id once review and
interoperability testing pass. No preset permits one, and a policy that leaves its suites
unset never does."""

_V1_SUITES: Final[Mapping[tuple[str, bool], SuiteId]] = MappingProxyType(
    {
        ("AES-256-GCM", False): SuiteId("fzev1/aes-256-gcm"),
        ("ChaCha20-Poly1305", False): SuiteId("fzev1/chacha20-poly1305"),
        ("AES-256-GCM", True): SuiteId("fzec1/aes-256-gcm"),
        ("ChaCha20-Poly1305", True): SuiteId("fzec1/chacha20-poly1305"),
    }
)

_UNKNOWN_SUITE_CODE: Final = "core.crypto.unknown_suite"

# ....................... #


def _unknown_suite() -> CoreException:
    # A fixed summary and no details: the input may come from a header someone else wrote,
    # and a validation error's details reach the caller.
    return exc.validation("Unknown crypto suite", code=_UNKNOWN_SUITE_CODE)


# ....................... #


def suite(id: str) -> SuiteDescriptor:
    """Return the catalogued descriptor for suite *id*.

    :param id: The suite id, compared byte for byte.
    :returns: The descriptor.
    :raises CoreException: ``validation`` (``core.crypto.unknown_suite``) for anything
        uncatalogued, without echoing it.
    """

    descriptor = SUITE_CATALOGUE.get(SuiteId(id)) if isinstance(id, str) else None  # pyright: ignore[reportUnnecessaryIsInstance]

    if descriptor is None:
        raise _unknown_suite()

    return descriptor


# ....................... #


def suite_by_code(code: int, *, encoding: str) -> SuiteDescriptor:
    """Return the descriptor a wire *code* names within *encoding*.

    A code whose descriptor belongs to another encoding is refused, so a header of one format
    cannot name a construction of another.

    :param code: The ``u16`` wire code.
    :param encoding: The encoding of the header the code was read from.
    :returns: The descriptor.
    :raises CoreException: ``validation`` (``core.crypto.unknown_suite``) for an
        uncatalogued code, 0, or a code of another encoding, without echoing it.
    """

    descriptor = (
        _BY_CODE.get(code) if isinstance(code, int) and not isinstance(code, bool) else None
    )

    if descriptor is None or descriptor.encoding != encoding:
        raise _unknown_suite()

    return descriptor


# ....................... #


def v1_suite(alg: str, *, chunked: bool) -> SuiteDescriptor:
    """Return the suite a v1 envelope's AEAD label names.

    A fixed table over ``AES-256-GCM`` and ``ChaCha20-Poly1305``, whole and chunked: the
    trusted mapping a v1 reader uses, since a v1 header carries a label and no code.

    :param alg: The AEAD label from the envelope header.
    :param chunked: Whether the envelope is the chunked format.
    :returns: The descriptor.
    :raises CoreException: ``validation`` (``core.crypto.unknown_suite``) for any other
        label, without echoing it.
    """

    suite_id = _V1_SUITES.get((alg, chunked)) if isinstance(alg, str) else None  # pyright: ignore[reportUnnecessaryIsInstance]

    if suite_id is None:
        raise _unknown_suite()

    return SUITE_CATALOGUE[suite_id]
