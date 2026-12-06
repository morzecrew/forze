"""Which post-quantum primitives the installed ``cryptography`` build actually runs.

A version is not a capability: ``cryptography`` built against an OpenSSL older than 3.5 refuses
the ML-KEM and ML-DSA operations its wheels run. :func:`native_self_test` therefore runs real
operations, once per process and never at import, and reports each primitive as ``passed``,
``unsupported`` or ``failed``. A component that wires a post-quantum primitive calls
:func:`ensure_native` when it is constructed and refuses on anything but ``passed``.

Per primitive, the first failure decides:

1. key generation from a fixed seed gives a public key whose SHA-256 matches a NIST ACVP
   key-generation vector, so a backend that is consistently wrong fails;
2. a round trip: ML-KEM encapsulates and decapsulates to one secret; ML-DSA signs and
   verifies, with an empty and with a non-empty context;
3. a tamper check: an ML-KEM ciphertext with one bit flipped decapsulates, without raising, to
   a different secret; an ML-DSA signature with one bit flipped, or checked under another
   context, is refused;
4. for ML-DSA, a signature over an external mu verifies as a signature over the message.

``UnsupportedAlgorithm``, or a module or attribute this build lacks, is ``unsupported``; any
other error or mismatch is ``failed``. This is a known-answer smoke test of the installed
backend, not a validation of it.
"""

from collections.abc import Callable, Mapping
from functools import cache
from hashlib import sha256
from types import MappingProxyType
from typing import Any, Final, Literal, final

import attrs
import cryptography
from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
from cryptography.hazmat.backends.openssl import backend

from ..exceptions import exc

# ----------------------- #

NativePrimitive = Literal["ml-kem-768", "ml-kem-1024", "ml-dsa-44", "ml-dsa-65", "ml-dsa-87"]
"""A post-quantum primitive the self-test checks, by its FIPS 203 / FIPS 204 parameter set."""

NativeStatus = Literal["passed", "unsupported", "failed"]
"""What the self-test found for one primitive."""

_NATIVE_UNSUPPORTED_CODE = "core.crypto.native_unsupported"

_PYCA_CLASS: Final[dict[NativePrimitive, str]] = {
    "ml-kem-768": "MLKEM768PrivateKey",
    "ml-kem-1024": "MLKEM1024PrivateKey",
    "ml-dsa-44": "MLDSA44PrivateKey",
    "ml-dsa-65": "MLDSA65PrivateKey",
    "ml-dsa-87": "MLDSA87PrivateKey",
}

# The first test of each group in ACVP-Server's ML-KEM-keyGen-FIPS203 (seed d ‖ z) and
# ML-DSA-keyGen-FIPS204 (seed), at commit c719d09b: the seed, and the SHA-256 of the
# public key it generates.
_KNOWN_ANSWERS: Final[dict[NativePrimitive, tuple[str, str]]] = {
    "ml-kem-768": (
        (
            "662f991d44c84d2580dd89393968ec2ddd33b905195c3596ec5293cd714f78cb"
            "c843f5583d31b7593c28859da3a127764d124352b6a7cc5b87d74ffc22894e05"
        ),
        "1d36fae0368a910719b0a7f18524d0c4d4bad9f531a6b83d1b61ad2c37e1b165",
    ),
    "ml-kem-1024": (
        (
            "7c8871d318c2c067887104c7e51c86d10f91ce1ebbfdc1c05584468e878d1114"
            "ef0634e59c78932b723a17fd4053a08b61ceaa9abef3b2b16e0d4babee33a2a0"
        ),
        "0dd1df69dfe2385da4c63d10126fac981f52e36658bdc95e1c718c6a34294fc7",
    ),
    "ml-dsa-44": (
        "0b12fa1c4d28bc2ee27d7973ae400991b26c7d97497b4f4eef66d2d945bdd22b",
        "a7c7d2055af14cf83f371b775bdc826a1f4c06ff753a141a9e99d15ddf27086b",
    ),
    "ml-dsa-65": (
        "89fa68c4fb91ef4b99881feec9c101b9b58387d20ac49067fcd0948ee63abdf7",
        "2e1ce7bf4fa9e8fe95222ee73e72656b3fda0c15b5f0fc0f5906f4a20254c9e7",
    ),
    "ml-dsa-87": (
        "8998d24ac3c5bc14f7a882db264ad148bda19ca0245b5ff3619c23886eaae8e8",
        "50fd0cb1bdcec5db75098c5acfd140cd0cf09ebae89b761fab699e549b81f8ef",
    ),
}

_MESSAGE = b"forze native self-test"
_CONTEXT = b"forze"


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class NativeSelfTest:
    """What the installed ``cryptography`` build runs, per post-quantum primitive."""

    cryptography_version: str
    """``cryptography.__version__``."""

    openssl_version: str
    """The backend's ``openssl_version_text()``."""

    results: Mapping[NativePrimitive, NativeStatus]
    """Each primitive's status: ``passed``, ``unsupported`` or ``failed``."""


# ....................... #


def _flip(data: bytes) -> bytes:
    return bytes([data[0] ^ 1]) + data[1:]


def _known_key(module: Any, primitive: NativePrimitive) -> Any:
    """The private key the primitive's fixed seed generates, or ``None`` when its public key
    differs from the known answer."""

    seed, digest = _KNOWN_ANSWERS[primitive]
    key = getattr(module, _PYCA_CLASS[primitive]).from_seed_bytes(bytes.fromhex(seed))
    public = key.public_key().public_bytes_raw()

    return key if sha256(public).hexdigest() == digest else None


def _refused(check: Callable[[], object]) -> bool:
    try:
        check()

    except InvalidSignature:
        return True

    return False


# ....................... #


def _mlkem(primitive: NativePrimitive) -> bool:
    from cryptography.hazmat.primitives.asymmetric import mlkem

    key = _known_key(mlkem, primitive)

    if key is None:
        return False

    secret, ciphertext = key.public_key().encapsulate()

    # Implicit rejection: a modified ciphertext of the right length gives another secret.
    return key.decapsulate(ciphertext) == secret and key.decapsulate(_flip(ciphertext)) != secret


def _mldsa(primitive: NativePrimitive) -> bool:
    from cryptography.hazmat.primitives.asymmetric import mldsa

    key = _known_key(mldsa, primitive)

    if key is None:
        return False

    public = key.public_key()
    public.verify(key.sign(_MESSAGE), _MESSAGE)
    signature = key.sign(_MESSAGE, _CONTEXT)
    public.verify(signature, _MESSAGE, _CONTEXT)

    if not (
        _refused(lambda: public.verify(_flip(signature), _MESSAGE, _CONTEXT))
        and _refused(lambda: public.verify(signature, _MESSAGE))
    ):
        return False

    hasher = mldsa.MLDSAMuHasher(public, _CONTEXT)
    hasher.update(_MESSAGE)
    public.verify(key.sign_mu(hasher.finalize()), _MESSAGE, _CONTEXT)

    return True


_CHECKS: Final[dict[NativePrimitive, Callable[[NativePrimitive], bool]]] = {
    "ml-kem-768": _mlkem,
    "ml-kem-1024": _mlkem,
    "ml-dsa-44": _mldsa,
    "ml-dsa-65": _mldsa,
    "ml-dsa-87": _mldsa,
}


def _status(primitive: NativePrimitive) -> NativeStatus:
    try:
        return "passed" if _CHECKS[primitive](primitive) else "failed"

    # A build without the primitive: pyca 47 imports the module and refuses every operation,
    # an older one lacks the module or the attribute.
    except (UnsupportedAlgorithm, ImportError, AttributeError):
        return "unsupported"

    # Anything else is a backend that runs the operation and gets it wrong.
    except Exception:
        return "failed"


# ....................... #


@cache
def native_self_test() -> NativeSelfTest:
    """Run every check once per process and keep the result.

    Never runs at import: the first :func:`ensure_native` runs it, at the construction of a
    component that wires a post-quantum primitive, or a caller asks for the report.
    """

    return NativeSelfTest(
        cryptography_version=cryptography.__version__,
        openssl_version=backend.openssl_version_text(),
        results=MappingProxyType({primitive: _status(primitive) for primitive in _CHECKS}),
    )


def ensure_native(primitive: NativePrimitive) -> None:
    """Refuse unless the installed ``cryptography`` build passed the self-test for *primitive*.

    :raises CoreException: ``configuration``/``core.crypto.native_unsupported`` unless the
        primitive's status is ``passed``; the message names the primitive, its status and
        both versions.
    """

    report = native_self_test()
    status = report.results.get(primitive, "unsupported")

    if status != "passed":
        raise exc.configuration(
            f"{primitive} is {status} on this cryptography build (cryptography "
            f"{report.cryptography_version}, {report.openssl_version}); post-quantum "
            "primitives need a cryptography build whose backend runs them",
            code=_NATIVE_UNSUPPORTED_CODE,
        )
