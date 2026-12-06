"""Typed ML-DSA (FIPS 204) keys over ``cryptography``.

:class:`MlDsaSigningKey` and :class:`MlDsaVerifyingKey` wrap the ML-DSA-44, 65 and 87 keys of
``cryptography`` (pyca) and add the rules a caller would otherwise repeat:

- every length is checked before the native call: a public key, seed, signature, mu or
  context of the wrong size never reaches the backend;
- signing a message, signing with a context and signing an external mu are separate methods,
  with no prehash switch; the context is a keyword that defaults to empty, as JOSE requires;
- :meth:`MlDsaSigningKey.generate` draws its seed from the secret-entropy seam, and the 32-byte
  seed is the only private export: a signing key has no ``repr`` of its key and refuses to be
  pickled;
- construction runs :func:`~forze.base.crypto.selftest.ensure_native` first, so a build whose
  backend does not run the parameter set is refused there, not at the first signature;
- errors are forze's: every verification failure, a wrong length included, is
  ``authentication``/``core.crypto.signature_invalid``.

Signing is hedged with the backend's randomness; there is no deterministic signing and no
HashML-DSA. The keys are synchronous: offload through ``run_cpu`` where a profile shows the
need.
"""

from __future__ import annotations

from typing import Final, Literal, NoReturn, final

import attrs
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric import mldsa

from ..exceptions import CoreException, exc
from ..primitives.entropy_source import secure_random_bytes
from .selftest import ensure_native

# ----------------------- #

MlDsaParameterSet = Literal["ml-dsa-44", "ml-dsa-65", "ml-dsa-87"]
"""A FIPS 204 parameter set."""

SEED_SIZE: Final = 32
"""Bytes in an ML-DSA seed, the only private export."""

MU_SIZE: Final = 64
"""Bytes in an external mu."""

MAX_CONTEXT_SIZE: Final = 255
"""The longest context FIPS 204 allows, in bytes."""

_SIZES: Final[dict[str, tuple[int, int]]] = {
    "ml-dsa-44": (1312, 2420),
    "ml-dsa-65": (1952, 3309),
    "ml-dsa-87": (2592, 4627),
}
"""(public key, signature) sizes in bytes, per parameter set."""

_PrivateKey = mldsa.MLDSA44PrivateKey | mldsa.MLDSA65PrivateKey | mldsa.MLDSA87PrivateKey
_PublicKey = mldsa.MLDSA44PublicKey | mldsa.MLDSA65PublicKey | mldsa.MLDSA87PublicKey

_PYCA: Final[dict[str, tuple[type[_PrivateKey], type[_PublicKey]]]] = {
    "ml-dsa-44": (mldsa.MLDSA44PrivateKey, mldsa.MLDSA44PublicKey),
    "ml-dsa-65": (mldsa.MLDSA65PrivateKey, mldsa.MLDSA65PublicKey),
    "ml-dsa-87": (mldsa.MLDSA87PrivateKey, mldsa.MLDSA87PublicKey),
}

_SIGNATURE_INVALID_CODE = "core.crypto.signature_invalid"
_KEY_INVALID_CODE = "core.crypto.key_invalid"
_ARGUMENT_INVALID_CODE = "core.crypto.pq_argument_invalid"


# ....................... #


def _signature_invalid() -> CoreException:
    return exc.authentication("ML-DSA signature verification failed", code=_SIGNATURE_INVALID_CODE)


def _key_invalid(summary: str) -> CoreException:
    return exc.validation(summary, code=_KEY_INVALID_CODE)


def _sizes(parameter_set: str) -> tuple[int, int]:
    sizes = _SIZES.get(parameter_set)

    if sizes is None:
        raise _key_invalid("Unknown ML-DSA parameter set; use ml-dsa-44, ml-dsa-65 or ml-dsa-87")

    return sizes


def _check_context(context: bytes) -> None:
    if len(context) > MAX_CONTEXT_SIZE:
        raise exc.validation(
            f"An ML-DSA context is at most {MAX_CONTEXT_SIZE} bytes, got {len(context)}",
            code=_ARGUMENT_INVALID_CODE,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, eq=False)
class MlDsaMuHasher:
    """External mu over (public key, context, message), with the message fed in parts.

    Made by :meth:`MlDsaVerifyingKey.mu_hasher`; :meth:`finalize` returns the 64 bytes that
    :meth:`MlDsaSigningKey.sign_mu` signs and :meth:`MlDsaVerifyingKey.verify_mu` checks.
    """

    _hasher: mldsa.MLDSAMuHasher = attrs.field(repr=False, alias="hasher")

    # ....................... #

    def update(self, data: bytes) -> None:
        """Feed the next part of the message."""

        self._hasher.update(data)

    def copy(self) -> MlDsaMuHasher:
        """An independent hasher holding the same state."""

        return MlDsaMuHasher(self._hasher.copy())

    def finalize(self) -> bytes:
        """The 64-byte mu. A hasher finalizes once."""

        return self._hasher.finalize()


# ....................... #


@final
@attrs.define(slots=True, frozen=True, eq=False)
class MlDsaVerifyingKey:
    """An ML-DSA public key: verifies signatures over a message or an external mu."""

    parameter_set: MlDsaParameterSet
    """The FIPS 204 parameter set."""

    _key: _PublicKey = attrs.field(repr=False, alias="key")
    """The ``cryptography`` public key."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        _sizes(self.parameter_set)

        if not isinstance(self._key, _PYCA[self.parameter_set][1]):
            raise _key_invalid(f"Not an {self.parameter_set} public key")

        ensure_native(self.parameter_set)

    # ....................... #

    @classmethod
    def from_public_bytes(cls, parameter_set: MlDsaParameterSet, raw: bytes) -> MlDsaVerifyingKey:
        """Load a raw public key.

        :raises CoreException: ``validation``/``core.crypto.key_invalid`` for a key of the wrong
            length or one the backend refuses; ``configuration``/``core.crypto.native_unsupported``
            when this build does not run the parameter set.
        """

        size, _ = _sizes(parameter_set)

        if len(raw) != size:
            raise _key_invalid(f"An {parameter_set} public key is {size} bytes, got {len(raw)}")

        ensure_native(parameter_set)

        try:
            key = _PYCA[parameter_set][1].from_public_bytes(raw)

        except ValueError as error:
            raise _key_invalid(f"The backend refused the {parameter_set} public key") from error

        return cls(parameter_set, key=key)

    # ....................... #

    def public_bytes(self) -> bytes:
        """The raw public key."""

        return self._key.public_bytes_raw()

    # ....................... #

    def verify(self, signature: bytes, message: bytes, *, context: bytes = b"") -> None:
        """Check *signature* over *message* under *context*.

        :raises CoreException: ``authentication``/``core.crypto.signature_invalid`` on any
            failure, a signature or context of the wrong length included.
        """

        if len(signature) != _sizes(self.parameter_set)[1] or len(context) > MAX_CONTEXT_SIZE:
            raise _signature_invalid()

        try:
            self._key.verify(signature, message, context)

        except (InvalidSignature, ValueError) as error:
            raise _signature_invalid() from error

    # ....................... #

    def verify_mu(self, signature: bytes, mu: bytes) -> None:
        """Check *signature* over an external *mu*.

        :raises CoreException: ``authentication``/``core.crypto.signature_invalid`` on any
            failure, a signature or mu of the wrong length included.
        """

        if len(signature) != _sizes(self.parameter_set)[1] or len(mu) != MU_SIZE:
            raise _signature_invalid()

        try:
            self._key.verify_mu(signature, mu)

        except (InvalidSignature, ValueError) as error:
            raise _signature_invalid() from error

    # ....................... #

    def mu_hasher(self, *, context: bytes = b"") -> MlDsaMuHasher:
        """A hasher computing mu over this key, *context* and a message fed to it.

        :raises CoreException: ``validation``/``core.crypto.pq_argument_invalid`` for a context
            over 255 bytes.
        """

        _check_context(context)

        return MlDsaMuHasher(mldsa.MLDSAMuHasher(self._key, context))


# ....................... #


@final
@attrs.define(slots=True, frozen=True, eq=False)
class MlDsaSigningKey:
    """An ML-DSA private key: signs a message or an external mu. Never pickled."""

    parameter_set: MlDsaParameterSet
    """The FIPS 204 parameter set."""

    _key: _PrivateKey = attrs.field(repr=False, alias="key")
    """The ``cryptography`` private key."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        _sizes(self.parameter_set)

        if not isinstance(self._key, _PYCA[self.parameter_set][0]):
            raise _key_invalid(f"Not an {self.parameter_set} private key")

        ensure_native(self.parameter_set)

    # ....................... #

    @classmethod
    def generate(cls, parameter_set: MlDsaParameterSet) -> MlDsaSigningKey:
        """A new key from a seed drawn through :func:`~forze.base.primitives.secure_random_bytes`."""

        return cls.from_seed(parameter_set, secure_random_bytes(SEED_SIZE))

    # ....................... #

    @classmethod
    def from_seed(cls, parameter_set: MlDsaParameterSet, seed: bytes) -> MlDsaSigningKey:
        """Rebuild a key from its 32-byte seed.

        :raises CoreException: ``validation``/``core.crypto.key_invalid`` for a seed of the
            wrong length or one the backend refuses; ``configuration``/
            ``core.crypto.native_unsupported`` when this build does not run the parameter set.
        """

        _sizes(parameter_set)

        if len(seed) != SEED_SIZE:
            raise _key_invalid(f"An {parameter_set} seed is {SEED_SIZE} bytes, got {len(seed)}")

        ensure_native(parameter_set)

        try:
            key = _PYCA[parameter_set][0].from_seed_bytes(seed)

        except ValueError as error:
            raise _key_invalid(f"The backend refused the {parameter_set} seed") from error

        return cls(parameter_set, key=key)

    # ....................... #

    def seed(self) -> bytes:
        """The 32-byte seed: the only form a signing key leaves in. Seal it before storing it."""

        return self._key.private_bytes_raw()

    # ....................... #

    def verifying_key(self) -> MlDsaVerifyingKey:
        """The matching public key."""

        return MlDsaVerifyingKey(self.parameter_set, key=self._key.public_key())

    # ....................... #

    def sign(self, message: bytes, *, context: bytes = b"") -> bytes:
        """Sign *message* under *context* (empty by default). Hedged: two calls differ.

        :raises CoreException: ``validation``/``core.crypto.pq_argument_invalid`` for a context
            over 255 bytes.
        """

        _check_context(context)

        return self._key.sign(message, context)

    # ....................... #

    def sign_mu(self, mu: bytes) -> bytes:
        """Sign an external *mu*, the 64 bytes :meth:`MlDsaMuHasher.finalize` returns.

        The signature verifies as a signature over the message the mu was computed from.

        :raises CoreException: ``validation``/``core.crypto.pq_argument_invalid`` for a mu that
            is not 64 bytes.
        """

        if len(mu) != MU_SIZE:
            raise exc.validation(
                f"An ML-DSA mu is {MU_SIZE} bytes, got {len(mu)}", code=_ARGUMENT_INVALID_CODE
            )

        return self._key.sign_mu(mu)

    # ....................... #

    def __getstate__(self) -> NoReturn:
        raise TypeError("An ML-DSA signing key is never pickled; export seed() and seal it")
