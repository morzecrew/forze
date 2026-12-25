"""Port for the low-level GCP KMS client."""

from collections.abc import Awaitable, Sequence
from datetime import datetime
from typing import Protocol

# ----------------------- #


class GcpKmsClientPort(Protocol):
    """Low-level GCP KMS client (symmetric encrypt/decrypt plus lifecycle).

    GCP KMS has no ``GenerateDataKey``; the envelope adapter generates the data
    key itself and wraps it with :meth:`encrypt`, so this port exposes the two
    raw symmetric operations rather than a data-key API.
    """

    def initialize(self) -> Awaitable[None]:
        """Open the underlying async KMS client / channel."""

        ...  # pragma: no cover

    def close(self) -> Awaitable[None]:
        """Release the underlying client / channel."""

        ...  # pragma: no cover

    def health(self) -> Awaitable[tuple[str, bool]]:
        """Return ``(message, ok)``; must not raise."""

        ...  # pragma: no cover

    def encrypt(self, key_name: str, plaintext: bytes) -> Awaitable[bytes]:
        """Encrypt *plaintext* under the CryptoKey *key_name*, returning ciphertext.

        *key_name* is a CryptoKey resource name
        (``projects/…/locations/…/keyRings/…/cryptoKeys/…``); KMS uses the key's
        primary version.
        """

        ...  # pragma: no cover

    def decrypt(self, key_name: str, ciphertext: bytes) -> Awaitable[bytes]:
        """Decrypt *ciphertext* under the CryptoKey *key_name*, returning plaintext.

        KMS selects the version from the ciphertext, so rotation is transparent.
        """

        ...  # pragma: no cover

    # ....................... #
    # Key administration (per-tenant provisioning)

    def ensure_crypto_key(self, parent: str, crypto_key_id: str) -> Awaitable[str]:
        """Create a symmetric CryptoKey under the key ring *parent* (idempotent).

        Returns the CryptoKey resource name; an already-existing key is a no-op.
        """

        ...  # pragma: no cover

    def destroy_crypto_key_versions(
        self, key_name: str, version_names: Sequence[str]
    ) -> Awaitable[int]:
        """Schedule exactly the approved *version_names* of *key_name* for destruction.

        Google Cloud KMS cannot delete a CryptoKey — destroying its versions is the
        strongest teardown available, and the (empty) key resource remains.
        The client never re-lists versions at execution, so a version added after
        approval is not destroyed.
        Every name must be ``{key_name}/cryptoKeyVersions/<id>``; foreign or malformed
        names are rejected before any RPC.
        """

        ...  # pragma: no cover

    def list_crypto_key_versions(
        self, key_name: str
    ) -> Awaitable[tuple[tuple[str, datetime], ...]]:
        """Return ``(version_name, create_time)`` for every version under *key_name*.

        An absent CryptoKey returns an empty tuple.
        """

        ...  # pragma: no cover
