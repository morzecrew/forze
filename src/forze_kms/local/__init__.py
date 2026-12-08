"""Self-hosted key management for Forze envelope encryption — no cloud, no extra.

Wraps data keys under operator-provided raw 32-byte master keys with
AES-256-GCM, entirely in process. The only dependency is ``cryptography`` via
:class:`~forze.base.crypto.AesGcmAead`, which is already a core dependency, so
this subpackage — unlike its cloud siblings — needs no extra to import.

See :class:`~forze_kms.local.LocalKeyManagement` for the threat model (master
keys live in process memory and configuration; the operator's host is the trust
boundary) and for wiring and rotation-overlap examples. To keep the keys off the
disk, seal them in a :class:`~forze_kms.local.PassphraseKeyFile` and start the app
locked with :class:`~forze_kms.local.LockableKeyManagement`.

:class:`~forze_kms.local.LocalSigner` signs with a private key held in process, loaded
from a :class:`~forze_kms.local.PrivateKeyFile`: a separate file, under its own passphrase.
"""

from .adapters import LocalKeyManagement, LocalSigner, LockableKeyManagement
from .key_file import PassphraseKeyFile, PrivateKeyEntry, PrivateKeyFile

# ----------------------- #

__all__ = [
    "LocalKeyManagement",
    "LockableKeyManagement",
    "PassphraseKeyFile",
    "LocalSigner",
    "PrivateKeyEntry",
    "PrivateKeyFile",
]
