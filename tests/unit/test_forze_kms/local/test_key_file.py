"""Unit tests for :class:`~forze_kms.local.PassphraseKeyFile`.

Real Argon2id and real AES-GCM throughout. The parameters are lowered to the smallest
Argon2 accepts so the suite stays fast, which needs the floor lowered with them: that is
patched per test, and one test runs the shipped floor against a file sealed below it.
"""

from __future__ import annotations

import os
import stat
from pathlib import Path

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from forze.application.contracts.crypto import AesGcmAead, KeyRef, StaticKeyDirectory
from forze.application.integrations.crypto import Keyring
from forze.base.exceptions import CoreException, ExceptionKind
from forze_kms.local import LocalKeyManagement, PassphraseKeyFile
from forze_kms.local import key_file as key_file_module

# ----------------------- #

PASSPHRASE = "correct horse battery staple"

_TINY = {"iterations": 1, "lanes": 1, "memory_kib": 8}
"""The smallest Argon2id accepts — tests only."""

_DERIVE = PassphraseKeyFile._kek.__name__
"""The key-derivation method a test swaps out."""


@pytest.fixture(autouse=True)
def _tiny_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(key_file_module, "_FLOOR", (1, 1, 8))


def _file(path: Path) -> PassphraseKeyFile:
    return PassphraseKeyFile(path, **_TINY)


def _keyring(
    keys: dict[str, bytearray], key_id: str = "k1", previous: str | None = None
) -> Keyring:
    return Keyring(
        kms=LocalKeyManagement(keys),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(
            KeyRef(key_id=key_id),
            previous_key_ref=None if previous is None else KeyRef(key_id=previous),
        ),
    )


def _refused_unlock(sealed: PassphraseKeyFile, passphrase: str = PASSPHRASE) -> CoreException:
    with pytest.raises(CoreException) as refused:
        sealed.unlock(passphrase)

    return refused.value


# ....................... #
# Round trip


async def test_round_trip_survives_a_restart(tmp_path: Path) -> None:
    """Create, unlock, seal through a keyring; a fresh process unlocks again and opens it."""

    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)

    keys = _file(path).unlock(PASSPHRASE)
    assert set(keys) == {"k1"}
    assert all(isinstance(key, bytearray) and len(key) == 32 for key in keys.values())

    blob = await _keyring(keys).encrypt(b"signing key", tenant=None)

    # "Restart": nothing survives but the file.
    restarted = _keyring(PassphraseKeyFile(path, **_TINY).unlock(PASSPHRASE))
    assert await restarted.decrypt(blob) == b"signing key"


def test_create_makes_a_random_key_each_time(tmp_path: Path) -> None:
    _file(tmp_path / "a.key").create(PASSPHRASE)
    _file(tmp_path / "b.key").create(PASSPHRASE)

    assert _file(tmp_path / "a.key").unlock(PASSPHRASE) != _file(tmp_path / "b.key").unlock(
        PASSPHRASE
    )


def test_create_names_the_key_id(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE, key_id="prod-2026")

    assert set(_file(path).unlock(PASSPHRASE)) == {"prod-2026"}


def test_create_never_overwrites_a_key_file(tmp_path: Path) -> None:
    """Overwriting would destroy the only copy of the master keys."""

    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    before = path.read_bytes()

    with pytest.raises(CoreException) as refused:
        _file(path).create("another passphrase")

    assert refused.value.code == "core.crypto.key_file_exists"
    assert path.read_bytes() == before


def test_a_creator_that_loses_the_race_leaves_the_winners_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file that lands while the key is being derived is never replaced."""

    path = tmp_path / "master.key"
    derive = PassphraseKeyFile._kek
    landed: list[bool] = []

    def _winner_lands_meanwhile(*args: object) -> bytes:
        if not landed:
            landed.append(True)
            _file(tmp_path / "winner.key").create(PASSPHRASE)
            os.replace(tmp_path / "winner.key", path)

        return derive(*args)  # type: ignore[arg-type]

    monkeypatch.setattr(PassphraseKeyFile, _DERIVE, staticmethod(_winner_lands_meanwhile))
    with pytest.raises(CoreException) as refused:
        _file(path).create(PASSPHRASE)

    monkeypatch.setattr(PassphraseKeyFile, _DERIVE, staticmethod(derive))
    assert refused.value.code == "core.crypto.key_file_exists"
    assert set(_file(path).unlock(PASSPHRASE)) == {"k1"}
    assert sorted(p.name for p in tmp_path.iterdir()) == ["master.key"]


def test_a_rewrite_past_the_readable_size_is_refused_and_keeps_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    before = path.read_bytes()
    monkeypatch.setattr(key_file_module, "_MAX_FILE_BYTES", len(before) + 10)

    with pytest.raises(CoreException) as refused:
        _file(path).add_key(PASSPHRASE, "k2")

    assert refused.value.code == "core.crypto.key_file_input_invalid"
    assert path.read_bytes() == before
    assert set(_file(path).unlock(PASSPHRASE)) == {"k1"}


def test_the_file_is_private_to_its_owner(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)

    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert [entry.name for entry in tmp_path.iterdir()] == ["master.key"]  # no temp left


def test_the_file_holds_no_key_material_in_the_clear(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    key = bytes(_file(path).unlock(PASSPHRASE)["k1"])

    raw = path.read_bytes()
    assert key not in raw
    assert PASSPHRASE.encode() not in raw


def test_a_decomposed_passphrase_unlocks_a_composed_one(tmp_path: Path) -> None:
    """The same passphrase typed on two systems can arrive in different Unicode forms."""

    path = tmp_path / "master.key"
    _file(path).create("пароль й")  # precomposed U+0439

    assert set(_file(path).unlock("пароль й")) == {"k1"}  # и + combining breve


# ....................... #
# Refusals


def test_a_wrong_passphrase_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)

    refused = _refused_unlock(_file(path), "Tr0ub4dor&3")

    assert refused.code == "core.crypto.unlock_failed"
    assert refused.kind is ExceptionKind.AUTHENTICATION


@pytest.mark.parametrize(
    ("offset", "what"),
    [
        (0, "magic"),
        (4, "format version"),
        (5, "kdf id"),
        (22, "salt"),
        (38, "nonce"),
        (-1, "ciphertext tag"),
    ],
)
def test_a_tampered_file_gets_the_same_refusal_as_a_wrong_passphrase(
    tmp_path: Path, offset: int, what: str
) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    wrong = _refused_unlock(_file(path), "Tr0ub4dor&3")

    raw = bytearray(path.read_bytes())
    raw[offset] ^= 0x01
    path.write_bytes(bytes(raw))

    tampered = _refused_unlock(_file(path))

    assert (tampered.code, tampered.kind, tampered.summary) == (
        wrong.code,
        wrong.kind,
        wrong.summary,
    ), what


def test_a_truncated_file_gets_the_same_refusal(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    path.write_bytes(path.read_bytes()[:30])

    assert _refused_unlock(_file(path)).code == "core.crypto.unlock_failed"


def test_raising_the_kdf_parameters_in_the_header_is_detected(tmp_path: Path) -> None:
    """Every header byte is authenticated: an edit that stays above the floor still fails."""

    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)

    raw = bytearray(path.read_bytes())
    raw[6:10] = (2).to_bytes(4, "big")  # iterations 1 → 2
    path.write_bytes(bytes(raw))

    assert _refused_unlock(_file(path)).code == "core.crypto.unlock_failed"


def test_the_shipped_floor_refuses_a_file_sealed_below_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the right passphrase: the only reason left to refuse is the floor."""

    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)

    monkeypatch.undo()  # back to the shipped floor

    refused = _refused_unlock(PassphraseKeyFile(path))

    assert refused.code == "core.crypto.key_file_kdf_out_of_bounds"


@pytest.mark.parametrize(
    ("iterations", "lanes", "memory_kib"),
    [(2, 4, 65536), (3, 3, 65536), (3, 4, 65535)],
)
def test_the_shipped_floor_is_the_second_recommended_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, iterations: int, lanes: int, memory_kib: int
) -> None:
    """t=3, p=4, m=64 MiB; anything under it on any axis is refused, at sealing too."""

    monkeypatch.undo()

    with pytest.raises(CoreException) as refused:
        PassphraseKeyFile(tmp_path / "k", iterations=iterations, lanes=lanes, memory_kib=memory_kib)

    assert refused.value.code == "core.crypto.key_file_kdf_out_of_bounds"
    PassphraseKeyFile(tmp_path / "k", iterations=3, lanes=4, memory_kib=65536)  # at the floor


def test_a_header_asking_for_absurd_memory_is_refused_before_deriving(tmp_path: Path) -> None:
    """A crafted file must not make unlock allocate terabytes."""

    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)

    raw = bytearray(path.read_bytes())
    raw[14:18] = (0xFFFFFFFF).to_bytes(4, "big")
    path.write_bytes(bytes(raw))

    assert _refused_unlock(_file(path)).code == "core.crypto.key_file_kdf_out_of_bounds"


def test_an_empty_passphrase_is_refused_when_sealing(tmp_path: Path) -> None:
    with pytest.raises(CoreException) as refused:
        _file(tmp_path / "master.key").create("")

    assert refused.value.code == "core.crypto.key_file_input_invalid"
    assert not (tmp_path / "master.key").exists()


def test_an_authentic_but_malformed_key_map_gets_the_same_refusal(tmp_path: Path) -> None:
    """Sealed under the right passphrase, but its entry runs past the plaintext."""

    salt, nonce = bytes(16), bytes(12)
    header = key_file_module._HEADER.pack(b"FZKF", 1, 1, 1, 1, 8, salt, nonce)
    kek = PassphraseKeyFile._kek(PASSPHRASE, salt, (1, 1, 8))
    path = tmp_path / "master.key"
    path.write_bytes(header + AESGCM(kek).encrypt(nonce, b"\x02k1" + bytes(31), header))
    path.chmod(0o600)

    assert _refused_unlock(_file(path)).code == "core.crypto.unlock_failed"


def test_a_failed_rewrite_leaves_the_old_file_and_no_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    before = path.read_bytes()

    def refuse(*_: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(key_file_module.os, "replace", refuse)

    with pytest.raises(OSError, match="disk full"):
        _file(path).change_passphrase(PASSPHRASE, "new passphrase")

    assert path.read_bytes() == before
    assert [entry.name for entry in tmp_path.iterdir()] == ["master.key"]


def test_a_missing_file_is_named(tmp_path: Path) -> None:
    refused = _refused_unlock(_file(tmp_path / "absent.key"))

    assert refused.code == "core.crypto.key_file_unreadable"


# ....................... #
# File ownership and permissions


@pytest.mark.parametrize("mode", [0o620, 0o602, 0o666])
def test_a_file_writable_beyond_its_owner_is_refused(tmp_path: Path, mode: int) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    path.chmod(mode)

    refused = _refused_unlock(_file(path))

    assert refused.code == "core.crypto.key_file_unsafe"


def test_a_readable_file_is_still_accepted(tmp_path: Path) -> None:
    """Sealed contents: only writability lets another account swap the file."""

    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    path.chmod(0o644)

    assert set(_file(path).unlock(PASSPHRASE)) == {"k1"}


def test_a_file_owned_by_another_user_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    me = os.geteuid()

    monkeypatch.setattr(key_file_module.os, "geteuid", lambda: me + 1)

    refused = _refused_unlock(_file(path))

    assert refused.code == "core.crypto.key_file_unsafe"


def test_a_directory_is_refused(tmp_path: Path) -> None:
    refused = _refused_unlock(_file(tmp_path))

    assert refused.code == "core.crypto.key_file_unsafe"


def test_a_rewrite_refuses_an_unsafe_file_before_touching_it(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    path.chmod(0o666)
    before = path.read_bytes()

    with pytest.raises(CoreException) as refused:
        _file(path).change_passphrase(PASSPHRASE, "new passphrase")

    assert refused.value.code == "core.crypto.key_file_unsafe"
    assert path.read_bytes() == before


# ....................... #
# Passphrase change and key rotation


async def test_changing_the_passphrase_keeps_envelopes_readable(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    blob = await _keyring(_file(path).unlock(PASSPHRASE)).encrypt(b"cloud creds", tenant=None)
    before = path.read_bytes()

    _file(path).change_passphrase(PASSPHRASE, "a brand new passphrase")

    assert path.read_bytes() != before
    assert _refused_unlock(_file(path)).code == "core.crypto.unlock_failed"  # old one is gone
    reopened = _keyring(_file(path).unlock("a brand new passphrase"))
    assert await reopened.decrypt(blob) == b"cloud creds"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_changing_the_passphrase_needs_the_old_one(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    before = path.read_bytes()

    with pytest.raises(CoreException) as refused:
        _file(path).change_passphrase("not it", "new passphrase")

    assert refused.value.code == "core.crypto.unlock_failed"
    assert path.read_bytes() == before


def test_a_rewrite_reseals_with_a_fresh_salt_and_nonce(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    before = path.read_bytes()

    _file(path).change_passphrase(PASSPHRASE, PASSPHRASE)

    after = path.read_bytes()
    assert before[18:46] != after[18:46]  # salt and nonce
    assert _file(path).unlock(PASSPHRASE) is not None


async def test_add_and_remove_keys_compose_with_a_rotation_overlap(tmp_path: Path) -> None:
    """k1 seals, k2 joins, both open; k1 leaves once drained, and k2 still opens."""

    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    old = await _keyring(_file(path).unlock(PASSPHRASE)).encrypt(b"old", tenant=None)

    _file(path).add_key(PASSPHRASE, "k2")
    overlap = _file(path).unlock(PASSPHRASE)
    assert set(overlap) == {"k1", "k2"}

    new = await _keyring(overlap, key_id="k2").encrypt(b"new", tenant=None)
    assert await _keyring(overlap, key_id="k2", previous="k1").decrypt(old) == b"old"

    _file(path).remove_key(PASSPHRASE, "k1")
    after = _file(path).unlock(PASSPHRASE)
    assert set(after) == {"k2"}
    assert after["k2"] == overlap["k2"]
    assert await _keyring(after, key_id="k2").decrypt(new) == b"new"


def test_adding_an_existing_key_id_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)
    before = _file(path).unlock(PASSPHRASE)

    with pytest.raises(CoreException) as refused:
        _file(path).add_key(PASSPHRASE, "k1")

    assert refused.value.code == "core.crypto.master_key_exists"
    assert _file(path).unlock(PASSPHRASE) == before


def test_removing_an_unknown_or_the_last_key_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    _file(path).create(PASSPHRASE)

    with pytest.raises(CoreException) as unknown:
        _file(path).remove_key(PASSPHRASE, "nope")

    with pytest.raises(CoreException) as last:
        _file(path).remove_key(PASSPHRASE, "k1")

    assert unknown.value.code == "core.crypto.master_key_unknown"
    assert last.value.code == "core.crypto.master_key_last"
    assert set(_file(path).unlock(PASSPHRASE)) == {"k1"}


@pytest.mark.parametrize("key_id", ["", "x" * 256])
def test_a_key_id_the_format_cannot_hold_is_refused(tmp_path: Path, key_id: str) -> None:
    with pytest.raises(CoreException) as refused:
        _file(tmp_path / "master.key").create(PASSPHRASE, key_id=key_id)

    assert refused.value.code == "core.crypto.key_file_input_invalid"


# ....................... #
# Nothing secret leaks


def test_repr_and_errors_carry_no_secrets(tmp_path: Path) -> None:
    path = tmp_path / "master.key"
    sealed = _file(path)
    sealed.create(PASSPHRASE)
    key = bytes(sealed.unlock(PASSPHRASE)["k1"])

    refused = _refused_unlock(sealed, "wrong " + PASSPHRASE)
    text = f"{sealed!r} {refused!r} {refused.summary} {refused.details}"

    assert PASSPHRASE not in text
    assert key.hex() not in text
    assert refused.__cause__ is None
