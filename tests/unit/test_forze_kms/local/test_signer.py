"""Unit tests for :class:`~forze_kms.local.PrivateKeyFile` and :class:`~forze_kms.local.LocalSigner`.

Real Argon2id, AES-GCM, ML-DSA and Ed25519 throughout, with the KDF parameters and floor
lowered as in ``test_key_file.py``.
"""

from __future__ import annotations

import asyncio
import copy
import pickle
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import attrs
import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from forze.application.contracts.crypto import CryptoPurpose, KeyCustody
from forze.application.contracts.crypto.signing import (
    Keyset,
    KeysetEntry,
    SignaturePolicy,
    SignatureRequirement,
    mu_for,
)
from forze.application.integrations.crypto.signing import SignatureVerifier, sign_payload
from forze.base.crypto.signatures import local_key_id, signed_message
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import ThreadPoolCpuExecutor, bind_cpu_executor
from forze.base.primitives.entropy_source import bind_secret_entropy
from forze_kms.local import (
    LocalSigner,
    LockableKeyManagement,
    PassphraseKeyFile,
    PrivateKeyFile,
)
from forze_kms.local import key_file as key_file_module
from tests.support.counting_executor import CountingExecutor

# ----------------------- #

PASSPHRASE = "correct horse battery staple"
ML65 = "fzsig1/ml-dsa-65"
ED = "fzsig1/ed25519"
DOMAIN = "forze.test.archive/v1"

_TINY = {"iterations": 1, "lanes": 1, "memory_kib": 8}


@pytest.fixture(autouse=True)
def _tiny_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(key_file_module, "_FLOOR", (1, 1, 8))


def _file(path: Path, purpose: CryptoPurpose = CryptoPurpose.SIGNATURE) -> PrivateKeyFile:
    return PrivateKeyFile(path, purpose, **_TINY)


def _created(tmp_path: Path, suite: str = ML65, version: str = "archive-2026-12") -> PrivateKeyFile:
    key_file = _file(tmp_path / "signing.key")
    key_file.create(PASSPHRASE, suite=suite, version=version)

    return key_file


def _refusal(call: Callable[[], object]) -> CoreException:
    with pytest.raises(CoreException) as refused:
        call()

    return refused.value


def _keyset(signer: LocalSigner) -> Keyset:
    family = "ed25519" if signer.suite == ED else "ml-dsa"

    return Keyset(
        trust_domain="archive",
        policy=SignaturePolicy(
            requirements=(SignatureRequirement(family=family, suites=frozenset({signer.suite})),)  # type: ignore[arg-type]
        ),
        entries=(KeysetEntry(key=signer.verification_key, status="active", custody="software"),),
    )


def _sealed_by_hand(path: Path, *, purpose: int, plaintext: bytes) -> Path:
    """A version 2 file sealed under PASSPHRASE with the tiny parameters, bypassing the writer."""

    salt, nonce = bytes(16), bytes(12)
    header = key_file_module._PRIVATE_HEADER.pack(b"FZKF", 2, purpose, 1, 1, 1, 8, salt, nonce)  # pyright: ignore[reportPrivateUsage]
    kek = PassphraseKeyFile._kek(PASSPHRASE, salt, (1, 1, 8))  # pyright: ignore[reportPrivateUsage]
    path.write_bytes(header + AESGCM(kek).encrypt(nonce, plaintext, header))
    path.chmod(0o600)

    return path


def _raise_os_error(*_: object, **__: object) -> None:
    raise OSError("disk full")


class _KnownSeed:
    def __init__(self, seed: bytes) -> None:
        self.seed = seed
        self.asked: list[int] = []

    def secret_bytes(self, n: int) -> bytes:
        self.asked.append(n)

        return self.seed[:n] if n == len(self.seed) else bytes(n)


# ....................... #


class TestPrivateKeyFile:
    @pytest.mark.parametrize("fails", [False, True], ids=["written", "write-fails"])
    @pytest.mark.parametrize("operation", ["create", "add_key"])
    def test_a_generated_seed_is_overwritten_once_written(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str, fails: bool
    ) -> None:
        key_file = _created(tmp_path) if operation == "add_key" else _file(tmp_path / "new.key")
        generated: list[key_file_module.PrivateKeyEntry] = []
        new_entry = PrivateKeyFile._new_entry  # pyright: ignore[reportPrivateUsage]

        def recording(
            self: PrivateKeyFile, suite: str, version: str
        ) -> key_file_module.PrivateKeyEntry:
            generated.append(new_entry(self, suite, version))

            return generated[-1]

        monkeypatch.setattr(PrivateKeyFile, "_new_entry", recording)

        if fails:
            monkeypatch.setattr(key_file_module, "_seal", _raise_os_error)

        try:
            getattr(key_file, operation)(PASSPHRASE, suite=ED, version="classical-1")

        except OSError:
            assert fails

        assert generated and not any(generated[0].seed)

    def test_the_key_file_round_trips(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)
        key_file.add_key(PASSPHRASE, suite=ED, version="classical-1")

        entries = _file(key_file.path).unlock(PASSPHRASE)

        assert set(entries) == {"archive-2026-12", "classical-1"}
        assert entries["archive-2026-12"].suite == ML65
        assert entries["classical-1"].suite == ED
        assert all(isinstance(e.seed, bytearray) and len(e.seed) == 32 for e in entries.values())
        assert stat_mode(key_file.path) == 0o600

    def test_key_generation_draws_through_the_secret_entropy_seam(self, tmp_path: Path) -> None:
        entropy = _KnownSeed(bytes(range(32)))

        with bind_secret_entropy(entropy):
            key_file = _created(tmp_path, suite=ED)

        # The seed, then the file's salt and nonce.
        assert entropy.asked == [32, 16, 12]
        entry = key_file.unlock(PASSPHRASE)["archive-2026-12"]
        assert bytes(entry.seed) == bytes(range(32))
        signer = LocalSigner(entry)
        assert signer.key.key_id == local_key_id(ED, signer.verification_key.public_key)

    def test_a_version_1_reader_refuses_a_version_2_file(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)

        refused = _refusal(lambda: PassphraseKeyFile(key_file.path, **_TINY).unlock(PASSPHRASE))

        assert refused.code == "core.crypto.unlock_failed"

    def test_a_version_2_reader_refuses_a_version_1_file(self, tmp_path: Path) -> None:
        path = tmp_path / "master.key"
        PassphraseKeyFile(path, **_TINY).create(PASSPHRASE)

        assert _refusal(lambda: _file(path).unlock(PASSPHRASE)).code == "core.crypto.unlock_failed"

    def test_an_edited_header_fails_like_a_wrong_passphrase(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)
        wrong = _refusal(lambda: key_file.unlock("wrong passphrase"))

        raw = bytearray(key_file.path.read_bytes())
        raw[20] ^= 1  # a salt byte
        key_file.path.write_bytes(bytes(raw))
        edited = _refusal(lambda: key_file.unlock(PASSPHRASE))

        assert (edited.code, edited.summary) == (wrong.code, wrong.summary)
        assert edited.code == "core.crypto.unlock_failed"

    def test_a_file_of_another_purpose_is_refused(self, tmp_path: Path) -> None:
        # A version 2 file sealed for kem keys, as a reader for that purpose would write it.
        path = _sealed_by_hand(tmp_path / "kem.key", purpose=2, plaintext=b"")

        refused = _refusal(lambda: _file(path).unlock(PASSPHRASE))
        assert refused.kind is ExceptionKind.CONFIGURATION
        assert refused.code == "core.crypto.key_file_purpose_mismatch"

        assert _file(path, CryptoPurpose.KEM).unlock(PASSPHRASE) == {}

        loaded = _refusal(
            lambda: LocalSigner.unlocked(_file(path, CryptoPurpose.KEM), PASSPHRASE, version="v")
        )
        assert loaded.code == "core.crypto.key_file_purpose_mismatch"

    def test_one_version_twice_fails_the_open(self, tmp_path: Path) -> None:
        (entry,) = _created(tmp_path).unlock(PASSPHRASE).values()
        plaintext = key_file_module._encode_entries([entry, entry])  # pyright: ignore[reportPrivateUsage]
        path = _sealed_by_hand(tmp_path / "twice.key", purpose=1, plaintext=bytes(plaintext))

        assert _refusal(lambda: _file(path).unlock(PASSPHRASE)).code == "core.crypto.unlock_failed"

    def test_the_purpose_cannot_be_swapped_without_failing_the_open(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)
        raw = bytearray(key_file.path.read_bytes())
        raw[5] = 2  # signature -> kem
        key_file.path.write_bytes(bytes(raw))

        refused = _refusal(lambda: _file(key_file.path, CryptoPurpose.KEM).unlock(PASSPHRASE))
        assert refused.code == "core.crypto.unlock_failed"

    def test_only_signature_and_kem_files_exist(self, tmp_path: Path) -> None:
        refused = _refusal(lambda: _file(tmp_path / "k", CryptoPurpose.MAC))

        assert refused.code == "core.crypto.key_file_input_invalid"

    @pytest.mark.parametrize(
        "suite", ["fzev1/aes-256-gcm", "fzsig1/unknown", "jws/ml-dsa-65", "cose/eddsa"]
    )
    def test_a_suite_outside_the_files_purpose_is_refused(self, tmp_path: Path, suite: str) -> None:
        refused = _refusal(lambda: _created(tmp_path, suite=suite))

        assert refused.code == "core.crypto.key_file_input_invalid"
        assert refused.details is None
        assert suite not in str(refused) and suite not in repr(refused)
        assert not (tmp_path / "signing.key").exists()

    def test_unsafe_files_are_refused(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)
        key_file.path.chmod(0o620)

        assert _refusal(lambda: key_file.unlock(PASSPHRASE)).code == "core.crypto.key_file_unsafe"

        directory = _file(tmp_path)

        assert _refusal(lambda: directory.unlock(PASSPHRASE)).code == "core.crypto.key_file_unsafe"

    def test_create_never_overwrites(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)
        before = key_file.path.read_bytes()

        refused = _refusal(lambda: key_file.create(PASSPHRASE, suite=ED, version="other"))

        assert refused.code == "core.crypto.key_file_exists"
        assert key_file.path.read_bytes() == before

    def test_versions_are_unique_and_removable(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)

        duplicate = _refusal(
            lambda: key_file.add_key(PASSPHRASE, suite=ED, version="archive-2026-12")
        )
        assert duplicate.code == "core.crypto.private_key_exists"

        key_file.add_key(PASSPHRASE, suite=ED, version="classical-1")
        key_file.remove_key(PASSPHRASE, "archive-2026-12")
        assert set(key_file.unlock(PASSPHRASE)) == {"classical-1"}

        unknown = _refusal(lambda: key_file.remove_key(PASSPHRASE, "archive-2026-12"))
        assert unknown.code == "core.crypto.private_key_unknown"

        key_file.remove_key(PASSPHRASE, "classical-1")
        assert key_file.unlock(PASSPHRASE) == {}

    def test_a_new_passphrase_keeps_the_keys(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)
        before = LocalSigner.unlocked(key_file, PASSPHRASE, version="archive-2026-12").key

        key_file.change_passphrase(PASSPHRASE, "a new passphrase")

        after = LocalSigner.unlocked(key_file, "a new passphrase", version="archive-2026-12").key
        assert after == before
        assert _refusal(lambda: key_file.unlock(PASSPHRASE)).code == "core.crypto.unlock_failed"

    def test_bad_input_is_refused_before_writing(self, tmp_path: Path) -> None:
        empty = _refusal(lambda: _created(tmp_path, version=""))
        long = _refusal(lambda: _created(tmp_path, version="v" * 256))
        passphrase = _refusal(lambda: _file(tmp_path / "x.key").create("", suite=ML65, version="v"))

        assert {empty.code, long.code, passphrase.code} == {"core.crypto.key_file_input_invalid"}
        assert list(tmp_path.iterdir()) == []

    def test_an_entry_never_shows_its_seed(self, tmp_path: Path) -> None:
        entry = _created(tmp_path).unlock(PASSPHRASE)["archive-2026-12"]

        assert bytes(entry.seed).hex() not in repr(entry)

    @pytest.mark.parametrize(
        "plaintext",
        [b"\x05abc", b"\x01a\x01b\x01c", b"\x01\xff\x01a\x01b\x01c"],
        ids=["truncated-field", "three-fields", "not-utf8"],
    )
    def test_a_malformed_entry_list_fails_the_open(self, tmp_path: Path, plaintext: bytes) -> None:
        path = _sealed_by_hand(tmp_path / "bad.key", purpose=1, plaintext=plaintext)

        assert _refusal(lambda: _file(path).unlock(PASSPHRASE)).code == "core.crypto.unlock_failed"

    def test_a_version_1_file_holding_no_key_is_refused(self, tmp_path: Path) -> None:
        # Sealed properly over no entries, so only the holding-no-key check can refuse it.
        path = tmp_path / "empty.key"
        salt, nonce = bytes(16), bytes(12)
        header = key_file_module._HEADER.pack(b"FZKF", 1, 1, 1, 1, 8, salt, nonce)  # pyright: ignore[reportPrivateUsage]
        kek = PassphraseKeyFile._kek(PASSPHRASE, salt, (1, 1, 8))  # pyright: ignore[reportPrivateUsage]
        path.write_bytes(header + AESGCM(kek).encrypt(nonce, b"", header))
        path.chmod(0o600)

        refused = _refusal(lambda: PassphraseKeyFile(path, **_TINY).unlock(PASSPHRASE))

        assert refused.code == "core.crypto.unlock_failed"

    @pytest.mark.parametrize(
        ("suite", "seed"),
        [(ED, bytearray(31)), ("fzsig1/ml-dsa-65", bytearray(33))],
        ids=["ed25519", "ml-dsa"],
    )
    def test_a_seed_of_the_wrong_length_is_refused(self, suite: str, seed: bytearray) -> None:
        refused = _refusal(lambda: key_file_module.signing_key_from_seed(suite, seed))

        assert refused.code == "core.crypto.key_invalid"


def stat_mode(path: Path) -> int:
    return path.stat().st_mode & 0o777


class TestLocalSigner:
    @pytest.mark.parametrize("suite", [ML65, "fzsig1/ml-dsa-87", ED])
    async def test_it_signs_what_its_keyset_verifies(self, tmp_path: Path, suite: str) -> None:
        signer = LocalSigner.unlocked(
            _created(tmp_path, suite=suite), PASSPHRASE, version="archive-2026-12"
        )
        keyset = _keyset(signer)

        signatures = await sign_payload([signer], keyset=keyset, domain=DOMAIN, payload=b"archive")

        await SignatureVerifier(keyset=keyset).verify(
            domain=DOMAIN, payload=b"archive", signatures=signatures
        )
        assert signer.key.provider == "local"
        assert signer.key.version == "archive-2026-12"
        assert signer.key.algorithm == suite.split("/")[1]
        assert signer.max_message_bytes is None

    async def test_a_sign_mu_signature_verifies_through_ordinary_verify(
        self, tmp_path: Path
    ) -> None:
        signer = LocalSigner.unlocked(_created(tmp_path), PASSPHRASE, version="archive-2026-12")
        keyset = _keyset(signer)
        message = signed_message(DOMAIN, b"archive")

        signature = await signer.sign_mu(mu_for(signer.verification_key, message))

        await SignatureVerifier(keyset=keyset).verify(
            domain=DOMAIN, payload=b"archive", signatures=[signature]
        )

    async def test_an_ed25519_key_signs_no_mu(self, tmp_path: Path) -> None:
        ml = LocalSigner.unlocked(_created(tmp_path), PASSPHRASE, version="archive-2026-12")
        key_file = _file(tmp_path / "ed.key")
        key_file.create(PASSPHRASE, suite=ED, version="e")
        ed = LocalSigner.unlocked(key_file, PASSPHRASE, version="e")

        with pytest.raises(CoreException) as refused:
            await ed.sign_mu(mu_for(ml.verification_key, b"m"))

        assert refused.value.code == "core.crypto.signer_refused"

    async def test_a_locked_signer_raises_locked_and_drops_its_seed(self, tmp_path: Path) -> None:
        entry = _created(tmp_path).unlock(PASSPHRASE)["archive-2026-12"]
        signer = LocalSigner(entry)

        signer.lock()

        assert signer.locked
        assert entry.seed == bytearray(32)

        with pytest.raises(CoreException) as refused:
            await signer.sign(b"m")

        assert refused.value.kind is ExceptionKind.UNAVAILABLE
        assert refused.value.code == "core.crypto.locked"

    async def test_a_sign_started_after_lock_never_sees_the_key(self, tmp_path: Path) -> None:
        signer = LocalSigner.unlocked(
            _created(tmp_path), PASSPHRASE, version="archive-2026-12", max_concurrent=1
        )
        release = asyncio.Event()
        started = asyncio.Event()

        class _Gate:
            async def run(self, fn: Callable[[], Any], *, label: str | None = None) -> Any:
                started.set()
                await release.wait()

                return fn()

        with bind_cpu_executor(_Gate()):
            running = asyncio.create_task(signer.sign(b"first"))
            await started.wait()
            queued = asyncio.create_task(signer.sign(b"second"))
            await asyncio.sleep(0)

            signer.lock()
            release.set()

            # The sign that held the key completes for its caller; the one waiting does not.
            assert len((await running).value) == 3309

            with pytest.raises(CoreException) as refused:
                await queued

        assert refused.value.code == "core.crypto.locked"

    async def test_at_most_max_concurrent_signs_run_at_once(self, tmp_path: Path) -> None:
        signer = LocalSigner.unlocked(
            _created(tmp_path, suite=ED), PASSPHRASE, version="archive-2026-12", max_concurrent=2
        )
        executor = CountingExecutor()

        with bind_cpu_executor(executor):
            signatures = await asyncio.gather(*(signer.sign(b"m") for _ in range(20)))

        assert executor.peak == 2
        assert len(signatures) == 20

    async def test_a_cancelled_sign_keeps_its_slot_until_its_native_call_ends(
        self, tmp_path: Path
    ) -> None:
        # A native call cannot be stopped, so the bound holds only if its slot outlives the caller.
        signer = LocalSigner.unlocked(
            _created(tmp_path, suite=ED), PASSPHRASE, version="archive-2026-12", max_concurrent=1
        )
        release, started = threading.Event(), threading.Semaphore(0)
        running: list[int] = []

        class _Blocking:
            def sign(self, message: bytes) -> bytes:
                running.append(1)
                started.release()
                release.wait(5)
                running.pop()

                return b"signature"

        object.__setattr__(signer, "_native", _Blocking())

        with bind_cpu_executor(ThreadPoolCpuExecutor(max_workers=2)):
            first = asyncio.create_task(signer.sign(b"a"))
            await asyncio.to_thread(started.acquire)
            first.cancel()
            second = asyncio.create_task(signer.sign(b"b"))
            await asyncio.sleep(0.05)

            assert len(running) == 1

            release.set()

            assert (await second).value == b"signature"
            with pytest.raises(asyncio.CancelledError):
                await first

    def test_lock_plugs_into_the_master_key_lock(self, tmp_path: Path) -> None:
        signer = LocalSigner.unlocked(_created(tmp_path), PASSPHRASE, version="archive-2026-12")
        kms = LockableKeyManagement()
        kms.unlock({"k1": bytes(32)})
        kms.on_lock(signer.lock)

        kms.lock()

        assert signer.locked

    def test_an_unknown_version_is_refused(self, tmp_path: Path) -> None:
        refused = _refusal(
            lambda: LocalSigner.unlocked(_created(tmp_path), PASSPHRASE, version="v9")
        )

        assert refused.kind is ExceptionKind.NOT_FOUND
        assert refused.code == "core.crypto.private_key_unknown"

    def test_an_entry_whose_seed_is_not_its_key_id_is_refused(self, tmp_path: Path) -> None:
        key_file = _created(tmp_path)
        key_file.add_key(PASSPHRASE, suite=ML65, version="other")
        entries = key_file.unlock(PASSPHRASE)
        swapped = key_file_module.PrivateKeyEntry(
            suite=ML65,
            key_id=entries["other"].key_id,
            version="archive-2026-12",
            seed=entries["archive-2026-12"].seed,
        )

        assert _refusal(lambda: LocalSigner(swapped)).code == "core.crypto.key_invalid"

        # The same entry, read from a file, is refused when unlocking too.
        plaintext = key_file_module._encode_entries([swapped])  # pyright: ignore[reportPrivateUsage]
        path = _sealed_by_hand(tmp_path / "swapped.key", purpose=1, plaintext=bytes(plaintext))
        unlocking = _refusal(
            lambda: LocalSigner.unlocked(_file(path), PASSPHRASE, version="archive-2026-12")
        )

        assert unlocking.code == "core.crypto.key_invalid"

    @pytest.mark.parametrize("version", ["archive-2026-12", "classical-1", "v9"])
    def test_unlocked_overwrites_every_seed_it_does_not_keep(
        self, tmp_path: Path, version: str
    ) -> None:
        key_file = _created(tmp_path)
        key_file.add_key(PASSPHRASE, suite=ED, version="classical-1")
        entries = key_file.unlock(PASSPHRASE)
        # Break the ML-DSA entry, so loading it fails after the seed left the file.
        entries["archive-2026-12"] = attrs.evolve(entries["archive-2026-12"], key_id="0" * 64)
        seeds = {name: entry.seed for name, entry in entries.items()}

        class _Opened:
            path = key_file.path
            purpose = CryptoPurpose.SIGNATURE

            def unlock(self, passphrase: str) -> dict[str, Any]:
                return dict(entries)

        if version == "classical-1":
            LocalSigner.unlocked(_Opened(), PASSPHRASE, version=version).lock()  # type: ignore[arg-type]

        else:
            with pytest.raises(CoreException):
                LocalSigner.unlocked(_Opened(), PASSPHRASE, version=version)  # type: ignore[arg-type]

        assert all(seed == bytearray(32) for seed in seeds.values())

    def test_it_reports_software_custody(self, tmp_path: Path) -> None:
        signer = LocalSigner.unlocked(_created(tmp_path), PASSPHRASE, version="archive-2026-12")
        signer.lock()

        (record,) = signer.crypto_evidence()

        assert record.purpose is CryptoPurpose.SIGNATURE
        assert record.custody is KeyCustody.SOFTWARE
        assert record.configured_suite == ML65
        assert record.parameters == {}

    def test_it_is_never_pickled_or_copied(self, tmp_path: Path) -> None:
        signer = LocalSigner.unlocked(_created(tmp_path), PASSPHRASE, version="archive-2026-12")

        for attempt in (pickle.dumps, copy.copy, copy.deepcopy):
            with pytest.raises(TypeError):
                attempt(signer)

    def test_its_repr_holds_no_key_material(self, tmp_path: Path) -> None:
        entry = _created(tmp_path).unlock(PASSPHRASE)["archive-2026-12"]
        seed = bytes(entry.seed).hex()

        assert seed not in repr(LocalSigner(entry))

    def test_max_concurrent_is_at_least_one(self, tmp_path: Path) -> None:
        entry = _created(tmp_path).unlock(PASSPHRASE)["archive-2026-12"]

        with pytest.raises(CoreException):
            LocalSigner(entry, max_concurrent=0)
