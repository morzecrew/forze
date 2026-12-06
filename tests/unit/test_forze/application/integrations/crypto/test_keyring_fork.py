"""A forked child starts with a revoked keyring; the parent keeps its own.

Each check runs in a fresh interpreter that forks, so the fork hook sees exactly the keyrings
the script built. A child that hangs is ended by an alarm and reported as a failed check.
"""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap

import pytest

# ----------------------- #

pytestmark = pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")

_PRELUDE = textwrap.dedent(
    """
    import asyncio, os, signal, sys, traceback

    from forze.application.contracts.crypto import AesGcmAead, KeyRef, StaticKeyDirectory
    from forze.application.integrations.crypto import Keyring
    from forze.base.crypto import ChunkedStreamReader, unpack_envelope
    from forze.base.exceptions import CoreException
    from forze_kms.local import LocalKeyManagement

    ring = Keyring(
        kms=LocalKeyManagement({"cmk": b"\\x07" * 32}),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )
    run = asyncio.run

    async def source(*pieces):
        for piece in pieces:
            yield piece

    def revoked(call):
        try:
            call()
        except CoreException as error:
            return error.code == "core.crypto.key_revoked"
        return False

    def in_child(check):
        pid = os.fork()
        if pid == 0:
            signal.alarm(20)
            try:
                os._exit(0 if check() else 1)
            except BaseException:
                traceback.print_exc()
                os._exit(2)
        _, status = os.waitpid(pid, 0)
        return os.waitstatus_to_exitcode(status)
    """
)


def _run(body: str) -> str:
    script = _PRELUDE + textwrap.dedent(body)
    done = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert done.returncode == 0, done.stderr

    return done.stdout.strip()


# ....................... #


def test_a_child_seals_with_a_fresh_key_and_the_parent_keeps_its_cache() -> None:
    out = _run(
        """
        run(ring.warm(None))
        blob = run(ring.encrypt(b"value", tenant=None))
        assert ring.stats().data_keys_generated == 1

        def child():
            assert ring.stats().revocations == 1
            try:
                ring.decrypt_sync(blob)
            except CoreException as error:
                assert error.code == "core.crypto.cipher_not_warm"
            else:
                return False
            run(ring.encrypt(b"child", tenant=None))
            return ring.stats().data_keys_generated == 2

        assert in_child(child) == 0

        run(ring.encrypt(b"parent", tenant=None))
        assert ring.decrypt_sync(blob) == b"value"
        stats = ring.stats()
        print(stats.revocations, stats.data_keys_generated)
        """
    )

    assert out == "0 1"


def test_work_open_at_the_fork_stops_in_the_child_and_goes_on_in_the_parent() -> None:
    out = _run(
        """
        loop = asyncio.new_event_loop()

        sealing = ring.encrypt_stream(source(b"x" * 12), tenant=None, chunk_size=4)
        pieces = [loop.run_until_complete(anext(sealing)) for _ in range(2)]

        blob = loop.run_until_complete(ring.encrypt(b"value", tenant=None))
        envelope = unpack_envelope(blob)
        loop.run_until_complete(ring.ensure_unwrapped([envelope]))
        frozen = ring.freeze_decryptor([envelope])

        async def chunked():
            stream = ring.encrypt_stream(source(b"y" * 8), tenant=None, chunk_size=4)
            return b"".join([piece async for piece in stream])

        whole = loop.run_until_complete(chunked())
        reader = ChunkedStreamReader(max_chunk_size=ring.max_chunk_size)
        reader.feed(whole)
        reader.take_header()
        frames = list(reader.take_frames())
        opener = loop.run_until_complete(ring.open_chunked_stream(whole))
        loop.close()

        def child():
            fresh = asyncio.new_event_loop()
            try:
                return all([
                    revoked(lambda: fresh.run_until_complete(anext(sealing))),
                    revoked(lambda: frozen.decrypt_sync(blob)),
                    revoked(lambda: opener.open_frame(0, frames[0])),
                ])
            finally:
                fresh.close()

        assert in_child(child) == 0

        async def rest():
            return [piece async for piece in sealing]

        pieces += asyncio.run(rest())
        assert len(pieces) == 4
        assert frozen.decrypt_sync(blob) == b"value"
        assert opener.open_frame(0, frames[0]) == b"yyyy"
        print("parent-ok")
        """
    )

    assert out == "parent-ok"


def test_a_child_fills_although_the_parent_held_a_lock_stripe_at_the_fork() -> None:
    out = _run(
        """
        loop = asyncio.new_event_loop()
        stripe = ring._lock_for("cmk")
        loop.run_until_complete(stripe.acquire())
        loop.close()

        def child():
            blob = run(ring.encrypt(b"child", tenant=None))
            return run(ring.decrypt(blob)) == b"child"

        print(in_child(child), stripe.locked())
        """
    )

    assert out == "0 True"
