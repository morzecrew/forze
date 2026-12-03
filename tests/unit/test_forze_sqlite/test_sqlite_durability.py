"""A store's files across a ``kill -9``: what committed is read back by the next process,
what did not leaves nothing, and neither file shows what it holds."""

from __future__ import annotations

import os
import select
import signal
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from forze_identity.authn.application.specs import session_spec, webauthn_credential_spec
from tests.support.sqlite_formats import COUNTER
from tests.support.sqlite_store import sqlite_store

# ----------------------- #

ROOT = Path(__file__).resolve().parents[3]
PASSKEY = UUID("5f1c2a3e-0000-4000-8000-00000000c0de")
SESSION = UUID("5f1c2a3e-0000-4000-8000-00000000beef")
SUFFIX = "authn_lockout:login-digest-visible:0"

# The child commits a passkey, a session and a lockout counter, then, in "open" mode, writes
# another session inside a transaction it never ends. It says where it is and waits.
CHILD = f"""
import asyncio, sys
from pathlib import Path
from uuid import UUID
from forze_identity.authn.application.specs import session_spec, webauthn_credential_spec
from tests.support.sqlite_formats import AT, COUNTER
from tests.support.sqlite_store import TX, sqlite_store

async def main(directory, mode):
    store = sqlite_store(
        Path(directory),
        documents=[session_spec.name, webauthn_credential_spec.name],
        counters=[COUNTER.name],
    )
    passkeys = store.ctx.document.command(webauthn_credential_spec)
    sessions = store.ctx.document.command(session_spec)
    await passkeys.create(
        webauthn_credential_spec.write["create_cmd"](
            principal_id=UUID(int=1), credential_id="credential-id-visible",
            public_key="public-key-visible", alg=-7, aaguid="aaguid", sign_count=0,
            backup_eligible=False, backup_state=False, uv_at_registration=True,
            user_handle="user-handle-visible",
        ),
        id=UUID("{PASSKEY}"),
    )
    await sessions.create(
        session_spec.write["create_cmd"](
            principal_id=UUID(int=1), refresh_digest="refresh-digest-visible", expires_at=AT
        ),
        id=UUID("{SESSION}"),
    )
    await store.ctx.counter(COUNTER).incr(suffix="{SUFFIX}")
    print("committed", flush=True)

    if mode == "open":
        async with store.ctx.tx_ctx.scope(TX):
            await sessions.create(
                session_spec.write["create_cmd"](
                    principal_id=UUID(int=2), refresh_digest="never-committed", expires_at=AT
                )
            )
            print("inside", flush=True)
            await asyncio.sleep(3600)

    await asyncio.sleep(3600)

asyncio.run(main(sys.argv[1], sys.argv[2]))
"""


def _kill_after(directory: Path, mode: str, line: str) -> None:
    """Run the child until it prints *line*, then kill its process group with SIGKILL."""

    child = subprocess.Popen(
        [sys.executable, "-c", CHILD, str(directory), mode],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )

    try:
        seen: list[str] = []

        while line not in seen:
            ready, _, _ = select.select([child.stdout], [], [], 60)
            out = child.stdout.readline() if ready else ""  # type: ignore[union-attr]

            if not out:
                pytest.fail(f"the child stopped or stalled before {line!r}, after {seen}")

            seen.append(out.strip())

    finally:
        os.killpg(child.pid, signal.SIGKILL)
        child.wait(timeout=30)

    assert child.returncode == -signal.SIGKILL, "the child died of the kill, not on its own"


def _open(directory: Path) -> Any:
    return sqlite_store(
        directory,
        documents=[session_spec.name, webauthn_credential_spec.name],
        counters=[COUNTER.name],
    )


async def test_a_commit_outlives_a_kill_and_a_new_process_reads_it(tmp_path: Path) -> None:
    _kill_after(tmp_path, "committed", "committed")
    store = _open(tmp_path)

    passkey = await store.ctx.document.query(webauthn_credential_spec).find(
        {"$values": {"credential_id": "credential-id-visible"}}
    )
    assert passkey is not None and passkey.id == PASSKEY
    session = await store.ctx.document.query(session_spec).get(SESSION)
    assert session.refresh_digest == "refresh-digest-visible"
    assert await store.ctx.counter(COUNTER).incr(by=0, suffix=SUFFIX) == 1
    await store.close()


async def test_a_transaction_cut_by_a_kill_leaves_nothing(tmp_path: Path) -> None:
    _kill_after(tmp_path, "open", "inside")
    store = _open(tmp_path)
    sessions = await store.ctx.document.query(session_spec).find_many()

    assert [row.id for row in sessions.hits] == [SESSION]
    await store.close()


async def test_neither_file_shows_what_it_holds_and_both_are_private(tmp_path: Path) -> None:
    _kill_after(tmp_path, "committed", "committed")
    files = [tmp_path / "state.db", tmp_path / "state.counters.db"]
    raw = b"".join(path.read_bytes() for path in files)  # noqa: ASYNC240

    for needle in (
        b"credential-id-visible",
        b"public-key-visible",
        b"user-handle-visible",
        b"refresh-digest-visible",
        b"login-digest-visible",
        PASSKEY.bytes,
        SESSION.bytes,
        str(PASSKEY).encode(),
    ):
        assert needle not in raw, needle

    for path in files:
        assert stat.S_IMODE(path.stat().st_mode) == 0o600, path.name
