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

# The child commits a passkey, a session and a lockout counter. In "open" mode it also commits
# 200 more sessions and, once told to go on, deletes every session inside a transaction it
# never ends, with a page cache small enough that the pages it changed spill into the file
# over the committed ones. It says where it is and waits.
CHILD = f"""
import asyncio, sys
from pathlib import Path
from uuid import UUID
from forze_identity.authn.application.specs import session_spec, webauthn_credential_spec
from tests.support.sqlite_formats import AT, COUNTER
from forze_sqlite.execution.deps.module import documents_file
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

    if mode == "open":
        bulk = await sessions.create_many(
            [
                session_spec.write["create_cmd"](
                    principal_id=UUID(int=2), refresh_digest=f"bulk-{{index}}", expires_at=AT
                )
                for index in range(200)
            ]
        )

    print("committed", flush=True)

    if mode == "open":
        sys.stdin.readline()
        file = documents_file(store.client, "state")
        await file.run(lambda conn: conn.execute("PRAGMA cache_size = 10"))

        async with store.ctx.tx_ctx.scope(TX):
            await sessions.kill_many([UUID("{SESSION}"), *(row.id for row in bulk)])
            print("inside", flush=True)
            await asyncio.sleep(3600)

    await asyncio.sleep(3600)

asyncio.run(main(sys.argv[1], sys.argv[2]))
"""


def _kill_after(directory: Path, mode: str, line: str) -> dict[str, bytes]:
    """Run the child until it prints *line*, then kill its process group with SIGKILL.

    Returns the documents file's bytes as each line arrived; on ``committed`` the child is
    then told to go on.
    """

    child = subprocess.Popen(
        [sys.executable, "-c", CHILD, str(directory), mode],
        cwd=ROOT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    snapshots: dict[str, bytes] = {}

    try:
        while line not in snapshots:
            ready, _, _ = select.select([child.stdout], [], [], 60)
            out = child.stdout.readline().strip() if ready else ""  # type: ignore[union-attr]

            if not out:
                pytest.fail(f"the child stopped or stalled before {line!r}, after {snapshots}")

            snapshots[out] = (directory / "state.db").read_bytes()

            if out == "committed" and line != out:
                child.stdin.write("go\n")  # type: ignore[union-attr]
                child.stdin.flush()  # type: ignore[union-attr]

    finally:
        os.killpg(child.pid, signal.SIGKILL)
        child.wait(timeout=30)

    assert child.returncode == -signal.SIGKILL, "the child died of the kill, not on its own"

    return snapshots


def _open(directory: Path) -> Any:
    return sqlite_store(
        directory,
        documents=[session_spec.name, webauthn_credential_spec.name],
        counters=[COUNTER.name],
    )


async def test_a_commit_is_read_by_a_new_process_after_a_kill(tmp_path: Path) -> None:
    # SIGKILL keeps the OS page cache, so this cannot tell a synced commit from an unsynced
    # one; test_the_connection_syncs_every_commit_and_holds_the_file pins the sync.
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
    snapshots = _kill_after(tmp_path, "open", "inside")

    # The cut transaction reached the file, so only the journal can take it back out.
    assert snapshots["inside"] != snapshots["committed"]
    store = _open(tmp_path)
    sessions = await store.ctx.document.query(session_spec).find_many()

    assert len(sessions.hits) == 201
    assert SESSION in {row.id for row in sessions.hits}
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
