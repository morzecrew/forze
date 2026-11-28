"""Reader/writer advisory locks on the Postgres client, against a live server.

A session lock holds one key for a long section on a connection of its own, and a
transaction lock shares or excludes it for one transaction: a build holds a workspace
alone while pages landing in its tables share the key, so the two never overlap. Whether a
key is free is asked from another session with the ``pg_try_`` functions, which never wait.
"""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest

pytest.importorskip("psycopg")

from forze.application.contracts.transaction import TX_LOCK_OUTSIDE_TRANSACTION_CODE
from forze.base.exceptions import CoreException
from forze.base.primitives import advisory_lock_key
from forze_postgres.kernel.client import ADVISORY_KEY_OUT_OF_RANGE_CODE, PostgresClient

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


def _key() -> int:
    return advisory_lock_key("advisory-test", uuid4())


async def _exclusive_free(client: PostgresClient, key: int) -> bool:
    # Detached, so the probe is another session even inside the caller's transaction.
    async with client.detached(), client.transaction():
        return bool(await client.fetch_value("SELECT pg_try_advisory_xact_lock(%s)", [key]))


async def _shared_free(client: PostgresClient, key: int) -> bool:
    async with client.detached(), client.transaction():
        return bool(await client.fetch_value("SELECT pg_try_advisory_xact_lock_shared(%s)", [key]))


# ....................... #


async def test_a_session_lock_excludes_until_its_scope_ends(pg_client: PostgresClient) -> None:
    key = _key()

    async with pg_client.advisory_session_lock(key):
        assert await _exclusive_free(pg_client, key) is False
        assert await _shared_free(pg_client, key) is False

    assert await _exclusive_free(pg_client, key) is True


async def test_shared_session_locks_exclude_only_writers(pg_client: PostgresClient) -> None:
    key = _key()

    async with pg_client.advisory_session_lock(key, shared=True):
        async with pg_client.advisory_session_lock(key, shared=True):
            assert await _shared_free(pg_client, key) is True
            assert await _exclusive_free(pg_client, key) is False

    assert await _exclusive_free(pg_client, key) is True


async def test_statements_inside_the_scope_do_not_ride_the_lock_connection(
    pg_client: PostgresClient,
) -> None:
    key = _key()

    async with pg_client.advisory_session_lock(key):
        # A transaction inside the scope is another session: its shared take conflicts.
        async with pg_client.transaction():
            assert pg_client.is_in_transaction()
            taken = await pg_client.fetch_value(
                "SELECT pg_try_advisory_xact_lock_shared(%s)", [key]
            )

        assert taken is False


async def test_a_transaction_lock_waits_for_a_session_holder(pg_client: PostgresClient) -> None:
    key = _key()
    order: list[str] = []
    held = asyncio.Event()
    release = asyncio.Event()

    async def build() -> None:
        async with pg_client.advisory_session_lock(key):
            order.append("build")
            held.set()
            await release.wait()
            # Inside the scope: the page may run as soon as the unlock reaches the server,
            # before this task resumes past the scope's exit.
            order.append("build done")

    async def page() -> None:
        await held.wait()

        async with pg_client.transaction():
            await pg_client.advisory_xact_lock(key, shared=True)
            order.append("page")

    builder = asyncio.create_task(build())
    pager = asyncio.create_task(page())
    await held.wait()
    await asyncio.sleep(0.2)

    assert order == ["build"], "the page must wait while the build holds the key"

    release.set()
    await asyncio.gather(builder, pager)

    assert order == ["build", "build done", "page"]


async def test_a_transaction_lock_ends_with_its_transaction(pg_client: PostgresClient) -> None:
    key = _key()

    async with pg_client.transaction():
        await pg_client.advisory_xact_lock(key)
        assert await _shared_free(pg_client, key) is False

    assert await _exclusive_free(pg_client, key) is True


async def test_a_transaction_lock_outside_a_transaction_is_refused(
    pg_client: PostgresClient,
) -> None:
    with pytest.raises(CoreException) as caught:
        await pg_client.advisory_xact_lock(_key())

    assert caught.value.code == TX_LOCK_OUTSIDE_TRANSACTION_CODE


@pytest.mark.parametrize("bad", [2**63, -(2**63) - 1, True, 1.0, "1"])
async def test_a_key_that_is_not_a_signed_64_bit_int_is_refused(
    pg_client: PostgresClient, bad: object
) -> None:
    with pytest.raises(CoreException) as caught:
        async with pg_client.advisory_session_lock(bad):  # type: ignore[arg-type]
            pass  # pragma: no cover

    assert caught.value.code == ADVISORY_KEY_OUT_OF_RANGE_CODE

    async with pg_client.transaction():
        with pytest.raises(CoreException) as caught:
            await pg_client.advisory_xact_lock(bad)  # type: ignore[arg-type]

    assert caught.value.code == ADVISORY_KEY_OUT_OF_RANGE_CODE


async def test_a_holder_whose_session_dies_frees_the_key(pg_client: PostgresClient) -> None:
    key = _key()

    with pytest.raises(CoreException):
        async with pg_client.advisory_session_lock(key):
            pid = await pg_client.fetch_value(
                "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted "
                "AND ((classid::bigint << 32) | objid::bigint) = %s",
                [key],
            )
            assert pid is not None
            await pg_client.execute("SELECT pg_terminate_backend(%s)", [pid])
            # The unlock on the way out finds the session gone; the server already freed it.

    assert await _exclusive_free(pg_client, key) is True


async def test_a_cancelled_wait_leaves_no_lock_behind(pg_client: PostgresClient) -> None:
    key = _key()
    held = asyncio.Event()
    release = asyncio.Event()

    async def holder() -> None:
        async with pg_client.advisory_session_lock(key):
            held.set()
            await release.wait()

    async def waiter() -> None:
        async with pg_client.advisory_session_lock(key):
            pytest.fail("the waiter must not get the key")  # pragma: no cover

    holding = asyncio.create_task(holder())
    await held.wait()
    waiting = asyncio.create_task(waiter())
    await asyncio.sleep(0.2)
    waiting.cancel()

    with pytest.raises(asyncio.CancelledError):
        await waiting

    release.set()
    await holding

    assert await _exclusive_free(pg_client, key) is True
