"""Route watching on the routed Postgres client, and the wake source built on it.

# covers: RoutedPostgresClient.watch_routes
# covers: RoutedPostgresDurableRunWakes
"""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest

pytest.importorskip("psycopg")

from forze.application.contracts.durable.function import DurableRunWake
from forze_postgres.adapters.durable import PostgresDurableRunWakes, RoutedPostgresDurableRunWakes
from forze_postgres.adapters.durable import wakes as wakes_mod
from forze_postgres.kernel.client import RoutedPostgresClient
from tests.support.secrets_fixtures import MemSecretsByPath, tenant_secret_ref

# ----------------------- #


def _routed() -> RoutedPostgresClient:
    return RoutedPostgresClient(
        secrets=MemSecretsByPath({}),
        secret_ref_for_tenant=lambda tid: tenant_secret_ref(tid, "dsn"),
        tenant_provider=lambda: None,
    )


class _Pool:
    """Stands for a per-tenant pool whose close takes a while."""

    def __init__(self) -> None:
        self.release = asyncio.Event()

    async def close(self) -> None:
        await self.release.wait()


# ....................... #


async def test_a_watch_begun_while_a_pool_closes_hears_it_open_and_close() -> None:
    routed = _routed()
    closing, staying = _Pool(), _Pool()
    # Two tenants' pools on one database, as two tenants sharing it have.
    routed._route_dsns[id(closing)] = "db"
    routed._route_dsns[id(staying)] = "db"
    disposal = asyncio.create_task(routed._dispose_client(closing))  # type: ignore[arg-type]
    await asyncio.sleep(0)
    events: Counter[str] = Counter()

    routed.watch_routes(
        lambda dsn: events.update(["opened"]), lambda dsn: events.update(["closed"])
    )
    closing.release.set()
    await disposal

    # Balanced for the pool that closed, and the one still open is still counted.
    assert events == {"opened": 2, "closed": 1}


async def test_a_listen_whose_first_wake_fails_leaves_no_watch_behind() -> None:
    routed = _routed()

    def refuse(name: str | None) -> None:
        raise RuntimeError("callback failed")

    with pytest.raises(RuntimeError):
        await RoutedPostgresDurableRunWakes(client=routed).listen(refuse)

    assert routed._route_watchers == {}


async def test_a_routed_database_asks_for_a_sweep_only_when_it_listens_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(wakes_mod, "_ROUTE_RETRY_FIRST", 0.01)
    routed = _routed()
    starts: list[str] = []

    async def flaky(self: PostgresDurableRunWakes, wake: DurableRunWake) -> None:
        starts.append(self.dsn)  # type: ignore[arg-type]
        wake(None)  # listening, as the real one says

        if len(starts) == 1:
            raise ConnectionError("listener connection lost")

        await asyncio.Event().wait()

    heard: list[str | None] = []
    monkeypatch.setattr(PostgresDurableRunWakes, "listen", flaky)
    routed._route_dsns[1] = "db"
    listener = asyncio.create_task(
        RoutedPostgresDurableRunWakes(client=routed).listen(heard.append)
    )

    for _ in range(100):
        await asyncio.sleep(0.01)

        if len(starts) == 2:
            break

    listener.cancel()
    await asyncio.gather(listener, return_exceptions=True)

    # The source's own start, then the database's start after its failure; not its first.
    assert starts == ["db", "db"]
    assert heard == [None, None]


async def test_a_routed_database_that_could_not_connect_at_first_asks_once_it_listens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(wakes_mod, "_ROUTE_RETRY_FIRST", 0.01)
    routed = _routed()
    starts: list[str] = []

    async def unreachable_at_first(self: PostgresDurableRunWakes, wake: DurableRunWake) -> None:
        starts.append(self.dsn)  # type: ignore[arg-type]

        if len(starts) == 1:
            raise ConnectionError("could not connect")  # before it ever listened

        wake(None)
        await asyncio.Event().wait()

    heard: list[str | None] = []
    monkeypatch.setattr(PostgresDurableRunWakes, "listen", unreachable_at_first)
    routed._route_dsns[1] = "db"
    listener = asyncio.create_task(
        RoutedPostgresDurableRunWakes(client=routed).listen(heard.append)
    )

    for _ in range(100):
        await asyncio.sleep(0.01)

        if len(starts) == 2 and len(heard) == 2:
            break

    listener.cancel()
    await asyncio.gather(listener, return_exceptions=True)

    # Runs announced while it could not connect were heard by nobody: its first listen asks.
    assert heard == [None, None]
