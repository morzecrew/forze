"""What carrying row-level-security settings costs a statement.

A route with ``rls=True`` runs each statement inside :meth:`PostgresClient.local_settings`:
a read that was one autocommit statement becomes ``BEGIN``, a ``set_config`` statement, the
read and ``COMMIT``; inside a caller's transaction a statement gains the ``set_config`` only.
Both are measured against the bare statement, interleaved, as the minimum of each round's
median, so the numbers say what pipelining the settings could win back.
"""

import statistics
import time
from collections.abc import Awaitable, Callable

import pytest

pytest.importorskip("psycopg")

from forze_postgres.kernel.client.client import PostgresClient

# ----------------------- #

_ROUNDS = 5
_CALLS = 200
_VALUES = {"app.tenant_id": "00000000-0000-0000-0000-000000000001", "app.user_id": "u"}
_READ = "SELECT 1"


async def _median_us(call: Callable[[], Awaitable[object]]) -> float:
    samples: list[float] = []

    for _ in range(_CALLS):
        start = time.perf_counter()
        await call()
        samples.append((time.perf_counter() - start) * 1e6)

    return statistics.median(samples)


@pytest.mark.perf
async def test_the_cost_of_carrying_settings(pg_client: PostgresClient) -> None:
    async def bare() -> object:
        return await pg_client.fetch_value(_READ)

    async def wrapped() -> object:
        async with pg_client.local_settings(_VALUES):
            return await pg_client.fetch_value(_READ)

    async def in_transaction_bare() -> object:
        async with pg_client.transaction():
            await pg_client.fetch_value(_READ)
            return await pg_client.fetch_value(_READ)

    async def in_transaction_wrapped() -> object:
        async with pg_client.transaction(), pg_client.local_settings(_VALUES):
            await pg_client.fetch_value(_READ)
            return await pg_client.fetch_value(_READ)

    legs = {
        "autocommit": bare,
        "autocommit+rls": wrapped,
        "tx(2)": in_transaction_bare,
        "tx(2)+rls": in_transaction_wrapped,
    }
    best = dict.fromkeys(legs, float("inf"))

    for leg in legs.values():
        await leg()

    for _ in range(_ROUNDS):
        for name, leg in legs.items():
            best[name] = min(best[name], await _median_us(leg))

    print(  # noqa: T201 — the measurement is the deliverable
        "\n[rls settings perf] "
        + "  ".join(f"{name}={us:.0f}us" for name, us in best.items())
        + f"  autocommit x{best['autocommit+rls'] / best['autocommit']:.2f}"
        + f"  tx x{best['tx(2)+rls'] / best['tx(2)']:.2f}"
    )

    # A wrapped read is four round trips against one; anything far past that is a regression
    # in the scope itself, not the price of the protocol.
    assert best["autocommit+rls"] < best["autocommit"] * 8
    assert best["tx(2)+rls"] < best["tx(2)"] * 4
