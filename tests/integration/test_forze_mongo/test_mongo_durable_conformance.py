"""Differential conformance: the mock durable journal behaves like the Mongo one.

The same three scenarios the Postgres leg runs (`tests/support/durable_conformance`), driven
against real Mongo and against the in-memory mock, asserting identical observable outcomes —
so "passed on the mock" means "matches this engine too", and the oracle DST simulates
against is not quietly modelling a store nobody deploys.

Mongo is where the comparison earns the most. Postgres expresses claim-and-fence in SQL the
database enforces for it — `FOR UPDATE SKIP LOCKED`, one `UPDATE … CASE` for the whole
cancel transition. Mongo has neither, so the same rules are re-expressed as a candidate
read plus a token-stamped `update_many`, and as two ordered statements. Two engines, one
rule, written twice: reading the code proves nothing here and only running both does.

# covers: DurableRunStorePort.enqueue
# covers: DurableRunStorePort.begin
# covers: DurableRunStorePort.claim_abandoned
# covers: DurableRunStorePort.renew
# covers: DurableFunctionStepPort.run
# covers: DurableRunAdminPort.request_cancel
# covers: DurableRunAdminPort.list_runs
# covers: DurableRunStorePort.mark_cancelled
# covers: DurableRunStorePort.refuse_cancel
# covers: DurableRunStorePort.mark_timed_out
# covers: DurableRunAdminPort.requeue_quarantined
# covers: DurableRunAdminPort.purge_finished
# covers: DurableScheduleStorePort.set_input
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, cast
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

from forze.application.contracts.durable.function import DurableCoalesceDue, DurableRunStorePort
from forze.base.primitives import utcnow
from forze_mock import (
    MockDurableFunctionStepAdapter,
    MockDurableRunStore,
    MockDurableScheduleStore,
    MockState,
)
from forze_mongo.adapters.durable import (
    MongoDurableFunctionStepAdapter,
    MongoDurableRunStore,
    MongoDurableRunWakes,
    MongoDurableScheduleStore,
)
from forze_mongo.execution.deps.configs import (
    MongoDurableRunConfig,
    MongoDurableScheduleConfig,
    MongoDurableStepConfig,
)
from forze_mongo.kernel.client import MongoClient
from tests.support.durable_cancel_races import (
    run_cancel_vs_complete_race,
    run_stale_holder_race,
)
from tests.support.durable_conformance import (
    COALESCE_DUE_OUTCOME,
    COALESCE_OUTCOME,
    FUNCTION_FILTER_OUTCOME,
    LOOKALIKE_OUTCOME,
    NEXT_DUE_OUTCOME,
    PURGE_OUTCOME,
    PURGE_WINDOW_OUTCOME,
    QUARANTINE_ADMIN_OUTCOME,
    REQUEUE_FAILED_OUTCOME,
    RETRY_OUTCOME,
    SCHEDULE_INPUT_RACE_OUTCOME,
    WAKE_OUTCOME,
    FirstCallRuns,
    mock_quarantine,
    run_claim_scenario,
    run_coalesce_due_scenario,
    run_coalesce_race_scenario,
    run_coalesce_scenario,
    run_control_scenario,
    run_function_filter_scenario,
    run_lifecycle_scenario,
    run_list_scenario,
    run_lookalike_scenario,
    run_next_due_scenario,
    run_purge_race_scenario,
    run_purge_scenario,
    run_purge_window_scenario,
    run_quarantine_admin_scenario,
    run_requeue_failed_scenario,
    run_requeue_race_scenario,
    run_retry_scenario,
    run_schedule_input_race_scenario,
    run_schedule_scenario,
    run_tenancy_scenario,
    run_wake_scenario,
    tenant_provider_for,
)

# ----------------------- #

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def run_collection(mongo_client: MongoClient) -> tuple[str, str]:
    """A run collection carrying the indexes the store needs for correctness.

    The partial unique index on ``idempotency_key`` is what makes two simultaneous enqueues
    of one key converge on a single run; partial because a run without a key must not
    collide with every other keyless run. The one on ``coalesce_key`` does the same for the
    unclaimed pending run a coalescing enqueue joins.
    """

    return await _run_collection(mongo_client)


@pytest_asyncio.fixture
async def replica_run_collection(mongo_client_replica: MongoClient) -> tuple[str, str]:
    """A run collection on a replica set, which serves change streams."""

    return await _run_collection(mongo_client_replica)


async def _run_collection(mongo_client: MongoClient) -> tuple[str, str]:
    db_name = (await mongo_client.db()).name
    name = f"durable_run_{uuid4().hex[:8]}"
    coll = await mongo_client.collection(name, db_name=db_name)
    await coll.create_index(
        [("idempotency_key", 1)],
        unique=True,
        partialFilterExpression={"idempotency_key": {"$type": "string"}},
    )
    await coll.create_index(
        [("coalesce_key", 1)],
        unique=True,
        partialFilterExpression={
            "coalesce_key": {"$type": "string"},
            "status": "pending",
            "attempts": 0,
        },
    )

    return db_name, name


@pytest_asyncio.fixture
async def step_collection(mongo_client: MongoClient) -> tuple[str, str]:
    """A step journal, which needs no index: its dedup key is the document ``_id``."""

    db_name = (await mongo_client.db()).name

    return db_name, f"durable_step_{uuid4().hex[:8]}"


@pytest_asyncio.fixture
async def schedule_collection(mongo_client: MongoClient) -> tuple[str, str]:
    """A schedule collection, which needs no index: its key is the scoped ``_id``."""

    db_name = (await mongo_client.db()).name

    return db_name, f"durable_schedule_{uuid4().hex[:8]}"


def _mongo_store(client: MongoClient, collection: tuple[str, str]) -> MongoDurableRunStore:
    return MongoDurableRunStore(
        client=client,
        config=MongoDurableRunConfig(collection=collection),
    )


def _mongo_quarantine(
    client: MongoClient, collection: tuple[str, str]
) -> Callable[[str], Awaitable[None]]:
    """Put a run into quarantine directly, as a recovery scan that could not open it would."""

    async def quarantine(run_id: str) -> None:
        coll = await client.collection(collection[1], db_name=collection[0])
        await client.update_one(
            coll, {"_id": run_id}, {"$set": {"status": "quarantined", "leased_until": None}}
        )

    return quarantine


# ....................... #


class TestDurableMockVsMongo:
    async def test_mock_matches_mongo_for_the_durable_lifecycle(
        self,
        mongo_client: MongoClient,
        run_collection: tuple[str, str],
        step_collection: tuple[str, str],
    ) -> None:
        mock_state = MockState()
        mock_out = await run_lifecycle_scenario(
            MockDurableRunStore(state=mock_state),
            lambda: MockDurableFunctionStepAdapter(state=mock_state),
        )

        mongo_out = await run_lifecycle_scenario(
            _mongo_store(mongo_client, run_collection),
            lambda: MongoDurableFunctionStepAdapter(
                client=mongo_client,
                config=MongoDurableStepConfig(collection=step_collection),
            ),
        )

        assert mock_out == mongo_out
        assert mock_out["step_ran_once"] == 1
        assert mock_out["final_status"] == "completed"

    async def test_mock_matches_mongo_for_list_runs(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_out = await run_list_scenario(MockDurableRunStore(state=MockState()))
        mongo_out = await run_list_scenario(_mongo_store(mongo_client, run_collection))

        assert mock_out == mongo_out
        # Anchor the shared expectation (newest-first, keyset paging, filters), so a matching
        # pair of wrong answers still fails.
        assert mock_out["all_names_newest_first"] == ["fn4", "fn3", "fn2", "fn1", "fn0"]
        assert mock_out["get_known"] == ("fn2", "completed", {"ok": True})
        assert mock_out["get_unknown"] is True
        assert mock_out["page1_names"] == ["fn4", "fn3"]
        assert mock_out["page2_names"] == ["fn2", "fn1"]
        assert mock_out["completed_names"] == ["fn2"]
        assert mock_out["by_name_count"] == 1
        assert mock_out["zero_limit_list"] == "validation"

    async def test_mock_matches_mongo_for_run_control(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_out = await run_control_scenario(MockDurableRunStore(state=MockState()))
        mongo_out = await run_control_scenario(_mongo_store(mongo_client, run_collection))

        assert mock_out == mongo_out

        assert mock_out["pending_ask"] is True
        assert mock_out["pending_status"] == "cancelled"
        assert mock_out["pending_not_reclaimed"] is True
        assert mock_out["terminal_ask"] is False

        assert mock_out["running_ask"] is True
        assert mock_out["running_ask_again"] is True
        assert mock_out["running_still_running"] is True
        assert mock_out["ask_instant_is_stable"] is True
        assert (mock_out["renewal_held"], mock_out["renewal_carries_cancel"]) == (True, True)

        # The fence is the whole safety story on more than one replica.
        assert mock_out["stale_renewal_held"] is False
        assert mock_out["stale_renewal_cancel"] is False
        assert mock_out["stale_landing_ignored"] is True
        assert mock_out["stale_refusal_ignored"] is True

        assert mock_out["running_final_status"] == "cancelled"
        assert mock_out["late_complete_status"] == "cancelled"
        assert mock_out["late_complete_output"] is None

        assert mock_out["refused_status"] == "completed"
        assert mock_out["refused_while_running"] is True
        assert (mock_out["refused_asked"], mock_out["refused_stamped"]) == (True, True)
        assert mock_out["unfenced_refusal_recorded"] is True

        # Not guarded on RUNNING, unlike every other write on this port — and that is the
        # ordering the runner produces, since the stamp goes down in a ``finally``.
        assert mock_out["late_refusal_status"] == "completed"
        assert mock_out["late_refusal_stamped"] is True

        assert mock_out["failed_status"] == "failed"
        assert mock_out["failed_error"] == "boom"
        assert mock_out["failed_error_after_stale_write"] == "boom"
        assert mock_out["forward_incomplete_status"] == "forward_incomplete"

        assert mock_out["timed_out_status"] == "timed_out"
        assert mock_out["timed_out_error"] == "cap exceeded"

        assert mock_out["cancelled_names"] == ["cancel-pending", "cancel-running"]
        assert mock_out["timed_out_names"] == ["timed-out"]
        assert mock_out["supports_cancel"] is True

    async def test_mock_matches_mongo_under_every_forced_race_schedule(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        # Comparing the *winner per ordering* — not merely that each side picked something
        # legal — is what catches a store resolving a tie the other way: both engines pass a
        # per-ordering legality check while disagreeing about who won, and the mock oracle
        # would then be proving a rule Mongo does not follow.
        db_name, coll_name = run_collection

        async def mongo_expire(store: DurableRunStorePort, run_id: str) -> None:
            coll = await mongo_client.collection(coll_name, db_name=db_name)
            await mongo_client.update_one(
                coll,
                {"_id": run_id},
                {"$set": {"leased_until": utcnow() - timedelta(hours=1)}},
            )

        async def mock_expire(store: DurableRunStorePort, run_id: str) -> None:
            state = cast(MockDurableRunStore, store).state
            state.durable_runs[run_id]["leased_until"] = utcnow() - timedelta(hours=1)

        mock_state = MockState()

        assert await run_cancel_vs_complete_race(
            lambda: MockDurableRunStore(state=mock_state)
        ) == await run_cancel_vs_complete_race(lambda: _mongo_store(mongo_client, run_collection))

        assert await run_stale_holder_race(
            lambda: MockDurableRunStore(state=mock_state), mock_expire
        ) == await run_stale_holder_race(
            lambda: _mongo_store(mongo_client, run_collection), mongo_expire
        )

    async def test_mock_matches_mongo_for_the_recovery_scan(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_out = await run_claim_scenario(MockDurableRunStore(state=MockState()))
        mongo_out = await run_claim_scenario(_mongo_store(mongo_client, run_collection))

        assert mock_out == mongo_out

        # Anchors, because "both scanners took the same run" is a pair of matching wrong
        # answers away from passing: the second scan must come back empty while the first
        # holder's lease is live, and the holder's fence must still be the one it was given.
        assert mock_out["first_scan_names"] == ["claimable"]
        assert mock_out["delayed_not_claimed"] is True
        assert mock_out["second_scan_names"] == []
        assert mock_out["holder_still_holds"] is True
        assert mock_out["begin_while_running"] is True
        assert mock_out["zero_limit_scan"] == []

    async def test_mock_matches_mongo_for_a_retry(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_out = await run_retry_scenario(MockDurableRunStore(state=MockState()))
        mongo_out = await run_retry_scenario(_mongo_store(mongo_client, run_collection))

        assert mock_out == mongo_out == RETRY_OUTCOME

    async def test_mock_matches_mongo_for_a_scan_of_some_functions(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_state = MockState()
        mock_out = await run_function_filter_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state, tenant_provider=tenant_provider_for(tenant)
            )
        )

        mongo_out = await run_function_filter_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            )
        )

        assert mock_out == mongo_out == FUNCTION_FILTER_OUTCOME

    async def test_mock_matches_mongo_for_the_tenant_boundary(
        self,
        mongo_client: MongoClient,
        run_collection: tuple[str, str],
        schedule_collection: tuple[str, str],
    ) -> None:
        mock_state = MockState()
        mock_out = await run_tenancy_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            ),
            lambda tenant: MockDurableScheduleStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            ),
        )

        mongo_out = await run_tenancy_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            ),
            lambda tenant: MongoDurableScheduleStore(
                client=mongo_client,
                config=MongoDurableScheduleConfig(collection=schedule_collection),
                tenant_provider=tenant_provider_for(tenant),
            ),
        )

        assert mock_out == mongo_out

        # A bound tenant reaches none of another's run, on any verb that takes a run id.
        assert (mongo_out["cross_load"], mongo_out["cross_begin"]) == (True, True)
        assert (mongo_out["cross_get_run"], mongo_out["own_get_run"]) == (True, True)
        assert mongo_out["cross_renew"] is False
        assert mongo_out["own_begin"] == "running"
        assert mongo_out["cross_complete_status"] == "running"
        assert mongo_out["cross_complete_output"] is None
        assert mongo_out["own_complete_status"] == "completed"
        assert mongo_out["own_complete_output"] == {"ok": True}
        assert mongo_out["cross_retry_status"] == "running"
        assert mongo_out["cross_fail_status"] == "running"
        assert mongo_out["cross_fail_error"] is None

        # An untagged run is completable from anywhere and readable afterwards. On Mongo the
        # null arm also matches a *missing* field, which is the intent: a document written
        # before the tag existed is untagged, not unreachable.
        assert mongo_out["orphan_begin"] is True
        assert mongo_out["orphan_renew"] is True
        assert mongo_out["orphan_status"] == "completed"
        assert mongo_out["orphan_output"] == {"ok": True}

        # …and invisible to a bound listing. Enumeration matches the tenant exactly.
        assert mongo_out["orphan_listed_by_b"] == []

        assert mongo_out["enqueue_mismatch"] == "authentication"
        assert mongo_out["explicit_tenant_reaches_owner"] == "for-b"
        assert mongo_out["explicit_tenant_hidden_from_other"] is True
        assert mongo_out["schedule_mismatch"] == "authentication"
        assert mongo_out["schedule_reaches_owner"] == "fn"
        assert mongo_out["schedule_hidden_from_other"] is True

    async def test_mock_matches_mongo_for_quarantined_runs(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_state = MockState()
        mock_out = await run_quarantine_admin_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            ),
            mock_quarantine(mock_state),
        )

        mongo_out = await run_quarantine_admin_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            ),
            _mongo_quarantine(mongo_client, run_collection),
        )

        assert mock_out == mongo_out == QUARANTINE_ADMIN_OUTCOME

    async def test_mock_matches_mongo_for_requeued_failed_runs(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_state = MockState()
        mock_out = await run_requeue_failed_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            )
        )
        mongo_out = await run_requeue_failed_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            )
        )

        assert mock_out == mongo_out == REQUEUE_FAILED_OUTCOME

    async def test_mock_matches_mongo_for_purged_runs(
        self,
        mongo_client: MongoClient,
        run_collection: tuple[str, str],
        step_collection: tuple[str, str],
    ) -> None:
        mock_state = MockState()
        mock_out = await run_purge_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            ),
            lambda: MockDurableFunctionStepAdapter(state=mock_state),
        )

        steps = MongoDurableStepConfig(collection=step_collection)
        mongo_out = await run_purge_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                step_config=steps,
                tenant_provider=tenant_provider_for(tenant),
            ),
            lambda: MongoDurableFunctionStepAdapter(client=mongo_client, config=steps),
        )

        assert mock_out == mongo_out == PURGE_OUTCOME

    async def test_mock_matches_mongo_for_coalesced_enqueues(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_state = MockState()
        mock_out = await run_coalesce_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            )
        )
        mongo_out = await run_coalesce_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            )
        )

        assert mock_out == mongo_out == COALESCE_OUTCOME

    async def test_mock_matches_mongo_for_moving_a_joined_runs_due_time(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_out = await run_coalesce_due_scenario(MockDurableRunStore(state=MockState()))
        mongo_out = await run_coalesce_due_scenario(
            MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
            )
        )

        assert mock_out == mongo_out == COALESCE_DUE_OUTCOME

    async def test_mock_matches_mongo_for_the_next_delayed_run(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_state = MockState()
        mock_out = await run_next_due_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            )
        )
        mongo_out = await run_next_due_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            )
        )

        assert mock_out == mongo_out == NEXT_DUE_OUTCOME

    async def test_mock_matches_mongo_for_every_run_left_waiting(
        self, mongo_client_replica: MongoClient, replica_run_collection: tuple[str, str]
    ) -> None:
        mock_state = MockState()
        mock_out = await run_wake_scenario(
            MockDurableRunStore(state=mock_state), mock_state.durable_wakes, quiet=0.05
        )
        config = MongoDurableRunConfig(collection=replica_run_collection)
        mongo_out = await run_wake_scenario(
            MongoDurableRunStore(client=mongo_client_replica, config=config),
            MongoDurableRunWakes(client=mongo_client_replica, config=config),
        )

        assert mock_out == mongo_out == WAKE_OUTCOME

    async def test_unannounced_writes_in_one_millisecond_stay_unannounced(
        self, mongo_client_replica: MongoClient, replica_run_collection: tuple[str, str]
    ) -> None:
        config = MongoDurableRunConfig(collection=replica_run_collection)
        store = MongoDurableRunStore(client=mongo_client_replica, config=config)
        heard: asyncio.Queue[str | None] = asyncio.Queue()
        listener = asyncio.create_task(
            MongoDurableRunWakes(client=mongo_client_replica, config=config).listen(
                heard.put_nowait
            )
        )
        # Every write in the same instant, as a fast pair of writes or a frozen clock gives.
        instant = utcnow()

        try:
            assert await asyncio.wait_for(heard.get(), timeout=10) is None

            with patch("forze_mongo.adapters.durable.run_store.utcnow", lambda: instant):
                await store.enqueue(
                    "quiet",
                    input_json=None,
                    coalesce_key="q",
                    available_at=instant + timedelta(hours=1),
                    wake=False,
                )
                await store.enqueue(
                    "quiet",
                    input_json=None,
                    coalesce_key="q",
                    coalesce_due=DurableCoalesceDue.SOONER,
                    wake=False,
                )

            await asyncio.sleep(0.4)

            assert heard.empty()

        finally:
            listener.cancel()
            await asyncio.gather(listener, return_exceptions=True)

    async def test_a_standalone_server_wakes_nothing_and_leaves_the_interval(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        heard: list[str | None] = []
        wakes = MongoDurableRunWakes(
            client=mongo_client, config=MongoDurableRunConfig(collection=run_collection)
        )
        listener = asyncio.create_task(wakes.listen(heard.append))

        await asyncio.sleep(0.5)

        # Neither a wake nor a failure, which the loop would retry on a backoff forever.
        assert not listener.done()
        assert heard == []

        listener.cancel()
        await asyncio.gather(listener, return_exceptions=True)

    async def test_mock_matches_mongo_for_untagged_lookalike_keys(
        self,
        mongo_client: MongoClient,
        run_collection: tuple[str, str],
        schedule_collection: tuple[str, str],
    ) -> None:
        mock_state = MockState()
        mock_out = await run_lookalike_scenario(
            lambda tenant: MockDurableRunStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            ),
            lambda tenant: MockDurableScheduleStore(
                state=mock_state,
                tenant_provider=tenant_provider_for(tenant),
            ),
        )

        mongo_out = await run_lookalike_scenario(
            lambda tenant: MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            ),
            lambda tenant: MongoDurableScheduleStore(
                client=mongo_client,
                config=MongoDurableScheduleConfig(collection=schedule_collection),
                tenant_provider=tenant_provider_for(tenant),
            ),
        )

        assert mock_out == mongo_out == LOOKALIKE_OUTCOME

    async def test_mock_matches_mongo_for_the_purge_window(
        self,
        mongo_client: MongoClient,
        run_collection: tuple[str, str],
        step_collection: tuple[str, str],
    ) -> None:
        mock_out = await run_purge_window_scenario(MockDurableRunStore(state=MockState()))
        mongo_out = await run_purge_window_scenario(
            MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                step_config=MongoDurableStepConfig(collection=step_collection),
            )
        )

        assert mock_out == mongo_out == PURGE_WINDOW_OUTCOME

    async def test_mock_matches_mongo_for_a_purge_racing_a_requeue(
        self,
        mongo_client: MongoClient,
        run_collection: tuple[str, str],
        step_collection: tuple[str, str],
    ) -> None:
        mock_state = MockState()
        mock_out = await run_purge_race_scenario(
            MockDurableRunStore(state=mock_state),
            lambda: MockDurableFunctionStepAdapter(state=mock_state),
        )

        steps = MongoDurableStepConfig(collection=step_collection)
        mongo_out = await run_purge_race_scenario(
            MongoDurableRunStore(
                client=mongo_client,
                config=MongoDurableRunConfig(collection=run_collection),
                step_config=steps,
            ),
            lambda: MongoDurableFunctionStepAdapter(client=mongo_client, config=steps),
        )

        assert mock_out == mongo_out == {"rounds": 20, "journal_follows_run": True}

    async def test_mock_matches_mongo_for_a_coalesce_racing_a_claim(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        mock_out = await run_coalesce_race_scenario(MockDurableRunStore(state=MockState()))
        mongo_out = await run_coalesce_race_scenario(_mongo_store(mongo_client, run_collection))

        assert mock_out == mongo_out == {"rounds": 30, "invariant_held": True}

    async def test_mock_matches_mongo_for_an_input_change_racing_a_fire(
        self, mongo_client: MongoClient, schedule_collection: tuple[str, str]
    ) -> None:
        mock_out = await run_schedule_input_race_scenario(
            MockDurableScheduleStore(state=MockState())
        )
        mongo_out = await run_schedule_input_race_scenario(
            MongoDurableScheduleStore(
                client=mongo_client,
                config=MongoDurableScheduleConfig(collection=schedule_collection),
            )
        )

        assert mock_out == mongo_out == SCHEDULE_INPUT_RACE_OUTCOME

    async def test_an_unnamed_requeue_leaves_a_run_tagged_after_its_check(
        self, mongo_client: MongoClient, run_collection: tuple[str, str]
    ) -> None:
        def store_for(tenant: UUID | None, client: Any = mongo_client) -> MongoDurableRunStore:
            return MongoDurableRunStore(
                client=client,
                config=MongoDurableRunConfig(collection=run_collection),
                tenant_provider=tenant_provider_for(tenant),
            )

        assert await run_requeue_race_scenario(
            store_for,
            lambda hook: store_for(None, FirstCallRuns(mongo_client, "update_many", hook)),
            _mongo_quarantine(mongo_client, run_collection),
        ) == {"moved": 1, "still_quarantined": ["qa"]}

    async def test_mock_matches_mongo_for_schedules(self, mongo_client: MongoClient) -> None:
        db_name = (await mongo_client.db()).name
        collection = (db_name, f"durable_schedule_{uuid4().hex[:8]}")

        mock_out = await run_schedule_scenario(MockDurableScheduleStore(state=MockState()))
        mongo_out = await run_schedule_scenario(
            MongoDurableScheduleStore(
                client=mongo_client,
                config=MongoDurableScheduleConfig(collection=collection),
            )
        )

        assert mock_out == mongo_out

        assert mock_out["due_ids"] == ["nightly"]
        # One due instant, one advance: the loser is told it advanced nothing.
        assert (mock_out["advanced"], mock_out["advanced_again"]) == (True, False)
        assert mock_out["not_due_after_advance"] == []
        assert mock_out["reput_cron"] == "*/5 * * * *"
        assert mock_out["paused_not_due"] == []
        assert (mock_out["deleted"], mock_out["delete_again"]) == (True, False)
        assert mock_out["zero_limit_due"] == []
        assert mock_out["load_after_delete"] is None
