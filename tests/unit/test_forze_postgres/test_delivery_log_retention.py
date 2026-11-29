"""Unit tests for :func:`postgres_delivery_log_retention_lifecycle_step`.

The outbox stores are real, so the startup checks read real wiring; the rotation itself runs
against a server in ``tests/integration/test_forze_postgres/test_pg_delivery_log_retention.py``.

# covers: postgres_delivery_log_retention_lifecycle_step
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from forze.application.contracts.outbox import OutboxSpec
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.serialization import PydanticModelCodec
from forze.testing import context_from_deps
from forze_mock import MockDepsModule
from forze_postgres import (
    POSTGRES_CLIENT_CAPABILITY,
    PostgresClient,
    postgres_delivery_log_retention_lifecycle_step,
    rotate_delivery_log,
)
from forze_postgres.execution.deps import PostgresDepsModule
from forze_postgres.execution.deps.configs import PostgresOutboxConfig
from forze_postgres.execution.lifecycle import delivery_retention
from forze_postgres.execution.lifecycle.delivery_retention import (
    DeliveryLogRotation,
    _overlaps,
    _Partition,
    partition_name,
)
from forze_postgres.kernel.gateways.base import PostgresQualifiedName

pytestmark = pytest.mark.unit

# ----------------------- #


class _Payload(BaseModel):
    label: str


SPEC: OutboxSpec[_Payload] = OutboxSpec(name="consume", codec=PydanticModelCodec(_Payload))
_DAY = datetime(2026, 11, 29, tzinfo=UTC)


def _context(**config: Any) -> ExecutionContext:
    options: dict[str, Any] = {
        "relation": ("app", "outbox"),
        "storage": "consume",
        "delivery_log": ("app", "outbox_delivered"),
        **config,
    }

    return context_from_deps(
        PostgresDepsModule(
            client=PostgresClient(), outboxes={"consume": PostgresOutboxConfig(**options)}
        )()
    )


def _step(**kwargs: Any):
    return postgres_delivery_log_retention_lifecycle_step(
        **{"specs": [SPEC], "retention": timedelta(days=7), **kwargs}
    )


# ....................... #


class TestFactory:
    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"specs": []}, "at least one outbox spec"),
            ({"retention": timedelta(0)}, "retention must be positive"),
            ({"period": "week"}, "'day' or 'hour'"),
            ({"ahead": 0}, "at least one partition ahead"),
            ({"lock_timeout": timedelta(0)}, "must be positive"),
            ({"jitter": 1.0}, "Jitter"),
            # Two hours ahead, and a sleep of up to an hour and a half: refused.
            (
                {"period": "hour", "ahead": 1, "interval": timedelta(hours=1)},
                "longer than the 1 hour partition",
            ),
        ],
        ids=["no-specs", "no-retention", "period", "ahead", "lock-timeout", "jitter", "interval"],
    )
    def test_refuses_a_bad_configuration(self, kwargs: dict[str, Any], match: str) -> None:
        with pytest.raises(CoreException, match=match) as error:
            _step(**kwargs)

        assert error.value.kind is ExceptionKind.CONFIGURATION

    def test_runs_after_the_pool_in_a_long_running_process(self) -> None:
        step = _step()

        assert step.id == "postgres_delivery_log_retention"
        assert step.requires == (POSTGRES_CLIENT_CAPABILITY,)
        assert step.requires_long_running is True


class TestStartup:
    async def test_a_lock_timeout_not_under_the_pass_statement_timeout_is_refused(self) -> None:
        ctx = _context(pass_statement_timeout=timedelta(milliseconds=100))
        step = _step(lock_timeout=timedelta(milliseconds=100))

        with pytest.raises(CoreException) as error:
            await step.startup(ctx)

        assert error.value.code == "delivery_log_lock_timeout_too_long"

    async def test_a_route_without_a_delivery_log_is_refused(self) -> None:
        ctx = _context(delivery_log=None)

        with pytest.raises(CoreException, match="keeps no delivery log"):
            await _step().startup(ctx)

    async def test_an_outbox_that_is_not_postgres_is_refused(self) -> None:
        ctx = context_from_deps(MockDepsModule()())

        with pytest.raises(CoreException, match="is not a Postgres outbox"):
            await _step().startup(ctx)

    async def test_a_per_tenant_log_needs_the_tenants(self) -> None:
        ctx = _context(delivery_log=lambda tenant: ("app", f"delivered_{tenant}"))

        with pytest.raises(CoreException) as error:
            await _step().startup(ctx)

        assert error.value.code == "tenant_global_required"

    async def test_a_shared_log_is_not_rotated_once_per_tenant(self) -> None:
        with pytest.raises(CoreException, match="rotating it once per tenant"):
            await _step(tenants=list).startup(_context())


class TestRotate:
    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"retention": timedelta(hours=-1)}, "retention must be positive"),
            ({"retention": timedelta(0)}, "retention must be positive"),
            ({"ahead": 0}, "at least one partition ahead"),
            ({"period": "week"}, "'day' or 'hour'"),
            ({"lock_timeout": timedelta(0)}, "lock_timeout must be positive"),
        ],
        ids=["negative-retention", "no-retention", "ahead", "period", "lock-timeout"],
    )
    async def test_refuses_settings_before_it_touches_the_database(
        self, kwargs: dict[str, Any], match: str
    ) -> None:
        # A negative retention moves the cutoff past now, and would drop the current day.
        settings: dict[str, Any] = {
            "period": "day",
            "ahead": 2,
            "retention": timedelta(days=7),
            "lock_timeout": timedelta(milliseconds=100),
            **kwargs,
        }

        with pytest.raises(CoreException, match=match) as error:
            await rotate_delivery_log(
                object(),  # type: ignore[arg-type]  # any use of it would fail differently
                PostgresQualifiedName("app", "outbox_delivered"),
                **settings,
            )

        assert error.value.kind is ExceptionKind.CONFIGURATION


class TestTick:
    async def test_routes_sharing_one_log_rotate_it_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rotated: list[str] = []
        ticked = asyncio.Event()

        async def rotate(_client: Any, table: Any, **_: Any) -> DeliveryLogRotation:
            rotated.append(table.string())
            ticked.set()

            return DeliveryLogRotation(table=table.string())

        monkeypatch.setattr(delivery_retention, "rotate_delivery_log", rotate)
        log = ("app", "outbox_delivered")
        configs = {
            name: PostgresOutboxConfig(relation=("app", name), storage="consume", delivery_log=log)
            for name in ("orders", "invoices")
        }
        ctx = context_from_deps(PostgresDepsModule(client=PostgresClient(), outboxes=configs)())
        specs = [OutboxSpec(name=name, codec=PydanticModelCodec(_Payload)) for name in configs]
        step = _step(specs=specs, interval=timedelta(hours=1))

        await step.startup(ctx)

        try:
            await asyncio.wait_for(ticked.wait(), timeout=5)

        finally:
            await step.shutdown(ctx)

        assert rotated == ["app.outbox_delivered"]

    async def test_one_failing_route_does_not_stop_the_next(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rotated: list[str] = []
        ticked = asyncio.Event()

        async def rotate(_client: Any, table: Any, **_: Any) -> DeliveryLogRotation:
            if table.name == "orders_delivered":
                raise RuntimeError("connection reset")

            rotated.append(table.name)
            ticked.set()

            return DeliveryLogRotation(table=table.string())

        monkeypatch.setattr(delivery_retention, "rotate_delivery_log", rotate)
        configs = {
            name: PostgresOutboxConfig(
                relation=("app", name), storage="consume", delivery_log=("app", f"{name}_delivered")
            )
            for name in ("orders", "invoices")
        }
        ctx = context_from_deps(PostgresDepsModule(client=PostgresClient(), outboxes=configs)())
        specs = [OutboxSpec(name=name, codec=PydanticModelCodec(_Payload)) for name in configs]
        step = _step(specs=specs, interval=timedelta(hours=1))

        await step.startup(ctx)

        try:
            await asyncio.wait_for(ticked.wait(), timeout=5)

        finally:
            await step.shutdown(ctx)

        assert rotated == ["invoices_delivered"]


class TestNaming:
    def test_a_day_and_an_hour_are_named_in_utc(self) -> None:
        local = datetime(2026, 11, 29, 2, tzinfo=UTC).astimezone()

        assert partition_name("outbox_delivered", _DAY, "day") == "outbox_delivered_20261129"
        assert partition_name("outbox_delivered", local, "hour") == "outbox_delivered_2026112902"

    def test_a_name_past_one_identifier_is_refused(self) -> None:
        with pytest.raises(CoreException) as error:
            partition_name("d" * 60, _DAY, "day")

        assert error.value.code == "delivery_log_name_too_long"

    def test_an_unbounded_side_overlaps_everything_on_it(self) -> None:
        start, end = _DAY, _DAY + timedelta(days=1)
        fields: dict[str, Any] = {"schema": "app", "name": "p", "catch_all": False, "made": False}
        below = _Partition(**fields, lower=None, upper=_DAY)
        above = _Partition(**fields, lower=_DAY, upper=None)

        assert not _overlaps(start, end, below)
        assert _overlaps(start, end, above)
