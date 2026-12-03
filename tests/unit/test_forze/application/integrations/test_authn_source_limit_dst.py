"""Concurrent logins from a few sources under the simulated clock: no source gets more than
``threshold`` failed checks in a window.

Three operations log in with a wrong password, each from its own address, over a verifier that
yields to the scheduler. The window spans the run, so the whole run is one window per source.
A limiter that counts a failure after the check instead of reserving before it must be caught,
which also proves the workload overlaps checks from one source at all.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from ipaddress import IPv4Address, IPv6Address, ip_address
from typing import Any

import attrs
import pytest

from forze.application.contracts.authn import (
    AuthnSpec,
    PasswordCredentials,
    SourceAttempt,
    VerifiedAssertion,
)
from forze.application.contracts.execution import Handler
from forze.application.execution import ExecutionContext
from forze.application.execution.operations.descriptors import OperationDescriptor
from forze.application.execution.operations.registry import (
    FrozenOperationRegistry,
    OperationRegistry,
)
from forze.application.integrations.authn import SourceLimitConfig, SourceLimiter
from forze.base.exceptions import CoreException, exc
from forze_dst import ModelState, Rule, Scenario, Simulation, SimulationConfig, Strategy
from forze_dst.invariants import Violation, named
from forze_dst.markers import record_event
from forze_dst.oracle.recorder import History
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_identity.authn.services import PasswordConfig
from forze_mock import MockDepsModule

pytestmark = pytest.mark.unit

# ----------------------- #

THRESHOLD = 3
ROUTE = "dst"
SOURCES = {
    "login_a": ip_address("198.51.100.1"),
    "login_b": ip_address("198.51.100.2"),
    "login_c": ip_address("2001:db8::1"),
}
KERNEL = AuthnKernelConfig(
    access_token_secret=b"k" * 32,
    refresh_token_pepper=b"p" * 32,
    password=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1),
)


class _SlowWrongPassword:
    async def verify_password(self, credentials: PasswordCredentials) -> VerifiedAssertion:
        await asyncio.sleep(0.05)  # simulated: lets other checks from the source start

        raise exc.authentication("Invalid login or password", code="invalid_credentials")


@attrs.define(slots=True, kw_only=True)
class _Login(Handler[None, None]):
    ctx: ExecutionContext
    op: str

    async def __call__(self, _args: None) -> None:
        port = self.ctx.authn.authn(AuthnSpec(name=ROUTE, enabled_methods=frozenset({"password"})))

        with self.ctx.inv_ctx.bind_client_address(SOURCES[self.op]):
            try:
                await port.authenticate_with_password(
                    PasswordCredentials(login="alice", password="nope")
                )

            except CoreException as error:
                if error.code == "invalid_credentials":
                    record_event("failed_check", source=self.op)


def _registry() -> FrozenOperationRegistry:
    def login(op: str) -> Callable[[ExecutionContext], _Login]:
        return lambda ctx: _Login(ctx=ctx, op=op)

    return OperationRegistry(
        handlers={op: login(op) for op in SOURCES},
        descriptors={
            op: OperationDescriptor(input_type=None, output_type=None, description="x")
            for op in SOURCES
        },
    ).freeze()


def _no_source_over_its_threshold(history: History) -> list[Violation]:
    checks = history.of_kind("failed_check")
    per_source = Counter(str(event.fields["source"]) for event in checks)

    return [
        Violation(
            invariant="no_source_over_its_threshold",
            message=f"{source} got {count} failed checks in one window, past {THRESHOLD}",
            events=tuple(e for e in checks if e.fields["source"] == source),
        )
        for source, count in per_source.items()
        if count > THRESHOLD
    ]


def _run() -> Any:
    def deps() -> list[Any]:
        return [
            MockDepsModule(),
            AuthnDepsModule(
                kernel=KERNEL,
                authn={ROUTE: frozenset({"password"})},
                password_verifiers={ROUTE: lambda ctx, spec: _SlowWrongPassword()},
                eligibility="allow_all",
                source_limit=SourceLimitConfig(threshold=THRESHOLD, window=timedelta(days=1)),
            ),
        ]

    scenario = Scenario(state=ModelState, act=tuple(Rule(op=op) for op in SOURCES))

    return Simulation(
        operations=_registry(),
        deps=deps,
        invariants=[named("no_source_over_its_threshold", _no_source_over_its_threshold)],
    ).run(
        SimulationConfig(strategy=Strategy.SCENARIO, act_count=30, concurrency=6, seeds=range(5)),
        scenario=scenario,
    )


# ....................... #


def test_no_source_gets_past_its_threshold() -> None:
    assert _run() is None


def test_a_limiter_counting_after_the_check_is_caught(monkeypatch: pytest.MonkeyPatch) -> None:
    @asynccontextmanager
    async def counts_after(
        self: SourceLimiter, address: IPv4Address | IPv6Address | None
    ) -> AsyncIterator[SourceAttempt]:
        suffix = f"authn_source:{self.source(address)}" if address else None

        if suffix and await self.counter.incr(0, suffix=suffix) >= self.config.threshold:
            raise exc.throttled("Too many attempts", code="source_limited")

        attempt = _Failed()
        yield attempt

        if suffix and attempt.failed:
            await self.counter.incr(1, suffix=suffix)

    monkeypatch.setattr(SourceLimiter, "attempt", counts_after)
    report = _run()

    assert report is not None
    assert "no_source_over_its_threshold" in str(report)


@attrs.define(slots=True)
class _Failed:
    failed: bool = False

    def fail(self) -> None:
        self.failed = True
