"""End-to-end outbox payload encryption: ciphertext at rest, plaintext after relay."""

from __future__ import annotations

from datetime import timedelta
from uuid import uuid4

import pytest
from typing import Any

from pydantic import BaseModel

from forze.application.contracts.crypto import PlaintextAcceptance, PlaintextAcceptanceDepKey
from forze.application.contracts.deps import Deps
from forze.application.contracts.inbox import InboxSpec
from forze.application.contracts.outbox import (
    OutboxDestination,
    OutboxEncryptionTier,
    OutboxSpec,
    OutboxStatus,
)
from forze.application.contracts.queue import QueueMessage, QueueSpec
from forze.application.execution import DepsRegistry, ExecutionRuntime
from forze.application.integrations.crypto import PAYLOAD_CIPHER_MISSING_CODE
from forze.base.exceptions import CoreException, exc
from forze.application.integrations.outbox import is_encrypted_payload
from forze.base.primitives import utcnow
from forze.base.serialization import PydanticModelCodec
from forze_kits.integrations.consumer import QueueConsumer
from forze_kits.integrations.outbox import (
    OutboxRelay,
    outbox_flush_tx_on_success_factory,
)
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.adapters import MockState
from forze_mock.adapters.outbox import MockOutboxRow

# ----------------------- #


class _EventPayload(BaseModel):
    n: int


def _specs(
    *, encryption: OutboxEncryptionTier
) -> tuple[OutboxSpec[_EventPayload], QueueSpec[_EventPayload]]:
    codec = PydanticModelCodec(_EventPayload)
    outbox_spec = OutboxSpec(
        name="events",
        codec=codec,
        destination=OutboxDestination.queue(route="jobs", channel="jobs"),
        encryption=encryption,
    )
    return outbox_spec, QueueSpec(name="jobs", codec=codec)


# ....................... #


@pytest.mark.asyncio
async def test_payload_encrypted_at_rest_then_decrypted_on_relay() -> None:
    outbox_spec, queue_spec = _specs(encryption="at_rest")
    runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

    async with runtime.scope():
        ctx = runtime.get_context()

        await ctx.outbox.command(outbox_spec).stage("job.requested", _EventPayload(n=7))
        await outbox_flush_tx_on_success_factory(outbox_spec)(ctx)(0, 0)

        state = ctx.deps.provide(MockStateDepKey)
        stored = state.outbox_rows["events"][0].payload

        # Ciphertext at rest: the stored payload is an envelope wrapper, not {"n": 7}.
        assert is_encrypted_payload(stored)
        assert "n" not in stored

        result = await OutboxRelay(outbox_spec=outbox_spec).to_queue(ctx, queue_spec)

        # The relay decrypted, decoded, and published the plaintext model.
        assert result.published == 1
        entry = state.queues["jobs"]["jobs"][0]
        assert entry.message.payload == _EventPayload(n=7)


@pytest.mark.asyncio
async def test_relay_tolerates_legacy_plaintext_rows() -> None:
    """A plaintext row written before encryption was enabled still relays."""

    outbox_spec, queue_spec = _specs(encryption="at_rest")
    runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

    async with runtime.scope():
        ctx = runtime.get_context()
        state = ctx.deps.provide(MockStateDepKey)
        state.outbox_rows["events"] = [
            MockOutboxRow(
                id=uuid4(),
                outbox_route="events",
                event_id=uuid4(),
                event_type="job.requested",
                payload={"n": 9},  # legacy plaintext, no envelope wrapper
                status=OutboxStatus.PENDING,
                tenant_id=None,
                execution_id=None,
                correlation_id=None,
                causation_id=None,
                occurred_at=utcnow(),
                created_at=utcnow(),
                processing_at=None,
            )
        ]

        result = await OutboxRelay(outbox_spec=outbox_spec).to_queue(ctx, queue_spec)

        assert result.published == 1
        assert state.queues["jobs"]["jobs"][0].message.payload == _EventPayload(n=9)


@pytest.mark.asyncio
async def test_end_to_end_relay_tolerates_legacy_plaintext_rows() -> None:
    """A plaintext row on an end_to_end route relays as the decoded model, not the raw
    dict (which would mis-route through the transient-retry path)."""

    outbox_spec, queue_spec = _specs(encryption="end_to_end")
    runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

    async with runtime.scope():
        ctx = runtime.get_context()
        state = ctx.deps.provide(MockStateDepKey)
        state.outbox_rows["events"] = [
            MockOutboxRow(
                id=uuid4(),
                outbox_route="events",
                event_id=uuid4(),
                event_type="job.requested",
                payload={"n": 11},  # legacy plaintext, no envelope wrapper
                status=OutboxStatus.PENDING,
                tenant_id=None,
                execution_id=None,
                correlation_id=None,
                causation_id=None,
                occurred_at=utcnow(),
                created_at=utcnow(),
                processing_at=None,
            )
        ]

        result = await OutboxRelay(outbox_spec=outbox_spec).to_queue(ctx, queue_spec)

        assert result.published == 1
        assert state.queues["jobs"]["jobs"][0].message.payload == _EventPayload(n=11)


@pytest.mark.asyncio
async def test_end_to_end_ciphertext_through_broker_decrypted_by_consumer() -> None:
    """e2e: relay publishes ciphertext; the consumer decrypts before the handler."""

    outbox_spec, queue_spec = _specs(encryption="end_to_end")
    inbox_spec = InboxSpec(name="events")
    state = MockState()
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            MockDepsModule(state=state, strict_tx=True)
        ).freeze()
    )

    async with runtime.scope():
        ctx = runtime.get_context()

        await ctx.outbox.command(outbox_spec).stage("job.requested", _EventPayload(n=42))
        await outbox_flush_tx_on_success_factory(outbox_spec)(ctx)(0, 0)

        # e2e: the relay forwards ciphertext, it is NOT decrypted before publish.
        result = await OutboxRelay(outbox_spec=outbox_spec).to_queue(ctx, queue_spec)
        assert result.published == 1
        # The broker holds the ciphertext envelope, not the plaintext model.
        assert is_encrypted_payload(state.queues["jobs"]["jobs"][0].message.payload)

        received: list[_EventPayload] = []

        async def _handler(message: QueueMessage[_EventPayload]) -> None:
            received.append(message.payload)

        run = await QueueConsumer(
            queue="jobs",
            queue_spec=queue_spec,
            handler=_handler,
            inbox_spec=inbox_spec,
            tx_route="mock",
        ).run(ctx, timeout=timedelta(milliseconds=250))

        # The consumer decrypted the envelope and the handler saw the plaintext model.
        assert run.processed == 1
        assert received == [_EventPayload(n=42)]


@pytest.mark.asyncio
async def test_plaintext_route_unaffected() -> None:
    """encrypt=False keeps payloads plaintext at rest (no regression)."""

    outbox_spec, queue_spec = _specs(encryption="none")
    runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

    async with runtime.scope():
        ctx = runtime.get_context()
        await ctx.outbox.command(outbox_spec).stage("job.requested", _EventPayload(n=3))
        await outbox_flush_tx_on_success_factory(outbox_spec)(ctx)(0, 0)

        state = ctx.deps.provide(MockStateDepKey)
        assert state.outbox_rows["events"][0].payload == {"n": 3}


@pytest.mark.asyncio
async def test_a_missing_keyring_aborts_the_pass_instead_of_failing_the_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The relay's half of the deployment-fault rule both consumer runners share.

    Encrypted rows meeting a ``None`` keyring is a wiring mistake, and every encrypted row
    in the outbox will hit it identically. ``mark_failed`` per row would dead-letter the
    entire encrypted backlog at claim-batch rate for that mistake, so the relay aborts the
    pass and leaves the rows to be reclaimed — the same verdict, for the same reason, as
    ``is_payload_cipher_missing`` in both consumer runners.

    Verified here because it was the third site relying on the rule being written down
    three times rather than checked: the drain-gate bug was a rule present in one runner
    and missing from its twin, and an unverified rule is one refactor from the same place.
    """

    outbox_spec, queue_spec = _specs(encryption="at_rest")
    runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

    async with runtime.scope():
        ctx = runtime.get_context()

        for n in (1, 2):
            await ctx.outbox.command(outbox_spec).stage("job.requested", _EventPayload(n=n))

        await outbox_flush_tx_on_success_factory(outbox_spec)(ctx)(0, 0)

        from forze_kits.integrations.outbox import _relay_core

        async def _no_keyring(*_args: Any, **_kwargs: Any) -> Any:
            raise exc.configuration(
                "No cipher wired for the encrypted payload",
                code=PAYLOAD_CIPHER_MISSING_CODE,
            )

        monkeypatch.setattr(_relay_core, "decrypt_outbox_payload", _no_keyring)

        with pytest.raises(CoreException) as aborted:
            await OutboxRelay(outbox_spec=outbox_spec).to_queue(ctx, queue_spec)

        assert aborted.value.code == PAYLOAD_CIPHER_MISSING_CODE

        # Nothing published and, the point of the rule, nothing burnt: the rows are left
        # PROCESSING for the reclaim path rather than marked FAILED. Dead-lettering here
        # is what would have cost the backlog — a claim batch at a time, for a wiring
        # mistake that an operator fixes in one place.
        state = ctx.deps.provide(MockStateDepKey)
        rows = state.outbox_rows["events"]

        assert state.queues.get("jobs", {}).get("jobs", []) == []
        assert [row.status for row in rows] == [OutboxStatus.PROCESSING] * 2
        assert not any(row.status is OutboxStatus.FAILED for row in rows)


# ....................... #


def _acceptance(declared: PlaintextAcceptance) -> Any:
    def module() -> Deps:
        return Deps.plain({PlaintextAcceptanceDepKey: declared})

    return module


@pytest.mark.asyncio
@pytest.mark.parametrize("encryption", ["at_rest", "end_to_end"])
async def test_under_reject_a_legacy_plaintext_row_is_poison_and_never_published(
    encryption: OutboxEncryptionTier,
) -> None:
    outbox_spec, queue_spec = _specs(encryption=encryption)
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            MockDepsModule(), _acceptance(PlaintextAcceptance(default="reject"))
        ).freeze()
    )

    async with runtime.scope():
        ctx = runtime.get_context()
        state = ctx.deps.provide(MockStateDepKey)
        state.outbox_rows["events"] = [
            MockOutboxRow(
                id=uuid4(),
                outbox_route="events",
                event_id=uuid4(),
                event_type="job.requested",
                payload={"n": 13},  # legacy plaintext, no envelope wrapper
                status=OutboxStatus.PENDING,
                tenant_id=None,
                execution_id=None,
                correlation_id=None,
                causation_id=None,
                occurred_at=utcnow(),
                created_at=utcnow(),
                processing_at=None,
            )
        ]

        result = await OutboxRelay(outbox_spec=outbox_spec).to_queue(ctx, queue_spec)

        assert result.published == 0
        assert state.queues.get("jobs", {}).get("jobs", []) == []
        assert state.outbox_rows["events"][0].status is OutboxStatus.FAILED
