"""Retirement gate contracts: the proof a key may be destroyed and the record it rests on."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime
from typing import Protocol, final, runtime_checkable

import attrs

from .value_objects import KeyRef

# ----------------------- #


@runtime_checkable
class RetirementProof(Protocol):
    """Answer whether a key may be destroyed, from the deployment's retirement record.

    Implemented in core so tenant provisioners in ``forze_kms`` and ``forze_vault`` can
    consult the kit-owned record without importing any kit. The kit builds one over its
    migration record; when the record does not pass, the callable records the pending
    retirement itself and returns ``False``.
    """

    async def __call__(self, key_ref: KeyRef) -> bool:
        """Whether *key_ref* has a passing retirement record for its scope."""
        ...  # pragma: no cover


type RetirementProofCallable = Callable[[KeyRef], Awaitable[bool]]
"""The plain callable form a caller can pass instead of an object implementing the protocol."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class RetirementRecord:
    """The state a key's retirement must satisfy before destruction (row 4 / row 23).

    Every conjunct is required: the live verify and the independent restore verify were
    both run with the old key absent, the deployment's retention approval accounts for
    every retained backup, no ``no path`` exception for the key's scope is still open, and
    an operator explicitly took the action. Any missing conjunct means the key is retained.
    """

    key_id: str
    """The key this record is about."""

    live_verified: bool = False
    """The live verify passed with the old key absent."""

    restore_verified: bool = False
    """An independent restore verified with the old key absent."""

    retention_approved: bool = False
    """The deployment approved destruction under its retention policy."""

    retained_backups: tuple[str, ...] = ()
    """Every retained backup inside the retention window."""

    accounted_backups: tuple[str, ...] = ()
    """Backups the approval accounts for (each taken after the passing verify, or verified)."""

    open_no_path_exceptions: tuple[str, ...] = ()
    """Still-open ``no path`` exceptions in the key's scope; must be empty."""

    operator_action_at: datetime | None = None
    """When an operator explicitly took the destruction action; ``None`` means none did."""

    # ....................... #

    @property
    def approved(self) -> bool:
        """Whether every conjunct of the retirement proof holds."""

        return (
            self.live_verified
            and self.restore_verified
            and self.retention_approved
            and set(self.retained_backups) <= set(self.accounted_backups)
            and not self.open_no_path_exceptions
            and self.operator_action_at is not None
        )


def retirement_gate_passes(record: RetirementRecord) -> bool:
    """Whether *record* satisfies the full destruction conjunction."""

    return record.approved


async def commit_retirement_proof(proof: RetirementProof, key_ref: KeyRef) -> None:
    """Tell a proof callable its authorized provider action succeeded and consume it.

    Plain callables have no commit hook and are left as they are; the kit's record-backed
    proof implements it so a passed proof is consumed only after deletion succeeds.
    """

    commit = getattr(proof, "commit", None)
    if commit is not None:
        await commit(key_ref)


async def release_retirement_proof(proof: RetirementProof, key_ref: KeyRef) -> None:
    """Release a claim held by *proof* after the provider action failed, so retry can pass."""

    release = getattr(proof, "release", None)
    if release is not None:
        await release(key_ref)


async def run_retirement_operation(
    proof: RetirementProof,
    key_ref: KeyRef,
    operation: Callable[[], Awaitable[None]],
) -> None:
    """Run one provider deletion under the proof claim, fencing cancellation.

    Provider clients offload work to threads, so a cancelled await can leave the
    destructive call running. Keep the claim renewed (when the proof supports renewal)
    and wait for the operation to settle before letting cancellation propagate, so the
    caller releases or commits only after the provider action has ended.
    """

    task = asyncio.ensure_future(operation())
    renew = getattr(proof, "renew", None)
    interval = getattr(proof, "renew_interval", None)
    heartbeat: asyncio.Task[None] | None = None

    if renew is not None and interval is not None:

        async def _renew_until_done() -> None:
            while not task.done():
                await asyncio.sleep(interval.total_seconds())
                if task.done():
                    return
                try:
                    await renew(key_ref)
                except BaseException:
                    return

        heartbeat = asyncio.create_task(_renew_until_done())

    cancelled = False
    try:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True

        task.result()

        if cancelled:
            raise asyncio.CancelledError

    finally:
        if heartbeat is not None:
            heartbeat.cancel()
            with suppress(BaseException):
                await heartbeat
