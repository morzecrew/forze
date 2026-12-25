"""Retirement gate contracts: the proof a key may be destroyed and the record it rests on."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime
from typing import Final, Protocol, final, runtime_checkable

import attrs

from .value_objects import KeyRef

# ----------------------- #


@runtime_checkable
class RetirementProof(Protocol):
    """Answer whether a key may be destroyed, from the deployment's retirement record.

    Implemented in core so tenant provisioners in ``forze_kms`` and ``forze_vault`` can
    consult the kit-owned record without importing any kit. The kit builds one over its
    migration record; when the record does not pass on a present key, the callable records
    the pending retirement itself and returns ``False``. An absent key is fail-closed: the
    callable returns ``False`` and leaves existing rows untouched.
    """

    async def __call__(
        self,
        key_ref: KeyRef,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        """Whether *key_ref* has a passing retirement record for its scope.

        *key_instance* is the provider-observed identity of the key instance the
        reusable *key_ref* currently addresses; *present* is ``False`` when the
        provider reports no key under it. *provider_created_at* is the latest
        creation time of the key and its material versions, used to decide whether
        a legacy unbound approval predates the key it would destroy.
        """
        ...  # pragma: no cover

    async def before_provision(self, key_ref: KeyRef) -> None:
        """Refuse creating a new key instance under *key_ref* while a non-terminal
        retirement row exists for it (the provision fence). Provisioning with
        ``allow_deletion=True`` refuses a supplied proof that lacks this hook."""

        ...  # pragma: no cover


type RetirementProofCallable = Callable[[KeyRef], Awaitable[bool]]
"""The plain callable form a caller can pass instead of an object implementing the protocol."""


_LIFECYCLE_METHODS: Final[tuple[str, ...]] = ("begin", "renew", "commit", "release")
"""Methods a proof must carry to own a retirement operation's lifecycle."""


def retirement_proof_is_lifecycle_capable(proof: object) -> bool:
    """Whether *proof* can begin, renew, commit and release a retirement claim."""

    return callable(proof) and all(
        callable(getattr(proof, method, None)) for method in _LIFECYCLE_METHODS
    )


def validate_retirement_proof(proof: object, *, allow_deletion: bool) -> str | None:
    """Return why *proof* is invalid for the provisioner, or ``None`` when it is valid.

    A plain callable stays acceptable while deletion is off, where it is never called.
    With ``allow_deletion=True`` the proof must own the claim lifecycle so one approval
    cannot authorize two deletions of a reused provider name.
    """

    if proof is None:
        return None

    if not callable(proof):
        return "retirement_proof must be callable"

    if allow_deletion and not retirement_proof_is_lifecycle_capable(proof):
        return (
            "retirement_proof must be a lifecycle-capable object with begin, renew, "
            "commit and release when allow_deletion=True"
        )

    return None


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


_HEARTBEAT_SHUTDOWN_GRACE: float = 0.5
_DETACHED_FINALIZERS: set[asyncio.Task[None]] = set()
"""Seconds to wait for a cancelled heartbeat to stop before detaching it."""

_OPERATION_CANCEL_GRACE: float = 5.0
"""Seconds a cancelled call waits for an in-flight provider operation before returning.

On timeout the claim is kept (not released) and pending retirement is recorded, so a
hung provider call cannot authorize a concurrent delete and a retry path stays recorded.
"""


class RetirementOperationPending(asyncio.CancelledError):
    """A cancelled provider operation may still be running; its claim was kept."""


# ....................... #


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


async def _record_pending(proof: RetirementProof, key_ref: KeyRef) -> None:
    defer = getattr(proof, "defer", None)
    if defer is not None:
        with suppress(BaseException):
            await defer(key_ref)


def _consume_exception(task: asyncio.Task[None]) -> None:
    with suppress(BaseException):
        task.exception()


def _finalize_detached(proof: RetirementProof, key_ref: KeyRef, task: asyncio.Task[None]) -> None:
    async def _run() -> None:
        if task.cancelled():
            await _record_pending(proof, key_ref)
            return

        try:
            exception = task.exception()
        except asyncio.CancelledError:
            await _record_pending(proof, key_ref)
            return
        except BaseException:
            await _record_pending(proof, key_ref)
            return

        with suppress(BaseException):
            if exception is None:
                await commit_retirement_proof(proof, key_ref)
            else:
                await release_retirement_proof(proof, key_ref)

    finalizer = asyncio.create_task(_run())
    _DETACHED_FINALIZERS.add(finalizer)
    finalizer.add_done_callback(_DETACHED_FINALIZERS.discard)


async def run_retirement_operation(
    proof: RetirementProof,
    key_ref: KeyRef,
    operation: Callable[[], Awaitable[None]],
) -> None:
    """Run one provider deletion under the proof claim, fencing cancellation.

    Provider clients offload work to threads, so a cancelled await can leave the
    destructive call running. Keep the claim renewed (when the proof supports renewal),
    retrying transient renewal errors with backoff, and wait up to the cancellation grace
    for the operation to settle. A successful deletion is committed exactly once on every
    completion path, including cancellation and detached background completion; a failed
    deletion releases the claim. On timeout the claim is kept and pending retirement is
    recorded, and the detached operation's completion commits or releases the proof.
    """

    begin = getattr(proof, "begin", None)

    if begin is not None:
        try:
            begun = await begin(key_ref)
        except BaseException:
            with suppress(BaseException):
                await release_retirement_proof(proof, key_ref)
            raise

        if not begun:
            with suppress(BaseException):
                await release_retirement_proof(proof, key_ref)
            raise RuntimeError("Retirement claim is not active for the provider operation")

    task = asyncio.ensure_future(operation())
    renew = getattr(proof, "renew", None)
    interval = getattr(proof, "renew_interval", None)
    heartbeat: asyncio.Task[None] | None = None

    if renew is not None and interval is not None:

        async def _renew_until_done() -> None:
            normal = max(interval.total_seconds(), 0.001)
            delay = normal
            failures = 0

            while not task.done():
                await asyncio.sleep(delay)
                if task.done():
                    return

                try:
                    renewed = await renew(key_ref)
                except asyncio.CancelledError:
                    raise
                except BaseException:
                    failures += 1
                    backoff = max(0.001, 0.05 * (2 ** min(failures, 10)))
                    delay = min(max(normal / 2, 0.001), backoff)
                    continue

                if renewed is False:
                    return

                failures = 0
                delay = normal

        heartbeat = asyncio.create_task(_renew_until_done())

    cancelled = False
    try:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
                deadline = asyncio.get_running_loop().time() + _OPERATION_CANCEL_GRACE

                while not task.done():
                    remaining = deadline - asyncio.get_running_loop().time()

                    if remaining <= 0:
                        break

                    try:
                        await asyncio.wait({task}, timeout=remaining)
                    except asyncio.CancelledError:
                        continue

                if not task.done():
                    await _record_pending(proof, key_ref)
                    task.add_done_callback(lambda done: _finalize_detached(proof, key_ref, done))
                    raise RetirementOperationPending from None
            except BaseException:
                break

        try:
            task.result()
        except asyncio.CancelledError:
            await _record_pending(proof, key_ref)
            raise
        except BaseException:
            await release_retirement_proof(proof, key_ref)
            raise

        await commit_retirement_proof(proof, key_ref)

        if cancelled:
            raise asyncio.CancelledError

    finally:
        if heartbeat is not None:
            heartbeat.cancel()
            with suppress(BaseException):
                await asyncio.wait({heartbeat}, timeout=_HEARTBEAT_SHUTDOWN_GRACE)

            if heartbeat.done():
                _consume_exception(heartbeat)
            else:
                heartbeat.add_done_callback(_consume_exception)
