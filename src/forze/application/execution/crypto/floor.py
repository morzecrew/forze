"""The persisted security floor: the startup step that reads it, the loop that re-reads it, and the
writes an operator's command makes.

Nothing here raises a floor on its own. :func:`init_security_floor`,
:func:`raise_security_floor` and :func:`grant_recovery` are what ``forze crypto epoch`` calls;
:func:`raise_named_floor` writes a ``keyset:`` or ``migration:`` record for the code that owns it.
"""

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, cast, final

import attrs

from forze.application._logger import logger
from forze.application.contracts.audit import (
    AuditDepKey,
    AuditEntry,
    AuditObjectRef,
    AuditOutcome,
    AuditScalar,
    TxScopedAuditPort,
)
from forze.application.contracts.crypto import CryptoPolicy, KeyringDepKey
from forze.application.contracts.crypto.assurance import CryptoOperation
from forze.application.contracts.crypto.cipher import SuiteDispatch
from forze.application.contracts.crypto.floor import (
    SECURITY_EPOCH,
    SECURITY_FLOOR_SPEC_NAME,
    SECURITY_FLOOR_TARGET,
    KeyringSealedStore,
    RecoveryGrant,
    SecurityFloorCreate,
    SecurityFloorRecord,
    SecurityFloorState,
    SecurityFloorUpdate,
    check_floor_name,
    check_reason,
    floor_record_id,
    migration_floor_name,
    policy_below_floor,
    security_floor_spec,
    suite_mapping,
    suite_pairs,
)
from forze.application.contracts.deps import backend_of, implements
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecPlane
from forze.application.contracts.tenancy import require_tenant_global
from forze.application.contracts.transaction import IsolationAware, TransactionallyEnlistable
from forze.base.crypto import CRYPTO_READER_GENERATION, Aead
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import StrKey, utcnow

from ..background import BackgroundLoopControl
from ..context import InvocationSurface
from ..posture import WiringFinding

if TYPE_CHECKING:
    from ..context import ExecutionContext
    from ..lifecycle import FrozenLifecyclePlan

# ----------------------- #

SECURITY_FLOOR_STEP: Final = "crypto.security_floor"
"""The startup step that reads the persisted floor."""

SECURITY_FLOOR_REFRESH_STEP: Final = "crypto.security_floor_refresh"
"""The step running the refresh loop, with ``CryptoDepsModule(floor_refresh=...)``."""

READER_FLOOR_STEP: Final = "crypto.reader_floor"
"""The startup step recording the deployment's written reader generation."""

READER_FLOOR_CAPABILITY: Final = "crypto.reader_floor"
"""The capability that lets issue-capable startup hooks wait for the reader-floor step."""

READER_FLOOR_NAME: Final = migration_floor_name("deployment")
"""The migration floor record guarding the deployment's readers."""

_READER_BELOW_CODE: Final = "core.crypto.reader_generation_below_floor"
_READER_WRITE_FAILED_CODE: Final = "core.crypto.reader_floor_write_failed"
_READER_INVALID_CODE: Final = "core.crypto.reader_floor_invalid"

_WHAT: Final = "The security floor"

_BOOTSTRAPPING_FLOOR: ContextVar[
    tuple[SecurityFloorState, asyncio.Task[Any] | None, frozenset[str]] | None
] = ContextVar("forze_reader_floor_bootstrap", default=None)

# ....................... #


async def read_floor_record(ctx: "ExecutionContext", name: str) -> SecurityFloorRecord | None:
    """The record named *name*, or ``None`` when there is none.

    :raises CoreException: ``configuration`` (``tenant_global_required``) for a tenant-aware
        route.
    """

    port = ctx.doc.query(security_floor_spec())
    require_tenant_global(port, what=_WHAT)

    try:
        return await port.get(floor_record_id(name), skip_cache=True)

    except CoreException as error:
        if error.kind is ExceptionKind.NOT_FOUND:
            return None

        raise


async def read_named_floor(ctx: "ExecutionContext", name: str) -> int | None:
    """The epoch of the ``keyset:`` or ``migration:`` record *name*; ``None`` when none was
    written, which a caller must not read as ``0`` once it has written one."""

    record = await read_floor_record(ctx, check_floor_name(name))

    return None if record is None else record.epoch


async def raise_named_floor(
    ctx: "ExecutionContext",
    name: str,
    epoch: int,
    *,
    reason: str,
) -> SecurityFloorRecord:
    """Raise the ``keyset:`` or ``migration:`` record *name* to *epoch*, writing it if absent.

    The write is ``rev``-checked. The actor is the identity bound on *ctx*, if any. Grants and
    withdrawals do not apply to these records.

    :raises CoreException: ``precondition`` (``core.crypto.floor_regression``) for an epoch at
        or below the record's; ``validation`` (``core.crypto.floor_input_invalid``) for
        ``security_epoch``, a malformed name, a negative epoch or a malformed reason;
        ``precondition`` (``revision_mismatch``) when another writer won.
    """

    if check_floor_name(name) == SECURITY_EPOCH:
        raise exc.validation(
            "The security epoch is raised by an operator's command",
            code="core.crypto.floor_input_invalid",
        )

    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:  # pyright: ignore[reportUnnecessaryIsInstance]
        raise exc.validation(
            "A floor epoch is an int of at least 0", code="core.crypto.floor_input_invalid"
        )

    record = await read_floor_record(ctx, name)

    if record is not None and epoch <= record.epoch:
        raise _regression(epoch, record.epoch)

    return await _write(ctx, name, record, epoch=epoch, reason=check_reason(reason))


# ....................... #


async def init_security_floor(
    ctx: "ExecutionContext", state: SecurityFloorState, *, reason: str
) -> SecurityFloorRecord:
    """Write the first ``security_epoch`` record, at the declared floor, with no withdrawals
    or grants.

    :raises CoreException: ``conflict`` (``core.crypto.floor_record_exists``) when one exists.
    """

    reason = check_reason(reason)

    if await read_floor_record(ctx, SECURITY_EPOCH) is not None:
        raise exc.conflict(
            "A security floor record exists; raise it instead",
            code="core.crypto.floor_record_exists",
        )

    return await _write(ctx, SECURITY_EPOCH, None, epoch=state.declared, reason=reason)


async def raise_security_floor(
    ctx: "ExecutionContext",
    state: SecurityFloorState,
    *,
    to: int | None,
    withdraw: Iterable[tuple[str, str]] = (),
    reason: str,
) -> SecurityFloorRecord:
    """Raise the ``security_epoch`` record to *to*, add the *withdraw* pairs, or both.

    Without *to* the floor's epoch stays where it is. The write carries the floor this process
    holds (see :func:`_held`), so a store behind it is brought back. Expired grants are pruned.
    When an
    :class:`~forze.application.contracts.audit.AuditPort` is bound, the raise is audited
    (``crypto.security_floor.raise``) before it is written; without one it is written and a
    warning logged.

    :raises CoreException: ``precondition``: ``core.crypto.floor_regression`` for a target at or
        below the current floor, ``core.crypto.floor_ahead_of_policy`` for one above the
        running policy's epoch, ``core.crypto.floor_store_dependency`` for a withdrawal of a pair
        the record's own store reads or writes it through, ``revision_mismatch`` when another
        writer won;
        ``configuration`` (``core.crypto.floor_record_missing``) with no record;
        ``validation`` (``core.crypto.floor_input_invalid``) for neither *to* nor *withdraw*.
    """

    pairs = frozenset(withdraw)
    reason = check_reason(reason)

    if to is None and not pairs:
        raise exc.validation(
            "A raise names a target epoch, a withdrawal or both",
            code="core.crypto.floor_input_invalid",
        )

    record = await _require_record(ctx)
    epoch, withdrawn = await _held(ctx, state, record)

    if to is not None:
        if to <= epoch:
            raise _regression(to, epoch)

        if to > state.policy_epoch:
            raise exc.precondition(
                f"The security floor cannot rise to {to}, above the running policy's epoch "
                f"{state.policy_epoch}",
                code="core.crypto.floor_ahead_of_policy",
            )

    if pairs and (needed := pairs & await _store_needs(ctx)):
        raise exc.precondition(
            "The security floor record's own store needs "
            + ", ".join(f"{op}:{suite}" for op, suite in sorted(needed))
            + ": withdrawn, the record could not be read or written again, so no grant could "
            "undo it. Rotate the keyring onto another suite first.",
            code="core.crypto.floor_store_dependency",
        )

    epoch = to if to is not None else epoch
    metadata: dict[str, AuditScalar] = {
        "epoch": epoch,
        "withdraw": ",".join(f"{op}:{suite}" for op, suite in sorted(pairs)),
    }
    async with _audit_scope(ctx):
        await _audit(ctx, "crypto.security_floor.raise", metadata, required=False)

        return await _write(
            ctx,
            SECURITY_EPOCH,
            record,
            epoch=epoch,
            reason=reason,
            withdrawn=withdrawn | pairs,
            grants=_unexpired(record),
        )


async def grant_recovery(
    ctx: "ExecutionContext",
    state: SecurityFloorState,
    *,
    admit_epoch: int | None = None,
    readmit: Iterable[tuple[str, str]] = (),
    expires: timedelta,
    verified: bool,
    reason: str,
) -> SecurityFloorRecord:
    """Add a recovery grant to the ``security_epoch`` record: one lower policy epoch, or
    withdrawn pairs, until *expires* from now.

    The audit entry (``crypto.security_floor.grant``) is recorded first; a failed audit write
    refuses the grant. The write carries the floor this process holds (see :func:`_held`), and
    a grant re-admits a pair withdrawn there. Expired grants are pruned.

    :param verified: Whether the identity bound on *ctx* was verified.
    :raises CoreException: ``authorization`` (``core.crypto.floor_grant_refused``) for an
        unverified identity, no bound audit sink, an expiry over ``max_grant`` or a failed
        audit; ``validation`` (``core.crypto.floor_input_invalid``) for both or neither of
        *admit_epoch* and *readmit*, a pair not withdrawn, a negative epoch or a non-positive
        expiry; ``configuration`` (``core.crypto.floor_record_missing``) with no record.
    """

    pairs = frozenset(readmit)
    reason = check_reason(reason)
    identity = ctx.inv_ctx.get_authn()

    if not verified or identity is None:
        raise _grant_refused("A recovery grant needs a verified operator identity")

    if not ctx.deps.exists(AuditDepKey):
        raise _grant_refused("A recovery grant needs a bound audit sink")

    if (admit_epoch is None) == (not pairs):
        raise exc.validation(
            "A grant admits one epoch or re-admits withdrawn pairs, not both",
            code="core.crypto.floor_input_invalid",
        )

    if admit_epoch is not None and admit_epoch < 0:
        raise exc.validation(
            "A grant admits an epoch of at least 0", code="core.crypto.floor_input_invalid"
        )

    if expires <= timedelta(0):
        raise exc.validation(
            "A grant expires after it is written", code="core.crypto.floor_input_invalid"
        )

    if expires > state.max_grant:
        raise _grant_refused(f"A recovery grant lasts at most {state.max_grant}")

    record = await _require_record(ctx)
    epoch, withdrawn = await _held(ctx, state, record)

    if pairs - (state.withdrawn | suite_pairs(record.withdrawn)):
        raise exc.validation(
            "A grant re-admits only withdrawn pairs", code="core.crypto.floor_input_invalid"
        )

    now = utcnow()
    grant = RecoveryGrant(
        admit_epoch=admit_epoch,
        readmit=suite_mapping(pairs),
        expires_at=now + expires,
        granted_at=now,
        granted_by=identity.principal_id,
        reason=reason,
    )
    metadata: dict[str, AuditScalar] = {
        "admit_epoch": admit_epoch,
        "readmit": ",".join(f"{op}:{suite}" for op, suite in sorted(pairs)),
        "expires_at": grant.expires_at.isoformat(),
    }

    async with _audit_scope(ctx):
        try:
            await _audit(ctx, "crypto.security_floor.grant", metadata, required=True)

        except Exception as error:  # whatever the sink raised, the grant is not written
            raise _grant_refused("The grant's audit entry was not written") from error

        return await _write(
            ctx,
            SECURITY_EPOCH,
            record,
            epoch=epoch,
            reason=record.reason,
            raised_at=record.raised_at,
            raised_by=record.raised_by,
            withdrawn=withdrawn,
            grants=(*_unexpired(record), grant),
        )


# ....................... #


def _positive_generation(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _reader_below_floor(stored: int, *, build: int, minimum: int) -> CoreException:
    return exc.configuration(
        f"This build reads reader generation {build} and is configured for a minimum of "
        f"{minimum}, below the stored reader floor {stored}",
        code=_READER_BELOW_CODE,
    )


def _reader_write_failed() -> CoreException:
    return exc.infrastructure(
        "The reader generation floor could not be written; startup refuses",
        code=_READER_WRITE_FAILED_CODE,
    )


def _reader_invalid(summary: str) -> CoreException:
    return exc.validation(summary, code=_READER_INVALID_CODE)


async def _read_reader_floor(ctx: "ExecutionContext") -> int | None:
    """The persisted ``migration:deployment`` epoch as stored, before the record model reads it.

    The record schema's ``int`` epoch would coerce a persisted ``true``, ``"2"`` or ``2.0`` to
    an int, so the gate reads the raw JSON value instead and accepts only an integer of at
    least 1.

    :raises CoreException: ``configuration`` (``tenant_global_required``) for a tenant-aware
        route; ``validation`` (``core.crypto.reader_floor_invalid``) for a stored epoch that is
        not an integer of at least 1.
    """

    port = ctx.doc.query(security_floor_spec())
    require_tenant_global(port, what=_WHAT)

    projected = await port.project(
        {"$values": {"id": {"$eq": floor_record_id(READER_FLOOR_NAME)}}},
        ["epoch"],
    )

    if projected is None:
        return None

    epoch = projected.get("epoch")

    if not _positive_generation(epoch):
        raise _reader_invalid("The stored reader floor is not an int of at least 1")

    return cast(int, epoch)


async def _sync_reader_floor(
    ctx: "ExecutionContext",
    *,
    min_reader_generation: int,
    issue_reader_generation: int,
) -> None:
    """Check the stored ``migration:deployment`` floor and raise it before the first issue.

    A build or a configured minimum below the stored floor refuses startup, and so does a
    failed write. A stored value at or above the issue suite's generation is a no-op; an
    absent record is written at the issue suite's generation.

    :raises CoreException: ``configuration`` (``core.crypto.reader_generation_below_floor``)
        for a build or minimum below the stored floor; ``infrastructure``
        (``core.crypto.reader_floor_write_failed``) when the write fails;
        ``validation`` (``core.crypto.reader_floor_invalid``) for a malformed floor or
        configured generation.
    """

    build = CRYPTO_READER_GENERATION

    if (
        not _positive_generation(build)
        or not _positive_generation(min_reader_generation)
        or not _positive_generation(issue_reader_generation)
    ):
        raise _reader_invalid("Reader generations are ints of at least 1")

    stored = await _read_reader_floor(ctx)

    if stored is not None and (build < stored or min_reader_generation < stored):
        raise _reader_below_floor(stored, build=build, minimum=min_reader_generation)

    if stored is not None and issue_reader_generation <= stored:
        return

    try:
        await raise_named_floor(
            ctx,
            READER_FLOOR_NAME,
            issue_reader_generation,
            reason=f"reader generation {issue_reader_generation} issued",
        )

    except Exception as error:
        # A concurrent writer may have reached our generation (or a higher one) first.
        try:
            current = await _read_reader_floor(ctx)

        except Exception as read_error:
            if isinstance(read_error, CoreException) and read_error.code == _READER_INVALID_CODE:
                raise read_error from error

            raise _reader_write_failed() from error

        if current is not None:
            if build < current or min_reader_generation < current:
                raise _reader_below_floor(
                    current, build=build, minimum=min_reader_generation
                ) from error

            if current >= issue_reader_generation:
                return

        raise _reader_write_failed() from error


def _regression(target: int, current: int) -> CoreException:
    return exc.precondition(
        f"The floor is at {current}; a raise to {target} does not raise it",
        code="core.crypto.floor_regression",
    )


def _grant_refused(summary: str) -> CoreException:
    return exc.authorization(summary, code="core.crypto.floor_grant_refused")


async def _held(
    ctx: "ExecutionContext", state: SecurityFloorState, record: SecurityFloorRecord
) -> tuple[int, frozenset[tuple[str, str]]]:
    """The floor a write persists: the higher epoch of the floor *state* holds and the *record*
    read, and every withdrawal of both, so a store restored from a backup behind this process
    is brought back to it and nothing written is lower than the record. A held withdrawal the
    record lacks and its own store needs stays out, enforced by this process alone: written,
    it would leave the record unreadable or unwritable once no grant re-admits it."""

    stored = suite_pairs(record.withdrawn)
    carried = state.withdrawn - stored

    if carried:
        carried -= await _store_needs(ctx)

    return max(state.epoch, record.epoch), stored | carried


def _unexpired(record: SecurityFloorRecord) -> tuple[RecoveryGrant, ...]:
    """The stored grants not expired at write time: a writer prunes only those, keeping every
    other grant (an over-span or future-``granted_at`` one included), since each reader filters
    by its own ``max_grant`` ceiling."""

    now = utcnow()

    return tuple(g for g in record.grants if g.expires_at > now)


async def _store_needs(ctx: "ExecutionContext") -> frozenset[tuple[str, str]]:
    """The pairs the ``security_epoch`` record's store reads and writes it through, when that
    store seals it with the keyring; none otherwise. Asked of the backend behind any wrapper
    resolution added, and called through the port."""

    port = ctx.doc.query(security_floor_spec())

    if not implements(port, KeyringSealedStore):
        return frozenset()

    return await cast(KeyringSealedStore, port).keyring_dependencies(
        floor_record_id(SECURITY_EPOCH)
    )


async def _require_record(ctx: "ExecutionContext") -> SecurityFloorRecord:
    record = await read_floor_record(ctx, SECURITY_EPOCH)

    if record is None:
        raise exc.configuration(
            "No security_epoch record exists; run `forze crypto epoch init` first",
            code="core.crypto.floor_record_missing",
        )

    return record


async def _audit(
    ctx: "ExecutionContext",
    action: str,
    metadata: dict[str, AuditScalar],
    *,
    required: bool,
) -> None:
    if not ctx.deps.exists(AuditDepKey):
        if not required:
            logger.warning("%s is not audited: no audit sink is bound", action)

        return

    identity = ctx.inv_ctx.get_authn()
    bound = ctx.inv_ctx.get_metadata()
    entry = AuditEntry(
        action=action,
        outcome=AuditOutcome.ALLOWED,
        actor_id=identity.performer_id if identity is not None else None,
        subject_id=identity.principal_id if identity is not None else None,
        actor_ids=identity.actor_ids if identity is not None else (),
        at=utcnow(),
        object_ref=AuditObjectRef(type="security_floor", id=SECURITY_EPOCH),
        metadata=metadata,
        surface=str(bound.surface if bound is not None else InvocationSurface.UNKNOWN),
        execution_id=bound.execution_id if bound is not None else None,
        correlation_id=bound.correlation_id if bound is not None else None,
    )

    await ctx.deps.resolve_simple(ctx, AuditDepKey).record(entry)


@asynccontextmanager
async def _audit_scope(ctx: "ExecutionContext") -> AsyncIterator[None]:
    """Open the audit port's transaction route when it names one, so the audit row and the floor
    write commit or roll back together. Refuses when the audit row or the floor write would
    commit on another connection than that transaction."""
    route = _audit_tx_route(ctx)

    if route is None:
        yield
        return

    manager = ctx.transaction(route)

    if ctx.tx_ctx.depth() > 0:
        backend = backend_of(manager)

        if not (
            isinstance(backend, TransactionallyEnlistable) and backend.is_transactionally_enlisted()
        ):
            raise exc.configuration(
                f"Audit route {str(route)!r} is not enlisted in the active transaction: its "
                "rows would commit on another connection than the transaction, so they could "
                "outlive a rollback of the floor write. Wire the audit route to the active "
                "transaction's client/route.",
                code="core.tx.not_enlisted",
            )

        if not (isinstance(backend, IsolationAware) and backend.capabilities().savepoints):
            raise exc.precondition(
                f"The security floor write cannot run inside a nested transaction on audit route "
                f"{str(route)!r}: the backend reports no savepoints, so a failed floor write "
                "cannot roll back its ALLOWED audit row independently. Run the raise or grant "
                "outside an open transaction.",
                code="tx_nested_rollback_unsupported",
            )

    route_client = _client_of(manager)
    audit_port = ctx.deps.resolve_simple(ctx, AuditDepKey)

    async with ctx.tx_ctx.scope(route):
        _assert_audit_enlisted(audit_port, route, route_client)
        _assert_floor_enlisted(ctx, route_client)
        yield


def _client_of(resource: object) -> object | None:
    target = backend_of(resource)

    for name in ("write_gw", "read_gw"):
        gateway = getattr(target, name, None)

        if gateway is not None:
            client = getattr(gateway, "client", None)

            if client is not None:
                return client

    client = getattr(target, "client", None)

    if client is not None:
        return client

    return getattr(target, "file", None)


def _enlisted(resource: object, route_client: object | None) -> bool:
    target = backend_of(resource)

    if isinstance(target, TransactionallyEnlistable):
        return target.is_transactionally_enlisted()

    client = _client_of(target)

    return client is not None and client is route_client


def _assert_audit_enlisted(audit_port: object, route: StrKey, route_client: object | None) -> None:
    backend = backend_of(audit_port)
    command = getattr(backend, "command", None)
    target = backend if command is None else command

    if _enlisted(target, route_client):
        return

    raise exc.configuration(
        f"Audit route {str(route)!r} is not enlisted in the active transaction: its ALLOWED row "
        "would commit on another connection than the floor write, so it could outlive a "
        "rollback of the floor write. Wire the audit route to the transaction's client/route.",
        code="core.tx.not_enlisted",
    )


def _assert_floor_enlisted(ctx: "ExecutionContext", route_client: object | None) -> None:
    # The floor write and its ALLOWED row stand or fall together; a floor store on another
    # client would commit on its own beside the audit transaction. Fail closed instead.
    if _enlisted(ctx.doc.command(security_floor_spec()), route_client):
        return

    raise exc.configuration(
        f"Security floor route {SECURITY_FLOOR_SPEC_NAME!r} is not enlisted in the active "
        "transaction: its write would commit on another connection than the audit row, "
        "breaking their atomic commit. Wire the floor route and the audit route to the same "
        "client/route.",
        code="core.tx.not_enlisted",
    )


def _audit_tx_route(ctx: "ExecutionContext") -> StrKey | None:
    if not ctx.deps.exists(AuditDepKey):
        return None

    port = ctx.deps.resolve_simple(ctx, AuditDepKey)

    if not implements(port, TxScopedAuditPort):
        return None

    return cast(TxScopedAuditPort, backend_of(port)).tx_route


async def _write(
    ctx: "ExecutionContext",
    name: str,
    record: SecurityFloorRecord | None,
    *,
    epoch: int,
    reason: str,
    raised_at: Any = None,
    raised_by: Any = None,
    withdrawn: frozenset[tuple[str, str]] = frozenset(),
    grants: tuple[RecoveryGrant, ...] = (),
) -> SecurityFloorRecord:
    port = ctx.doc.command(security_floor_spec())
    require_tenant_global(port, what=_WHAT)

    if raised_at is None:
        identity = ctx.inv_ctx.get_authn()
        raised_at = utcnow()
        raised_by = identity.principal_id if identity is not None else None

    fields: dict[str, Any] = {
        "epoch": epoch,
        "withdrawn": suite_mapping(withdrawn),
        "grants": list(grants),
        "raised_at": raised_at,
        "raised_by": raised_by,
        "reason": reason,
    }

    written: SecurityFloorRecord | None

    if record is None:
        written = await port.create(
            SecurityFloorCreate(name=name, **fields), id=floor_record_id(name)
        )

    else:
        payload = SecurityFloorUpdate(**fields)
        # merge=False: a stale rev is refused, never merged, so two writers cannot interleave.
        written = await port.update(record.id, record.rev, payload, merge=False)

    if written is None:  # pragma: no cover - return_new defaults to True
        raise exc.internal("The floor write returned no record")

    return written


# ....................... #
# Lifecycle


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _FloorStartup(LifecycleHook):
    state: SecurityFloorState

    async def __call__(self, ctx: "ExecutionContext") -> None:
        async with _bootstrapping(self.state, _floor_store_issue_suites(ctx)):
            self.state._reset_reader_floor()
            self.state.apply(await read_floor_record(ctx, SECURITY_EPOCH), now=utcnow())


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _ReaderFloorStartup(LifecycleHook):
    state: SecurityFloorState
    min_reader_generation: int
    issue_reader_generation: int

    async def __call__(self, ctx: "ExecutionContext") -> None:
        async with _bootstrapping(self.state, _floor_store_issue_suites(ctx)):
            await _sync_reader_floor(
                ctx,
                min_reader_generation=self.min_reader_generation,
                issue_reader_generation=self.issue_reader_generation,
            )
        self.state._record_reader_floor()


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _RefreshStartup(LifecycleHook):
    state: SecurityFloorState
    control: BackgroundLoopControl

    async def __call__(self, ctx: "ExecutionContext") -> None:
        if self.control.running or self.state.refresh is None:
            return

        self.control.arm()
        interval = self.state.refresh.total_seconds()

        async def tick() -> None:
            while not await self.control.sleep_or_stop(interval):
                try:
                    self.state.observe(await read_floor_record(ctx, SECURITY_EPOCH), now=utcnow())

                except Exception:  # one failed read never ends the loop
                    logger.exception("Security floor refresh failed; the floor held is kept")

        self.control.task = asyncio.create_task(tick(), name=self.control.loop_name)
        ctx.drainables.register(self.control)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _RefreshShutdown(LifecycleHook):
    control: BackgroundLoopControl

    async def __call__(self, ctx: "ExecutionContext") -> None:
        await self.control.stop(deadline=asyncio.get_running_loop().time() + 5.0)


# ....................... #


def _floor_store_issue_suites(ctx: "ExecutionContext") -> frozenset[str]:
    """The issue suites the keyring-sealed floor store seals its rows under; none when the
    floor store is not sealed by the keyring, or its cipher exposes no concrete keyring
    wiring to read an issue suite from."""

    port = ctx.doc.query(security_floor_spec())

    if not implements(port, KeyringSealedStore) or not ctx.deps.exists(KeyringDepKey):
        return frozenset()

    keyring = ctx.deps.provide(KeyringDepKey)
    aead = getattr(keyring, "aead", None)

    if not isinstance(aead, Aead):
        return frozenset()

    policy = getattr(keyring, "policy", None)
    min_reader_generation = getattr(keyring, "min_reader_generation", 1)
    dispatch = SuiteDispatch(
        aead,
        policy if isinstance(policy, CryptoPolicy) else None,
        min_reader_generation if isinstance(min_reader_generation, int) else 1,
        require_chunked_issue=False,
    )

    return frozenset({dispatch.issue_whole.id})


@asynccontextmanager
async def _bootstrapping(
    state: SecurityFloorState, issue_suites: frozenset[str]
) -> AsyncIterator[None]:
    """Let *state*'s floor startup hooks seal and open its keyring-sealed store under that
    store's own issue suites while issues stay blocked elsewhere: the token is visible only in
    this task's context."""

    token = _BOOTSTRAPPING_FLOOR.set((state, asyncio.current_task(), issue_suites))

    try:
        yield

    finally:
        _BOOTSTRAPPING_FLOOR.reset(token)


def _bootstrap_issue_suites(state: SecurityFloorState) -> frozenset[str]:
    entry = _BOOTSTRAPPING_FLOOR.get()

    if entry is None:
        return frozenset()

    if entry[0] is not state:
        return frozenset()

    try:
        if entry[1] is not asyncio.current_task():
            return frozenset()

    except RuntimeError:
        return frozenset()

    return entry[2]


def settle_security_floor_after(
    base_steps: Iterable[LifecycleStep],
    contributed_steps: Iterable[LifecycleStep],
) -> tuple[LifecycleStep, ...]:
    """Order the security floor after every merged-plan step outside the reader-floor gate.

    The security floor waits after the capabilities of every step the reader-floor gate does
    not reach, directly or through any chain, over the merged plan: the base plan and every
    contributed step, including the floor's own. Edges match the plan graph builder
    (:func:`~forze.application.contracts.execution.builders.steps_graph_from_sequence`):
    ``depends_on`` step IDs present, ``requires`` capability to its provider, ``after``
    capability to its provider when present, self-provider capabilities ignored. Missing
    references and self ``depends_on`` stay for the builder to refuse. The floor's ``after``
    is replaced outright, never extended: a capability of a step downstream of the gate would
    wait the floor on one of its own descendants and close a cycle.

    When no contributed security-floor step exists, or step IDs or capability providers
    repeat, *contributed_steps* is returned unchanged so the builder's existing refusals stand.
    """

    contributed = tuple(contributed_steps)
    merged = (*tuple(base_steps), *contributed)
    floor = next((step for step in contributed if step.id == SECURITY_FLOOR_STEP), None)

    if floor is None:
        return contributed

    steps: dict[StrKey, LifecycleStep] = {}
    providers: dict[StrKey, StrKey] = {}

    for step in merged:
        if step.id in steps:
            return contributed

        steps[step.id] = step

        for capability in step.provides:
            if capability in providers:
                return contributed

            providers[capability] = step.id

    successors: dict[StrKey, set[StrKey]] = {step_id: set() for step_id in steps}

    for step in merged:
        for dependency in step.depends_on:
            if dependency in steps:
                successors[dependency].add(step.id)

        for capability in step.requires:
            provider = providers.get(capability)

            if provider is not None and provider != step.id:
                successors[provider].add(step.id)

        for capability in step.after:
            provider = providers.get(capability)

            if provider is not None and provider != step.id:
                successors[provider].add(step.id)

    downstream = {floor.id}
    pending = [floor.id]

    while pending:
        for successor in successors.get(pending.pop(), ()):
            if successor not in downstream:
                downstream.add(successor)
                pending.append(successor)

    after = tuple(
        sorted(
            {
                capability
                for step_id, step in steps.items()
                if step_id not in downstream
                for capability in step.provides
            }
        )
    )
    settled = attrs.evolve(floor, after=after)

    return tuple(settled if step is floor else step for step in contributed)


@attrs.define(slots=True, kw_only=True, eq=False)
class ContributedSecurityFloor(SecurityFloorState):
    """The floor as ``CryptoDepsModule(floor_record=True)`` registers it: it also contributes
    the startup step that reads the record, the reader-floor step that records the deployment's
    written reader generation, and the refresh loop when one is configured."""

    min_reader_generation: int = 1
    """The configured minimum reader generation."""

    issue_reader_generation: int = 1
    """The highest reader generation of the configured issue suites."""

    def admit(
        self,
        operation: CryptoOperation,
        suite: str | None,
        *,
        expire: bool = True,
    ) -> None:
        """As :meth:`SecurityFloorState.admit`, except the floor's own startup hooks may
        issue under its keyring-sealed store's own suite before the reader floor is recorded —
        the pending gate would otherwise block the write that records it. Any other suite, and
        every other task, still refuses as pending."""

        if (
            operation == "issue"
            and self._reader_floor_required
            and not self._reader_floor_recorded
            and suite in _bootstrap_issue_suites(self)
        ):
            if expire:
                self.drop_expired()

            if self.below:
                raise policy_below_floor(self.policy_epoch, self.epoch)

            if suite is not None and (operation, suite) in self._denied:
                raise exc.validation("Crypto suite not permitted", code="core.crypto.policy_denied")

            return

        super().admit(operation, suite, expire=expire)

    def lifecycle_steps(
        self,
        specs: FrozenSpecRegistry | None,
        plan: "FrozenLifecyclePlan",
        framework: FrozenSpecRegistry,
    ) -> tuple[LifecycleStep, ...]:
        """The startup step, covering ``security_floor``, when *specs* catalogues the floor
        spec (so a route binds it); the reader-floor step after it, and the refresh loop when
        configured. The runtime orders the floor step after every step of the merged plan
        outside the reader-floor gate (:func:`settle_security_floor_after`). *framework* is
        not read: the application's catalogue decides whether a route binds the floor spec."""

        if specs is None or specs.find(SpecPlane.DOCUMENT, SECURITY_FLOOR_SPEC_NAME) is None:
            return ()

        self._require_reader_floor()
        steps = [
            LifecycleStep(
                id=SECURITY_FLOOR_STEP,
                startup=_FloorStartup(state=self),
                covers=frozenset({SECURITY_FLOOR_TARGET}),
            ),
            LifecycleStep(
                id=READER_FLOOR_STEP,
                startup=_ReaderFloorStartup(
                    state=self,
                    min_reader_generation=self.min_reader_generation,
                    issue_reader_generation=self.issue_reader_generation,
                ),
                provides=(READER_FLOOR_CAPABILITY,),
                depends_on=(SECURITY_FLOOR_STEP,),
            ),
        ]

        if self.refresh is not None:
            control = BackgroundLoopControl(name=SECURITY_FLOOR_REFRESH_STEP)
            steps.append(
                LifecycleStep(
                    id=SECURITY_FLOOR_REFRESH_STEP,
                    startup=_RefreshStartup(state=self, control=control),
                    shutdown=_RefreshShutdown(control=control),
                    depends_on=(SECURITY_FLOOR_STEP,),
                    requires_long_running=True,
                )
            )

        return tuple(steps)

    def startup_expectations(
        self,
        specs: FrozenSpecRegistry | None,
        plan: "FrozenLifecyclePlan",
        framework: FrozenSpecRegistry,
    ) -> tuple[WiringFinding, ...]:
        """One finding, target ``security_floor``, when no step reads the persisted floor."""

        if any(SECURITY_FLOOR_TARGET in step.covers for step in plan.graph.steps.values()):
            return ()

        return (
            WiringFinding(
                source="crypto",
                target=SECURITY_FLOOR_TARGET,
                rule=(
                    "the security floor spec is not catalogued, so nothing reads the persisted "
                    "floor"
                ),
            ),
        )
