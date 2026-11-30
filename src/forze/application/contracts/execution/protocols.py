from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from forze.base.primitives import StrKey

if TYPE_CHECKING:
    from forze.application.execution.context import ExecutionContext

    from .value_objects import LifecycleStep, Outcome

# ----------------------- #

type MiddlewareNextCall[Args, R] = Callable[[Args], Awaitable[R]]
"""Next middleware or operation handler in the chain."""

# ....................... #


class Middleware[Args, R](Protocol):  # pragma: no cover
    """Protocol for middleware that wraps the next call in a chain."""

    def __call__(
        self,
        next: MiddlewareNextCall[Args, R],
        args: Args,
    ) -> Awaitable[R]: ...


# ....................... #


class Before[Args](Protocol):  # pragma: no cover
    """Protocol for a hook that runs before the operation handler."""

    def __call__(self, args: Args) -> Awaitable[None]: ...


# ....................... #


class OnSuccess[Args, R](Protocol):  # pragma: no cover
    """Protocol for a hook that runs after the operation handler succeeds."""

    def __call__(self, args: Args, result: R) -> Awaitable[None]: ...


# ....................... #


class OnFailure[Args](Protocol):  # pragma: no cover
    """Protocol for a hook that runs when the operation fails past its guards.

    Two triggers: the wrap chain / handler raises, **or** an ``on_success`` /
    dispatch hook raises after the handler already succeeded (the operation
    still fails as a whole, so failure observers fire even though the
    handler's own work completed). Never runs when a ``before`` guard
    (authn/authz/tenancy) denies the operation, nor for a cancellation.
    """

    def __call__(self, args: Args, exc: Exception) -> Awaitable[None]: ...


# ....................... #


class Finally[Args, R](Protocol):  # pragma: no cover
    """Protocol for a hook that runs after the operation handler finishes (success or failure).

    Always runs once the scope is entered — including when a ``before`` hook raises,
    in which case the outcome is a ``Failure`` carrying the guard error, and when the
    operation is cancelled (see :class:`Failure`).
    """

    def __call__(
        self,
        args: Args,
        outcome: "Outcome[R]",
    ) -> Awaitable[None]: ...


# ....................... #


class Handler[Args, R](Protocol):  # pragma: no cover
    """Protocol for an operation handler that can be executed."""

    def __call__(self, args: Args) -> Awaitable[R]: ...


# ....................... #


class TwoPhaseHandler[Args, Payload, R](Protocol):  # pragma: no cover
    """Protocol for a two-phase handler: ``prepare`` outside the transaction,
    ``apply`` inside it.

    ``prepare`` runs in the outer scope **before** the transaction opens — the
    place for parsing, CPU work, or external calls — and returns a ``Payload`` the
    engine threads into ``apply``, which runs **inside** the transaction and does
    the writes. The transaction therefore wraps only ``apply``, not the pre-work.

    ``prepare`` runs under the read-only flag and cannot write through a command
    (write) port; its database reads run outside ``apply``'s transaction (no
    read/write atomicity — validate on write in ``apply``). It runs **exactly
    once** per invocation: a retry or hedge re-runs only ``apply`` (with the shared
    payload), never ``prepare``.
    """

    def prepare(self, args: Args) -> Awaitable[Payload]: ...

    def apply(self, args: Args, payload: Payload) -> Awaitable[R]: ...


# ....................... #


class LifecycleHook(Protocol):
    """Protocol for a lifecycle hook that can be executed."""

    def __call__(self, ctx: "ExecutionContext") -> Awaitable[None]: ...


# ....................... #
# Factories


class MiddlewareFactory(Protocol):  # pragma: no cover
    """Protocol for a factory that builds a middleware."""

    def __call__(self, ctx: "ExecutionContext") -> Middleware[Any, Any]: ...


# ....................... #


@runtime_checkable
class ProvidesIdempotency(Protocol):  # pragma: no cover
    """Marker: a middleware factory that deduplicates an operation's effects.

    Detected structurally at freeze time (the validator is contracts-only and cannot
    import the hook classes) to satisfy the hedging safety gate. Deliberately minimal — a
    hook the framework has never seen is detected by this one method alone.
    """

    def provides_idempotency(self) -> bool: ...


# ....................... #


@runtime_checkable
class SuppliesTransactionCommit(Protocol):  # pragma: no cover
    """A middleware factory that supplies a paired in-transaction record-write hook.

    Kept separate from :class:`ProvidesIdempotency` so that marker stays minimal (a custom
    structural idempotency wrap need not implement this). The plan compiler injects
    :meth:`commit_on_success` as an ``on_success`` step on the transaction scope (when the
    operation has a transaction route), so a co-located store commits the result record
    atomically with the business writes — closing the crash window an out-of-transaction
    ``commit`` leaves open. A no-op at runtime for a non-transactional store, which records
    the result out of transaction instead.
    """

    def commit_on_success(self) -> "OnSuccessFactory": ...


# ....................... #


@runtime_checkable
class DeclaresHedge(Protocol):  # pragma: no cover
    """Marker: a middleware factory that hedges an operation (concurrent duplicates).

    ``hedge_safety_declared`` reports whether an explicit safety basis was given; the
    freeze-time gate requires that or a sibling :class:`ProvidesIdempotency`.
    """

    def hedge_safety_declared(self) -> bool: ...


# ....................... #


@runtime_checkable
class DeclaresAuthz(Protocol):  # pragma: no cover
    """Marker: a hook factory that declares the permission keys it enforces.

    Detected structurally at freeze time (like :class:`ProvidesIdempotency`) so the
    operation catalog can surface the union of declared permission keys per operation.

    Honesty caveat: this is declared-hook introspection, **not** a security statement.
    It only sees hooks attached to the plan that opt into this protocol — an operation
    may enforce authorization inside its handler (or via an undeclared hook) invisibly,
    and a hook may declare no named key while still scoping/denying access.
    """

    def permission_keys(self) -> tuple[str, ...]: ...


# ....................... #


@runtime_checkable
class AuthorizesMembers(Protocol):  # pragma: no cover
    """Marker: a hook factory that authorizes each named member of a multi-source read.

    An operation whose descriptor names ``members`` (a hub or federated search) reads every
    member's rows under one operation. When its plan declares authz (:class:`DeclaresAuthz`),
    hooks of this kind must together cover every member, or the registry refuses to freeze, so
    a permission on the operation alone never reaches a member's rows.

    Each hook names the search whose members it authorizes (:meth:`members_of`), and the gate
    refuses one naming another search than the operation's ``members_of``: its grant would
    bind where that operation never reads it.

    The gate trusts the marker: a hook claiming a member is believed to authorize it, so an
    app's own hook of this kind must check each member it names. The gate also refuses a plan
    with a wrap that can replay a stored result (``ProvidesIdempotency``), which would answer
    without the check. An app's own wrap that answers without calling the next one skips the
    member check too, and the gate cannot see it.
    """

    def authorized_members(self) -> frozenset[str]: ...

    def members_of(self) -> str: ...


# ....................... #


@runtime_checkable
class DeclaresAuthn(Protocol):  # pragma: no cover
    """Marker: a hook factory that declares it requires an authenticated principal.

    Detected structurally at freeze time (like :class:`DeclaresAuthz`) so the operation
    catalog can surface, per operation, whether a bound principal is required — which
    transports project into their auth descriptions (OpenAPI ``security``, MCP tool
    text). An authorization hook (:class:`DeclaresAuthz`) implies this too: you cannot
    check a principal's grants without a principal.

    Honesty caveat: declared-hook introspection, **not** a security statement. A
    ``False`` result does not prove the operation is open — its handler may enforce
    authentication invisibly.
    """

    def requires_authn(self) -> bool: ...


# ....................... #


class BeforeFactory(Protocol):  # pragma: no cover
    """Protocol for a factory that builds a before hook."""

    def __call__(self, ctx: "ExecutionContext") -> Before[Any]: ...


# ....................... #


@runtime_checkable
class HoldsTransactionLock(Protocol):  # pragma: no cover
    """Marker: a before-hook factory that takes a lock its operation's transaction holds.

    Detected structurally at registry freeze. An operation carrying one in its outer scope,
    which runs before the transaction opens, or without a transaction route is refused. Every
    other one is bound to its operation and route (:meth:`for_operation`), so the hook keys the
    lock by the operation and takes it from the route's backend.
    """

    def for_operation(self, op: StrKey, route: StrKey) -> BeforeFactory: ...


# ....................... #


@runtime_checkable
class SharesTransactionLock(Protocol):  # pragma: no cover
    """Marker: a transaction-lock hook that may share its lock with other operations.

    Operations naming one group take one lock, which only one route's backend holds: the
    registry refuses at freeze a group whose operations run on different transaction routes.
    """

    def lock_group(self) -> str | None:
        """The group every operation sharing this lock names, or ``None`` for its own lock."""
        ...


# ....................... #


class OnSuccessFactory(Protocol):  # pragma: no cover
    """Protocol for a factory that builds a on success hook."""

    def __call__(self, ctx: "ExecutionContext") -> OnSuccess[Any, Any]: ...


# ....................... #


class OnFailureFactory(Protocol):  # pragma: no cover
    """Protocol for a factory that builds a on failure hook."""

    def __call__(self, ctx: "ExecutionContext") -> OnFailure[Any]: ...


# ....................... #


class FinallyFactory(Protocol):  # pragma: no cover
    """Protocol for a factory that builds a finally hook."""

    def __call__(self, ctx: "ExecutionContext") -> Finally[Any, Any]: ...


# ....................... #


class HandlerFactory(Protocol):  # pragma: no cover
    """Protocol for a factory that builds a handler."""

    def __call__(self, ctx: "ExecutionContext") -> Handler[Any, Any]: ...


# ....................... #


class TwoPhaseHandlerFactory(Protocol):  # pragma: no cover
    """Protocol for a factory that builds a two-phase handler."""

    def __call__(self, ctx: "ExecutionContext") -> TwoPhaseHandler[Any, Any, Any]: ...


# ....................... #


type OperationHandlerFactory = HandlerFactory | TwoPhaseHandlerFactory
"""A factory the operation registry can hold: a plain or two-phase handler factory."""

type OperationHandler = Handler[Any, Any] | TwoPhaseHandler[Any, Any, Any]
"""A resolved operation handler: a plain or two-phase handler."""


# ....................... #


class LifecycleModule(Protocol):  # pragma: no cover
    """Protocol for a module that returns lifecycle steps.

    Callables are invoked when building a ``LifecyclePlan``; multiple modules are
    merged and topologically ordered via ``LifecyclePlan.build``.
    """

    def __call__(self) -> tuple["LifecycleStep", ...]:
        """Return lifecycle steps contributed by this module."""
        ...
