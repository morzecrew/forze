"""Firestore client pool lifecycle hooks and step factories."""

from typing import Any, cast, final

import attrs

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution import ExecutionContext
from forze.application.execution.lifecycle.builtin import (
    ClientShutdownHook,
)

from ...kernel.client import FirestoreClient
from ..deps import FirestoreClientDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class FirestoreStartupHook(LifecycleHook):
    """Startup hook that initializes the Firestore client from the deps container."""

    project_id: str
    """GCP project id."""

    database: str = "(default)"
    """Firestore database id."""

    lazy_transaction: bool = True
    """Defer ``_begin`` to the first operation inside a transaction scope."""

    step_id: str = "firestore_lifecycle"
    """The step's id; the leg is judged under ``forze_firestore:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        client = cast(FirestoreClient, ctx.deps.provide(FirestoreClientDepKey))

        await client.initialize(
            project_id=self.project_id,
            database=self.database,
            lazy_transaction=self.lazy_transaction,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_firestore:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class FirestoreShutdownHook(ClientShutdownHook):
    """Shutdown hook that closes the Firestore client."""

    dep_key: DepKey[Any] = attrs.field(default=FirestoreClientDepKey, init=False)


# ....................... #


def firestore_lifecycle_step(
    name: str = "firestore_lifecycle",
    *,
    project_id: str,
    database: str = "(default)",
) -> LifecycleStep:
    """Build a lifecycle step for Firestore client init and shutdown."""

    return LifecycleStep(
        id=name,
        startup=FirestoreStartupHook(
            project_id=project_id,
            database=database,
            step_id=name,
        ),
        shutdown=FirestoreShutdownHook(),
    )
