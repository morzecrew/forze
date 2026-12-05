"""Postgres durable-execution integration configuration."""

from typing import Any, Final, final

import attrs

from forze.application.contracts.resolution import RelationSpec, coerce_relation_spec
from forze.application.contracts.tenancy import TenantAwareIntegrationConfig
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

# ----------------------- #

DURABLE_RUN_WAKE_CHANNEL: Final[str] = "forze_durable_run"
"""The ``NOTIFY`` channel a durable-run store and its wake listener agree on by default."""

_MAX_CHANNEL_BYTES: Final[int] = 63
"""Postgres truncates an identifier past ``NAMEDATALEN - 1`` bytes, and ``LISTEN`` takes one."""


def _check_wake_channel(_instance: Any, _attribute: Any, value: str | None) -> None:
    if value is None:
        return

    # Postgres strings end at a NUL byte, so neither LISTEN nor pg_notify can carry one.
    if not 0 < len(value.encode()) <= _MAX_CHANNEL_BYTES or "\x00" in value:
        raise exc.configuration(
            f"A durable wake channel is 1 to {_MAX_CHANNEL_BYTES} bytes with no NUL byte, "
            f"got {value!r}.",
        )


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresDurableStepConfig(TenantAwareIntegrationConfig):
    """Configuration for the Postgres durable-function step-memo journal.

    See :class:`~forze_postgres.adapters.durable.function_step.PostgresDurableFunctionStepAdapter`.
    """

    relation: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Schema-qualified ``durable_step`` table (``run_id``, ``step_id``, ``result``, …)."""

    encrypt: bool = False
    """Seal journaled step results at rest under the wired keyring.

    When ``True`` the factory fails closed at resolve if no keyring is registered.
    """

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        require_bool_flags(self, "encrypt")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresDurableRunConfig(TenantAwareIntegrationConfig):
    """Configuration for the Postgres durable-run store.

    See :class:`~forze_postgres.adapters.durable.run_store.PostgresDurableRunStore`.
    """

    relation: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Schema-qualified ``durable_run`` table (single relation; tenant is a column)."""

    encrypt: bool = False
    """Seal journaled run input/output at rest under the wired keyring.

    When ``True`` the factory fails closed at resolve if no keyring is registered.
    """

    wake_channel: str | None = attrs.field(default=None, validator=_check_wake_channel)
    """Postgres ``NOTIFY`` channel to announce each recorded run on, for a
    :class:`~forze_postgres.adapters.durable.wakes.PostgresDurableRunWakes` listening on the
    same channel to start it at once. ``None`` (the default) announces nothing.

    Each announcement is a ``pg_notify`` in the enqueuing transaction, delivered on commit.
    Postgres serializes the commits of notifying transactions, so this adds a short
    database-wide step to every enqueue that announces.
    """

    admin: bool = False
    """Also expose the :class:`DurableRunAdminPort` (ops control plane) over this table.

    Opt-in so a deployment publishes the ops plane explicitly. When ``True`` the module
    registers ``DurableRunAdminDepKey`` alongside the run store — a CQRS ``QUERY`` handler can
    ``list_runs`` without acquiring the claim/write store.

    **Not read-only.** The port also carries verbs that mutate run state.
    ``request_cancel`` lands a ``PENDING`` run never claimed in ``CANCELLED`` outright and
    stamps any other live one for its holder or the runner to decide. ``requeue_quarantined``
    and ``requeue_failed`` return runs to the recovery scan, and ``purge_finished`` deletes
    finished ones. Enabling this therefore grants run *control*, not just visibility — all
    are tenant-scoped and unfenced, so anyone who can resolve this key can stop, requeue or
    delete any run their tenant can list. Wire it where that is intended.
    """

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        require_bool_flags(self, "admin", "encrypt")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresDurableScheduleConfig(TenantAwareIntegrationConfig):
    """Configuration for the Postgres durable-schedule store.

    See :class:`~forze_postgres.adapters.durable.schedule_store.PostgresDurableScheduleStore`.
    """

    relation: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Schema-qualified ``durable_schedule`` table (single relation; tenant is a column)."""
