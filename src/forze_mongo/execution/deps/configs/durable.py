"""Mongo durable-execution integration configuration."""

from typing import final

import attrs

from forze.application.contracts.resolution import RelationSpec, coerce_relation_spec
from forze.application.contracts.tenancy import TenantAwareIntegrationConfig
from forze.base.validators import require_bool_flags

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MongoDurableStepConfig(TenantAwareIntegrationConfig):
    """Configuration for the Mongo durable-function step-memo journal.

    See :class:`~forze_mongo.adapters.durable.function_step.MongoDurableFunctionStepAdapter`.
    """

    collection: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Database and collection for the step journal (``run_id``, ``step_id``, ``result``, …)."""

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
class MongoDurableRunConfig(TenantAwareIntegrationConfig):
    """Configuration for the Mongo durable-run store.

    See :class:`~forze_mongo.adapters.durable.run_store.MongoDurableRunStore`.

    Inherited ``tenant_aware`` is a **namespace** switch here, not a filter: the store tags
    every run with the bound tenant and scopes its scans to it whenever one is bound. Leave
    it ``False`` for a shared tagged collection — with it on, the unbound recovery sweep the
    runner uses to recover every tenant's runs cannot resolve a collection at all.
    """

    collection: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Database and collection for run instances (one collection; tenant is a field)."""

    encrypt: bool = False
    """Seal journaled run input/output at rest under the wired keyring.

    When ``True`` the factory fails closed at resolve if no keyring is registered.
    """

    admin: bool = False
    """Also expose the :class:`DurableRunAdminPort` (ops control plane) over this collection.

    Opt-in so a deployment publishes the ops plane explicitly. **Not read-only**: the port
    carries ``request_cancel``, which lands a ``PENDING`` run never claimed in ``CANCELLED``
    and stamps any other live one for its holder or the runner to decide,
    ``requeue_quarantined`` and ``requeue_failed``, which return runs to the recovery scan,
    and ``purge_finished``, which deletes finished ones. Enabling it grants run *control*,
    not just visibility — all are tenant-scoped and unfenced, so anyone who can resolve this
    key can stop, requeue or delete any run their tenant can list.
    """

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        require_bool_flags(self, "admin", "encrypt")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MongoDurableScheduleConfig(TenantAwareIntegrationConfig):
    """Configuration for the Mongo durable-schedule store.

    See :class:`~forze_mongo.adapters.durable.schedule_store.MongoDurableScheduleStore`.
    """

    collection: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Database and collection for recurring schedules (one collection; tenant is a field)."""
