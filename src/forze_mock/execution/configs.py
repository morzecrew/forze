"""Mock integration route configuration."""

from __future__ import annotations

import attrs

from forze.application.contracts.resolution import NamedResourceSpec, RelationSpec
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class MockRouteConfig:
    """Per-route mock adapter options."""

    tenant_aware: bool = False
    """When ``True``, partition storage and apply row-level tenant filters."""

    namespace: NamedResourceSpec | None = None
    """Optional namespace override (static or resolver)."""

    relation: RelationSpec | None = None
    """Optional relation override (schema/table style)."""

    stream_retention_max_entries: int | None = None
    """Stream routes only: retention cap applied at every append (oldest evicted).

    Mirrors ``RedisStreamConfig.retention_max_entries`` so retention behavior — including
    the loss of trimmed-but-undelivered entries — is testable offline. Ignored by
    non-stream routes."""

    invalidation_push: bool = False
    """Cache routes only: the port's ``subscribe_invalidations`` subscribes, as
    ``RedisCacheConfig.invalidation_push`` has it. Off, it returns ``None``."""

    rls: bool = False
    """Document routes only: refuse a call whose module ``session_settings`` cannot all be
    resolved, as a Postgres route with ``rls=True`` does. Policies are not evaluated."""

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "tenant_aware", "rls")

        if self.stream_retention_max_entries is not None and self.stream_retention_max_entries <= 0:
            raise exc.configuration("stream_retention_max_entries must be positive when set")
