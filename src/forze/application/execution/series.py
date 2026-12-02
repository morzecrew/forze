"""Build a series engine for an adapter's rows, with the keyring and policy the context wires."""

from forze.application.contracts.crypto import (
    KeyManagementDepKey,
    KeyringDepKey,
    LockableKeyManagementPort,
    validate_required_reach,
)
from forze.application.contracts.series import SeriesSpec
from forze.application.integrations.series import SeriesEngine, SeriesRowStore

from .context import ExecutionContext
from .crypto import resolve_required_reach

# ----------------------- #


def series_engine(ctx: ExecutionContext, spec: SeriesSpec, rows: SeriesRowStore) -> SeriesEngine:
    """The command, query and admin ports of *spec* over *rows*.

    :raises CoreException: ``configuration`` when the spec seals and no keyring is wired
        (``core.crypto.payload_cipher_missing``), or its reach is below the deployment's
        ``required_reach`` floor (``core.series.reach_floor``).
    """

    validate_required_reach(
        integration=f"series {spec.name!r}",
        declared=spec.encryption,
        required=resolve_required_reach(ctx.deps),
        code="core.series.reach_floor",
    )

    deps = ctx.deps
    cipher = deps.provide(KeyringDepKey) if spec.seals and deps.exists(KeyringDepKey) else None
    kms = deps.provide(KeyManagementDepKey) if deps.exists(KeyManagementDepKey) else None

    return SeriesEngine(
        spec=spec,
        rows=rows,
        cipher=cipher,
        lockable=kms if isinstance(kms, LockableKeyManagementPort) else None,
    )
