"""``OpsApp`` declarations whose composition reads the persisted security floor, for the
``forze crypto epoch`` tests, loadable by import string.

Each command builds a ``SERVERLESS`` runtime over the operations sample's shared
:class:`MockState`, so a record one command writes is the record the next one reads. The policy
epoch, the declared floor and whether an audit sink is bound are read from :data:`SETTINGS` at
each build, so a test sets them before it invokes.
"""

from __future__ import annotations

from typing import Any

from forze.application.contracts.audit import AuditDepKey, AuditEntry
from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.crypto import (
    CryptoPolicy,
    KeyRef,
    StaticKeyDirectory,
    security_floor_contributions,
)
from forze.application.contracts.deps import Deps
from forze.application.contracts.execution import LifecycleStep
from forze.application.execution import (
    CryptoDepsModule,
    DeploymentProfile,
    ExecutionRuntime,
    build_runtime,
)
from forze_cli.ops import ApiKeyIdentity, OpsApp, StaticIdentity
from forze_mock import MockDepsModule, MockKeyManagement
from forze_mock.execution.module import MockIdentityConfig
from tests.support import ops_cli_app as ops

# ----------------------- #

SETTINGS: dict[str, Any] = {}
"""``epoch``, ``declared`` and ``audit``; see :func:`reset`."""

AUDITED: list[AuditEntry] = []
"""Every entry the bound audit sink recorded."""


class _Audit:
    async def record(self, entry: AuditEntry) -> None:
        AUDITED.append(entry)


def reset() -> None:
    """An empty store with the operations sample's identities, a policy at epoch 3, no declared
    floor and an audit sink."""

    ops.STATE.clear()
    ops.seed()
    AUDITED.clear()
    SETTINGS.update(epoch=3, declared=0, audit=True)


def runtime(lifecycle_steps: tuple[LifecycleStep, ...] = ()) -> ExecutionRuntime:
    return build_runtime(
        (
            MockDepsModule(
                state=ops.STATE,
                identity=MockIdentityConfig(tenancy_routes=frozenset({"main"})),
                transactions="journal",
            ),
            CryptoDepsModule(
                kms=MockKeyManagement(),
                directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
                required_crypto=CryptoPolicy(name="app", epoch=SETTINGS["epoch"]),
                security_floor=SETTINGS["declared"],
                floor_record=True,
            ),
        ),
        deps=Deps.plain({AuditDepKey: lambda ctx: _Audit()}) if SETTINGS["audit"] else (),
        specs=security_floor_contributions(),
        deployment=DeploymentProfile.SERVERLESS,
        lifecycle_steps=lifecycle_steps,
    )


async def _print_at_startup(ctx: Any) -> None:
    _ = ctx
    print("printed at startup")  # noqa: T201


FLOOR = OpsApp(registry=ops.REGISTRY, runtime=runtime, identity=ApiKeyIdentity(ops.AUTHN))

FLOOR_STATIC = OpsApp(
    registry=ops.REGISTRY,
    runtime=runtime,
    identity=StaticIdentity(
        authn=AuthnIdentity(principal_id=ops.OPERATOR),
        acknowledge_unverified_identity=True,
    ),
)

CHATTY = OpsApp(
    registry=ops.REGISTRY,
    runtime=lambda: runtime((LifecycleStep(id="chatty", startup=_print_at_startup),)),
    identity=ApiKeyIdentity(ops.AUTHN),
)
"""Prints to stdout while its runtime starts, as an application may."""

NOT_SERVERLESS = OpsApp(
    registry=ops.REGISTRY,
    runtime=lambda: ops.runtime(deployment=DeploymentProfile.SINGLE_PROCESS),
    identity=ApiKeyIdentity(ops.AUTHN),
)
