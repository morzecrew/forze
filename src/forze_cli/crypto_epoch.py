"""``forze crypto epoch``: show, initialize, raise and grant against the persisted security floor.

Each command loads an ``OpsApp`` (``--app MODULE:ATTR``), starts its runtime, whose startup reads
the floor like any process of the deployment, and runs as the app's identity. Each writes one
JSON document to stdout. Exit codes: ``0`` done; ``2`` usage; ``4`` refused (a regression, a
target above the policy, a malformed input, a lost race); ``5`` a grant refused (an unverified
identity, no audit sink, an expiry over ``max_grant``) or no API key; ``78`` configuration (the
app does not load, its runtime refuses to start, or its composition reads no persisted floor);
``1`` internal.
"""

import json
import re
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, NoReturn

import typer

from forze.application.contracts.crypto.floor import (
    SECURITY_EPOCH,
    SecurityFloorDepKey,
    SecurityFloorRecord,
    SecurityFloorState,
    parse_suite_pair,
    suite_mapping,
)
from forze.application.execution import DeploymentProfile, ExecutionContext, ExecutionRuntime
from forze.application.execution.context import InvocationSurface
from forze.application.execution.crypto.floor import (
    grant_recovery,
    init_security_floor,
    raise_security_floor,
    read_floor_record,
)
from forze.application.execution.ingress.invoke import mint_invocation_metadata
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze_cli.loader import loading
from forze_cli.ops.call import (  # pyright: ignore[reportPrivateUsage]
    _identity,
    _read_api_key,
    document_stream,
)
from forze_cli.ops.commands import _APP_OPTION, _load  # pyright: ignore[reportPrivateUsage]
from forze_cli.ops.contract import EXIT_CONFIG, EXIT_INTERNAL, KIND_EXIT_CODES
from forze_cli.ops.declaration import ApiKeyIdentity, OpsIdentity
from forze_cli.schema import EXIT_USAGE, _fail  # pyright: ignore[reportPrivateUsage]
from forze_cli.schema import _run as _run_loop  # pyright: ignore[reportPrivateUsage]

# ----------------------- #

epoch_app = typer.Typer(
    no_args_is_help=True,
    help=(
        "Show, initialize, raise and grant against the persisted security floor, through an "
        "OpsApp whose composition sets CryptoDepsModule(floor_record=True)."
    ),
)

_REASON: Any = typer.Option(..., "--reason", help="Why, recorded with the write (1-200 chars).")
_DURATION = re.compile(r"(\d+)([smhd])")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}
_SHOWN_CODES = ("core.crypto.", "revision_mismatch", "tenant_global_required", "cli_")
"""Codes whose summary is ours and carries no input value, so it is printed."""

type _Action = Callable[[ExecutionContext, SecurityFloorState, bool], Awaitable[dict[str, Any]]]

# ....................... #


def _record(
    record: SecurityFloorRecord, state: SecurityFloorState, *, declare: bool = True
) -> dict[str, Any]:
    document: dict[str, Any] = {
        "name": record.name,
        "epoch": record.epoch,
        "withdrawn": record.withdrawn,
        "grants": [grant.model_dump(mode="json") for grant in record.grants],
        "raised_at": record.raised_at.isoformat(),
        "raised_by": None if record.raised_by is None else str(record.raised_by),
        "reason": record.reason,
        "rev": record.rev,
    }

    if declare:
        document["declare"] = max(state.declared, record.epoch)

    return document


def _report(error: CoreException) -> NoReturn:
    shown = error.kind is ExceptionKind.CONFIGURATION or error.code.startswith(_SHOWN_CODES)
    _fail(
        f"{error.summary if shown else error.kind.value} ({error.code})",
        KIND_EXIT_CODES.get(error.kind, EXIT_INTERNAL),
    )


async def _scoped(runtime: ExecutionRuntime, identity: OpsIdentity, action: _Action) -> Any:
    async with runtime.scope():
        ctx = runtime.get_context()

        if not ctx.deps.exists(SecurityFloorDepKey):
            raise exc.configuration(
                "The OpsApp's composition reads no persisted floor: set "
                "CryptoDepsModule(floor_record=True)",
                code="cli_no_security_floor",
            )

        state = ctx.deps.provide(SecurityFloorDepKey)
        authn, _ = await _identity(
            ctx, identity, tenant=None, api_key=_read_api_key(identity, None)
        )
        metadata = mint_invocation_metadata(
            surface=InvocationSurface.CLI, correlation_id=None, causation_id=None
        )

        with ctx.inv_ctx.bind(metadata=metadata, authn=authn, tenant=None):
            return await action(
                ctx, state, isinstance(identity, ApiKeyIdentity) and authn is not None
            )


def _run(app: str | None, action: _Action) -> None:
    # The app's own output (logs, prints) goes to stderr; stdout carries the document alone.
    with document_stream() as out:
        ops = _load(app)

        with loading("Cannot build the OpsApp's runtime", EXIT_CONFIG, ref=app):
            runtime = ops.runtime()

        if runtime.deployment is not DeploymentProfile.SERVERLESS:
            _fail("The OpsApp's runtime must be SERVERLESS-profiled", EXIT_CONFIG)

        try:
            # A loop psycopg accepts: startup reads the floor, maybe from Postgres.
            document = _run_loop(_scoped(runtime, ops.identity, action))

        except CoreException as error:
            _report(error)

        except Exception as error:  # its message may echo configuration
            _fail(f"Internal error: {type(error).__name__}", EXIT_INTERNAL)

        out.write(json.dumps(document, indent=2) + "\n")

    if "declare" in document:
        typer.echo(
            f"Set CryptoDepsModule(security_floor={document['declare']}) in the deployment's "
            "configuration, apart from the image, so a rollback cannot lower it.",
            err=True,
        )


def _pairs(values: list[str] | None) -> frozenset[tuple[str, str]]:
    try:
        return frozenset(parse_suite_pair(value) for value in values or ())

    except CoreException as error:
        _report(error)


# ....................... #


@epoch_app.command("show")
def show_command(app: str | None = _APP_OPTION) -> None:
    """Print the floor this composition holds once its startup has read it."""

    async def action(ctx: ExecutionContext, state: SecurityFloorState, _: bool) -> dict[str, Any]:
        record = await read_floor_record(ctx, SECURITY_EPOCH)

        return {
            "status": state.status,
            "floor": state.epoch,
            "declared": state.declared,
            "persisted": None if record is None else record.epoch,
            "policy_epoch": state.policy_epoch,
            "withdrawn": suite_mapping(state.withdrawn),
            "grants": [grant.model_dump(mode="json") for grant in state.grants],
            "max_grant_seconds": state.max_grant.total_seconds(),
            "refresh_seconds": None if state.refresh is None else state.refresh.total_seconds(),
        }

    _run(app, action)


@epoch_app.command("init")
def init_command(app: str | None = _APP_OPTION, reason: str = _REASON) -> None:
    """Write the first security_epoch record, at the declared floor. Refused when one exists."""

    async def action(ctx: ExecutionContext, state: SecurityFloorState, _: bool) -> dict[str, Any]:
        return _record(await init_security_floor(ctx, state, reason=reason), state)

    _run(app, action)


@epoch_app.command("raise")
def raise_command(
    app: str | None = _APP_OPTION,
    to: int | None = typer.Option(None, "--to", help="The new floor epoch."),
    withdraw: list[str] | None = typer.Option(
        None, "--withdraw", metavar="OPERATION:SUITE", help="Withdraw a suite from an operation."
    ),
    reason: str = _REASON,
) -> None:
    """Raise the floor, withdraw suites, or both. Never lowers either."""

    pairs = _pairs(withdraw)

    async def action(ctx: ExecutionContext, state: SecurityFloorState, _: bool) -> dict[str, Any]:
        record = await raise_security_floor(ctx, state, to=to, withdraw=pairs, reason=reason)

        return _record(record, state)

    _run(app, action)


@epoch_app.command("grant")
def grant_command(
    app: str | None = _APP_OPTION,
    admit_epoch: int | None = typer.Option(
        None, "--admit-epoch", help="The one lower policy epoch to admit."
    ),
    readmit: list[str] | None = typer.Option(
        None, "--readmit", metavar="OPERATION:SUITE", help="A withdrawn pair to permit again."
    ),
    expires: str = typer.Option(..., "--expires", help="How long it lasts: 90m, 24h, 3d."),
    reason: str = _REASON,
) -> None:
    """Write a recovery grant. Needs a verified identity and a bound audit sink."""

    match = _DURATION.fullmatch(expires.strip())

    if match is None:
        _fail("--expires is a number and a unit: s, m, h or d", EXIT_USAGE)

    try:
        lasting = timedelta(**{_UNITS[match.group(2)]: int(match.group(1))})

    except (OverflowError, ValueError):  # ValueError: past int()'s digit limit
        _fail("--expires is too long", EXIT_USAGE)
    pairs = _pairs(readmit)

    async def action(
        ctx: ExecutionContext, state: SecurityFloorState, verified: bool
    ) -> dict[str, Any]:
        record = await grant_recovery(
            ctx,
            state,
            admit_epoch=admit_epoch,
            readmit=pairs,
            expires=lasting,
            verified=verified,
            reason=reason,
        )

        # Declaring the floor would refuse the epoch the grant admits before it is read.
        return _record(record, state, declare=False)

    _run(app, action)
