"""Factory for the crypto migration registry (plan, start, status, verify)."""

from collections.abc import Collection, Iterable, Sequence
from datetime import datetime

from forze.application.contracts.crypto import KeyRef, SuiteId
from forze.application.contracts.execution import BeforeStep
from forze.application.contracts.resilience import RetryStrategy
from forze.application.execution import ExecutionContext
from forze.application.execution.operations import OperationDescriptor
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import exc
from forze.base.primitives import StrKeyNamespace
from forze_kits.integrations.durable import DurableFunctionRegistry

from .._guards import declares_authorization
from .driver import DEFAULT_THROTTLE_RETRY, CryptoMigrationDriver
from .dto import (
    CryptoMigrationPlanDTO,
    CryptoMigrationPlanRequestDTO,
    CryptoMigrationStartRequestDTO,
    CryptoMigrationStatusDTO,
    CryptoMigrationStatusRequestDTO,
    CryptoMigrationVerifyDTO,
    CryptoMigrationVerifyRequestDTO,
)
from .handlers import (
    PlanCryptoMigration,
    StartCryptoMigration,
    StatusCryptoMigration,
    VerifyCryptoMigration,
)
from .operations import CryptoMigrationKernelOp
from .records import (
    MigrationRecordSpec,
    crypto_migration_record_spec,
)
from .surfaces import CryptoMigrationSurface

# ----------------------- #

DEFAULT_MAX_CONCURRENCY: int = 4
"""Settled by the §6 perf run against a rate-limited mock KMS (row 18; p2#2)."""


# ....................... #


def build_crypto_migration_registry(
    ns: StrKeyNamespace,
    *,
    surfaces: Sequence[CryptoMigrationSurface],
    suites: Collection[SuiteId],
    key: KeyRef,
    guards: Iterable[BeforeStep],
    trust_guards: bool = False,
    record_spec: MigrationRecordSpec | None = None,
    durable_registry: DurableFunctionRegistry | None = None,
    function_name: str = "crypto_migration.execute",
    max_concurrency: int | None = None,
    max_conflict_retries: int = 1,
    retry: RetryStrategy | None = None,
    compromised_key: KeyRef | None = None,
    compromised_at: datetime | None = None,
) -> OperationRegistry:
    """Build the crypto migration operations: plan, start, status and verify.

    All four operations require *guards* declaring authorization, as the durable run
    admin registry does; no new CLI command is added and an app serves them through
    ``OpsApp``, HTTP and MCP.

    :param surfaces: The deployment's encrypted surfaces (rows 8/14).
    :param suites: Target suites every envelope is expected to name (row 30).
    :param key: Target key every envelope is expected to name.
    :param guards: Before-steps deciding who may run migrations.
    :param record_spec: The kit-owned record collection spec; defaults to
        :func:`crypto_migration_record_spec`.
    :param durable_registry: The app's durable registry; when given, the execute body is
        registered under *function_name*.
    :param max_concurrency: Surfaces run concurrently up to this bound; ``None`` uses the
        value the §6 perf run settled (row 18).
    """

    guards = tuple(guards)

    if not trust_guards and not any(declares_authorization(step) for step in guards):
        raise exc.configuration(
            "Crypto migration guards declare no authorization: without one, anyone who "
            "reaches these operations can rewrite stored ciphertext. Add an "
            "AuthzBeforeAuthorize step, or pass trust_guards=True if a guard authorizes "
            "without declaring it.",
            code="crypto_migration_guards_unauthorized",
        )

    if max_concurrency is None:
        if DEFAULT_MAX_CONCURRENCY is None:
            raise exc.configuration(
                "max_concurrency is not settled yet: run the §6 perf test against a "
                "rate-limited KMS and pin the default (row 18).",
                code="crypto_migration.max_concurrency_unpinned",
            )
        max_concurrency = DEFAULT_MAX_CONCURRENCY

    if max_concurrency < 1:
        raise exc.configuration("max_concurrency must be at least 1")

    spec = record_spec if record_spec is not None else crypto_migration_record_spec()
    driver = CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset(suites),
        key=key,
        record_spec=spec,
        function_name=function_name,
        max_concurrency=max_concurrency,
        max_conflict_retries=max_conflict_retries,
        retry=retry if retry is not None else DEFAULT_THROTTLE_RETRY,
        compromised_key=compromised_key,
        compromised_at=compromised_at,
    )

    if durable_registry is not None:
        driver.register(durable_registry)

    def _plan(ctx: ExecutionContext) -> PlanCryptoMigration:
        return PlanCryptoMigration(driver=driver, ctx=ctx)

    def _start(ctx: ExecutionContext) -> StartCryptoMigration:
        return StartCryptoMigration(driver=driver, ctx=ctx)

    def _status(ctx: ExecutionContext) -> StatusCryptoMigration:
        return StatusCryptoMigration(driver=driver, ctx=ctx)

    def _verify(ctx: ExecutionContext) -> VerifyCryptoMigration:
        return VerifyCryptoMigration(driver=driver, ctx=ctx)

    reg = OperationRegistry(
        handlers={
            ns.key(CryptoMigrationKernelOp.PLAN): _plan,
            ns.key(CryptoMigrationKernelOp.START): _start,
            ns.key(CryptoMigrationKernelOp.STATUS): _status,
            ns.key(CryptoMigrationKernelOp.VERIFY): _verify,
        },
    )

    reg = reg.set_descriptors(
        {
            CryptoMigrationKernelOp.PLAN: OperationDescriptor(
                input_type=CryptoMigrationPlanRequestDTO,
                output_type=CryptoMigrationPlanDTO,
                description="Classify encrypted surfaces without reading stored values.",
            ),
            CryptoMigrationKernelOp.START: OperationDescriptor(
                input_type=CryptoMigrationStartRequestDTO,
                output_type=CryptoMigrationStatusDTO,
                description="Start a durable crypto migration.",
            ),
            CryptoMigrationKernelOp.STATUS: OperationDescriptor(
                input_type=CryptoMigrationStatusRequestDTO,
                output_type=CryptoMigrationStatusDTO,
                description="Read a migration's durable record.",
            ),
            CryptoMigrationKernelOp.VERIFY: OperationDescriptor(
                input_type=CryptoMigrationVerifyRequestDTO,
                output_type=CryptoMigrationVerifyDTO,
                description="Verify every rewrite surface under the envelope census.",
            ),
        },
        namespace=ns,
    )

    reads = (
        ns.key(CryptoMigrationKernelOp.PLAN),
        ns.key(CryptoMigrationKernelOp.STATUS),
    )
    reg = reg.bind(*reads).as_query().finish()

    return (
        reg.bind(*(ns.key(op) for op in CryptoMigrationKernelOp))
        .bind_outer()
        .before(*guards)
        .finish(deep=True)
    )
