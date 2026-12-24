"""Operation handlers over the crypto migration driver."""

from typing import final

import attrs

from forze.application.contracts.execution import Handler
from forze.application.execution import ExecutionContext

from .driver import CryptoMigrationDriver
from .dto import (
    CryptoMigrationPlanDTO,
    CryptoMigrationPlanRequestDTO,
    CryptoMigrationStartRequestDTO,
    CryptoMigrationStatusDTO,
    CryptoMigrationStatusRequestDTO,
    CryptoMigrationVerifyDTO,
    CryptoMigrationVerifyRequestDTO,
)

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PlanCryptoMigration(Handler[CryptoMigrationPlanRequestDTO, CryptoMigrationPlanDTO]):
    driver: CryptoMigrationDriver
    ctx: ExecutionContext

    async def __call__(self, args: CryptoMigrationPlanRequestDTO) -> CryptoMigrationPlanDTO:
        return await self.driver.plan(self.ctx, args)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class StartCryptoMigration(Handler[CryptoMigrationStartRequestDTO, CryptoMigrationStatusDTO]):
    driver: CryptoMigrationDriver
    ctx: ExecutionContext

    async def __call__(self, args: CryptoMigrationStartRequestDTO) -> CryptoMigrationStatusDTO:
        return await self.driver.start(self.ctx, args)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class StatusCryptoMigration(Handler[CryptoMigrationStatusRequestDTO, CryptoMigrationStatusDTO]):
    driver: CryptoMigrationDriver
    ctx: ExecutionContext

    async def __call__(self, args: CryptoMigrationStatusRequestDTO) -> CryptoMigrationStatusDTO:
        return await self.driver.status(self.ctx, args)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class VerifyCryptoMigration(Handler[CryptoMigrationVerifyRequestDTO, CryptoMigrationVerifyDTO]):
    driver: CryptoMigrationDriver
    ctx: ExecutionContext

    async def __call__(self, args: CryptoMigrationVerifyRequestDTO) -> CryptoMigrationVerifyDTO:
        return await self.driver.verify(self.ctx, args)
