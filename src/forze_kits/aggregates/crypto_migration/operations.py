"""Crypto migration operation kernel suffixes (plan, start, status, verify)."""

from enum import StrEnum
from typing import final

# ----------------------- #


@final
class CryptoMigrationKernelOp(StrEnum):
    """Kernel segments for the crypto migration operations (row 7 / §5.1)."""

    PLAN = "plan"
    START = "start"
    STATUS = "status"
    VERIFY = "verify"
