"""Logger names of the forze_fastapi package."""

from typing import Final

# ----------------------- #

FASTAPI_LOGGER_NAMES: Final[tuple[str, ...]] = (
    "fastapi.access",
    "fastapi.client_address",
    "fastapi.edge",
    "fastapi.errors",
    "fastapi.metrics",
    "fastapi.openapi",
    "fastapi.server",
    "fastapi.transport",
)
"""Every logger forze_fastapi logs under.

They sit outside the ``forze`` hierarchy, so :func:`~forze.base.logging.bootstrap_logging`
configures them only when named: pass ``logger_names=FASTAPI_LOGGER_NAMES``.
"""
