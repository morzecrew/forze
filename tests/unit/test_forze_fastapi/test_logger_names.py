"""Unit tests for :data:`forze_fastapi.FASTAPI_LOGGER_NAMES`."""

import re
from pathlib import Path

import forze_fastapi
from forze_fastapi import FASTAPI_LOGGER_NAMES

# ----------------------- #

# ``Logger(`` also matches ``logging.getLogger(``.
_LOGGER_NAME = re.compile(r"""(?:Logger|get_logger)\(\s*["']([^"']+)["']""")


def test_lists_every_logger_the_package_creates() -> None:
    package = Path(forze_fastapi.__file__).parent
    created = {
        match.group(1)
        for path in package.rglob("*.py")
        for match in _LOGGER_NAME.finditer(path.read_text(encoding="utf-8"))
    }

    assert created, "the scan found no logger in forze_fastapi"
    assert sorted(FASTAPI_LOGGER_NAMES) == sorted(created)
