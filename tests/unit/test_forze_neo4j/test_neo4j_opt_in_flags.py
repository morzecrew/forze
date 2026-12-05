"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_neo4j.adapters.graph import Neo4jGraphAdapter
from forze_neo4j.execution.deps.configs.graph import Neo4jGraphConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required"),
    [
        flag_case(Neo4jGraphAdapter, "allow_raw_query", spec=MagicMock(), client=MagicMock()),
        flag_case(Neo4jGraphConfig, "allow_raw_query"),
    ],
)
def test_flag_takes_only_a_bool(cls: Any, flag: str, required: dict[str, Any]) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required)
