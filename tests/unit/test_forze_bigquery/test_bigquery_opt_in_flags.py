"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_bigquery.kernel.client.client import BigQueryClient
from forze_bigquery.kernel.client.routed_client import RoutedBigQueryClient
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(BigQueryClient, "allow_insecure_emulator"),
        flag_case(
            RoutedBigQueryClient,
            "allow_insecure_emulator",
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=MagicMock(),
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
