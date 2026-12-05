"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_firestore.kernel.client.client import FirestoreClient
from forze_firestore.kernel.client.routed_client import RoutedFirestoreClient
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(FirestoreClient, "allow_insecure_emulator"),
        flag_case(
            RoutedFirestoreClient,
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
