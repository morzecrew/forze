"""``DataKeyBudget``: a keyring's data-key bounds, and what it refuses at construction."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from forze.application.contracts.crypto import DataKeyBudget
from forze.base.exceptions import CoreException, ExceptionKind

# ----------------------- #


def test_the_defaults_are_the_keyring_s_own() -> None:
    budget = DataKeyBudget()

    assert budget.encrypt_max_uses == 1 << 20
    assert (budget.encrypt_max_bytes, budget.encrypt_ttl, budget.decrypt_ttl) == (None, None, None)
    assert budget.stream_max_chunks is None


@pytest.mark.parametrize(
    "fields",
    [
        {"encrypt_max_uses": 0},
        {"encrypt_max_uses": -1},
        {"encrypt_max_bytes": 0},
        {"encrypt_max_bytes": -1},
        {"stream_max_chunks": 0},
        {"stream_max_chunks": -1},
        {"encrypt_ttl": timedelta(0)},
        {"encrypt_ttl": timedelta(seconds=-1)},
        {"decrypt_ttl": timedelta(0)},
        {"decrypt_ttl": timedelta(seconds=-1)},
    ],
    ids=["uses-zero", "uses-negative", "bytes-zero", "bytes-negative", "chunks-zero", "chunks-negative", "enc-ttl-zero", "enc-ttl-negative", "dec-ttl-zero", "dec-ttl-negative"],
)
def test_a_bound_that_admits_nothing_is_refused(fields: dict[str, Any]) -> None:
    with pytest.raises(CoreException) as refused:
        DataKeyBudget(**fields)

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "core.crypto.bad_data_key_budget"


def test_the_smallest_bounds_are_accepted() -> None:
    budget = DataKeyBudget(
        encrypt_max_uses=1,
        encrypt_max_bytes=1,
        stream_max_chunks=1,
        encrypt_ttl=timedelta.resolution,
        decrypt_ttl=timedelta.resolution,
    )

    assert budget.encrypt_max_uses == 1
