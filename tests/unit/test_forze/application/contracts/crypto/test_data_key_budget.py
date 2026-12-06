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


@pytest.mark.parametrize(
    "fields",
    [
        {"encrypt_max_uses": 1.5},
        {"encrypt_max_uses": 2.0},
        {"encrypt_max_uses": float("nan")},
        {"encrypt_max_uses": float("inf")},
        {"encrypt_max_uses": True},
        {"encrypt_max_uses": None},
        {"encrypt_max_uses": "3"},
        {"encrypt_max_bytes": 1.5},
        {"encrypt_max_bytes": float("nan")},
        {"encrypt_max_bytes": True},
        {"stream_max_chunks": 1.5},
        {"stream_max_chunks": float("nan")},
        {"stream_max_chunks": True},
        {"encrypt_ttl": 10.0},
        {"decrypt_ttl": 10},
        {"decrypt_ttl": "10s"},
    ],
    ids=[
        "uses-fraction", "uses-whole-float", "uses-nan", "uses-inf", "uses-bool", "uses-none", "uses-str",
        "bytes-fraction", "bytes-nan", "bytes-bool", "chunks-fraction", "chunks-nan", "chunks-bool",
        "enc-ttl-float", "dec-ttl-int", "dec-ttl-str",
    ],
)
def test_a_bound_of_the_wrong_type_is_refused(fields: dict[str, Any]) -> None:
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
