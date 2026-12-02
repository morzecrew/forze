"""The series row codec: what decodes, what is refused as an unreadable row, and the mean."""

from __future__ import annotations

import json

import pytest

from forze.application.integrations.series.codec import (
    Summary,
    decode_rollup,
    decode_round,
    encode_rollup,
    unopenable,
)
from forze.base.exceptions import CoreException, exc

# ----------------------- #


@pytest.mark.parametrize(
    "payload",
    [
        b'{"a": 1e999}',
        b'{"a": ' + str(10**400).encode() + b"}",
        b'{"a": -1}',
        b'{"a": true}',
        b'{"a": "1"}',
    ],
)
def test_a_round_holding_a_value_a_series_cannot_hold_is_unreadable(payload: bytes) -> None:
    with pytest.raises(CoreException) as refused:
        decode_round(payload)

    assert unopenable(refused.value)


@pytest.mark.parametrize(
    "entry",
    [
        [0, 0.0, 0.0, 0, {}],  # a zero count would divide by zero
        [1, 1.0, 1.0, 0, {"0": 0.5}],  # a fractional count
        [1, 1.0, 1.0, 0, {str(10**9): 1}],  # a bucket no float reaches
        [2, 1.0, 1.0, 0, {"0": 1}],  # n disagrees with the sketch
        [1, 10**400, 1.0, 0, {"0": 1}],  # a mean past the float range
    ],
)
def test_a_malformed_rollup_entry_is_unreadable(entry: list[object]) -> None:
    payload = json.dumps({"m": 0, "s": {"a": entry}}).encode()

    with pytest.raises(CoreException) as refused:
        decode_rollup(payload, relative_accuracy=0.05)

    assert unopenable(refused.value)


def test_a_mean_of_huge_values_does_not_overflow() -> None:
    summary = Summary.of(1e308, relative_accuracy=0.05)
    summary.merge(Summary.of(1e308, relative_accuracy=0.05))

    assert summary.mean == 1e308
    missing, decoded = decode_rollup(encode_rollup({"a": summary}), relative_accuracy=0.05)
    assert (missing, decoded["a"].n, decoded["a"].mean) == (0, 2, 1e308)


def test_only_a_lost_key_or_a_bad_row_counts_as_unopenable() -> None:
    assert unopenable(exc.validation("tampered"))
    assert unopenable(exc.not_found("gone", code="core.crypto.master_key_unknown"))
    assert not unopenable(exc.not_found("backend could not resolve the key"))
    assert not unopenable(exc.unavailable("locked", code="core.crypto.locked"))
    assert not unopenable(exc.infrastructure("down"))
