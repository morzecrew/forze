"""SeriesSpec: the tier rules it refuses at construction, and the tier ids it derives."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from forze.application.contracts.series import RAW_TIER, SeriesSpec, SeriesTier
from forze.base.exceptions import CoreException, ExceptionKind

# ----------------------- #

H = timedelta(hours=1)
D = timedelta(days=1)


def test_the_default_spec_keeps_raw_rounds_a_week_and_hours_ninety_days() -> None:
    spec = SeriesSpec(name="health")

    assert spec.tiers == (RAW_TIER, 3600)
    assert (spec.keep_of(RAW_TIER), spec.keep_of(3600)) == (7 * 86400, 90 * 86400)
    assert spec.seals


def test_several_tiers_and_an_unsealed_spec_are_legal() -> None:
    spec = SeriesSpec(
        name="long",
        rollups=(SeriesTier(step=H, keep=30 * D), SeriesTier(step=D, keep=730 * D)),
        encryption="none",
    )

    assert spec.tiers == (RAW_TIER, 3600, 86400)
    assert not spec.seals


@pytest.mark.parametrize(
    "overrides",
    [
        {"encryption": "end_to_end"},
        {"raw_keep": timedelta(seconds=1.5)},
        {"rollups": (SeriesTier(step=timedelta(milliseconds=500), keep=D),)},
        {"rollups": (SeriesTier(step=timedelta(seconds=1), keep=D),)},  # rounds are a second apart
        # the step is the tier's id: two tiers with one step would share their rows
        {"rollups": (SeriesTier(step=H, keep=10 * D), SeriesTier(step=H, keep=90 * D))},
        {"rollups": (SeriesTier(step=H, keep=10 * D), SeriesTier(step=90 * timedelta(minutes=1), keep=90 * D))},
        {"rollups": (SeriesTier(step=H, keep=90 * D), SeriesTier(step=D, keep=30 * D))},
        {"raw_keep": timedelta(minutes=30)},
        {"quantiles": ()},
        {"quantiles": (0.5, 1.0)},
        {"relative_accuracy": 0.0},
        {"relative_accuracy": 1e-17},  # rounds 1 ± alpha to 1
        {"relative_accuracy": 0.005},  # 2,048 buckets would span too narrow a range
        {"max_steps": 0},
        {"catch_up": 0},
        {"catch_up": 1.5},
        {"max_steps": float("inf")},
    ],
    ids=lambda overrides: next(iter(overrides)),
)
def test_a_spec_that_cannot_hold_is_refused(overrides: dict[str, Any]) -> None:
    with pytest.raises(CoreException) as refused:
        SeriesSpec(name="bad", **overrides)

    assert refused.value.kind is ExceptionKind.CONFIGURATION


def test_a_tier_the_spec_does_not_have_has_no_keep() -> None:
    with pytest.raises(CoreException) as refused:
        SeriesSpec(name="health").keep_of(7200)

    assert refused.value.kind is ExceptionKind.INTERNAL
