"""Series: an app's own numbers over time, sealed per row, with retention tiers and rollups."""

from .codes import (
    SERIES_POINT_EXISTS_CODE,
    SERIES_POINT_LATE_CODE,
    SERIES_POINTS_INVALID_CODE,
    SERIES_RANGE_INVALID_CODE,
    SERIES_ROW_UNREADABLE_CODE,
    SERIES_SHAPE_CHANGED_CODE,
    SERIES_STEP_UNSERVED_CODE,
    SERIES_STORE_UNAVAILABLE_CODE,
)
from .deps import (
    SeriesAdminDepKey,
    SeriesAdminDepPort,
    SeriesCommandDepKey,
    SeriesCommandDepPort,
    SeriesDeps,
    SeriesQueryDepKey,
    SeriesQueryDepPort,
)
from .ports import SeriesAdminPort, SeriesCommandPort, SeriesQueryPort
from .specs import RAW_TIER, SeriesSpec, SeriesTier
from .value_objects import Bucket, CompactReport, SeriesReencryptReport

# ----------------------- #

__all__ = [
    "SeriesSpec",
    "SeriesTier",
    "RAW_TIER",
    "Bucket",
    "CompactReport",
    "SeriesReencryptReport",
    "SeriesCommandPort",
    "SeriesQueryPort",
    "SeriesAdminPort",
    "SeriesCommandDepPort",
    "SeriesQueryDepPort",
    "SeriesAdminDepPort",
    "SeriesCommandDepKey",
    "SeriesQueryDepKey",
    "SeriesAdminDepKey",
    "SeriesDeps",
    # error codes
    "SERIES_POINT_EXISTS_CODE",
    "SERIES_POINT_LATE_CODE",
    "SERIES_POINTS_INVALID_CODE",
    "SERIES_RANGE_INVALID_CODE",
    "SERIES_ROW_UNREADABLE_CODE",
    "SERIES_SHAPE_CHANGED_CODE",
    "SERIES_STEP_UNSERVED_CODE",
    "SERIES_STORE_UNAVAILABLE_CODE",
]
