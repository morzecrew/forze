"""The series engine, shared by every series adapter."""

from .codec import CANARY_MARKER, SeriesCodec, series_aad, unopenable
from .engine import MAX_KEY_LENGTH, MAX_POINTS, SeriesEngine
from .rows import CANARY_TIER, SeriesRowStore, SeriesStoreState

# ----------------------- #

__all__ = [
    "SeriesEngine",
    "SeriesRowStore",
    "SeriesStoreState",
    "SeriesCodec",
    "series_aad",
    "unopenable",
    "CANARY_MARKER",
    "CANARY_TIER",
    "MAX_POINTS",
    "MAX_KEY_LENGTH",
]
