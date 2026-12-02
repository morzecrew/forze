"""Error codes a series raises."""

from typing import Final

# ----------------------- #

SERIES_POINT_EXISTS_CODE: Final = "core.series.point_exists"
"""A second ``append`` at a second that already holds a round."""

SERIES_POINT_LATE_CODE: Final = "core.series.point_late"
"""An ``append`` in a bucket already rolled up."""

SERIES_STEP_UNSERVED_CODE: Final = "core.series.step_unserved"
"""A read whose step no tier serves over the whole range."""

SERIES_ROW_UNREADABLE_CODE: Final = "core.series.row_unreadable"
"""A stored row that does not open."""

SERIES_STORE_UNAVAILABLE_CODE: Final = "core.series.store_unavailable"
"""A store that neither opens nor can be set aside and started anew."""

SERIES_POINTS_INVALID_CODE: Final = "core.series.points_invalid"
"""A round with a bad key or value, or too many points."""

SERIES_RANGE_INVALID_CODE: Final = "core.series.range_invalid"
"""A read with naive or unaligned bounds, a bad step, or too many steps."""

SERIES_SHAPE_CHANGED_CODE: Final = "core.series.shape_changed"
"""A spec whose rollup steps or relative accuracy differ from the store's."""
