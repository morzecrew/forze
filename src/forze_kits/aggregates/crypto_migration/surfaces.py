"""Surface descriptors a deployment hands to the crypto migration kit."""

from collections.abc import Callable
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, final

import attrs

# ----------------------- #


class SurfaceClass(StrEnum):
    """How a surface gets off the old suite/key (row 8)."""

    REWRITE = "rewrite"
    EXPIRY = "expiry"
    NO_PATH = "no_path"


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class DocumentSurface:
    """A document spec whose encrypted fields a sweep can rewrite."""

    name: str
    query: Any
    command: Any | None = None
    """Required to rewrite; verify needs only ``query``."""
    to_update: Callable[[Any], Any] | None = None
    """App-supplied update DTO builder (row 14)."""
    filters: Any = None
    chunk_size: int = 500
    owner: str = "deployment"

    @property
    def surface_class(self) -> SurfaceClass:
        return SurfaceClass.REWRITE


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ObjectSurface:
    """A storage route whose encrypted objects a sweep can rewrite."""

    name: str
    query: Any
    command: Any | None = None
    prefix: str | None = None
    page_size: int = 100
    owner: str = "deployment"

    @property
    def surface_class(self) -> SurfaceClass:
        return SurfaceClass.REWRITE


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesSurface:
    """A sealed series rewritten through ``SeriesAdminPort.reencrypt``.

    Row 34 keeps series verify unavailable until the admin port can list its quarantine:
    the operator runs ``reencrypt`` twice under ``observe_envelopes()`` and reads the
    census instead.
    """

    name: str
    admin: Any
    chunk_size: int = 500
    owner: str = "deployment"

    @property
    def surface_class(self) -> SurfaceClass:
        return SurfaceClass.REWRITE


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SqliteSurface:
    """A sealed SQLite store re-sealed whole through an app-supplied admin object.

    ``name`` and ``location`` are the app-declared store identity carried by the target
    fingerprint; the kit never introspects ``admin`` for identity. ``admin`` supplies the
    whole-store callables.

    ``admin.reseal(ctx)`` returns a report with ``resealed`` and ``unreadable`` entries ("ref_hex",
    "code"); ``admin.verify(ctx, suites=..., key=...)`` returns a verify report. The kit cannot
    import ``forze_sqlite``, so the app wires :class:`forze_sqlite.SqliteStoreAdmin` here.
    """

    name: str
    location: str
    admin: Any
    owner: str = "deployment"

    @property
    def surface_class(self) -> SurfaceClass:
        return SurfaceClass.REWRITE


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ExpirySurface:
    """A surface rewritten by nothing and aged out under configured retention.

    ``retention=None`` means unbounded: plan reclassifies it as ``no_path`` (row 8).
    """

    name: str
    owner: str
    retention: timedelta | None
    last_value_at: datetime | None = None
    old_suite_used: bool = True

    @property
    def surface_class(self) -> SurfaceClass:
        if self.retention is None:
            return SurfaceClass.NO_PATH
        return SurfaceClass.EXPIRY

    def horizon(self, now: datetime) -> datetime | None:
        if self.retention is None:
            return None
        return (self.last_value_at or now) + self.retention


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class NoPathSurface:
    """A surface nothing in forze can move; the old key must be kept for it."""

    name: str
    owner: str
    old_suite_used: bool = True

    @property
    def surface_class(self) -> SurfaceClass:
        return SurfaceClass.NO_PATH


type CryptoMigrationSurface = (
    DocumentSurface | ObjectSurface | SeriesSurface | SqliteSurface | ExpirySurface | NoPathSurface
)
"""Every surface kind the registry accepts."""
