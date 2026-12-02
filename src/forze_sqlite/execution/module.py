"""SQLite dependency module and lifecycle step."""

from collections.abc import Iterable
from typing import Any, final

import attrs

from forze.application.contracts.deps import DepKey, Deps, DepsModule, merge_deps, routed_constant
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.series import (
    SeriesAdminDepKey,
    SeriesCommandDepKey,
    SeriesQueryDepKey,
    SeriesSpec,
)
from forze.application.execution import ExecutionContext
from forze.application.execution.lifecycle.builtin import ClientShutdownHook
from forze.application.execution.series import series_engine
from forze.application.integrations.series import SeriesEngine
from forze.base.exceptions import exc

from ..adapters.series import SqliteSeriesFile
from ..kernel.client import SqliteClient, safe_file_stem

# ----------------------- #

SqliteClientDepKey = DepKey[SqliteClient]("sqlite_client")
"""Key the :class:`SqliteClient` is registered under."""

# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableSqliteSeries:
    """Builds a series' ports over its file under the client's directory."""

    client: SqliteClient

    # ....................... #

    def __call__(self, context: ExecutionContext, spec: SeriesSpec) -> SeriesEngine:
        client = self.client
        rows = client.store(
            str(spec.name),
            SqliteSeriesFile,
            lambda path: SqliteSeriesFile(client=client, path=path),
        )

        return series_engine(context, spec, rows)


# ....................... #


def _names(value: str | Iterable[str]) -> frozenset[str]:
    """Route names, taking a single string as one name rather than as its characters."""

    return frozenset({value}) if isinstance(value, str) else frozenset(value)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SqliteDepsModule(DepsModule):
    """Registers the SQLite client and the series it stores, one file per series.

    A store is the app's own: one process writes it. Its files are created ``0600`` under the
    client's directory.
    """

    client: SqliteClient
    """The client; close it with :func:`sqlite_lifecycle_step`."""

    series: frozenset[str] = attrs.field(default=frozenset(), converter=_names)
    """Names of the series routes stored here; each must be a safe file name, and no two may
    differ only in case. A single string is one name."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        folded: set[str] = set()

        for name in sorted(self.series):
            if safe_file_stem(name).casefold() in folded:
                raise exc.configuration(
                    f"SQLite series names differ only in case: {name!r}",
                    code="sqlite_store_name_case_clash",
                )

            folded.add(name.casefold())

    # ....................... #

    def __call__(self) -> Deps:
        factory = ConfigurableSqliteSeries(client=self.client)
        bindings: list[tuple[DepKey[Any], Any]] = [
            (SeriesCommandDepKey, factory),
            (SeriesQueryDepKey, factory),
            (SeriesAdminDepKey, factory),
        ]

        return merge_deps(
            Deps.plain({SqliteClientDepKey: self.client}),
            routed_constant(self.series, bindings=bindings),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SqliteShutdownHook(ClientShutdownHook):
    """Closes the SQLite client's connections and worker thread."""

    dep_key: DepKey[Any] = attrs.field(default=SqliteClientDepKey, init=False)


# ....................... #


def sqlite_lifecycle_step(name: str = "sqlite_lifecycle") -> LifecycleStep:
    """A lifecycle step that closes the SQLite client on shutdown; files open on first use."""

    return LifecycleStep(id=name, shutdown=SqliteShutdownHook())
