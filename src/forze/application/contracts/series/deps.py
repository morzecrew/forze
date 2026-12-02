from ..deps import ConfigurableDepPort, ConvenientDeps, DepKey
from .ports import SeriesAdminPort, SeriesCommandPort, SeriesQueryPort
from .specs import SeriesSpec

# ----------------------- #

SeriesCommandDepPort = ConfigurableDepPort[SeriesSpec, SeriesCommandPort]
"""Series command dependency port."""

SeriesQueryDepPort = ConfigurableDepPort[SeriesSpec, SeriesQueryPort]
"""Series query dependency port."""

SeriesAdminDepPort = ConfigurableDepPort[SeriesSpec, SeriesAdminPort]
"""Series admin dependency port."""

SeriesCommandDepKey = DepKey[SeriesCommandDepPort]("series_command")
"""Key used to register the :class:`SeriesCommandPort` builder."""

SeriesQueryDepKey = DepKey[SeriesQueryDepPort]("series_query")
"""Key used to register the :class:`SeriesQueryPort` builder."""

SeriesAdminDepKey = DepKey[SeriesAdminDepPort]("series_admin")
"""Key used to register the :class:`SeriesAdminPort` builder."""

# ....................... #


class SeriesDeps(ConvenientDeps):
    """Convenience wrapper for series dependencies, routed by ``spec.name``."""

    def command(self, spec: SeriesSpec) -> SeriesCommandPort:
        """Resolve the command port: refused in a read-only (``QUERY``) operation."""

        return self._resolve_command(SeriesCommandDepKey, spec, route=spec.name)

    # ....................... #

    def query(self, spec: SeriesSpec) -> SeriesQueryPort:
        """Resolve the query port."""

        return self._resolve_configurable(SeriesQueryDepKey, spec, route=spec.name)

    # ....................... #

    def admin(self, spec: SeriesSpec) -> SeriesAdminPort:
        """Resolve the admin port: refused in a read-only (``QUERY``) operation."""

        return self._resolve_command(SeriesAdminDepKey, spec, route=spec.name)
