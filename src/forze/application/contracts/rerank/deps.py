"""Rerank dependency key and router (read-plane)."""

from ..deps import ConfigurableDepPort, ConvenientDeps, DepKey
from .ports import RerankPort
from .specs import RerankSpec

# ----------------------- #

RerankDepPort = ConfigurableDepPort[RerankSpec, RerankPort]
"""Build a :class:`RerankPort` for a given :class:`RerankSpec`."""

RerankDepKey = DepKey[RerankDepPort]("rerank")
"""Key for registering the :class:`RerankPort` builder implementation."""

# ....................... #


class RerankDeps(ConvenientDeps):
    """Convenience wrapper for rerank dependencies.

    Read-plane: scoring texts reads a model and writes nothing, so a read-only (``QUERY``)
    operation may rerank what it retrieved.
    """

    def model(self, spec: RerankSpec) -> RerankPort:
        """Resolve the rerank port for *spec*, routed by its name."""

        return self._resolve_configurable(
            RerankDepKey,
            spec,
            route=spec.name,
        )
