"""Generated routes projecting registry operations onto FastAPI routers."""

from ._attach import (
    EndpointBuilder,
    OperationRunner,
    RouteBinding,
    RouteStyle,
    attach_operation_routes,
    body_endpoint,
    id_endpoint,
    id_rev_body_endpoint,
    id_rev_endpoint,
    query_endpoint,
)
from ._snapshots import MetricsSnapshots, worker_metrics_reader
from .aggregate import attach_aggregate_routes
from .asyncapi import attach_asyncapi_route
from .authn import attach_authn_routes
from .document import attach_document_routes
from .durable_admin import attach_durable_admin_routes
from .health import attach_liveness_route, attach_metrics_route, attach_readiness_route
from .jwks import attach_jwks_route
from .search import attach_search_routes
from .storage import (
    DEFAULT_MAX_UPLOAD_SIZE,
    attach_storage_routes,
    read_upload_capped,
    streamed_download_response,
)
from .stored_file import attach_stored_file_download_route
from .tenancy import attach_tenancy_routes
from .tenancy_admin import attach_tenancy_admin_routes

# ----------------------- #

__all__ = [
    "DEFAULT_MAX_UPLOAD_SIZE",
    "EndpointBuilder",
    "OperationRunner",
    "RouteBinding",
    "RouteStyle",
    "attach_operation_routes",
    "body_endpoint",
    "id_endpoint",
    "id_rev_body_endpoint",
    "id_rev_endpoint",
    "query_endpoint",
    "attach_aggregate_routes",
    "attach_asyncapi_route",
    "attach_authn_routes",
    "attach_readiness_route",
    "attach_liveness_route",
    "attach_metrics_route",
    "MetricsSnapshots",
    "worker_metrics_reader",
    "attach_jwks_route",
    "attach_document_routes",
    "attach_search_routes",
    "attach_storage_routes",
    "read_upload_capped",
    "streamed_download_response",
    "attach_stored_file_download_route",
    "attach_tenancy_routes",
    "attach_tenancy_admin_routes",
    "attach_durable_admin_routes",
]
