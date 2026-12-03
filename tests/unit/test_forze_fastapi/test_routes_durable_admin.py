"""Route-surface tests for ``attach_durable_admin_routes``."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, FastAPI

from forze.application.contracts.authz import AuthzSpec
from forze.application.hooks.authn import AuthnRequired
from forze.application.hooks.authz import AuthzBeforeAuthorize
from forze.base.primitives import StrKeyNamespace
from forze_fastapi.routes import attach_durable_admin_routes
from forze_kits.aggregates.durable_admin import (
    DurableAdminKernelOp,
    build_durable_admin_registry,
)

# ----------------------- #

_NS = StrKeyNamespace(prefix="ops")


def _build_app(*, include: Any = None) -> FastAPI:
    reg = build_durable_admin_registry(
        _NS,
        guards=(
            AuthnRequired().to_step(),
            AuthzBeforeAuthorize(spec=AuthzSpec(name="api"), action="durable:admin").to_step(),
        ),
    ).freeze()
    router = APIRouter(prefix="/admin")
    attach_durable_admin_routes(router, registry=reg, ns=_NS, ctx_dep=lambda: None, include=include)
    app = FastAPI()
    app.include_router(router)
    return app


# ....................... #


class TestDurableAdminRouteSurface:
    def test_route_surface(self) -> None:
        paths = _build_app().openapi()["paths"]

        assert {path: set(methods) for path, methods in paths.items()} == {
            "/admin/durable/runs": {"get"},
            "/admin/durable/runs/{id}": {"get"},
            "/admin/durable/runs/{id}/cancel": {"post"},
            "/admin/durable/runs/requeue-failed": {"post"},
            "/admin/durable/runs/requeue-quarantined": {"post"},
        }

    def test_operation_ids_are_registry_keys_verbatim(self) -> None:
        ids = {
            meta["operationId"]
            for methods in _build_app().openapi()["paths"].values()
            for meta in methods.values()
        }

        assert ids == {f"ops.{op.value}" for op in DurableAdminKernelOp}

    def test_the_listing_filters_are_query_parameters(self) -> None:
        (get,) = _build_app().openapi()["paths"]["/admin/durable/runs"].values()

        assert {(param["name"], param["in"]) for param in get["parameters"]} == {
            ("status", "query"),
            ("name", "query"),
            ("limit", "query"),
            ("cursor", "query"),
        }

    def test_the_run_id_is_a_described_path_parameter(self) -> None:
        paths = _build_app().openapi()["paths"]

        for path, method in (
            ("/admin/durable/runs/{id}", "get"),
            ("/admin/durable/runs/{id}/cancel", "post"),
        ):
            (param,) = paths[path][method]["parameters"]

            assert (param["name"], param["in"]) == ("id", "path")
            assert param["description"].startswith("The run ")

    def test_include_attaches_a_subset(self) -> None:
        paths = _build_app(include={DurableAdminKernelOp.LIST_RUNS}).openapi()["paths"]

        assert set(paths) == {"/admin/durable/runs"}
