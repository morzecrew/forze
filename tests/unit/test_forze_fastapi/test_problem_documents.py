"""``ErrorRendering``: RFC 9457 problem documents, and a status per error code.

The default envelope stays byte-identical (``test_handlers_exceptions.py`` pins it); these
tests pin what an app opts into, on every path an error leaves through: the registered
handlers, Starlette's own HTTP errors, and the middlewares that answer an error themselves.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from http import HTTPStatus
from typing import Any

import pytest
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from starlette.testclient import TestClient
from starlette.types import Receive, Scope, Send

from forze.application.contracts.authn import AuthnDepKey, AuthnSpec
from forze.application.execution import Deps
from forze.base.exceptions import (
    CoreException,
    DenialPosture,
    configure_denial_posture,
    current_denial_posture,
    exc,
)
from forze_fastapi import apply_openapi_conventions
from forze_fastapi.exceptions import (
    ERROR_CODE_HEADER,
    PROBLEM_CONTENT_TYPE,
    ErrorRendering,
    build_core_exception_response,
    register_exception_handlers,
)
from forze_fastapi.middlewares import SecurityContextMiddleware
from forze_fastapi.middlewares.logging import LoggingMiddleware
from forze_fastapi.security import AuthnRequirement, HeaderTokenAuthn
from tests.support.execution_context import context_from_deps
from tests.unit.test_forze_fastapi.test_middleware_context import _TokenAuthFactory

pytestmark = pytest.mark.unit

# ----------------------- #

PROBLEMS = ErrorRendering(problem_documents=True)


class Body(BaseModel):
    n: int


def _app(rendering: ErrorRendering | None, error: BaseException) -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app, rendering)

    @app.get("/fail")
    async def fail() -> None:
        raise error

    @app.post("/parse")
    async def parse(body: Body) -> int:
        return body.n

    @app.get("/files/{name:path}")
    async def file(name: str) -> None:
        raise error

    return app


def _get(app: Any, path: str = "/fail") -> Any:
    return TestClient(app, raise_server_exceptions=False).get(path)


@pytest.fixture
def posture() -> Iterator[Any]:
    previous = current_denial_posture()

    yield configure_denial_posture

    configure_denial_posture(previous)


# ....................... #


class TestProblemDocuments:
    def test_a_client_error_is_a_problem_document(self) -> None:
        response = _get(_app(PROBLEMS, exc.not_found("Document not found")))

        assert response.status_code == 404
        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert response.headers[ERROR_CODE_HEADER] == "core.not_found"
        assert response.json() == {
            "type": "about:blank",
            "title": "Not Found",
            "status": 404,
            "detail": "Document not found",
            "instance": "/fail",
            "code": "core.not_found",
            "kind": "not_found",
        }

    def test_the_type_names_the_code_under_the_base(self) -> None:
        rendering = ErrorRendering(
            problem_documents=True, problem_type_base="https://errors.example.com/"
        )
        error = exc.conflict("Taken", code="name taken/again")

        assert _get(_app(rendering, error)).json()["type"] == (
            "https://errors.example.com/name%20taken%2Fagain"
        )

    def test_a_server_error_stays_masked(self) -> None:
        error = exc.internal("dsn=postgres://u:secret@db", details={"dsn": "secret"})

        body = _get(_app(PROBLEMS, error)).json()

        assert body["status"] == 500
        assert body["detail"] == "Internal server error"
        assert "context" not in body
        assert "secret" not in str(body)

    def test_an_exposed_context_is_an_extension_member(self) -> None:
        error = exc.validation("Bad", details={"field": "name"})

        assert _get(_app(PROBLEMS, error)).json()["context"] == {"field": "name"}

    def test_a_request_that_fails_parsing_carries_its_errors(self) -> None:
        response = TestClient(_app(PROBLEMS, exc.internal("unused"))).post(
            "/parse", json={"n": "x"}
        )

        assert response.status_code == 422
        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        body = response.json()
        assert body["code"] == "request_validation_error"
        assert [e["loc"] for e in body["context"]["errors"]] == [["body", "n"]]

    def test_an_unhandled_error_is_a_problem_document(self) -> None:
        body = _get(_app(PROBLEMS, RuntimeError("boom"))).json()

        assert body["status"] == 500
        assert body["code"] == "core.internal"
        assert "boom" not in str(body)

    def test_retry_after_still_rides_along(self) -> None:
        error = exc.throttled("Slow down", details={"retry_after": 2.5})

        assert _get(_app(PROBLEMS, error)).headers["Retry-After"] == "3"

    def test_an_unknown_path_is_a_problem_without_a_code(self) -> None:
        response = _get(_app(PROBLEMS, exc.internal("unused")), "/nowhere")

        assert response.status_code == 404
        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert ERROR_CODE_HEADER not in response.headers
        assert response.json() == {
            "type": "about:blank",
            "title": "Not Found",
            "status": 404,
            "detail": "Not Found",
            "instance": "/nowhere",
        }

    def test_the_instance_is_the_path_as_the_client_sent_it(self) -> None:
        app = _app(PROBLEMS, exc.not_found("Gone"))

        assert _get(app, "/files/a%23b%20c").json()["instance"] == "/files/a%23b%20c"
        assert _get(app, "/nowhere%20at%23all").json()["instance"] == "/nowhere%20at%23all"

    def test_without_a_raw_path_the_instance_is_encoded(self) -> None:
        response = build_core_exception_response(
            exc.not_found("Gone"),
            {"type": "http", "path": "/a#b c%", "app": _app(PROBLEMS, exc.not_found("x"))},
        )

        assert json.loads(response.body)["instance"] == "/a%23b%20c%25"

    def test_an_exceptions_own_content_headers_do_not_override_the_problem(self) -> None:
        error = HTTPException(
            404, "Missing", headers={"content-type": "text/plain", "Content-Length": "7"}
        )
        app = FastAPI()
        register_exception_handlers(app, PROBLEMS)

        @app.get("/raw")
        async def raw() -> None:
            raise error

        response = _get(app, "/raw")

        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert response.json()["detail"] == "Missing"

    def test_a_wrong_method_keeps_its_allow_header(self) -> None:
        response = TestClient(_app(PROBLEMS, exc.internal("unused"))).delete("/fail")

        assert response.status_code == 405
        assert response.headers["allow"] == "GET"
        assert response.json()["title"] == "Method Not Allowed"

    def test_without_problem_documents_an_unknown_path_is_untouched(self) -> None:
        response = _get(_app(None, exc.internal("unused")), "/nowhere")

        assert response.headers["content-type"] == "application/json"
        assert response.json() == {"detail": "Not Found"}

    def test_a_middleware_answering_an_error_uses_the_apps_shape(self) -> None:
        app = _app(PROBLEMS, exc.internal("unused"))
        # Added last, so outermost: it answers what the inner middleware raises.
        app.add_middleware(_Raising, error=exc.authentication("Bad token"))
        app.add_middleware(LoggingMiddleware)

        response = _get(app, "/anything")

        assert response.status_code == 401
        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert response.json()["instance"] == "/anything"

    def test_a_security_refusal_uses_the_apps_shape(self) -> None:
        ctx = context_from_deps(Deps.plain({AuthnDepKey: _TokenAuthFactory()}))
        spec = AuthnSpec(name="main", enabled_methods=frozenset({"token"}))
        app = _app(PROBLEMS, exc.internal("unused"))
        app.add_middleware(
            SecurityContextMiddleware,
            ctx_dep=lambda: ctx,
            authn=AuthnRequirement(
                ingress=(HeaderTokenAuthn(authn_spec=spec, header_name="Authorization"),)
            ),
            when_multiple_credentials="first_in_order",
        )

        response = _get(app, "/fail")

        assert response.status_code == 401
        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert response.json()["code"] == "auth_required"

    def test_a_middleware_unhandled_error_uses_the_apps_shape(self) -> None:
        app = _app(PROBLEMS, exc.internal("unused"))
        app.add_middleware(_Raising, error=RuntimeError("boom"))
        app.add_middleware(LoggingMiddleware)

        response = _get(app, "/anything")

        assert response.status_code == 500
        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE


class _Raising:
    def __init__(self, app: Any, *, error: BaseException) -> None:
        self.app = app
        self.error = error

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        raise self.error


# ....................... #


class TestStatusByCode:
    def test_a_code_answers_with_its_own_status(self) -> None:
        rendering = ErrorRendering(status_by_code={"revision_mismatch": 409})
        error = exc.precondition("Stale revision", code="revision_mismatch")

        response = _get(_app(rendering, error))

        assert response.status_code == 409
        assert response.json()["code"] == "revision_mismatch"

    def test_a_problem_document_states_the_mapped_status(self) -> None:
        rendering = ErrorRendering(
            problem_documents=True, status_by_code={"revision_mismatch": 409}
        )
        error = exc.precondition("Stale revision", code="revision_mismatch")

        body = _get(_app(rendering, error)).json()

        assert (body["status"], body["title"]) == (409, "Conflict")

    def test_other_codes_keep_their_kinds_status(self) -> None:
        rendering = ErrorRendering(status_by_code={"revision_mismatch": 409})

        assert _get(_app(rendering, exc.precondition("No", code="other"))).status_code == 400

    def test_a_mapped_server_error_stays_masked(self) -> None:
        rendering = ErrorRendering(status_by_code={"db_down": 503})
        error = exc.infrastructure("dsn=secret", code="db_down")

        response = _get(_app(rendering, error))

        assert response.status_code == 503
        assert response.json()["detail"] == "Internal server error"

    def test_a_collapsed_denial_answers_as_the_not_found_does(self, posture: Any) -> None:
        posture(DenialPosture(mode="non_disclosing", resource_types=frozenset({"notes"})))
        rendering = ErrorRendering(status_by_code={"permission_denied": 451})
        denied = exc.authorization("No", code="permission_denied", resource_type="notes")
        missing = exc.not_found("Gone", resource_type="notes")

        denied_response = _get(_app(rendering, denied))
        missing_response = _get(_app(rendering, missing))

        assert denied_response.status_code == missing_response.status_code == 404
        assert denied_response.content == missing_response.content

    @pytest.mark.parametrize("status", [200, 302, 600, True, "409", 409.0])
    def test_a_status_that_is_not_an_error_is_refused(self, status: Any) -> None:
        with pytest.raises(CoreException) as caught:
            ErrorRendering(status_by_code={"x": status})

        assert caught.value.code == "error_rendering_status"

    def test_a_type_base_without_problem_documents_is_refused(self) -> None:
        with pytest.raises(CoreException) as caught:
            ErrorRendering(problem_type_base="https://errors.example.com/")

        assert caught.value.code == "error_rendering_type_base"

    def test_an_http_status_member_is_an_error_status(self) -> None:
        rendering = ErrorRendering(status_by_code={"x": HTTPStatus.CONFLICT})

        assert rendering.status_by_code["x"] == 409
        assert type(rendering.status_by_code["x"]) is int

    def test_the_stored_statuses_are_the_ones_checked(self) -> None:
        class Shifting(Mapping[str, int]):
            """Reads 409 through ``items()``, 302 through indexing."""

            def __getitem__(self, key: str) -> int:
                return 302

            def __iter__(self) -> Iterator[str]:
                return iter(["x"])

            def __len__(self) -> int:
                return 1

            def items(self) -> Any:
                return [("x", 409)]

        rendering = ErrorRendering(status_by_code=Shifting())

        assert rendering.status_by_code["x"] == 409

    def test_an_unhandled_error_logs_the_status_it_answers_with(self) -> None:
        app = _app(ErrorRendering(status_by_code={"core.internal": 503}), exc.internal("x"))
        app.add_middleware(_Raising, error=RuntimeError("boom"))
        app.add_middleware(LoggingMiddleware)
        logged: list[int] = []
        original = LoggingMiddleware._prepare_log_extra

        def spy(self: Any, request: Any, scope: Any, status: int, ms: int) -> Any:
            logged.append(status)
            return original(self, request, scope, status, ms)

        LoggingMiddleware._prepare_log_extra = spy  # type: ignore[method-assign]
        try:
            response = _get(app, "/anything")
        finally:
            LoggingMiddleware._prepare_log_extra = original  # type: ignore[method-assign]

        assert response.status_code == 503
        assert logged == [503]

    def test_the_mapping_cannot_be_changed_after_construction(self) -> None:
        codes = {"x": 409}
        rendering = ErrorRendering(status_by_code=codes)
        codes["x"] = 200

        assert rendering.status_by_code["x"] == 409
        with pytest.raises(TypeError):
            rendering.status_by_code["x"] = 200  # type: ignore[index]


# ....................... #


def _scope(rendering: ErrorRendering | None) -> Scope:
    app = FastAPI()
    register_exception_handlers(app, rendering)

    return {"type": "http", "app": app, "path": "/x"}


class TestStatusKeyword:
    def test_it_replaces_the_kinds_status(self) -> None:
        error = exc.precondition("Wrong host", code="edge_host_refused")

        response = build_core_exception_response(error, _scope(None), status=421)

        assert response.status_code == 421

    def test_a_problem_document_states_it(self) -> None:
        error = exc.precondition("Wrong host", code="edge_host_refused")

        response = build_core_exception_response(error, _scope(PROBLEMS), status=421)
        body = json.loads(bytes(response.body))

        assert (response.status_code, body["status"], body["title"]) == (
            421,
            421,
            "Misdirected Request",
        )

    def test_the_apps_status_by_code_wins_over_it(self) -> None:
        rendering = ErrorRendering(status_by_code={"edge_host_refused": 400})
        error = exc.precondition("Wrong host", code="edge_host_refused")

        response = build_core_exception_response(error, _scope(rendering), status=421)

        assert response.status_code == 400


# ....................... #


class TestOpenApi:
    def test_problem_documents_are_documented_as_such(self) -> None:
        app = _app(PROBLEMS, exc.internal("unused"))
        apply_openapi_conventions(app)

        schema = app.openapi()
        responses = schema["paths"]["/parse"]["post"]["responses"]

        ref = {"$ref": "#/components/schemas/ForzeProblemDetails"}
        assert responses["422"]["content"] == {PROBLEM_CONTENT_TYPE: {"schema": ref}}
        assert responses["default"]["content"] == {PROBLEM_CONTENT_TYPE: {"schema": ref}}
        components = schema["components"]["schemas"]
        assert "ForzeErrorResponse" not in components
        assert components["ForzeProblemDetails"]["required"] == [
            "type",
            "title",
            "status",
            "detail",
        ]

    def test_a_remapped_validation_status_is_documented_at_that_status(self) -> None:
        app = _app(
            ErrorRendering(status_by_code={"request_validation_error": 400}),
            exc.internal("unused"),
        )
        apply_openapi_conventions(app)

        responses = app.openapi()["paths"]["/parse"]["post"]["responses"]

        assert "422" not in responses
        assert responses["400"]["description"] == "Validation error"

    def test_a_status_the_route_declares_itself_is_left_alone(self) -> None:
        app = FastAPI()
        register_exception_handlers(
            app, ErrorRendering(status_by_code={"request_validation_error": 400})
        )

        @app.post("/parse", responses={400: {"description": "Mine"}})
        async def parse(body: Body) -> int:
            return body.n

        apply_openapi_conventions(app)

        responses = app.openapi()["paths"]["/parse"]["post"]["responses"]

        assert responses["400"]["description"] == "Mine"
        assert "422" not in responses

    def test_registering_a_new_rendering_rebuilds_a_cached_schema(self) -> None:
        app = _app(None, exc.internal("unused"))
        apply_openapi_conventions(app)
        app.openapi()

        register_exception_handlers(app, PROBLEMS)

        assert "ForzeProblemDetails" in app.openapi()["components"]["schemas"]

    def test_the_envelope_stays_documented_by_default(self) -> None:
        app = _app(None, exc.internal("unused"))
        apply_openapi_conventions(app)

        components = app.openapi()["components"]["schemas"]

        assert "ForzeErrorResponse" in components
        assert "ForzeProblemDetails" not in components
