"""``POST /reauthenticate``: the route exists only when the spec asks for it, answers a fresh
token pair for the caller's own session, and in cookie mode rotates both cookies behind the
access cookie's CSRF gate."""

from __future__ import annotations

import secrets
from uuid import uuid4

import pytest

pytest.importorskip("fastapi")

from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from forze.application.contracts.authn import AuthnSpec, MfaPolicy
from forze.application.integrations.authn import LockoutConfig
from forze_fastapi.exceptions import ERROR_CODE_HEADER, register_exception_handlers
from forze_fastapi.middlewares import SecurityContextMiddleware
from forze_fastapi.routes import attach_authn_routes
from forze_fastapi.security import (
    AuthnCookieCarrier,
    AuthnRequirement,
    CookieTokenAuthn,
    HeaderTokenAuthn,
)
from forze_kits.aggregates.authn import build_authn_registry
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.identity import seed_password_account
from tests.support.execution_context import context_from_modules

pytestmark = pytest.mark.unit

# ----------------------- #

_SPEC = AuthnSpec(
    name="main",
    enabled_methods=frozenset({"password", "token"}),
    mfa=MfaPolicy(reauthentication=True),
)
_RIGHT = secrets.token_urlsafe(12)
_SAME_ORIGIN = {"origin": "http://testserver"}
_CROSS_SITE = {"origin": "https://evil.example"}


def _app(spec: AuthnSpec = _SPEC, cookies: AuthnCookieCarrier | None = None) -> TestClient:
    state = MockState()
    seed_password_account(state, login="alice", password=_RIGHT, principal_id=uuid4())
    ctx = context_from_modules(MockDepsModule(state=state, lockout=LockoutConfig()))

    router = APIRouter(prefix="/auth")
    attach_authn_routes(
        router,
        registry=build_authn_registry(spec).freeze(),
        ns=spec.default_namespace,
        ctx_dep=lambda: ctx,
        cookies=cookies,
    )

    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)
    app.add_middleware(
        SecurityContextMiddleware,  # type: ignore[arg-type]
        ctx_dep=lambda: ctx,
        authn=AuthnRequirement(
            ingress=(
                CookieTokenAuthn(authn_spec=spec, cookie_name="forze_access"),
                HeaderTokenAuthn(authn_spec=spec, header_name="Authorization"),
            ),
        ),
        when_multiple_credentials="first_in_order",
        anonymous_paths={"/auth/login", "/auth/refresh", "/auth/logout"},
    )

    return TestClient(app)


def _login(client: TestClient) -> dict[str, object]:
    response = client.post(
        "/auth/login", json={"login": "alice", "password": _RIGHT}, headers=_SAME_ORIGIN
    )
    assert response.status_code == 200

    return response.json()


# ....................... #


def test_the_route_exists_only_when_the_spec_asks_for_it() -> None:
    plain = AuthnSpec(name="main", enabled_methods=frozenset({"password", "token"}))

    assert "/auth/reauthenticate" in _app().app.openapi()["paths"]  # type: ignore[attr-defined]
    assert "/auth/reauthenticate" not in _app(plain).app.openapi()["paths"]  # type: ignore[attr-defined]


def test_bearer_reauthenticate_answers_a_new_pair_and_retires_the_old_token() -> None:
    client = _app()
    old = _login(client)["access_token"]
    bearer = {"Authorization": f"Bearer {old}"}

    response = client.post("/auth/reauthenticate", json={"password": _RIGHT}, headers=bearer)

    assert response.status_code == 200
    body = response.json()
    assert body["access_token"] and body["access_token"] != old
    assert body["refresh_token"]

    again = client.post("/auth/reauthenticate", json={"password": _RIGHT}, headers=bearer)
    assert again.status_code == 401


def test_a_wrong_password_is_invalid_credentials() -> None:
    client = _app()
    bearer = {"Authorization": f"Bearer {_login(client)['access_token']}"}

    response = client.post(
        "/auth/reauthenticate", json={"password": _RIGHT + "-not"}, headers=bearer
    )

    assert response.status_code == 401
    assert response.headers[ERROR_CODE_HEADER] == "invalid_credentials"


def _carrier() -> AuthnCookieCarrier:
    # secure=False: the TestClient speaks plain http and would drop Secure cookies.
    return AuthnCookieCarrier(secure=False, refresh_path="/auth")


def test_cookie_reauthenticate_rotates_both_cookies_and_strips_the_body() -> None:
    client = _app(cookies=_carrier())
    _login(client)
    before = client.cookies.get("forze_access"), client.cookies.get("forze_refresh")

    response = client.post("/auth/reauthenticate", json={"password": _RIGHT}, headers=_SAME_ORIGIN)

    assert response.status_code == 200
    assert "access_token" not in response.json()
    after = client.cookies.get("forze_access"), client.cookies.get("forze_refresh")
    assert None not in after
    assert after[0] != before[0] and after[1] != before[1]


@pytest.mark.parametrize("headers", [_CROSS_SITE, {}], ids=["cross-site", "no-origin"])
def test_cookie_reauthenticate_without_origin_proof_is_refused(headers: dict[str, str]) -> None:
    client = _app(cookies=_carrier())
    _login(client)
    before = client.cookies.get("forze_access"), client.cookies.get("forze_refresh")

    refused = client.post("/auth/reauthenticate", json={"password": _RIGHT}, headers=headers)

    assert refused.status_code == 403
    assert refused.headers[ERROR_CODE_HEADER] == "csrf_rejected"
    assert not refused.headers.get_list("set-cookie")
    assert (client.cookies.get("forze_access"), client.cookies.get("forze_refresh")) == before
