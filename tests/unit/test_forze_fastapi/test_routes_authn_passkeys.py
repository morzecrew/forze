"""The passkey routes: registration and management behind a bound identity, the login anonymous
and, in cookie mode, a cookie token endpoint, and the passkey re-check."""

from __future__ import annotations

import asyncio
from typing import Any

import attrs
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jwt")
pytest.importorskip("argon2")
pytest.importorskip("fido2")

from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from forze.application.contracts.authn import AuthnSpec, MfaPolicy, PasswordCredentials
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze_fastapi.exceptions import ERROR_CODE_HEADER, register_exception_handlers
from forze_fastapi.middlewares import SecurityContextMiddleware, check_authn_cookie_paths
from forze_fastapi.routes import attach_authn_routes
from forze_fastapi.security import (
    AuthnCookieCarrier,
    AuthnRequirement,
    CookieTokenAuthn,
    HeaderTokenAuthn,
)
from forze_identity.authn import WebAuthnRelyingParty
from forze_identity.authn.testing import SoftwareAuthenticator
from forze_kits.aggregates.authn import build_authn_registry
from tests.support.authn_stacks import (
    AUTHN_ROUTE,
    WEBAUTHN_CONFIG,
    identity_authn_context,
    stack_principal,
)

pytestmark = pytest.mark.unit

# ----------------------- #

_METHODS = frozenset({"password", "token", "webauthn"})
SPEC = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=_METHODS,
    mfa=MfaPolicy(reauthentication=True, factors=frozenset({"webauthn"})),
)
REQUIRED = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=_METHODS,
    mfa=MfaPolicy(mode="required", factors=frozenset({"webauthn"})),
)
_ORIGIN = next(iter(WEBAUTHN_CONFIG.origins))
_LOCAL = "http://localhost:8400"
_TWO = attrs.evolve(
    WEBAUTHN_CONFIG,
    extra_relying_parties=(WebAuthnRelyingParty(rp_id="localhost", origins={_LOCAL}),),
)
_SAME_ORIGIN = {"origin": "http://testserver"}
_ANONYMOUS = {
    "/auth/login",
    "/auth/refresh",
    "/auth/logout",
    "/auth/mfa/challenge",
    "/auth/mfa/verify",
    "/auth/webauthn/login/options",
    "/auth/webauthn/login",
}
_PASSKEY_PATHS = {
    "/auth/webauthn/register/options": {"post"},
    "/auth/webauthn/register": {"post"},
    "/auth/webauthn/login/options": {"post"},
    "/auth/webauthn/login": {"post"},
    "/auth/webauthn/credentials": {"get"},
    "/auth/webauthn/credentials/{id}": {"patch", "delete"},
    "/auth/reauthenticate/options": {"post"},
}


def _app(
    ctx: ExecutionContext,
    spec: AuthnSpec = SPEC,
    cookies: AuthnCookieCarrier | None = None,
    *,
    anonymous: frozenset[str] = frozenset(_ANONYMOUS),
) -> FastAPI:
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
        anonymous_paths=anonymous,
    )

    return app


def _context(**module: Any) -> ExecutionContext:
    ctx = identity_authn_context(
        second_factors=True,
        passkeys=True,
        mfa={AUTHN_ROUTE},
        reauthentication={AUTHN_ROUTE},
        **module,
    )

    async def account() -> None:
        principal = await stack_principal(ctx)
        await ctx.authn.password_account_provisioning(SPEC).register_with_password(
            principal, PasswordCredentials(login="alice", password="pw-1")
        )

    asyncio.run(account())

    return ctx


def _carrier() -> AuthnCookieCarrier:
    # secure=False: the TestClient speaks plain http and would drop Secure cookies.
    return AuthnCookieCarrier(secure=False, refresh_path="/auth")


def _bearer(client: TestClient) -> dict[str, str]:
    tokens = client.post("/auth/login", json={"login": "alice", "password": "pw-1"}).json()

    return {"Authorization": f"Bearer {tokens['access_token']}"}


def _register(client: TestClient, headers: dict[str, str], device: SoftwareAuthenticator) -> Any:
    ceremony = client.post(
        "/auth/webauthn/register/options", json={}, headers={**headers, "Origin": device.origin}
    ).json()

    return client.post(
        "/auth/webauthn/register",
        json={"ceremony_id": ceremony["ceremony_id"], "credential": device.create(ceremony["options"])},
        headers=headers,
    )


def _login(client: TestClient, device: SoftwareAuthenticator, **kwargs: Any) -> Any:
    ceremony = client.post("/auth/webauthn/login/options", json={}, **kwargs).json()

    return client.post(
        "/auth/webauthn/login",
        json={"ceremony_id": ceremony["ceremony_id"], "credential": device.get(ceremony["options"])},
        **kwargs,
    )


# ....................... #


def test_the_passkey_routes_and_their_verbs() -> None:
    paths = _app(_context()).openapi()["paths"]

    for path, methods in _PASSKEY_PATHS.items():
        assert set(paths[path]) == methods, path

    assert not {path for path in paths if path.startswith("/auth/admin/")}


def test_a_bearer_registers_manages_and_logs_in_with_a_passkey() -> None:
    client = TestClient(_app(_context()))
    headers = _bearer(client)
    device = SoftwareAuthenticator(origin=_ORIGIN)

    registered = _register(client, headers, device)

    assert registered.status_code == 201
    credential_id = registered.json()["credential_id"]

    renamed = client.patch(
        f"/auth/webauthn/credentials/{credential_id}", json={"label": "Phone"}, headers=headers
    )
    listed = client.get("/auth/webauthn/credentials", headers=headers).json()
    login = _login(client, device)

    assert renamed.status_code == 204
    assert [(c["credential_id"], c["label"], c["alg"]) for c in listed["credentials"]] == [
        (credential_id, "Phone", -7)
    ]
    assert registered.json()["alg"] == -7
    assert login.status_code == 200 and login.json()["access_token"]

    revoked = client.delete(f"/auth/webauthn/credentials/{credential_id}", headers=headers)
    refused = _login(client, device)

    assert revoked.status_code == 204
    assert (refused.status_code, refused.headers[ERROR_CODE_HEADER]) == (401, "invalid_credentials")


def test_a_rename_needs_the_label_and_null_clears_it() -> None:
    client = TestClient(_app(_context()))
    headers = _bearer(client)
    registered = _register(client, headers, SoftwareAuthenticator(origin=_ORIGIN))
    credential_id = registered.json()["credential_id"]
    path = f"/auth/webauthn/credentials/{credential_id}"
    client.patch(path, json={"label": "Phone"}, headers=headers)


    def labels() -> list[Any]:
        listed = client.get("/auth/webauthn/credentials", headers=headers).json()

        return [c.get("label") for c in listed["credentials"]]

    omitted = client.patch(path, json={}, headers=headers)
    kept = labels()
    cleared = client.patch(path, json={"label": None}, headers=headers)

    assert (omitted.status_code, kept) == (422, ["Phone"])
    assert (cleared.status_code, labels()) == (204, [None])


def test_management_needs_a_bound_identity() -> None:
    client = TestClient(_app(_context()))

    for method, path, body in (
        ("post", "/auth/webauthn/register/options", {}),
        ("post", "/auth/webauthn/register", {"ceremony_id": "c", "credential": {}}),
        ("get", "/auth/webauthn/credentials", None),
        ("patch", "/auth/webauthn/credentials/AAAA", {"label": "x"}),
        ("delete", "/auth/webauthn/credentials/AAAA", None),
        ("post", "/auth/reauthenticate/options", None),
    ):
        response = client.request(method, path, json=body)

        assert response.status_code == 401, path


def test_a_passkey_recheck_rotates_the_session_over_http() -> None:
    client = TestClient(_app(_context()))
    headers = _bearer(client)
    device = SoftwareAuthenticator(origin=_ORIGIN)
    _register(client, headers, device)

    ceremony = client.post("/auth/reauthenticate/options", headers=headers).json()
    rotated = client.post(
        "/auth/reauthenticate",
        json={"ceremony_id": ceremony["ceremony_id"], "credential": device.get(ceremony["options"])},
        headers=headers,
    )

    assert rotated.status_code == 200
    fresh = {"Authorization": f"Bearer {rotated.json()['access_token']}"}

    # The old session is retired; the new pair carries on.
    assert client.get("/auth/webauthn/credentials", headers=headers).status_code == 401
    assert client.get("/auth/webauthn/credentials", headers=fresh).status_code == 200


def test_cookie_mode_sets_the_cookies_at_a_passkey_login() -> None:
    ctx = _context()
    client = TestClient(_app(ctx, cookies=_carrier()))
    check_authn_cookie_paths(client.app)
    device = SoftwareAuthenticator(origin=_ORIGIN)
    _register(TestClient(_app(ctx)), _bearer(TestClient(_app(ctx))), device)

    login = _login(client, device, headers=_SAME_ORIGIN)

    assert login.status_code == 200
    assert "access_token" not in login.json()
    assert client.cookies.get("forze_access") and client.cookies.get("forze_refresh")


@pytest.mark.parametrize("missing", ["/auth/webauthn/login/options", "/auth/webauthn/login"])
def test_cookie_mode_needs_both_login_routes_in_anonymous_paths(missing: str) -> None:
    app = _app(_context(), cookies=_carrier(), anonymous=frozenset(_ANONYMOUS - {missing}))

    with pytest.raises(CoreException) as caught:
        check_authn_cookie_paths(app)

    assert missing in caught.value.summary


def test_the_mfa_challenge_answers_a_ceremony_without_totp_fields() -> None:
    ctx = _context()
    device = SoftwareAuthenticator(origin=_ORIGIN)
    plain = TestClient(_app(ctx))
    _register(plain, _bearer(plain), device)
    client = TestClient(_app(ctx, REQUIRED))

    # The password login holds a passkey, so the ticket asks for it.
    pending = client.post("/auth/login", json={"login": "alice", "password": "pw-1"}).json()
    started = client.post(
        "/auth/mfa/challenge", json={"ticket": pending["ticket"], "factor": "webauthn"}
    )

    assert pending["factors"] == ["webauthn"]
    assert started.status_code == 200
    assert set(started.json()) == {"ceremony_id", "options"}

    verified = client.post(
        "/auth/mfa/verify",
        json={
            "ticket": pending["ticket"],
            "ceremony_id": started.json()["ceremony_id"],
            "credential": device.get(started.json()["options"]),
        },
    )

    assert verified.status_code == 200 and verified.json()["access_token"]


# ....................... #


def _rp_id(response: Any) -> str:
    assert response.status_code == 200, response.text
    options = response.json()["options"]

    return options["rp"]["id"] if "rp" in options else options["rpId"]


def test_the_ceremony_starts_take_the_origin_header_when_the_body_has_none() -> None:
    ctx = _context(webauthn_config=_TWO)
    client = TestClient(_app(ctx))
    headers = _bearer(client)
    local = {**headers, "Origin": _LOCAL}
    laptop = SoftwareAuthenticator(origin=_LOCAL)

    registration = client.post("/auth/webauthn/register/options", json={}, headers=local)
    assert _rp_id(registration) == "localhost"
    assert _register(client, headers, laptop).status_code == 201

    listed = client.get("/auth/webauthn/credentials", headers=headers).json()
    login = client.post("/auth/webauthn/login/options", json={}, headers={"Origin": _LOCAL})
    # No body at all, as before, or an empty one.
    recheck = client.post("/auth/reauthenticate/options", headers=local)
    empty = client.post("/auth/reauthenticate/options", json={}, headers=local)

    assert [c["rp_id"] for c in listed["credentials"]] == ["localhost"]
    assert (_rp_id(login), _rp_id(recheck), _rp_id(empty)) == ("localhost",) * 3

    required = TestClient(_app(ctx, REQUIRED))
    pending = required.post("/auth/login", json={"login": "alice", "password": "pw-1"}).json()
    started = required.post(
        "/auth/mfa/challenge",
        json={"ticket": pending["ticket"], "factor": "webauthn"},
        headers={"Origin": _LOCAL},
    )

    assert _rp_id(started) == "localhost"


def test_an_origin_in_the_body_wins_over_the_header() -> None:
    ctx = _context(webauthn_config=_TWO)
    client = TestClient(_app(ctx))
    headers = _bearer(client)
    _register(client, headers, SoftwareAuthenticator(origin=_LOCAL))
    public = {**headers, "Origin": _ORIGIN}

    for path, body in (
        ("/auth/webauthn/register/options", {"origin": _LOCAL}),
        ("/auth/webauthn/login/options", {"origin": _LOCAL}),
        ("/auth/reauthenticate/options", {"origin": _LOCAL}),
    ):
        assert _rp_id(client.post(path, json=body, headers=public)) == "localhost", path


@pytest.mark.parametrize("origin", [None, "null"])
def test_a_null_or_missing_origin_counts_as_none(origin: str | None) -> None:
    headers = {} if origin is None else {"Origin": origin}
    several = TestClient(_app(_context(webauthn_config=_TWO)))
    one = TestClient(_app(_context()))

    refused = several.post("/auth/webauthn/login/options", json={}, headers=headers)

    assert (refused.status_code, refused.headers[ERROR_CODE_HEADER]) == (
        422,
        "webauthn_origin_required",
    )
    # With one relying party the origin is not read.
    assert _rp_id(one.post("/auth/webauthn/login/options", json={}, headers=headers)) == (
        "example.com"
    )


def test_cookie_mode_login_options_take_the_origin_header() -> None:
    client = TestClient(_app(_context(webauthn_config=_TWO), cookies=_carrier()))

    options = client.post("/auth/webauthn/login/options", json={}, headers={"Origin": _LOCAL})

    assert _rp_id(options) == "localhost"
