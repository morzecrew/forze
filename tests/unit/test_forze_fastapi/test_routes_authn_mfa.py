"""``POST /mfa/challenge`` and ``POST /mfa/verify``: registered only with a multi-factor policy,
anonymous, and no token or cookie leaves the server before the second factor passes."""

from __future__ import annotations

import asyncio
import base64
from datetime import timedelta
from typing import Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jwt")
pytest.importorskip("argon2")

from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from forze.application.contracts.authn import (
    AuthnIdentity,
    AuthnSpec,
    MfaPolicy,
    PasswordCredentials,
    TotpLifecycleDepKey,
)
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_fastapi.exceptions import ERROR_CODE_HEADER, register_exception_handlers
from forze_fastapi.middlewares import SecurityContextMiddleware, check_authn_cookie_paths
from forze_fastapi.routes import attach_authn_routes
from forze_fastapi.security import (
    AuthnCookieCarrier,
    AuthnRequirement,
    CookieTokenAuthn,
    HeaderTokenAuthn,
)
from forze_identity.authn.services.totp import hotp, totp_step
from forze_kits.aggregates.authn import build_authn_registry
from tests.support.authn_stacks import AUTHN_ROUTE, identity_authn_context, stack_principal
from tests.support.second_factor_conformance import wrong_code

pytestmark = pytest.mark.unit

# ----------------------- #

_METHODS = frozenset({"password", "token"})
OFF = AuthnSpec(name=AUTHN_ROUTE, enabled_methods=_METHODS)
OPTIONAL = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=_METHODS,
    mfa=MfaPolicy(mode="optional", factors=frozenset({"totp", "recovery_code"})),
)
REQUIRED = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=_METHODS,
    mfa=MfaPolicy(mode="required", factors=frozenset({"totp"})),
)
_SAME_ORIGIN = {"origin": "http://testserver"}
_ANONYMOUS = {"/auth/login", "/auth/refresh", "/auth/logout", "/auth/mfa/challenge", "/auth/mfa/verify"}
_TOKEN_FIELDS = {
    "access_token",
    "refresh_token",
    "access_token_type",
    "access_expires_in",
    "refresh_expires_in",
}
_MFA_FIELDS = {"mfa_required", "ticket", "factors", "enrolment_required"}


def _app(
    ctx: ExecutionContext,
    spec: AuthnSpec,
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


def _client(
    spec: AuthnSpec = OPTIONAL, *, totp: bool = True, cookies: AuthnCookieCarrier | None = None
) -> tuple[TestClient, str | None]:
    """A client of an app whose principal ``alice`` holds TOTP when *totp*; and its secret."""

    ctx = identity_authn_context(second_factors=True, mfa={AUTHN_ROUTE})

    async def register() -> str | None:
        principal = await stack_principal(ctx)
        await ctx.authn.password_account_provisioning(spec).register_with_password(
            principal, PasswordCredentials(login="alice", password="pw-1")
        )

        if not totp:
            return None

        adapter = ctx.deps.resolve_configurable(ctx, TotpLifecycleDepKey, spec, route=AUTHN_ROUTE)
        identity = AuthnIdentity(principal_id=principal)
        enrolment = await adapter.begin_enrolment(identity)
        await adapter.confirm_enrolment(identity, enrolment.enrolment_id, _code(enrolment.secret, -1))

        return enrolment.secret

    secret = asyncio.run(register())

    return TestClient(_app(ctx, spec, cookies)), secret


def _code(secret: str, step: int = 0) -> str:
    key = base64.b32decode(secret + "=" * (-len(secret) % 8))

    return hotp(key, totp_step(utcnow()) + step, digits=6, algorithm="SHA1")


def _carrier() -> AuthnCookieCarrier:
    # secure=False: the TestClient speaks plain http and would drop Secure cookies.
    return AuthnCookieCarrier(secure=False, refresh_path="/auth")


def _schema_name(openapi: dict[str, Any], path: str) -> str:
    response = openapi["paths"][path]["post"]["responses"]["200"]
    ref: str = response["content"]["application/json"]["schema"]["$ref"]

    return ref.rsplit("/", 1)[1]


def _schema(openapi: dict[str, Any], path: str) -> dict[str, Any]:
    return openapi["components"]["schemas"][_schema_name(openapi, path)]


# ....................... #


def test_the_routes_exist_only_with_a_multi_factor_policy() -> None:
    on = _client(totp=False)[0].app.openapi()["paths"]  # type: ignore[attr-defined]
    off = _client(OFF, totp=False)[0].app.openapi()["paths"]  # type: ignore[attr-defined]

    assert {"/auth/mfa/challenge", "/auth/mfa/verify"} <= set(on)
    assert not {"/auth/mfa/challenge", "/auth/mfa/verify"} & set(off)


def test_off_keeps_the_token_schema_and_the_policy_fields_change_nothing() -> None:
    off = _client(OFF, totp=False)[0].app.openapi()  # type: ignore[attr-defined]
    tuned = AuthnSpec(
        name=AUTHN_ROUTE,
        enabled_methods=_METHODS,
        mfa=MfaPolicy(
            mode="off",
            ticket_ttl=timedelta(minutes=1),
            ticket_attempts=7,
            passkey_uv_satisfies_mfa=False,
        ),
    )

    assert set(_schema(off, "/auth/login")["properties"]) == _TOKEN_FIELDS
    assert _schema_name(off, "/auth/login") == "AuthnTokenResponseDTO"
    assert _client(tuned, totp=False)[0].app.openapi() == off  # type: ignore[attr-defined]


def test_on_only_the_login_and_verify_declare_the_pending_shape() -> None:
    on = _client(totp=False)[0].app.openapi()  # type: ignore[attr-defined]

    assert set(_schema(on, "/auth/login")["properties"]) == _TOKEN_FIELDS | _MFA_FIELDS
    assert set(_schema(on, "/auth/mfa/verify")["properties"]) == _TOKEN_FIELDS | _MFA_FIELDS
    assert set(_schema(on, "/auth/refresh")["properties"]) == _TOKEN_FIELDS


def test_a_bearer_login_answers_a_ticket_then_verify_answers_tokens() -> None:
    client, secret = _client()
    assert secret is not None

    login = client.post("/auth/login", json={"login": "alice", "password": "pw-1"})

    assert login.status_code == 200
    assert login.json() == {
        "mfa_required": True,
        "ticket": login.json()["ticket"],
        "factors": ["totp"],
        "enrolment_required": False,
        "access_token_type": "Bearer",
    }
    assert not login.headers.get_list("set-cookie")

    verified = client.post(
        "/auth/mfa/verify", json={"ticket": login.json()["ticket"], "totp_code": _code(secret)}
    )

    assert verified.status_code == 200
    body = verified.json()
    assert body["access_token"] and body["refresh_token"]
    assert not _MFA_FIELDS & set(body)


def test_refusals_carry_their_codes() -> None:
    client, secret = _client()
    assert secret is not None
    ticket = client.post("/auth/login", json={"login": "alice", "password": "pw-1"}).json()["ticket"]

    wrong = client.post("/auth/mfa/verify", json={"ticket": ticket, "totp_code": wrong_code(secret, utcnow())})
    unoffered = client.post("/auth/mfa/challenge", json={"ticket": ticket, "factor": "totp"})
    unknown = client.post("/auth/mfa/verify", json={"ticket": "nope", "totp_code": "000000"})
    both = client.post(
        "/auth/mfa/verify", json={"ticket": ticket, "totp_code": "1", "recovery_code": "2"}
    )
    blank = client.post("/auth/mfa/verify", json={"ticket": ticket, "totp_code": "  "})
    not_enrollable = client.post(
        "/auth/mfa/challenge", json={"ticket": ticket, "factor": "recovery_code"}
    )

    assert (wrong.status_code, wrong.headers[ERROR_CODE_HEADER]) == (401, "invalid_credentials")
    assert (unoffered.status_code, unoffered.headers[ERROR_CODE_HEADER]) == (
        400,
        "factor_unavailable",
    )
    assert (unknown.status_code, unknown.headers[ERROR_CODE_HEADER]) == (401, "mfa_ticket_invalid")
    assert both.status_code == 422
    assert blank.status_code == 422
    assert not_enrollable.status_code == 422


def test_cookie_mode_sets_no_cookie_before_the_second_factor() -> None:
    client, secret = _client(cookies=_carrier())
    assert secret is not None
    check_authn_cookie_paths(client.app)

    login = client.post(
        "/auth/login", json={"login": "alice", "password": "pw-1"}, headers=_SAME_ORIGIN
    )

    assert login.status_code == 200
    assert login.json()["mfa_required"] is True
    assert not login.headers.get_list("set-cookie")
    assert client.cookies.get("forze_access") is None

    verified = client.post(
        "/auth/mfa/verify",
        json={"ticket": login.json()["ticket"], "totp_code": _code(secret)},
        headers=_SAME_ORIGIN,
    )

    assert verified.status_code == 200
    assert "access_token" not in verified.json()
    assert client.cookies.get("forze_access") and client.cookies.get("forze_refresh")


@pytest.mark.parametrize("missing", ["/auth/mfa/challenge", "/auth/mfa/verify"])
def test_cookie_mode_needs_both_mfa_routes_in_anonymous_paths(missing: str) -> None:
    # A stale access cookie would 401 either before it runs, and the login could not finish.
    ctx = identity_authn_context(second_factors=True, mfa={AUTHN_ROUTE})
    app = _app(ctx, OPTIONAL, _carrier(), anonymous=frozenset(_ANONYMOUS - {missing}))

    with pytest.raises(CoreException) as caught:
        check_authn_cookie_paths(app)

    assert missing in caught.value.summary


def test_cookie_verify_without_origin_proof_is_refused() -> None:
    client, secret = _client(cookies=_carrier())
    assert secret is not None
    ticket = client.post(
        "/auth/login", json={"login": "alice", "password": "pw-1"}, headers=_SAME_ORIGIN
    ).json()["ticket"]

    refused = client.post("/auth/mfa/verify", json={"ticket": ticket, "totp_code": _code(secret)})

    assert refused.status_code == 403
    assert refused.headers[ERROR_CODE_HEADER] == "csrf_rejected"
    assert not refused.headers.get_list("set-cookie")


def test_required_enrols_at_login_over_http() -> None:
    client, _ = _client(REQUIRED, totp=False)
    login = client.post("/auth/login", json={"login": "alice", "password": "pw-1"}).json()

    assert login["enrolment_required"] is True and login["factors"] == ["totp"]

    started = client.post("/auth/mfa/challenge", json={"ticket": login["ticket"], "factor": "totp"})

    assert started.status_code == 200
    enrolment = started.json()

    verified = client.post(
        "/auth/mfa/verify",
        json={
            "ticket": login["ticket"],
            "totp_code": _code(enrolment["secret"]),
            "enrolment_id": enrolment["enrolment_id"],
        },
    )

    assert verified.status_code == 200
    assert verified.json()["access_token"]
