"""The TOTP and recovery-code routes, behind the security middleware, on the identity plane."""

from __future__ import annotations

import asyncio
import base64
from typing import Any
from uuid import uuid4

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jwt")
pytest.importorskip("argon2")

from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from forze.application.contracts.authn import AuthnSpec, MfaPolicy, PasswordCredentials
from forze.application.contracts.execution import BeforeStep
from forze.application.execution import ExecutionContext
from forze.application.hooks.authn import AuthnRequired
from forze.base.primitives import utcnow
from forze_fastapi.exceptions import register_exception_handlers
from forze_fastapi.middlewares import InvocationMetadataMiddleware, SecurityContextMiddleware
from forze_fastapi.routes import attach_authn_routes
from forze_fastapi.security import AuthnRequirement, HeaderTokenAuthn
from forze_identity.authn.services.totp import hotp, totp_step
from forze_kits.aggregates.authn import build_authn_registry
from tests.support.authn_stacks import identity_authn_context, stack_principal
from tests.support.second_factor_conformance import wrong_code

pytestmark = pytest.mark.unit

# ----------------------- #

SPEC = AuthnSpec(
    name="main",
    enabled_methods=frozenset({"password", "token"}),
    mfa=MfaPolicy(factors=frozenset({"totp", "recovery_code"})),
)

_PATHS = {
    "/auth/totp/enrolment": {"post"},
    "/auth/totp/enrolment/confirm": {"post"},
    "/auth/totp": {"delete"},
    "/auth/admin/principals/{id}/totp": {"delete"},
    "/auth/recovery-codes": {"post", "get"},
}


async def _allow(args: Any) -> None:
    _ = args


def _app(ctx: ExecutionContext) -> FastAPI:
    guards = (AuthnRequired().to_step(), BeforeStep(id="app.admin", factory=lambda c: _allow))
    router = APIRouter(prefix="/auth")
    attach_authn_routes(
        router,
        registry=build_authn_registry(SPEC, admin_guards=guards, trust_admin_guards=True).freeze(),
        ns=SPEC.default_namespace,
        ctx_dep=lambda: ctx,
    )
    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)
    app.add_middleware(
        SecurityContextMiddleware,  # type: ignore[arg-type]
        ctx_dep=lambda: ctx,
        authn=AuthnRequirement(
            ingress=(HeaderTokenAuthn(authn_spec=SPEC, header_name="Authorization"),),
        ),
        when_multiple_credentials="first_in_order",
        anonymous_paths={"/auth/login"},
    )
    app.add_middleware(InvocationMetadataMiddleware, ctx_dep=lambda: ctx)  # type: ignore[arg-type]

    return app


def _client() -> tuple[TestClient, dict[str, str]]:
    ctx = identity_authn_context(second_factors=True)

    async def register() -> None:
        principal = await stack_principal(ctx)
        await ctx.authn.password_account_provisioning(SPEC).register_with_password(
            principal, PasswordCredentials(login="alice", password="pw-1")
        )

    asyncio.run(register())
    client = TestClient(_app(ctx))
    login = client.post("/auth/login", json={"login": "alice", "password": "pw-1"})
    assert login.status_code == 200

    return client, {"Authorization": f"Bearer {login.json()['access_token']}"}


def _code(secret: str) -> str:
    key = base64.b32decode(secret + "=" * (-len(secret) % 8))

    return hotp(key, totp_step(utcnow()), digits=6, algorithm="SHA1")


# ....................... #


def test_the_routes_and_their_verbs() -> None:
    client, _ = _client()
    paths = client.app.openapi()["paths"]  # type: ignore[attr-defined]

    for path, methods in _PATHS.items():
        assert set(paths[path]) == methods, path


def test_enrol_confirm_count_generate_and_disable() -> None:
    client, auth = _client()

    started = client.post("/auth/totp/enrolment", headers=auth)
    assert started.status_code == 200
    body = started.json()
    assert body["uri"].startswith("otpauth://totp/Forze:alice?")

    confirmed = client.post(
        "/auth/totp/enrolment/confirm",
        json={"enrolment_id": body["enrolment_id"], "code": _code(body["secret"])},
        headers=auth,
    )
    assert confirmed.status_code == 204

    again = client.post("/auth/totp/enrolment", headers=auth)
    assert again.status_code == 409
    assert again.json()["code"] == "totp_already_enrolled"

    assert client.get("/auth/recovery-codes", headers=auth).json() == {"remaining": 0}

    generated = client.post("/auth/recovery-codes", headers=auth)
    assert generated.status_code == 201
    assert len(generated.json()["codes"]) == 10
    assert client.get("/auth/recovery-codes", headers=auth).json() == {"remaining": 10}

    assert client.delete("/auth/totp", headers=auth).status_code == 204
    assert client.post("/auth/totp/enrolment", headers=auth).status_code == 200


def test_a_wrong_code_and_an_anonymous_call_are_refused() -> None:
    client, auth = _client()
    body = client.post("/auth/totp/enrolment", headers=auth).json()
    wrong = wrong_code(body["secret"], utcnow())

    refused = client.post(
        "/auth/totp/enrolment/confirm",
        json={"enrolment_id": body["enrolment_id"], "code": wrong},
        headers=auth,
    )

    assert refused.status_code == 401
    assert refused.json()["code"] == "invalid_credentials"
    assert client.delete("/auth/totp").status_code == 401


def test_the_admin_reset_route() -> None:
    client, auth = _client()

    assert client.delete(f"/auth/admin/principals/{uuid4()}/totp", headers=auth).status_code == 204
