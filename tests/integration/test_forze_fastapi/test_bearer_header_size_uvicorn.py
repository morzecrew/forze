"""Under real uvicorn, a bearer token as large as ``AccessTokenConfig.max_token_bytes`` admits,
whichever HTTP implementation serves it.

# covers: forze_identity.authn.services.access_token (max_token_bytes default)

The default leaves room for an ML-DSA-87 token, about 6,630 bytes. A server whose header limit
were lower would answer 400 or 431 before forze read the token, so the default would promise a
size no request could carry. The last test sends a signed ML-DSA-87 token, which the app verifies.
"""

from __future__ import annotations

from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, Request

from forze.base.crypto.mldsa import MlDsaSigningKey
from forze_fastapi.middlewares import EdgeGuardMiddleware, LoggingMiddleware
from forze_identity.authn.services import AccessTokenConfig, AccessTokenService, MlDsaSigner
from tests.support.uvicorn_serving import serving

# ----------------------- #

_ML_DSA_87_TOKEN_BYTES = 6630
"""A measured ML-DSA-87 access token with forze's full claim set."""


def _app(service: AccessTokenService | None = None) -> FastAPI:
    app = FastAPI()

    @app.get("/me")
    async def me(request: Request) -> dict[str, int]:
        return {"length": len(request.headers["authorization"])}

    @app.get("/sub")
    async def sub(request: Request) -> dict[str, str]:
        assert service is not None
        claims = await service.verify_token(
            request.headers["authorization"].removeprefix("Bearer ")
        )
        return {"sub": claims["sub"]}

    app.add_middleware(LoggingMiddleware)  # type: ignore[arg-type]
    app.add_middleware(
        EdgeGuardMiddleware,  # type: ignore[arg-type]
        origins={"http://app.example"},
        max_body=64 * 1024,
    )

    return app


# ....................... #


@pytest.mark.parametrize("http", ["h11", "httptools"])
@pytest.mark.parametrize(
    "size",
    [_ML_DSA_87_TOKEN_BYTES, AccessTokenConfig().max_token_bytes],
    ids=["ml-dsa-87", "max-token-bytes"],
)
def test_a_bearer_token_of_the_default_cap_reaches_the_app(http: str, size: int) -> None:
    assert AccessTokenConfig().max_token_bytes == 8192
    authorization = "Bearer " + "a" * size

    with serving(_app(), http=http) as port:
        response = httpx.get(
            f"http://127.0.0.1:{port}/me",
            headers={"Authorization": authorization, "Host": "app.example"},
            timeout=10.0,
        )

    assert response.status_code == 200
    assert response.json() == {"length": len(authorization)}


@pytest.mark.parametrize("http", ["h11", "httptools"])
async def test_a_signed_ml_dsa_87_token_reaches_the_app_and_verifies(http: str) -> None:
    signer = MlDsaSigner(signing_key=MlDsaSigningKey.generate("ml-dsa-87"), kid="m87")
    service = AccessTokenService(signer=signer)
    principal = uuid4()
    token = await service.issue_token(
        principal_id=principal, tenant_id=uuid4(), session_id=uuid4(), family_id=uuid4(), epoch=1
    )

    with serving(_app(service), http=http) as port:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(
                f"http://127.0.0.1:{port}/sub",
                headers={"Authorization": f"Bearer {token}", "Host": "app.example"},
            )

    assert len(token) > 6000
    assert response.status_code == 200
    assert response.json() == {"sub": str(principal)}
