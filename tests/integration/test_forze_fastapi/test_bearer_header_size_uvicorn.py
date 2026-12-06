"""Under real uvicorn, a bearer token as large as ``AccessTokenConfig.max_token_bytes`` admits,
whichever HTTP implementation serves it.

# covers: forze_identity.authn.services.access_token (max_token_bytes default)

The default leaves room for an ML-DSA-87 token, about 6,630 bytes. A server whose header limit
were lower would answer 400 or 431 before forze read the token, so the default would promise a
size no request could carry.
"""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request

from forze_fastapi.middlewares import EdgeGuardMiddleware, LoggingMiddleware
from forze_identity.authn.services import AccessTokenConfig

# ----------------------- #

_ML_DSA_87_TOKEN_BYTES = 6630
"""A measured ML-DSA-87 access token with forze's full claim set."""


def _app() -> FastAPI:
    app = FastAPI()

    @app.get("/me")
    async def me(request: Request) -> dict[str, int]:
        return {"length": len(request.headers["authorization"])}

    app.add_middleware(LoggingMiddleware)  # type: ignore[arg-type]
    app.add_middleware(
        EdgeGuardMiddleware,  # type: ignore[arg-type]
        origins={"http://app.example"},
        max_body=64 * 1024,
    )

    return app


@contextmanager
def _serving(http: str) -> Iterator[int]:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(_app(), http=http, lifespan="off", log_level="warning"))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()

    for _ in range(500):  # bounded wait for startup
        if server.started:
            break

        time.sleep(0.01)

    assert server.started

    try:
        yield sock.getsockname()[1]

    finally:
        server.should_exit = True
        thread.join(timeout=10.0)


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

    with _serving(http) as port:
        response = httpx.get(
            f"http://127.0.0.1:{port}/me",
            headers={"Authorization": authorization, "Host": "app.example"},
            timeout=10.0,
        )

    assert response.status_code == 200
    assert response.json() == {"length": len(authorization)}
