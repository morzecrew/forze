"""Under real uvicorn, an upload past the edge guard's cap ends its connection instead of being
drained, whichever HTTP implementation serves it.

# covers: forze_fastapi.middlewares.edge (EdgeGuardMiddleware body caps)

On a keep-alive connection uvicorn reads and discards whatever body the app left unread, so
an unbounded upload would keep flowing after the refusal. The guard's 413 carries
``Connection: close``, which makes the server close the transport instead.
"""

from __future__ import annotations

import socket
import threading
import time
import tracemalloc
from collections.abc import Iterator
from contextlib import contextmanager

import pytest
import uvicorn
from fastapi import FastAPI, Request

from forze_fastapi.middlewares import EdgeGuardMiddleware, LoggingMiddleware

# ----------------------- #

_CAP = 64 * 1024
_BODY = 1024**3
"""1 GiB, generated as it is sent."""

_CHUNK = b"x" * _CAP

_DRAIN_BOUND = 64 * 1024 * 1024
"""The client stops sending here: a server draining the upload accepts this much and more,
while one that closed the connection refuses the rest after a few socket buffers."""


def _app() -> FastAPI:
    app = FastAPI()

    @app.post("/up")
    async def up(request: Request) -> dict[str, int]:
        total = 0

        async for chunk in request.stream():
            total += len(chunk)

        return {"total": total}

    app.add_middleware(LoggingMiddleware)  # type: ignore[arg-type]
    app.add_middleware(
        EdgeGuardMiddleware,  # type: ignore[arg-type]
        origins={"http://app.example"},
        max_body=_CAP,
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


def _upload(port: int, *, chunked: bool) -> tuple[bytes, int]:
    """Send a 1 GiB body until the server stops taking it; the response and the bytes sent."""

    conn = socket.create_connection(("127.0.0.1", port), timeout=10.0)
    head = b"POST /up HTTP/1.1\r\nHost: app.example\r\nOrigin: http://app.example\r\n"
    head += b"Transfer-Encoding: chunked\r\n\r\n" if chunked else b"Content-Length: %d\r\n\r\n" % _BODY
    frame = b"%x\r\n%s\r\n" % (len(_CHUNK), _CHUNK) if chunked else _CHUNK
    response = bytearray()

    def read() -> None:
        try:
            while data := conn.recv(65536):
                response.extend(data)

        except OSError:  # reset: the server closed with the upload unread
            pass

    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    sent = 0

    try:
        conn.sendall(head)

        while sent < min(_BODY, _DRAIN_BOUND):
            conn.sendall(frame)
            sent += len(_CHUNK)

    except OSError:  # broken pipe or reset: the server stopped taking the body
        pass

    finally:
        reader.join(timeout=5.0)

        if reader.is_alive():  # still open: unblock the reader
            conn.shutdown(socket.SHUT_RDWR)
            reader.join(timeout=5.0)

        conn.close()

    return bytes(response), sent


# ....................... #


@pytest.mark.parametrize("http", ["h11", "httptools"])
@pytest.mark.parametrize("chunked", [True, False], ids=["chunked", "content-length"])
def test_an_upload_past_the_cap_closes_the_connection_in_bounded_time_and_memory(
    http: str, chunked: bool
) -> None:
    with _serving(http) as port:
        tracemalloc.start()
        began = time.monotonic()

        try:
            response, sent = _upload(port, chunked=chunked)
            _, peak = tracemalloc.get_traced_memory()

        finally:
            tracemalloc.stop()

        elapsed = time.monotonic() - began

    head = response.partition(b"\r\n\r\n")[0].lower()

    assert head.startswith(b"http/1.1 413")
    assert b"\r\nconnection: close" in head
    assert b"edge_body_too_large" in response
    # Closed, not drained: the upload stopped far short of the bound a drain would pass.
    assert sent < _DRAIN_BOUND
    assert elapsed < 30.0
    assert peak < 16 * 1024 * 1024
