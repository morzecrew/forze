"""Serve an ASGI app under real uvicorn, in a thread, for the length of a ``with`` block."""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import uvicorn

# ----------------------- #


@contextmanager
def serving(app: Any, *, http: str) -> Iterator[int]:
    """Serve *app* with the HTTP implementation *http* (``h11`` or ``httptools``) on a free
    loopback port, and yield the port."""

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, http=http, lifespan="off", log_level="warning"))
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
