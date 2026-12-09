"""Guard: attrs collection fields accept typed iterables under mypy.

The mypy attrs plugin types an ``__init__`` parameter from its converter's signature. A bare
``converter=frozenset`` or ``converter=tuple`` leaves it ``Iterable[_T_co]`` with the type
variable never solved, so mypy refuses every argument to the field. This runs mypy once on a
snippet that passes such fields on classes from each package, with str, int, bytes, UUID and
domain element types, the ``forze_fastapi`` middlewares through ``app.add_middleware``, plus
one wrong element type that must still be refused.

attrs also copies each converter's parameter annotation into the generated ``__init__``, so
``typing.get_type_hints`` must still resolve it in modules that never import ``Iterable``.
"""

from __future__ import annotations

import re
import typing
from collections.abc import Iterable
from pathlib import Path

import pytest
from mypy import api

from forze.application.contracts.search import SearchSpec
from forze.application.integrations.http.descriptors import async_http_op
from forze_fastapi.middlewares import InvocationMetadataMiddleware, SecurityContextMiddleware
from forze_load.realtime import Realtime
from forze_load.store import PostgresStore

# ----------------------- #

_PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"

_SNIPPET = """\
from typing import Any
from uuid import UUID

from fastapi import FastAPI

from forze.application.contracts.authn import MfaPolicy
from forze.application.contracts.authz import PermissionProvider
from forze.application.contracts.crypto.signing import SignatureRequirement
from forze.application.contracts.realtime import RealtimeShard
from forze.application.contracts.secrets import SecretRef
from forze_fastapi.middlewares import (
    EdgeGuardMiddleware,
    InvocationMetadataMiddleware,
    SecureHeaders,
    SecurityContextMiddleware,
)
from forze_fastapi.security import CookieCsrf
from forze_http import HttpConfig, RetryAfterHeader
from forze_identity.authn.services import WebAuthnConfig
from forze_identity.authn.services.revocation_states import StateMacKeys
from forze_kits.integrations.secrets.watcher import SecretsPollWatcher
from forze_load.store import PostgresStore
from forze_mock.execution.module import MockDepsModule

secrets: Any = None
stream_spec: Any = None
ctx_dep: Any = None
authn: Any = None
refs: list[SecretRef] = []
providers: list[PermissionProvider] = []
headers: list[RetryAfterHeader] = []
app = FastAPI()

app.add_middleware(
    InvocationMetadataMiddleware,
    ctx_dep=ctx_dep,
    allowed_websocket_paths={"/ws"},
    bypass_paths=["/health"],
    trusted_proxies=["10.0.0.0/8"],
)
app.add_middleware(
    SecurityContextMiddleware,
    ctx_dep=ctx_dep,
    authn=authn,
    when_multiple_credentials="reject",
    anonymous_paths={"/auth/login"},
    allowed_websocket_paths=["/ws"],
    bypass_paths={"/health"},
)
app.add_middleware(
    EdgeGuardMiddleware,
    origins={"https://example.com"},
    cross_origins=["http://localhost:5173-5199"],
    extra_hosts={"10.0.0.1:8000"},
    no_origin_paths=["/api/t/{token}"],
)
SecureHeaders(no_store_prefixes=["/api"])
CookieCsrf(allowed_origins={"https://app.example.com"})
MfaPolicy(factors={"totp"})
SignatureRequirement(family="ml-dsa", suites={"ml-dsa-65"})
RealtimeShard(stream_spec=stream_spec, tenants=[UUID(int=1)])
HttpConfig(retry_after_headers=headers)
StateMacKeys(active=b"k" * 32, previous=[b"old"])
WebAuthnConfig(
    rp_id="example.com", rp_name="Example", origins=["https://example.com"], algorithms=[-7]
)
SecretsPollWatcher(secrets=secrets, refs=refs)
PostgresStore(dsn_env="DSN", outbox=["orders"])
MockDepsModule(permission_providers=providers)
PostgresStore(dsn_env="DSN", outbox=[1])  # refused
"""

# ....................... #


def test_collection_fields_accept_typed_iterables(tmp_path: Path) -> None:
    snippet = tmp_path / "snippet.py"
    snippet.write_text(_SNIPPET)
    refused_line = (
        _SNIPPET.splitlines().index('PostgresStore(dsn_env="DSN", outbox=[1])  # refused') + 1
    )

    stdout, stderr, _ = api.run(
        [
            str(snippet),
            "--config-file",
            str(_PYPROJECT),
            "--cache-dir",
            str(tmp_path / "mypy_cache"),
            "--no-error-summary",
        ]
    )

    errors = [line for line in stdout.splitlines() if ": error:" in line]
    error_lines = {int(m.group(1)) for line in errors if (m := re.search(r":(\d+): error:", line))}

    assert not stderr, stderr
    assert error_lines == {refused_line}, "\n".join(errors)


# ....................... #


@pytest.mark.parametrize(
    "cls",
    [
        SearchSpec,
        async_http_op,
        InvocationMetadataMiddleware,
        SecurityContextMiddleware,
        Realtime,
        PostgresStore,
    ],
    ids=lambda cls: cls.__qualname__,
)
def test_initializer_hints_resolve_where_iterable_is_not_imported(cls: type) -> None:
    hints = typing.get_type_hints(vars(cls)["__init__"])

    assert Iterable[str] in hints.values()
