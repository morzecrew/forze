from forze.base.primitives import JsonDict
from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

import math
from collections.abc import Mapping
from datetime import datetime, timedelta
from email.utils import format_datetime
from http import HTTPStatus
from types import MappingProxyType
from typing import Final
from urllib.parse import quote, quote_from_bytes

import attrs
from fastapi import FastAPI, Request
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException
from starlette.types import Scope

from forze.application.execution.resilience.backoff import retry_hint
from forze.base.exceptions import (
    CoreException,
    ErrorEnvelope,
    error_envelope,
    exc,
    unhandled_error_envelope,
)
from forze.base.logging import Logger, log_server_error, log_withheld_details
from forze.base.scrubbing import sanitize_pydantic_errors

# ----------------------- #

ERROR_CODE_HEADER: Final[str] = "X-Error-Code"
"""Key of the header used for error code."""

PROBLEM_CONTENT_TYPE: Final[str] = "application/problem+json"
"""Media type of an RFC 9457 problem document."""

REQUEST_VALIDATION_CODE: Final[str] = "request_validation_error"
"""Error code of a request that fails FastAPI's own parsing."""

error_logger = Logger("fastapi.errors")
"""Logger for FastAPI server-side error diagnostics."""

_RENDERING_STATE_KEY: Final[str] = "forze_error_rendering"
"""Attribute of ``app.state`` holding the app's :class:`ErrorRendering`."""


# ....................... #


def _checked_status_by_code(value: Mapping[str, int]) -> Mapping[str, int]:
    checked: dict[str, int] = {}

    # One read of the caller's mapping: what is stored is what was checked.
    for code, status in value.items():
        # bool is an int; a 1xx-3xx would answer an error as a success or a redirect.
        if not isinstance(status, int) or isinstance(status, bool) or not 400 <= status <= 599:
            raise exc.configuration(
                f"ErrorRendering.status_by_code maps {code!r} to {status!r}; "
                "an error status is an int from 400 to 599.",
                code="error_rendering_status",
            )

        checked[code] = int(status)  # an HTTPStatus member is stored as its number

    return MappingProxyType(checked)


@attrs.define(slots=True, frozen=True, kw_only=True)
class ErrorRendering:
    """How an app's HTTP errors render: the body's shape, and any status per error code.

    The default renders the Forze envelope, ``{detail, code, kind, context?}``, with the
    status the error's kind maps to. Either shape carries only what the shared
    :func:`~forze.base.exceptions.error_envelope` lets out: server errors stay masked, and
    ``context`` appears only when the kind's egress policy exposes details.
    """

    problem_documents: bool = False
    """Render errors as RFC 9457 problem documents (``application/problem+json``):
    ``type``, ``title``, ``status``, ``detail`` and ``instance`` (the request path), with
    ``code``, ``kind`` and ``context`` as extension members. Starlette's own HTTP errors,
    such as a 404 for an unknown path, render as problem documents too."""

    problem_type_base: str | None = None
    """URI prefix of a problem's ``type``; the error code is appended, percent-encoded.
    ``None`` sends ``about:blank``, whose ``title`` is the status phrase. Only with
    :attr:`problem_documents`."""

    status_by_code: Mapping[str, int] = attrs.field(
        factory=lambda: MappingProxyType({}), converter=_checked_status_by_code
    )
    """HTTP status per error code, in place of the one the error's kind maps to, e.g.
    ``{"revision_mismatch": 409}``. Keyed on the code the client receives, so under a
    non-disclosing denial posture a collapsed error answers as ``core.not_found`` does.
    The status never changes what is masked: that follows the error's kind."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.problem_type_base is not None and not self.problem_documents:
            raise exc.configuration(
                "ErrorRendering.problem_type_base is set, but problem_documents is not.",
                code="error_rendering_type_base",
            )


_DEFAULT_RENDERING: Final = ErrorRendering()


def error_rendering(scope: Scope | None) -> ErrorRendering:
    """The :class:`ErrorRendering` the app serving *scope* registered, else the default.

    Read from ``scope["app"].state``, where :func:`register_exception_handlers` keeps it,
    so a middleware that answers an error itself answers in the shape the app chose.
    """

    return _rendering_of(None if scope is None else scope.get("app"))


def _rendering_of(app: object) -> ErrorRendering:
    rendering = getattr(getattr(app, "state", None), _RENDERING_STATE_KEY, None)

    return rendering if isinstance(rendering, ErrorRendering) else _DEFAULT_RENDERING


# ....................... #


def _problem(
    rendering: ErrorRendering,
    *,
    status: int,
    detail: str,
    code: str | None,
    instance: str | None,
) -> JsonDict:
    """The RFC 9457 members of a problem document, and ``code`` when the error has one."""

    base = rendering.problem_type_base
    problem: JsonDict = {
        "type": "about:blank" if base is None or code is None else base + quote(code, safe=""),
        "title": HTTPStatus(status).phrase if status in HTTPStatus else "Error",
        "status": status,
        "detail": detail,
    }

    if instance is not None:
        problem["instance"] = instance

    if code is not None:
        problem["code"] = code

    return problem


def _render_envelope(
    envelope: ErrorEnvelope,
    rendering: ErrorRendering = _DEFAULT_RENDERING,
    *,
    instance: str | None = None,
    status: int | None = None,
) -> JSONResponse:
    """Render *envelope* in *rendering*'s shape, plus the error-code header.

    The default is ``{detail, code, kind, context?}``, the shape the Socket.IO ack and the
    WebSocket error frame carry. Every field comes from the envelope, which has already
    masked server-side errors and sanitized the context, so nothing here decides what a
    client may see. The status is the one ``status_by_code`` maps the code to, else
    *status*, else the kind's.
    """

    status = rendering.status_by_code.get(
        envelope.code, envelope.status if status is None else status
    )
    headers = {ERROR_CODE_HEADER: envelope.code}

    if not rendering.problem_documents:
        content: JsonDict = {
            "detail": envelope.detail,
            "code": envelope.code,
            "kind": envelope.kind.value,
        }

        if envelope.context is not None:
            content["context"] = envelope.context

        return JSONResponse(status_code=status, content=content, headers=headers)

    problem = _problem(
        rendering,
        status=status,
        detail=envelope.detail,
        code=envelope.code,
        instance=instance,
    )
    problem["kind"] = envelope.kind.value

    if envelope.context is not None:
        problem["context"] = envelope.context

    return JSONResponse(
        status_code=status,
        content=problem,
        headers=headers,
        media_type=PROBLEM_CONTENT_TYPE,
    )


# ....................... #


def _retry_after_header(exc: CoreException) -> str | None:
    """The ``Retry-After`` value (RFC 9110) a throttled or unavailable *exc* asks for, or None.

    Read as the retry layers read it (:func:`retry_hint`): ``details["retry_after"]`` seconds
    are rounded up to whole seconds, a ``details["retry_at"]`` instant becomes an HTTP-date.
    Any other value gives no header: a bad hint never fails the response.
    """

    hint = retry_hint(exc)

    if isinstance(hint, datetime):
        try:
            # An HTTP-date has whole seconds; rounding down would send the client back early.
            if hint.microsecond:
                hint = hint.replace(microsecond=0) + timedelta(seconds=1)

            return format_datetime(hint, usegmt=True)

        except OverflowError:  # rounded past the last representable instant
            return None

    if hint is not None and math.isfinite(hint):
        return str(math.ceil(hint))

    return None


# ....................... #


_URI_PATH_SAFE: Final[str] = "/:@!$&'()*+,;=-._~"
"""The characters a URI path carries unescaped (RFC 3986 ``pchar`` and ``/``)."""


def _path(scope: Scope | None) -> str | None:
    """The request path as a URI reference, for a problem's ``instance``.

    ASGI's ``path`` is percent-decoded, so ``/a%23b`` arrives as ``/a#b``, a fragment. The
    path as sent (``raw_path``) is used when the server gives it, keeping its escapes and
    escaping any byte a URI path cannot carry; otherwise the decoded path is re-encoded.
    """

    if scope is None:
        return None

    raw = scope.get("raw_path")

    if isinstance(raw, bytes):
        return quote_from_bytes(raw, safe=_URI_PATH_SAFE + "%")

    path = scope.get("path")

    return None if path is None else quote(path, safe=_URI_PATH_SAFE)


def build_core_exception_response(
    exc: CoreException,
    scope: Scope | None = None,
    *,
    status: int | None = None,
) -> JSONResponse:
    """Build the standard JSON response for a :class:`CoreException`.

    Renders the shared core :func:`~forze.base.exceptions.error_envelope`
    projection — server-error masking and egress sanitization already applied —
    into a FastAPI :class:`JSONResponse`, logging server-side errors on the way.
    The same envelope the Socket.IO transport renders, so both stay in lock-step.
    A throttled or unavailable error's ``retry_after`` (seconds) or ``retry_at`` (aware
    datetime) detail also sets ``Retry-After``; its other details stay withheld.

    Given the request's *scope*, the response follows the :class:`ErrorRendering` its app
    registered (see :func:`error_rendering`), and a problem document names the request path
    as its ``instance``. Without it, the default envelope.

    *status* is the error status for this response when the app's ``status_by_code`` does not
    map the code; without either, the kind's status.
    """

    envelope = error_envelope(exc)

    if envelope.server_error:
        log_server_error(error_logger, exc, core=exc)

    log_withheld_details(error_logger, exc)

    response = _render_envelope(
        envelope, error_rendering(scope), instance=_path(scope), status=status
    )

    if (when := _retry_after_header(exc)) is not None:
        response.headers["Retry-After"] = when

    return response


# ....................... #


def build_unhandled_exception_response(scope: Scope | None = None) -> JSONResponse:
    """Build the generic 500 response for an unhandled, non-:class:`CoreException` error.

    Nothing of the exception reaches it: the body is the
    :func:`~forze.base.exceptions.unhandled_error_envelope`, in the shape the app serving
    *scope* registered. Logging the exception is the caller's job.
    """

    return _render_envelope(
        unhandled_error_envelope(), error_rendering(scope), instance=_path(scope)
    )


# ....................... #


async def _forze_exception_handler(request: Request, exc: CoreException) -> JSONResponse:
    """FastAPI exception handler that converts :class:`exc.internal` to a JSON response."""

    return build_core_exception_response(exc, request.scope)


# ....................... #


async def _unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """FastAPI exception handler for unhandled non-:class:`CoreException` errors."""

    log_server_error(error_logger, exc)

    return build_unhandled_exception_response(request.scope)


# ....................... #


async def _http_problem_handler(request: Request, exc_: Exception) -> Response:
    """Render Starlette's own HTTP errors (an unknown path's 404, a 405) as problem documents.

    Registered only for :attr:`ErrorRendering.problem_documents`. Such an error carries no
    error code, so its ``type`` is ``about:blank``; its headers (``Allow``,
    ``WWW-Authenticate``) are kept, except a ``Content-Type`` or ``Content-Length``, which
    describe the body it replaces. A status below 400, or a ``detail`` that is not a string,
    answers as FastAPI's default handler would: a problem document has no member for either.
    """

    if not isinstance(exc_, HTTPException):  # pragma: no cover - registered for it alone
        raise exc_

    rendering = error_rendering(request.scope)

    # A later registration may have switched problem documents off again.
    if (
        not rendering.problem_documents
        or exc_.status_code < 400
        or not isinstance(exc_.detail, str)
    ):
        return await http_exception_handler(request, exc_)

    problem = _problem(
        rendering,
        status=exc_.status_code,
        detail=exc_.detail,
        code=None,
        instance=_path(request.scope),
    )

    # Starlette keeps a given content-type or content-length over the ones of the new body.
    headers = {
        name: value
        for name, value in (exc_.headers or {}).items()
        if name.lower() not in {"content-type", "content-length"}
    }

    return JSONResponse(
        status_code=exc_.status_code,
        content=problem,
        headers=headers,
        media_type=PROBLEM_CONTENT_TYPE,
    )


# ....................... #


async def _request_validation_handler(
    request: Request, exc_: RequestValidationError
) -> JSONResponse:
    """Render FastAPI's request-validation error in the shared Forze envelope.

    Without this, a body/query/path that fails FastAPI's own parsing returns FastAPI's default
    422 shape (``{"detail": [{"loc": …}]}``), while a validation error raised inside an operation
    returns the Forze envelope — two incompatible 422 schemas on one API. Converting it to a
    ``validation`` :class:`CoreException` unifies both on the same envelope + ``X-Error-Code``. The
    per-error ``loc`` / ``msg`` / ``type`` are kept (JSON-safe); the raw ``ctx`` / ``input`` are
    dropped so a non-serializable cause or echoed request input can't leak or break rendering,
    and a ``msg`` that can quote the input is replaced (:func:`sanitize_pydantic_errors`).
    """

    errors = [
        {
            "loc": list(err.get("loc", ())),
            "msg": err.get("msg", ""),
            "type": err.get("type", ""),
        }
        for err in sanitize_pydantic_errors(list(exc_.errors()))
    ]
    core = exc.validation(
        "Request validation failed",
        code=REQUEST_VALIDATION_CODE,
        details={"errors": errors},
    )

    return build_core_exception_response(core, request.scope)


# ....................... #


def register_exception_handlers(app: FastAPI, rendering: ErrorRendering | None = None) -> None:
    """Register exception handlers on *app*, rendering errors as *rendering* says.

    *rendering* is kept on ``app.state``, where the Forze middlewares that answer an error
    themselves (security, logging) read it, so every error the app sends has one shape.
    Without it, the default :class:`ErrorRendering`. A rendering other than the one already
    registered drops a cached OpenAPI schema, which documents the errors' shape.
    """

    rendering = rendering or _DEFAULT_RENDERING

    if _rendering_of(app) != rendering:
        app.openapi_schema = None

    setattr(app.state, _RENDERING_STATE_KEY, rendering)

    app.exception_handler(RequestValidationError)(_request_validation_handler)
    app.exception_handler(CoreException)(_forze_exception_handler)
    app.exception_handler(Exception)(_unhandled_exception_handler)

    if rendering.problem_documents:
        app.exception_handler(HTTPException)(_http_problem_handler)
