from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

import base64
import hashlib
import re
from collections.abc import Iterable
from typing import Any, Literal
from urllib.parse import quote, urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from scalar_fastapi import (
    AgentScalarConfig,
    DocumentDownloadType,
    Theme,
    get_scalar_api_reference,  # pyright: ignore[reportUnknownVariableType]
)

from forze.base.exceptions import exc

# ----------------------- #

DISABLE_MCP_CUSTOM_CSS = """
.scalar-mcp-layer {
  display: none !important;
}
"""

CUSTOM_CSS = f"""
{DISABLE_MCP_CUSTOM_CSS}
"""

# Length-bounded per label (<=63) and TLD, matching DNS limits — accepts every valid
# hostname while keeping backtracking strictly linear (no nested-quantifier ReDoS).
_DNS_PATTERN = re.compile(r"^(?:[a-zA-Z0-9-]{1,63}\.)+[a-zA-Z]{2,63}$")

# A host and optional port, as a CSP source may name them; nothing that could end the source.
_CSP_HOST = re.compile(r"[A-Za-z0-9.-]+(:[0-9]{1,5})?|\[[0-9A-Fa-f:.]+\](:[0-9]{1,5})?")

# Hashes the page's inline scripts for its CSP; any case, and a closing tag with trailing text.
_INLINE_SCRIPT = re.compile(
    r"<script(?![^>]*\bsrc=)[^>]*>(.*?)</script[^>]*>", re.DOTALL | re.IGNORECASE
)

# ....................... #


def _is_valid_dns(address: str) -> bool:
    """Return ``True`` if *address* matches a valid DNS hostname pattern."""

    return bool(_DNS_PATTERN.match(address))


# ....................... #


def _forwarded_proto(request: Request) -> str | None:
    raw = request.headers.get("x-forwarded-proto")

    if raw is None:
        return None

    proto = raw.split(",", 1)[0].strip().lower()

    if proto in ("http", "https"):
        return proto

    return None


# ....................... #


def _scalar_servers_from_request(
    request: Request,
    *,
    trust_forwarded_host: bool,
) -> list[dict[str, str]]:
    """Build Scalar ``servers`` from forwarded headers when explicitly trusted."""

    if not trust_forwarded_host:
        return []

    host = request.headers.get("x-forwarded-host")

    if not host:
        return []

    host = host.split(",", 1)[0].strip()
    root_path = request.scope.get("root_path") or ""
    proto = _forwarded_proto(request)

    if proto is None:
        proto = "https" if _is_valid_dns(host) else "http"

    return [{"url": f"{proto}://{host}{root_path}"}]


# ....................... #


def _document_url(openapi_url: str, root_path: str) -> str:
    """Where the page fetches the document: an absolute URL as given, a path under *root_path*.

    Percent-encoded, since the value lands in a ``<script>`` block and ``root_path`` can
    come from proxy headers.
    """

    if urlsplit(openapi_url).scheme or openapi_url.startswith("//"):
        url = openapi_url

    else:
        url = f"{root_path.rstrip('/')}/{openapi_url.lstrip('/')}"

    return quote(url, safe="/:?&=#%@+,;~!$'()*[]")


# ....................... #


def _origin(url: str) -> str | None:
    """*url*'s origin for a CSP source list, or ``None`` for a relative or templated URL, or
    one whose host is not a plain host and port."""

    try:
        parts = urlsplit(url)

    except ValueError:  # an unclosed IPv6 bracket, say
        return None

    if parts.scheme not in ("http", "https") or not _CSP_HOST.fullmatch(parts.netloc):
        return None

    return f"{parts.scheme}://{parts.netloc}"


def _plain_origins(origins: Iterable[str]) -> list[str]:
    """*origins* as given, each a plain ``http`` or ``https`` origin.

    :raises CoreException: ``configuration`` for an entry with a path, another scheme, a
        template or anything else a CSP source list would read as more than one origin.
    """

    checked = list(origins)

    for origin in checked:
        if _origin(origin) != origin:
            raise exc.configuration(
                f"connect_origins entry {origin!r} is not a plain origin such as "
                "'https://auth.example' or 'https://auth.example:8443'.",
                code="scalar_docs_connect_origin",
            )

    return checked


def _auth_urls(app: Any) -> list[str]:
    """The URLs the page's sign-in fetches, as *app*'s document declares them: each OAuth
    flow's ``tokenUrl`` and ``refreshUrl``, and each OpenID Connect discovery URL."""

    schema = app.openapi() if callable(getattr(app, "openapi", None)) else {}
    schemes = (schema.get("components") or {}).get("securitySchemes") or {}
    urls: list[str] = []

    for scheme in schemes.values():
        if scheme.get("type") == "openIdConnect":
            urls.append(str(scheme.get("openIdConnectUrl", "")))

        elif scheme.get("type") == "oauth2":
            for flow in (scheme.get("flows") or {}).values():
                urls += [str(flow[key]) for key in ("tokenUrl", "refreshUrl") if flow.get(key)]

    return urls


def _content_security_policy(html: str, document_url: str, servers: Iterable[str] = ()) -> str:
    """The page's own ``Content-Security-Policy``: Scalar from its CDN, the page's inline
    blocks by hash, Scalar's fonts, and connections to this origin, the document's, and the
    origins of *servers*, which the page's requests go to.

    The page sets it itself, so an app's stricter policy, which an edge guard adds only to a
    response without one, does not break it.
    """

    hashes = " ".join(
        "'sha256-" + base64.b64encode(hashlib.sha256(block.encode()).digest()).decode() + "'"
        for block in _INLINE_SCRIPT.findall(html)
    )
    parts = urlsplit(document_url)
    source = f"{parts.scheme}://{parts.netloc}" if parts.scheme else parts.netloc
    origins = [source] if parts.netloc else []
    origins += [origin for url in servers if (origin := _origin(url)) and origin not in origins]
    connect = "".join(f" {origin}" for origin in origins)

    return (
        "default-src 'self'; "
        f"script-src 'self' https://cdn.jsdelivr.net/npm/@scalar/ {hashes}; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data: https:; "
        "font-src 'self' data: https://fonts.scalar.com; "
        f"connect-src 'self'{connect}"
    )


# ....................... #

DownloadType = Literal["json", "yaml", "both", "none"]
ThemeType = Literal[
    "default",
    "purple",
    "solarized",
    "laserwave",
    "bluePlanet",
    "saturn",
    "kepler",
    "mars",
    "deepSpace",
    "none",
]


def scalar_docs(
    request: Request,
    title: str | None = None,
    favicon_url: str = "https://fastapi.tiangolo.com/img/icon-white.svg",
    version: str = "1.41.0",
    custom_css: str | None = None,
    telemetry: bool = False,
    show_devtools: Literal["always", "never", "localhost"] = "never",
    hide_download_button: bool = True,
    download_type: DownloadType = "both",
    theme: ThemeType = "purple",
    *,
    persist_auth: bool = False,
    trust_forwarded_host: bool = False,
    openapi_url: str = "/openapi.json",
    connect_origins: Iterable[str] = (),
) -> HTMLResponse:
    """Return a Scalar API reference HTML page for the current OpenAPI spec.

    The page carries its own ``Content-Security-Policy``, naming the CDN it loads Scalar from
    and the hashes of its inline blocks, so it renders under an app's stricter policy.

    :param openapi_url: Where Scalar fetches the document. A path is prefixed with the
        request's ``root_path``; an absolute URL is used as given.
    :param connect_origins: More origins the page may connect to, such as the token endpoint
        of a document other than the app's own, whose security schemes the page cannot read.
    :raises CoreException: ``configuration`` for a ``connect_origins`` entry that is not a
        plain origin.
    """

    extra_origins = _plain_origins(connect_origins)
    root_path = request.scope.get("root_path")
    servers = _scalar_servers_from_request(
        request,
        trust_forwarded_host=trust_forwarded_host,
    )

    favicon_host_split = favicon_url.split("://")

    if len(favicon_host_split) == 1:
        favicon_url = f"{root_path}/{favicon_url.lstrip('/')}"

    document_download_type = DocumentDownloadType(download_type)
    theme_ = Theme(theme)
    document_url = _document_url(openapi_url, root_path or "")

    res = get_scalar_api_reference(
        title=title,
        openapi_url=document_url,
        hide_download_button=hide_download_button,
        hide_models=True,
        document_download_type=document_download_type,
        servers=servers,
        scalar_favicon_url=favicon_url,
        scalar_js_url=f"https://cdn.jsdelivr.net/npm/@scalar/api-reference@{version}",
        show_developer_tools=show_devtools,
        telemetry=telemetry,
        theme=theme_,
        hide_dark_mode_toggle=True,
        hidden_clients=True,
        hide_client_button=True,
        persist_auth=persist_auth,
        custom_css=custom_css or CUSTOM_CSS,
        agent=AgentScalarConfig(disabled=True),
    )
    api_servers = [str(server.get("url", "")) for server in getattr(request.app, "servers", [])]
    res.headers["Content-Security-Policy"] = _content_security_policy(
        bytes(res.body).decode(),
        document_url,
        api_servers + _auth_urls(request.app) + extra_origins,
    )

    return res


# ....................... #


def register_scalar_docs(
    app: FastAPI,
    *,
    path: str = "/docs",
    favicon_url: str = "https://fastapi.tiangolo.com/img/icon-white.svg",
    scalar_version: str = "1.57.0",
    custom_css: str | None = None,
    telemetry: bool = False,
    show_devtools: Literal["always", "never", "localhost"] = "never",
    hide_download_button: bool = True,
    download_type: DownloadType = "both",
    theme: ThemeType = "purple",
    persist_auth: bool = False,
    trust_forwarded_host: bool = False,
    openapi_url: str | None = None,
    connect_origins: Iterable[str] = (),
) -> None:
    """Register a Scalar docs route on *app* at *path*.

    :param openapi_url: Where Scalar fetches the document; defaults to the URL *app* serves
        it at (``app.openapi_url``). A path is prefixed with the request's ``root_path``.
    :param connect_origins: More origins the page may connect to, such as the token endpoint
        of a document other than *app*'s own, whose security schemes the page cannot read.
    :raises CoreException: ``configuration`` when *app* serves no document (a falsy
        ``openapi_url``, which FastAPI reads as "serve none") and none is given, or for a
        ``connect_origins`` entry that is not a plain origin.
    """

    extra_origins = tuple(_plain_origins(connect_origins))

    document_url = openapi_url if openapi_url is not None else app.openapi_url

    if not document_url:
        raise exc.configuration(
            "register_scalar_docs needs an OpenAPI document, but the app serves none "
            "(openapi_url=None); pass openapi_url= the URL that serves it.",
            code="scalar_docs_no_openapi",
        )

    @app.get(path, include_in_schema=False)
    def docs_route(  # pyright: ignore[reportUnusedFunction]
        request: Request,
    ) -> HTMLResponse:
        return scalar_docs(
            request,
            title=app.title,
            favicon_url=favicon_url,
            version=scalar_version,
            custom_css=custom_css,
            telemetry=telemetry,
            show_devtools=show_devtools,
            hide_download_button=hide_download_button,
            download_type=download_type,
            theme=theme,
            persist_auth=persist_auth,
            trust_forwarded_host=trust_forwarded_host,
            openapi_url=document_url,
            connect_origins=extra_origins,
        )
