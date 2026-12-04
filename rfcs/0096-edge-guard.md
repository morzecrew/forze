# RFC 0096 — Edge guard: Host allowlist, Origin on every unsafe request, body caps and secure headers

- **Status:** ✅ Complete — P1 shipped (#1062), P2 shipped (#1072). P3 stays demand-gated (§12).
- **Scope:** One ASGI middleware in `forze_fastapi`, `EdgeGuardMiddleware`, for an app that
  browsers reach directly. It runs before any session is resolved, and does four things. It
  refuses a request whose `Host` is not one the app serves (421). It refuses an unsafe request
  whose `Origin` is not one of the app's own origins or an allowed one, whether or not it carries
  a cookie (403). It refuses a body over the route's cap (413), by `Content-Length` before the
  app reads anything, or by count as the body arrives. And it sets security headers on every
  response that passes through it, its own refusals included. Each refusal renders through the
  app's `ErrorRendering` with its own code. Around it: a `status=` keyword on
  `build_core_exception_response`, and one startup check. P1 covers the Host and Origin checks,
  the headers, the rendering and the startup check; P2 the body caps. Not covered: rate limits
  and slow clients, HSTS and TLS redirects, CORS itself, WebSocket frame sizes, and the Socket.IO
  and MCP servers. `CookieCsrf`'s origin comparison is out of scope here, and so is the generated
  upload route's cap. No core contract changes; `CookieCsrf` and `CustomHeadersMiddleware` keep
  their behaviour.
- **Related:**
  - [`security/value_objects.py`](../src/forze_fastapi/security/value_objects.py) (`_SAFE_METHODS`
    `:15`, `OriginAllowlist` `:58`, `CookieCsrf` `:163`, `rejection` `:206`, `origin_authority`
    `:254`);
  - [`security/resolvers.py`](../src/forze_fastapi/security/resolvers.py) (the cookie ingress
    `:122-157`);
  - [`middlewares/`](../src/forze_fastapi/middlewares/__init__.py):
    [`security.py`](../src/forze_fastapi/middlewares/security.py),
    [`cors.py`](../src/forze_fastapi/middlewares/cors.py),
    [`custom_headers.py`](../src/forze_fastapi/middlewares/custom_headers.py),
    [`logging.py`](../src/forze_fastapi/middlewares/logging.py),
    [`bypass.py`](../src/forze_fastapi/middlewares/bypass.py),
    [`_routes.py`](../src/forze_fastapi/middlewares/_routes.py) (`path_is_listed` `:22`,
    `iter_effective_routes` `:62`);
  - [`exceptions.py`](../src/forze_fastapi/exceptions.py) (`error_rendering` `:117`,
    `_render_envelope` `:163`, `build_core_exception_response` `:270`);
  - [`lifespan.py`](../src/forze_fastapi/lifespan.py) (`run_startup_checks` `:34`);
  - [`realtime/ws.py`](../src/forze_fastapi/realtime/ws.py) (`_require_allowed_origin` `:303`);
  - [FastAPI integration page](../pages/docs/integrations/fastapi.md);
  - the Fetch standard, [append a request `Origin` header](https://fetch.spec.whatwg.org/#origin-header).
- **Discussion:** [#1044](https://github.com/morzecrew/forze/issues/1044).
- **Origin:** An app on forze that serves a browser UI, on a public name and on a loopback
  address, writes these four checks by hand in an ASGI wrapper of its own today.

---

## 1. Summary

An app names the origins it is served at, and the guard derives the rest from them:

```python
from forze_fastapi.middlewares import AllowlistCORSMiddleware, EdgeGuardMiddleware, SecureHeaders

app.add_middleware(SecurityContextMiddleware, ctx_dep=lifespan.get_context, ...)
app.add_middleware(InvocationMetadataMiddleware, ctx_dep=lifespan.get_context)
app.add_middleware(LoggingMiddleware)
app.add_middleware(
    EdgeGuardMiddleware,
    origins={"https://app.example", "http://localhost:8000"},
    cross_origins={"http://localhost:5173-5199"},       # a dev front end, as CORS names it
    no_origin_paths={"/api/t/{token}/{rest:path}"},     # routes for clients that send no Origin
    max_body=64 * 1024,                                 # P2
    body_limits={"/api/restore": 32 * 1024 * 1024},     # P2
    headers=SecureHeaders(
        content_security_policy="default-src 'self'; frame-ancestors 'none'",
        no_store_prefixes=("/api",),
    ),
)
app.add_middleware(AllowlistCORSMiddleware, allowed_origins=["http://localhost:5173-5199"], ...)
```

`Host` must be the authority of one of `origins`, or one of `extra_hosts`. A request with any
method outside GET, HEAD, OPTIONS and TRACE must carry an `Origin` that is exactly one of
`origins` or allowed by `cross_origins`, cookie or not. Only on a path matching
`no_origin_paths` may it carry no `Origin` at all, and even there a foreign one is refused. A
body over its path's cap is refused before the app reads it, or cut off as it arrives. Every
response gets `X-Content-Type-Options: nosniff`, `Referrer-Policy: same-origin`, the app's CSP
when it gives one, and `Cache-Control: no-store` under the listed prefixes, unless the response
already set that header. The guard sits inside the CORS middleware and outside every other forze
middleware, and a startup check refuses any other order.

## 2. Motivation

- **DNS rebinding reaches an app on a loopback address.** A page on an attacker's name that
  later resolves to `127.0.0.1` sends requests carrying its own name in both `Host` and
  `Origin`. The browser holds no cookie for that name, so nothing authenticated is at risk. But
  every route that needs no cookie, such as first-run setup, sign-in or unlock, answers it. The
  cookie gate does not cover them, since no cookie rides these requests. Only a check of `Host`
  against the names the app serves stops it.
- **Cookie-less unsafe requests are unchecked.** The cookie gate fires only when the access
  cookie is present ([`resolvers.py`](../src/forze_fastapi/security/resolvers.py) `:128-148`).
  That is deliberate: a request without the cookie has no ambient credential to forge
  (`:137-144`). It leaves an app's own sign-in, setup and unlock routes open to a cross-site
  `POST`, which is login CSRF on one and a first-run takeover on another.
- **No byte cap before routing.** A JSON route reads the whole body into memory in FastAPI's
  handler, however large it is.
- **Headers by hand.** `CustomHeadersMiddleware` has no defaults and no path scoping. It also
  answers 500 when a route sets a header it injects, and forze's own routes do: the JWKS route
  sets `Cache-Control: public, max-age=…` ([`jwks.py`](../src/forze_fastapi/routes/jwks.py)
  `:43`), the SSE route `no-store, no-transform`
  ([`sse.py`](../src/forze_fastapi/realtime/sse.py) `:114`).
- **The hand-written versions get the details wrong.** Order matters: a guard placed inside
  the security middleware runs after a session is resolved. Rendering matters too: a guard that
  wraps the app from outside renders the default envelope, whatever `ErrorRendering` the app
  registered. And the cap has to be enforced while the body streams in, which takes care.

## 3. Current state

- **Middlewares shipped** ([`middlewares/__init__.py`](../src/forze_fastapi/middlewares/__init__.py)):
  `SecurityContextMiddleware`, `InvocationMetadataMiddleware`, `LoggingMiddleware`,
  `CustomHeadersMiddleware`, and `AllowlistCORSMiddleware`, a subclass of Starlette's
  `CORSMiddleware` (`cors.py:37`). Everything else in that package is a startup check. There is
  no stack builder or app factory: apps call `app.add_middleware` themselves, and
  `run_startup_checks` (`lifespan.py:34-71`) reads the result back from `app.user_middleware`
  (`bypass.py:149`, `raw_websocket.py:97`, `authn_cookies.py:121`). The docs tell apps to add
  the CORS middleware last, so that it is outermost
  ([`fastapi.md`](../pages/docs/integrations/fastapi.md) `:329`).
- **`CookieCsrf`** gates an unsafe method (anything outside `_SAFE_METHODS`, `:15`) on the
  request's origin (`:163-251`). The cookie ingress runs it only when the cookie is present
  (`resolvers.py:131-148`). forze's own cookie-mode login, tenant switch, refresh and logout
  routes run it on every request, cookie or not
  ([`authn.py`](../src/forze_fastapi/routes/authn.py) `:173-195`, `:236-264`, `:325-349`).
  `CookieCsrf`'s origin comparison is out of scope here. The realtime WebSocket route has its own
  `Origin` check ([`ws.py`](../src/forze_fastapi/realtime/ws.py) `:303-350`).
- **`CustomHeadersMiddleware`** takes `static_headers` and `dynamic_headers`, both `None` by
  default (`custom_headers.py:28-34`). It raises `internal` when the response already carries one
  of them (`:72-73`), applies to every path, and skips non-HTTP scopes (`:60`).
- **Body size.** Nothing caps bytes before routing. The generated upload route's cap is out of
  scope here. Starlette now ships a `RequestBodyLimitMiddleware`, but forze cannot use it as it is. It is absent from forze's floor,
  `starlette>=0.52.1` (missing in 0.52.1 and 1.3.1, present by 1.7.0; the lockfile has 1.10.0).
  FastAPI's own `build_middleware_stack` leaves Starlette's app-level cap out (fastapi 0.163.1,
  `applications.py:1032`). `APIRoute` takes no `max_body_size`. Its refusal is a plain-text 413.
- **A cap raised through `receive` answers 400.** FastAPI turns any exception other than an
  `HTTPException` raised while it reads the body into `HTTPException(400, "There was an error
  parsing the body")` (fastapi 0.163.1, `routing.py:492-498`). That is why Starlette's cap raises
  an `HTTPException` subclass. A `CoreException` raised from a wrapped `receive` would reach the
  client as that 400, not as a forze error.
- **`LoggingMiddleware`** catches every exception from below it and answers 500, logged as an
  unhandled exception, unless the response has started (`logging.py:109-116`).
- **Host.** Nothing in forze checks it. Starlette's `TrustedHostMiddleware` refuses with a
  plain-text 400 (`trustedhost.py:43`, `:65`). It validates its patterns with `assert`
  (`:24-26`), which `python -O` strips, and redirects to `www.` by default.
- **Rendering.** `error_rendering(scope)` reads the app's `ErrorRendering` from
  `scope["app"].state` and falls back to the default (`exceptions.py:117-130`).
  `build_core_exception_response` documents that (`:280-282`). Starlette sets `scope["app"]`
  before it runs its middleware stack (starlette 1.10.0, `applications.py:93`), so a middleware
  added with `add_middleware` renders in the app's shape, as the security and logging middlewares
  do (`security.py:249`, `logging.py:106`). Only a wrapper outside the app loses it. No error kind
  maps to 413 or 421 ([`egress.py`](../src/forze/base/exceptions/egress.py) `:106-118`).
- **The server.** On a keep-alive connection, uvicorn reads and discards whatever body the app
  left unread once the response is complete (uvicorn 0.51.0, `h11_impl.py:267-269`,
  `httptools_impl.py:313-314`), so an unbounded chunked body keeps flowing after a refusal. A
  response carrying `Connection: close` makes it close the transport instead (`h11_impl.py:522-524`;
  `httptools_impl.py:510-511`, `:555-556`). It sends `100 Continue` on the app's first `receive`
  (`h11_impl.py:526-533`).
- **The Fetch standard** gives every request whose method is neither GET nor HEAD an `Origin`
  header. When the request is not in CORS mode, as with a form post, the page's referrer policy
  can make it `null`: always under `no-referrer`, and for a cross-origin target under
  `same-origin`.

## 4. Goals / Non-goals

**Goals**

- A request with a `Host` the app does not serve is refused before anything else runs.
- Every unsafe request proves an origin the app accepts, with or without a cookie; only named
  paths admit a request with no `Origin`, and none admits a foreign one.
- No request body is read past its path's cap, and none is buffered to find out.
- Every response through the guard carries the security headers, its own refusals included, and
  a route's own value for a header wins.
- Each refusal renders in the app's `ErrorRendering`, with a status and code of its own.
- A wrong order of middlewares fails the boot.

**Non-goals**

- **Not authentication or authorization.** The guard judges where a request comes from and how
  big it is, never who sent it.
- **Not CORS.** `AllowlistCORSMiddleware` still answers preflights and grants reads; the guard
  only refuses.
- **Not a replacement for `CookieCsrf`.** Both run. The cookie gate stays the defense for an app
  that does not install the guard.
- **Not timing.** Slow clients, connection counts and rate limits are the server's and the load
  shedder's (§8).

## 5. Design

### 5.1 One middleware, in a fixed place

```python
@attrs.define(slots=True, frozen=True)
class EdgeGuardMiddleware:
    app: ASGIApp
    origins: frozenset[str] = attrs.field(kw_only=True, converter=frozenset)
    """The origins this app is served at, each an exact ``scheme://host[:port]``."""
    cross_origins: frozenset[str] = attrs.field(kw_only=True, factory=frozenset, converter=frozenset)
    """Other origins allowed to send unsafe requests, as ``OriginAllowlist`` entries."""
    extra_hosts: frozenset[str] = attrs.field(kw_only=True, factory=frozenset, converter=frozenset)
    """Exact ``host[:port]`` values accepted in ``Host`` beyond those of ``origins``."""
    no_origin_paths: frozenset[str] = attrs.field(kw_only=True, factory=frozenset, converter=frozenset)
    """Route templates on which an unsafe request may carry no ``Origin``."""
    max_body: int | None = attrs.field(kw_only=True, default=None)          # P2
    body_limits: Mapping[str, int] = attrs.field(kw_only=True, factory=dict)  # P2
    headers: SecureHeaders | None = attrs.field(kw_only=True, factory=SecureHeaders)
```

Per HTTP request the order is fixed: the header wrapper around everything the guard sends or
passes on, then `Host`, then `Origin`, then (P2) `Content-Length`, then the app with a counting
`receive`. A WebSocket scope gets the `Host` check and the `Origin` check of §5.3; lifespan
scopes pass through. The checks are pure functions over headers, path and method, as
`CookieCsrf.rejection` is, so each is tested without a request.

The guard is added with `app.add_middleware`, so `scope["app"]` carries the app's rendering.
The recommended order puts `AllowlistCORSMiddleware` outermost, the guard just inside it, and
every other forze middleware inside the guard. With CORS outside, a refusal the guard sends to an
allowed cross-origin front end carries the CORS headers, so the front end can read its code. A
preflight never reaches the guard, which is harmless: it changes nothing and has no body. Every
other forze middleware runs after the guard has passed the request, and anything it answers gets
the guard's headers. The startup check (§5.7) enforces this. A guard that wraps the app from
outside is not supported; it renders the default envelope, as the code documents today.

### 5.2 Host

- The accepted values are the authority of each origin in `origins`, with its default port
  written or left out (`https://app.example` accepts `app.example` and `app.example:443`;
  `http://localhost:8000` accepts `localhost:8000`), plus each `extra_hosts` entry exactly.
  Comparison is case-insensitive; a trailing dot is not stripped.
- The header must be exactly `host` or `host:port`, with an IPv6 address in brackets. A missing
  `Host`, more than one, or anything else (userinfo, a path, an empty port) is refused. The guard
  parses `Host` itself, strictly, and does not lean on `urlsplit`, which reads `a@b` as host `b`.
- Refused with 421, code `edge_host_refused`. On a WebSocket scope the handshake is closed with
  1008 before `accept`, as `refuse_raw_websocket` closes one (`raw_websocket.py:193-213`).
- Probes: a kubelet sends the pod's address as `Host`. The docs say to set the probe's `Host`
  header, or to list the address in `extra_hosts`. No path is exempt from the `Host` check
  (row 3).

### 5.3 Origin

- **Unsafe** means a method outside `_SAFE_METHODS` (GET, HEAD, OPTIONS, TRACE), the set
  `CookieCsrf` already uses, so the package has one definition. A browser cannot send OPTIONS
  cross-site without a preflight, nor TRACE at all.
- **Passing:** `Origin` is exactly one of `origins` (scheme, host and port), or
  `allows(origin)` on `OriginAllowlist.parse(cross_origins, setting="cross_origins")`, parsed
  once when the guard is built. There is no comparison with `Host`.
- **`null` and malformed origins** never match and are never read as missing. Under the Fetch
  standard they come from sandboxed frames, opaque contexts and forms on pages with a strict
  referrer policy; none of those is the app's own page posting to it.
- **Missing `Origin`** is refused, except on a path that matches `no_origin_paths`. The exemption
  admits only a request with no `Origin` header: on an exempt path a foreign or `null` origin is
  refused like anywhere else. Fetch puts an `Origin` on every non-GET/HEAD request, so no browser
  can send a request the exemption admits, and an exempt path is no cross-site hole. This
  default was settled by the maintainer, 2026-12-03.
- **No Referer fallback and no `Sec-Fetch-Site`.** Both would only matter when `Origin` is
  absent, and Fetch rules that out for every browser the app supports. A request without
  `Origin` is a non-browser client, and the exemption is how the app says where those belong.
- **WebSocket upgrades** are GETs. When the upgrade carries an `Origin`, it must pass as above;
  when it carries none, it passes, as the realtime route's own check passes it (`ws.py:322-325`).
  Refused with a 1008 close before `accept`.
- Refused with 403, code `edge_origin_refused`.

### 5.4 Body caps (P2)

- **Caps.** `max_body` is the default cap; `None` means no default cap, as today. `body_limits`
  maps a route template to its own cap, raising or lowering the default. When several entries
  match a path, the smallest cap applies. A path with no matching entry and no default is not
  capped.
- **Before the app runs:** a `Content-Length` over the cap is refused, and the app is never
  called. uvicorn sends `100 Continue` on the first `receive`, so a client that asked for it is
  refused before it uploads. A `Content-Length` the guard cannot parse is ignored here; the count
  below still applies.
- **As the body arrives:** the guard wraps `receive` and adds up the length of each
  `http.request` body before handing it on. It never holds a byte. The message that passes the
  cap is not handed to the app: the server has already read it, so the guard's memory bound is
  the cap plus one server read, whose size the server sets. When the total passes the cap:
  - if no response has started, the guard sends its 413 itself, through the real `send`;
  - from then on, the wrapped `receive` returns `{"type": "http.disconnect"}` to the app, and the
    guard drops whatever the app sends after that;
  - if the app had already started a response, the guard can only stop feeding it: the app sees
    the disconnect, and the server ends the incomplete response.
- **Disconnect.** On HTTP/1.0 and 1.1 the guard's 413 carries `Connection: close`, so the server
  closes the connection instead of draining an unbounded body. HTTP/2 forbids the header, and the
  server's stream reset is out of an ASGI app's reach; there the cap still stops the app from
  reading past it.
- **Why not raise from `receive`.** FastAPI turns that exception into a 400 while it reads the
  body (§3), and `LoggingMiddleware` turns it into a 500 anywhere else. A disconnect is the signal
  every ASGI app already handles, and the client gets the guard's own 413 whatever sits in
  between.
- Refused with 413, code `edge_body_too_large`, with the cap in `details` as `max_body`.

### 5.5 Headers

```python
@attrs.define(slots=True, frozen=True, kw_only=True)
class SecureHeaders:
    content_security_policy: str | None = None
    referrer_policy: str | None = "same-origin"
    content_type_options: bool = True       # X-Content-Type-Options: nosniff
    no_store_prefixes: tuple[str, ...] = ()  # Cache-Control: no-store under these
```

- **Applied at `http.response.start`** to every response through the guard: the app's own, any
  inner middleware's, and the guard's refusals. A header the response already carries is kept;
  there is no clash error. A route therefore keeps its own CSP or `Cache-Control`: the JWKS route
  keeps `public, max-age=…` under an `/api` no-store prefix.
- **`Cache-Control: no-store`** goes only on paths under `no_store_prefixes`, matched on a segment
  boundary (`/api` matches `/api` and `/api/x`, not `/apix`). The guard's own refusals carry it
  wherever they are.
- **No default CSP.** forze's Scalar docs page loads its script from a CDN with an inline block
  ([`docs.py`](../src/forze_fastapi/docs.py) `:172`); a default policy would break it. How the docs
  page lives with an app's strict policy is open (row 16).
- **`Referrer-Policy: same-origin` by default, and `no-referrer` refused** while the guard runs.
  Under `no-referrer`, a browser sends `Origin: null` on a form post from the app's own pages,
  and the guard refuses that. `same-origin` keeps the real origin on same-origin posts and sends
  no referrer anywhere else.
- `headers=None` turns the header wrapper off; the guard's refusals still carry `no-store`.

### 5.6 Refusals

| Check | Status | Kind | Code |
| --- | --- | --- | --- |
| Host | 421 | `precondition` | `edge_host_refused` |
| Origin | 403 | `authorization` | `edge_origin_refused` |
| Body | 413 | `validation` | `edge_body_too_large` |

- `build_core_exception_response(error, scope, *, status=None)` gains `status`: the status for
  this response when the app's `status_by_code` does not map the code. Precedence:
  `status_by_code`, then `status`, then the kind's status. No kind is added; 421 and 413 have no
  kind of their own, and adding one would change every transport's mapping.
- The `Origin` refusal is `authorization`, as `csrf_rejected` is (the `resolvers.py:62-64`
  reasoning: a 401 invites a retry with the same credential). An oversized body is `validation`:
  the request itself is what is wrong. The codes follow the package's flat, prefixed style
  (`csrf_rejected`, `realtime_origin_forbidden`) rather than a `core.` prefix, which forze keeps
  for kind defaults.
- The messages are fixed. A refusal never echoes the `Host` or `Origin` it refused.
- Each refusal is logged once at `info` through `Logger("fastapi.edge")`, with its code, method,
  path and the refused value, repr'd and cut to 200 characters. `LoggingMiddleware` sits inside
  the guard and never sees it.

### 5.7 Configuration and the startup check

At construction, `configuration` errors:

- `origins` is empty, or holds anything but an exact origin (no loopback port pattern: the
  guard derives `Host` values from these);
- two `origins` differ only in scheme and both use the default port (they render the same
  `Host`);
- a `cross_origins` entry fails `OriginAllowlist.parse` (it refuses `null`, paths and non-loopback
  patterns already);
- an `extra_hosts` entry is not `host` or `host:port`;
- a `no_origin_paths` or `body_limits` key does not start with `/` or does not compile as a
  Starlette route template (`starlette.routing.compile_path`, present in 0.52.1);
- a cap is not a positive `int` (`bool` refused);
- a header value holds CR, LF or a non-latin-1 character; `referrer_policy` is `no-referrer`; a
  `no_store_prefixes` entry does not start with `/` or ends with `/` (other than `/` itself).

Templates are matched against the request's full path, or the path relative to
`scope["root_path"]`, as `path_is_listed` reads its entries (`_routes.py:22-56`).

`check_edge_guard(app)`, run by `run_startup_checks` on every app level that
`iter_mounted_apps` yields:

- at most one `EdgeGuardMiddleware` per app;
- no forze middleware other than a `CORSMiddleware` subclass outside it in `app.user_middleware`
  (index 0 is outermost). Third-party middlewares are the app's call;
- every `no_origin_paths` and `body_limits` template matches at least one route
  `iter_effective_routes` yields. One that matches none is the router-prefix mistake
  `check_bypass_paths` already refuses.

### 5.8 `CookieCsrf`

The guard replaces nothing in it, and both run when an app installs the guard. The docs tell
apps to give the gate's `allowed_origins` the same list as `cross_origins`. `CookieCsrf`'s origin
comparison is out of scope here.

### Alternatives considered

- **Four small middlewares** (Host, Origin, body, headers). Each is simpler and composes on its
  own. But the headers must wrap the other three, Host must come before anything that resolves a
  session, and the cap before any route reads. That is four orders to get right and four entries
  for the startup check, and each wrong one is a silent hole. One middleware with fixed internal
  order, built from pure checks that stay importable, keeps the composability that matters
  (testing each check) without the ordering risk.
- **Starlette's `TrustedHostMiddleware` and `RequestBodyLimitMiddleware`.** No code to own. But
  their refusals are plain text, with no code, no `ErrorRendering` and no headers. The host
  patterns are checked with `assert`. The body cap is missing from forze's floor, and FastAPI
  wires neither the app-level nor the per-route form. Owning about 30 lines of strict `Host`
  parsing costs less than raising the floor and re-rendering their refusals.
- **`Origin` paired with the request's `Host`** ("the Host's own origin"). Stricter: it also
  refuses a post from one of the app's origins to another. But `Host` omits the default port, so
  `Host: app.example` cannot tell `http://app.example` from `https://app.example`. A proxy that
  rewrites `Host` would also break every unsafe request. Membership in the app's own origins
  loses only the post between two origins of the same app, which involves no third party.
- **Allow a request with no `Origin` everywhere**, checking `Origin` only when present, as Go's
  `net/http.CrossOriginProtection` does. It needs no exemption list, and it blocks browser CSRF
  just as well, since Fetch always sends `Origin`. Rejected as the default because the request
  asked for refusal with named exceptions; settled by the maintainer, 2026-12-03. An app that wants this posture writes the catch-all
  template `/{rest:path}`, and the docs say what that means.
- **Regexes or bare prefixes for the exemptions and caps.** A regex can say anything, including
  more than meant. A route template says what a route path says, so the startup check can prove
  each one names a served route.
- **Raise from `receive` when the cap trips.** That is Starlette's approach. Under FastAPI it
  answers 400 or 500 depending on where the read happens (§3), so it is rejected for the
  disconnect of §5.4.

## 6. Tests

- **Unit, per check, as pure functions:** `Host` accepted with and without the default port,
  refused when missing, repeated, userinfo-shaped, with an empty port, or with an unlisted name;
  `Origin` passing for an exact origin and a `cross_origins` loopback range, refused for a foreign
  origin, `null`, a malformed value, an origin differing from one of `origins` only in scheme,
  and a missing header off an exempt path; on an exempt path, a missing
  `Origin` passes and a foreign one is refused; safe methods pass.
- **Middleware, through a FastAPI app:** a cookie-less `POST` from a foreign origin gets 403
  `edge_origin_refused` before `SecurityContextMiddleware` runs (its context factory is never
  called); every refusal renders as the envelope, as a problem document under
  `ErrorRendering(problem_documents=True)`, and with the status `status_by_code` maps; the headers
  appear on a 200, on each of the guard's refusals, on a 401 from `SecurityContextMiddleware` and on
  a 500 from `LoggingMiddleware` inside it; a route's own `Cache-Control` and CSP are kept; `/apix`
  gets no `no-store` under `/api`; a WebSocket upgrade with a wrong `Host` or a foreign `Origin`
  is closed before `accept`; a preflight with CORS outside never reaches the guard.
- **Configuration and startup:** each refusal in §5.7; `SecurityContextMiddleware` or
  `LoggingMiddleware` outside the guard refused, CORS outside accepted, two guards refused, a
  template matching no route refused, a mounted app checked at its own level.
- **Body caps (P2):** a `Content-Length` over the cap gets 413 and the app's `receive` is never
  awaited; a chunked body past the cap gets 413 with `Connection: close`, the app sees
  `http.disconnect`, and its later sends never reach the client; a response started before the
  cap trips ends without a 413; under real uvicorn, with both HTTP protocols, the connection is
  closed after a capped chunked upload rather than drained, and a 1 GiB generated body against a
  64 KiB cap ends in bounded time and memory.
- **Sabotage:** deleting each check, or the cookie-less branch of the `Origin` check, fails at
  least one test above.

## 7. Docs

- A "Guard the edge" section on the FastAPI page: the four checks, the order (CORS outermost, the
  guard next, the rest inside), probes and `Host`, a proxy that must pass the browser's `Host`
  through, the `Referrer-Policy` interplay, what the catch-all exemption means, and that
  `CookieCsrf` keeps running and wants the same cross-origin list.
- The CORS paragraph (`fastapi.md:329`) says to add CORS after the guard, so it stays outermost.
- The reference table (`fastapi.md:983-984`) gains the guard's row.
- A `CHANGELOG.md` `Added` entry per phase.

## 8. Out of scope

- **`CookieCsrf`'s origin comparison** is out of scope here.
- **The generated upload route's cap** is out of scope here.
- **Wildcard hosts** (`*.app.example` for a subdomain per tenant). P3, demand-gated, with the
  same rule `OriginAllowlist` applies to patterns.
- **Rendered WebSocket refusals.** A server offering the `websocket.http.response` extension could
  receive the 421 or 403 body instead of a close. P3, demand-gated.
- **Slow clients and rate limits.** The guard caps bytes, not time; uvicorn's timeouts and forze's
  load shedding own those.
- **HSTS and HTTPS redirects.** They belong where TLS ends; Starlette's `HTTPSRedirectMiddleware`
  exists for an app that terminates TLS itself.
- **WebSocket frame sizes.** Covered by the realtime route's `max_frame_bytes` and the server's
  limit.
- **Socket.IO and MCP servers.** Each is its own ASGI app with its own origin settings.
- **A production-posture finding** for a browser-facing app without the guard. Demand-gated.
- **`CustomHeadersMiddleware`.** Unchanged; it stays the tool for app-specific headers.

## 9. Risks

- **A `Host` allowlist breaks a probe or proxy that sends another name.** A kubelet sends the
  pod's address; a proxy without `proxy_set_header Host $host` sends its upstream's. Both fail
  closed, with 421 on every request. The docs name both, and `extra_hosts` covers a fixed address.
- **A strict CSP breaks the Scalar docs page** until row 16 is settled.
- **A catch-all exemption weakens the missing-`Origin` refusal** to "checked when present". It
  still blocks browser CSRF, because Fetch always sends `Origin`; what it gives up is defense
  against browsers that predate that rule. The docs say so.
- **`Connection: close` is HTTP/1.x only**, and other servers may drain instead of closing. The
  tests pin uvicorn; elsewhere the cap still stops the app reading.
- **Inner logs see the dropped response.** After a capped stream, `LoggingMiddleware` logs the
  status the app tried to send (400 from FastAPI's body read), or a critical unhandled exception
  for a route that reads the stream itself. The guard's own log line carries the 413; row 17
  fixes the critical log.
- **Read as replacing `CookieCsrf`.** Both run; the docs say to keep one cross-origin list for
  both.
- **Opt-in.** An app that does not add the guard gets none of this.

## 10. Unresolved questions

- **The docs page under a strict CSP** (row 16): the docs route sets its own policy naming its
  CDN, which the set-if-absent rule then keeps, or the docs say to serve them only where the app's
  policy allows. Settled in P1, with the test that serves the docs page through the guard.
- **`ClientDisconnect` in `LoggingMiddleware`** (row 17): log a client disconnect during a body
  read as such, not as a critical unhandled exception with a 500. That is true today of a real
  disconnect too. Settled in P2.
- **Settled by the maintainer, 2026-12-03:** a missing `Origin` on an unsafe request is refused
  except on `no_origin_paths` (row 4); CORS goes outermost with the guard just inside it, and
  `check_edge_guard` refuses any other forze middleware outside the guard (row 2); the phasing in
  §12.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `ASSUMED` | One `EdgeGuardMiddleware` runs every check in a fixed order: the header wrapper around everything, then `Host`, `Origin`, `Content-Length`, and the counting `receive`. Each check is a pure function that stays importable. Four small middlewares were rejected for their ordering risk (§5.1). |
| 2 | `ASSUMED` | The guard is added with `app.add_middleware`. `AllowlistCORSMiddleware` goes outermost, the guard next, every other forze middleware inside. `check_edge_guard`, run by `run_startup_checks`, refuses more than one guard per app and any forze middleware other than a `CORSMiddleware` subclass outside it; third-party middlewares are not judged. A guard wrapping the app from outside is unsupported and renders the default envelope. Order settled by the maintainer, 2026-12-03. |
| 3 | `ASSUMED` | `Host` must be exactly `host` or `host:port`, parsed strictly, and equal to the authority of an origin in `origins` (default port written or omitted) or to an `extra_hosts` entry. Missing, repeated or malformed is refused. It applies to HTTP and WebSocket scopes. No wildcards and no exempt paths in P1; probes set `Host` or use `extra_hosts`. 421, `edge_host_refused`, kind `precondition`. |
| 4 | `LOCKED` | The `Origin` check covers every unsafe request, with or without a cookie. `null` and malformed origins never match and are never read as missing. A missing `Origin` is refused except on a path matching `no_origin_paths`, and the exemption admits only an absent header, never a foreign or `null` one. Loosening any clause changes the threat model the guard is documented against. 403, `edge_origin_refused`, kind `authorization`. The missing-`Origin` refusal was settled by the maintainer, 2026-12-03. |
| 5 | `ASSUMED` | An origin passes when it is exactly one of `origins` (scheme, host, port) or allowed by `OriginAllowlist.parse(cross_origins)`, never by comparison with `Host`. That avoids the default-port ambiguity of `Host` and breakage behind a proxy that rewrites it, and loses only a post between two origins of the same app. |
| 6 | `ASSUMED` | Unsafe means outside `_SAFE_METHODS` (GET, HEAD, OPTIONS, TRACE), the set `CookieCsrf` uses. The request asked for GET and HEAD only; a browser cannot send OPTIONS cross-site without a preflight, nor TRACE at all. |
| 7 | `ASSUMED` | No `Referer` fallback and no `Sec-Fetch-Site`. Fetch sends `Origin` on every non-GET/HEAD request, so `Origin` alone decides, and a request without one is a non-browser client. |
| 8 | `ASSUMED` | A WebSocket upgrade gets the `Host` check, and the `Origin` check when an `Origin` is present; without one it passes, as the realtime route's check passes it. Refusal is a 1008 close before `accept`, with no rendered body in P1. |
| 9 | `ASSUMED` | `no_origin_paths` and `body_limits` keys are Starlette route templates, compiled with `compile_path` and matched against the full path or the path relative to `root_path`, as `path_is_listed` reads entries. No regexes and no bare prefixes. The startup check refuses a template that matches no served route. |
| 10 | `LOCKED` | Body caps count bytes as they arrive and never buffer. A `Content-Length` over the cap is refused before the app is called, so before its first `receive`. A later phase must not buffer to measure; a buffering cap is the memory problem this RFC exists to remove. |
| 11 | `ASSUMED` | When the count passes the cap and no response has started, the guard sends the 413 itself. On HTTP/1.x it adds `Connection: close`. From then on the app's `receive` returns `http.disconnect` and its later sends are dropped. After a started response, the app only sees the disconnect. Raising from `receive` was rejected: FastAPI answers 400 for it and `LoggingMiddleware` 500. |
| 12 | `ASSUMED` | `max_body: int \| None = None`, where `None` means no default cap, as today. `body_limits` maps a template to its own cap, and when several match, the smallest wins. 413, `edge_body_too_large`, kind `validation`, `details={"max_body": cap}`. P2 is additive to P1's signature. |
| 13 | `ASSUMED` | `build_core_exception_response` gains `status=`, and the precedence is `status_by_code`, then `status=`, then the kind's status. No new kind. Codes are flat and prefixed `edge_*`, in the package's style. Messages are fixed and never echo a header value. |
| 14 | `ASSUMED` | `SecureHeaders` defaults: no CSP, `Referrer-Policy: same-origin`, `X-Content-Type-Options: nosniff`, no `no-store` prefixes. Each header is set only when the response lacks it, so a route wins and nothing clashes. `no-store` prefixes match on a segment boundary, and the guard's refusals always carry `no-store`. `headers=None` turns the wrapper off. |
| 15 | `ASSUMED` | `referrer_policy="no-referrer"` is refused at construction. It makes a browser send `Origin: null` on a form post from the app's own pages, which row 4 refuses. |
| 16 | `OPEN` | How forze's Scalar docs page lives under an app's strict CSP: the docs route sets its own policy naming its CDN, or the docs restrict where they are served. Settled in P1 by a test serving the docs page through the guard. |
| 17 | `OPEN` | `LoggingMiddleware` logs a `ClientDisconnect` during a body read as a client disconnect, not as a critical unhandled exception with a 500. That covers the guard's disconnect and a real one. Settled in P2. |
| 18 | `ASSUMED` | The guard logs each refusal once at `info` through `Logger("fastapi.edge")`: code, method, path, and the refused value repr'd and cut to 200 characters. |
| 19 | `ASSUMED` | Starlette's `TrustedHostMiddleware` and `RequestBodyLimitMiddleware` are not reused or subclassed. Their refusals are plain text with no code, the body cap is missing from forze's floor, and FastAPI wires neither. forze owns `Host` parsing from here on. |
| 20 | `ASSUMED` | `CookieCsrf` and `CustomHeadersMiddleware` are unchanged by this RFC, and both gates run when an app installs the guard. `CookieCsrf`'s origin comparison is out of scope here. |
| 21 | `ASSUMED` | The generated upload route's cap is out of scope here; the startup check does not compare it with the guard's caps. |

## 12. Phasing

The phasing was settled by the maintainer, 2026-12-03.

- **P1:** §5.1–§5.3 and §5.5–§5.7: the guard with the `Host` and `Origin` checks, the headers,
  the refusal rendering with `status=`, construction checks, `check_edge_guard`, the docs section
  and the changelog entry. Row 16 is settled here.
- **P2 (next, not demand-gated):** §5.4, the body caps, adding `max_body` and `body_limits` to
  the existing signature; row 17.
- **P3 (demand-gated):** wildcard hosts; rendered WebSocket refusals through
  `websocket.http.response`; a production-posture finding for a browser-facing app without the
  guard.
