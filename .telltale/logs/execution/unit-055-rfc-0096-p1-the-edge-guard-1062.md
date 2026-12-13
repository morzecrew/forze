# Unit 55 · RFC 0096 P1 — the edge guard (#1062)

Branch `feat/edge-guard`, PR #1062. §5.1–§5.3 and §5.5–§5.7: the guard, its `Host` and `Origin`
checks, the headers, the refusal rendering, the construction checks and `check_edge_guard`. Row
16 was `OPEN` and is settled here. No `LOCKED` row was departed from.

**Drift count: 1**, a parameter's name. Twelve entries, D-462 to D-470, D-516, D-570 and
D-571: one `irreducible`, three `discovery`, seven `spec-gap`, one `drift`.

## D-462 — The Scalar docs page sends its own Content-Security-Policy

- **Touches:** row 16 (`OPEN`), §5.5 "No default CSP", §9's risk that a strict CSP breaks the
  docs page, and §10.
- **Built:** `scalar_docs()` sets a policy naming Scalar's CDN path, its inline scripts by
  sha256 hash, `fonts.scalar.com`, `data:` and `https:` images, and the origin of an absolute
  `openapi_url`. The guard only fills a missing header, so the page keeps it under an app's strict
  policy. Restricting where the docs are served would leave the page blank under the guard's own
  policy, with no way to scope a policy per path.
- **Evidence:** `TestTheDocsPage` (two tests). In headless Chromium against uvicorn, under an app
  policy of `default-src 'self'; frame-ancestors 'none'`, the page rendered in full with no CSP
  violation. With the app's policy applied to it instead, it rendered blank. Dropping the fonts
  host or `https:` images logged 16 violations.
- **Class:** `irreducible`: which hosts Scalar loads from is known only by loading it.
- **Proposed row:** `ASSUMED` — **The Scalar docs page sends its own CSP**, naming Scalar's CDN
  path, `fonts.scalar.com`, its inline scripts by hash and the origin of an absolute document URL;
  the guard keeps it. A Scalar release loading from another host needs it widened. Supersedes row
  16. Awaiting the maintainer.

## D-463 — An `origins` entry with its default port is refused

- **Touches:** §5.7 and rows 3 and 5.
- **Built:** `https://app.example:443` or `http://…:80` in `origins` raises `configuration`.
  `OriginAllowlist` keeps an explicit default port in its normalized entry, while a browser
  serializes `Origin` without it, so the entry would match no browser and every unsafe request
  from the app's own pages would be refused.
- **Evidence:** `test_origins_must_be_exact_distinct_web_origins`, two cases.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **An `origins` entry names no default port**; one that does is a
  configuration error. Awaiting the maintainer.

## D-464 — Only `http` and `https` origins are the app's own

- **Touches:** §5.7 and row 3.
- **Built:** an `origins` entry with another scheme, such as `ws://app.example`, raises
  `configuration`. `OriginAllowlist.parse` accepts any scheme, and the guard cannot derive the
  default-port `Host` for a scheme with no default port.
- **Evidence:** `test_origins_must_be_exact_distinct_web_origins`, one case.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **`origins` entries are exact `http` or `https` origins.** Narrows
  row 3. Awaiting the maintainer.

## D-465 — `Origin` must be exactly a serialized origin before it can match

- **Touches:** row 4 (`LOCKED`), its "malformed origins never match". This implements it.
- **Built:** the header must appear once and equal its own normalized form
  (`scheme://host[:port]`, lowercase, no path, slash, userinfo or empty port) before it is compared
  with `origins` and `cross_origins`. `OriginAllowlist.allows` drops a path or userinfo first,
  because it also reads a `Referer`, so without this `http://localhost:5180/path` passed a loopback
  range.
- **Evidence:** `test_anything_else_is_refused`.
- **Class:** `discovery`.
- **Proposed row:** none; row 4 says it.

## D-466 — A template is checked against a route by sampling its parameters

- **Touches:** row 9 and §5.7's third startup check.
- **Built:** a `no_origin_paths` template matches a route when it matches the route's effective
  path with each `{param}` replaced by a sample (`1`, or a zero UUID for a `uuid` convertor), under
  every reading the guard uses: the full path, and the path relative to the root path.
- **Evidence:** `test_an_exempt_template_must_match_a_route` and
  `test_a_mounted_app_is_checked_at_its_own_level`.
- **Class:** `spec-gap`: the RFC says a template must match a route, not how two templates
  compare.
- **Proposed row:** `ASSUMED` — **A template matches a route when it matches the route's path
  with a sample value per parameter.** A template with a narrower convertor than its route
  (`{id:uuid}` against `{id}`) is refused, though it matches some requests. Awaiting the
  maintainer.

## D-467 — `no_store_prefixes` read the path as the templates do

- **Touches:** nothing in the table covers this; §5.5 says "segment boundary" only.
- **Built:** a prefix matches the full path or the path relative to `root_path`, on a segment
  boundary.
- **Evidence:** `test_no_store_reads_the_path_relative_to_the_mount`.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **`no_store_prefixes` match the full path or the path relative to
  the root path, on a segment boundary.** Awaiting the maintainer.

## D-468 — `no-referrer` is refused anywhere in a policy list

- **Touches:** row 15.
- **Built:** `referrer_policy` is refused when any comma-separated token is `no-referrer`, in any
  case, since a header may list fallbacks.
- **Evidence:** `test_header_settings_are_checked`, three cases.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-469 — A WebSocket refusal names its code as the close reason

- **Touches:** row 8, which fixes the close code only.
- **Built:** the 1008 close carries `edge_host_refused` or `edge_origin_refused` as its reason.
- **Evidence:** `test_a_wrong_host_or_a_foreign_origin_is_closed_before_accept`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-470 — `build_core_exception_response` keeps its first parameter's name

- **Touches:** §5.6, which writes `build_core_exception_response(error, scope, *, status=None)`,
  and row 13.
- **Built:** `build_core_exception_response(exc, scope=None, *, status=None)`: renaming `exc` to
  `error` would break a keyword caller for nothing.
- **Evidence:** `TestStatusKeyword`.
- **Class:** `drift`.
- **Proposed row:** none.

## D-516 — The docs page may connect to the app's API servers

- **Touches:** row 16 (`OPEN`), D-462.
- **Built:** the docs page's `connect-src` also names the origin of each absolute URL in the
  app's `servers`, which FastAPI writes into the document and Scalar's requests go to. Before
  it, the page's own policy blocked a request to an API server on another origin, where the
  page had sent no policy at all. A templated URL, or one whose host is not a plain host and
  port, is left out, so a server entry cannot extend or end the source list.
- **Evidence:** `test_edge_guard.py::test_the_apps_api_servers_are_allowed_to_connect` failed
  before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none; D-462's row gains "and the app's API servers" if accepted.

## D-570 — The docs page may connect to its document's sign-in endpoints

- **Touches:** row 16 (`OPEN`), D-462, D-516.
- **Built:** `connect-src` also names the origins of each OAuth flow's `tokenUrl` and
  `refreshUrl`, and of each OpenID Connect discovery URL, in the security schemes of the app's
  own document. Before it, an OAuth password flow with a token endpoint on another origin could
  not sign in from the page, where the page had sent no policy at all. Arbitrary `https:` origins
  stay out. A token endpoint the page learns only from a discovery document is still blocked when
  it is on another origin, since the page's policy is written before the browser reads that
  document.
- **Evidence:** `test_edge_guard.py::test_the_token_endpoints_of_the_documents_oauth_schemes_are_allowed_to_connect`
  failed before the change; dropping the call, the `refreshUrl` key or the OpenID Connect branch
  each failed it.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none; D-462's row gains "and its document's sign-in endpoints" if accepted.

## D-571 — `connect_origins=` names origins the page cannot read from the app's document

- **Touches:** row 16 (`OPEN`), D-570.
- **Built:** `register_scalar_docs` and `scalar_docs` take `connect_origins`, more origins the
  page's `connect-src` names. The page reads security schemes from the app's own document only,
  so a page pointed at a document served elsewhere, or an OpenID Connect provider whose token
  endpoint is on another origin, had no way to sign in. Each entry must be a plain `http` or
  `https` origin; a path, another scheme, a template or a source-list separator is refused at
  registration as `configuration` (`scalar_docs_connect_origin`), since a silently dropped entry
  would leave the operator with a sign-in that fails in the browser.
- **Evidence:** `test_origins_named_for_another_document_are_allowed_to_connect` and
  `test_a_connect_origin_that_is_not_a_plain_origin_is_refused` (six entries) failed before the
  change. Dropping the origins from the policy, loosening the check to any parseable URL, or not
  passing them from the registration each failed a test.
- **Class:** `spec-gap`, from a review of the PR.
- **Proposed row:** none; D-462's row gains "and the origins `connect_origins=` names" if
  accepted.

---
