# Unit 64 · RFC 0096 P2 — body caps (#1072)

Branch `feat/edge-body-caps`, PR #1072. §5.4: `max_body` and `body_limits` on the guard's existing
signature, the `Content-Length` refusal, the counting `receive`, the 413 and its
`Connection: close`, and the startup check over `body_limits` templates; the §6 tests,
including the real-uvicorn one, which lives in `tests/integration/test_forze_fastapi/` and
needs no Docker. Row 17 was `OPEN` and is settled here (D-581). Row 10 (`LOCKED`) is met as
written: the `Content-Length` refusal comes before the app is called, and the count holds no
byte. No `LOCKED` row was departed from.

**Drift count: 0.** Four entries, D-581 to D-584, all `spec-gap`.

## D-581 — `LoggingMiddleware` answers a `ClientDisconnect` with nothing and logs it at `info`

- **Touches:** row 17 (`OPEN`), §9's risk that inner logs see the dropped response, and §10.
- **Built:** a `ClientDisconnect` raised anywhere below `LoggingMiddleware`, from a body read or
  from a streaming response whose send failed, is logged once at `info` as
  `Client disconnected`, with the access-log fields. `http.status_code` is the status the app
  already sent, or null when it sent none. Nothing is sent, and the exception is not re-raised,
  so uvicorn logs no unhandled exception either. The line bypasses the access-log sampler, as
  the critical line it replaces did. A route whose body FastAPI reads into its parameters still
  turns the disconnect into a 400, which the guard drops and the access log records, as §9
  says.
- **Evidence:** `test_middleware_logging.py::TestLoggingMiddleware::test_a_client_disconnect_is_logged_as_one_and_answered_with_nothing`
  (before and after a response started) and
  `test_edge_guard.py::TestBodyCapsThroughAnApp::test_a_route_reading_the_stream_sees_a_disconnect_logged_as_such`
  failed before the change. Removing the branch, re-raising, or logging no status each fails
  one.
- **Class:** `spec-gap`: the row fixed the outcome, not the level, the reply, or whether the
  exception travels on.
- **Proposed row:** `ASSUMED` — **`LoggingMiddleware` logs a `ClientDisconnect` from below it
  once at `info` as `Client disconnected`**, with the status already sent or none, sends
  nothing, does not re-raise, and does not sample the line. Supersedes row 17. Awaiting the
  maintainer.

## D-582 — A cut after a started response is logged, and a body refusal logs a byte count

- **Touches:** row 18, §5.6's "each refusal is logged once", and §5.4's third bullet.
- **Built:** the `edge_body_too_large` line carries the declared `Content-Length`, or the bytes
  counted when the body passed the cap (the cap plus the read that passed it). A cut after the
  app started its response is logged the same way, though no 413 can be sent: the line is the
  only record of why that response ended unfinished.
- **Evidence:** `test_a_declared_length_over_the_cap_is_refused_before_the_app_runs`,
  `test_the_cut_is_logged_once_with_the_count` and
  `test_a_response_started_before_the_cut_ends_without_a_413`. Dropping the line after a
  started response, or logging no value for a declared length, each fails one.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-583 — Both 413s carry `Connection: close`

- **Touches:** row 11, which names the header for the 413 the count sends; §5.4's
  "Disconnect" says "the guard's 413".
- **Built:** the refusal of a `Content-Length` over the cap carries `Connection: close` on
  HTTP/1.0 and 1.1 as well. A client that sends no `Expect: 100-continue` uploads at once, and
  uvicorn would read that body to discard it after the refusal on a keep-alive connection.
  Neither 413 carries it on HTTP/2.
- **Evidence:** the `content-length` legs of
  `test_edge_guard_uvicorn.py::test_an_upload_past_the_cap_closes_the_connection_in_bounded_time_and_memory`,
  on h11 and httptools; with the header removed, all four legs fail, the drain taking the
  client past its 64 MiB bound. `test_an_http2_refusal_carries_no_connection_header`.
- **Class:** `spec-gap`.
- **Proposed row:** none; row 11 would read "either 413".

## D-584 — Only one plain decimal `Content-Length` is read

- **Touches:** §5.4, "a `Content-Length` the guard cannot parse is ignored here".
- **Built:** the refusal before the app reads the header only when it appears once and,
  stripped, is ASCII digits. `int()` alone would take a sign or `1_000`, and `str.isdigit()`
  takes `²`. A value with more digits than the interpreter converts is ignored too. Anything
  else is left to the count. A repeated header is ignored, not refused: h11 refuses
  conflicting values before the app runs, and the count caps the body either way.
- **Evidence:** `test_an_unreadable_declared_length_is_left_to_the_count` (`abc`, `1_000`,
  `+101`, `\xb2`, 5,000 nines). Calling `int()` on any single value fails it.
- **Class:** `spec-gap`.
- **Proposed row:** none.

---
