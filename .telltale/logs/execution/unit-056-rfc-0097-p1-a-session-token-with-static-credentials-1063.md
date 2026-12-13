# Unit 56 · RFC 0097 P1 — a session token with static credentials (#1063)

Branch `feat/s3-session-token`, PR #1063. §5.1, its tests and the S3 docs paragraph.

**Drift count: 0.** Two entries, D-471 and D-472: one `spec-gap`, one `discovery`.

## D-471 — `S3Client.initialize` takes `session_token` keyword-only

- **Touches:** row 14's field list; the signature's shape is not in the table.
- **Built:** `initialize(endpoint, access_key_id=None, secret_access_key=None, config=None, *,
  session_token=None)`, so no existing positional call changes meaning. `S3StartupHook`,
  `s3_lifecycle_step`, `S3Settings`, `S3RoutingCredentials` and `S3ConnectionOpts` carry it as a
  plain field.
- **Evidence:** `test_session_token_passed_with_the_pair` and
  `test_s3_startup_hook_initializes_client`.
- **Class:** `spec-gap`: the RFC names the parameter, not its position.
- **Proposed row:** none.

## D-472 — Only RustFS checks the session token

- **Touches:** §6's P1 integration test, "if either answers it; which one does is checked first".
- **Built:** both RustFS and floci answer STS `AssumeRole`. RustFS refuses an S3 call whose token
  is missing or wrong; floci accepts a wrong token, no token and an unknown key id. Upload,
  download and list with `AssumeRole` credentials run on both; the refusal of a pair without its
  token runs on RustFS only.
- **Evidence:** `test_temporary_credentials_upload_download_and_list` and
  `test_the_pair_without_its_token_is_refused`.
- **Class:** `discovery`: only probing the servers showed which one checks the token.

---
