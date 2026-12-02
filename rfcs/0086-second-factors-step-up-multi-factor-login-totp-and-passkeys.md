# RFC 0086 — Second factors: step-up, multi-factor login, TOTP and passkeys

- **Status:** ✅ Complete — P1 shipped (#1005), P2 shipped (#1009), P3 shipped (#1013),
  P4 shipped (#1015), P5 shipped (#1016), P6 shipped (#1018). Six phases, one PR each (§12).
  The principal lock (#1025, #1031) fulfils row 74 on Postgres with `tx_route` set, as rows 81
  to 84 say; elsewhere a registration's count and insert stay separate writes.
  What stays out is in §8.
- **Scope:** One design for three issues that share their plumbing.
  - **An authentication context** (P1): how and when a session's holder last proved who they
    are, as RFC 8176 `amr` values and an `auth_time`. It rides on `AuthnIdentity`, the access
    token and the refresh token. A refresh never raises it, and a step-up guard,
    `RecentAuthRequired`, reads it.
  - **Reauthentication** (P2): a `reauthenticate` operation that checks one factor again for
    the current session and rotates that session with a new `auth_time`.
  - **TOTP and recovery codes** (P3): RFC 6238 in the standard library, enrolment, replay
    protection through a revision-checked last step, a secret sealed by the keyring, and keyed
    hashes for recovery codes. It also adds one table for short-lived single-use server state,
    `authn_challenges`, which P4 and P5 reuse.
  - **The multi-factor login** (P4): an MFA policy on `AuthnSpec` (`off`, `optional`,
    `required`) and a pending-login ticket between the factors. `mfa_challenge` and
    `mfa_verify` complete the login, and enrolment under `required` goes through the same
    ticket.
  - **WebAuthn passkeys** (P5, P6): a fourth credential family. Contracts in core, a verifier
    on Yubico's `fido2` behind a new `webauthn` extra, ceremonies with server-side single-use
    challenges, boot-time validation of the relying-party config, and a software authenticator
    for tests. Then the kit operations and routes, and passkeys as a second factor and as a
    reauthentication factor.

  With the default `MfaPolicy()`, no new operation registers and no route, table or secret is
  needed. The only visible change is two extra access-token claims and a longer refresh token
  (§5.10). Breaking for implementers: `TokenLifecyclePort` gains `reissue_tokens` (P2) and
  `AuthnPort` gains `authenticate_with_webauthn` (P5). Not covered: TOTP as the sole factor,
  attestation verification, SMS or e-mail codes, mapping an external IdP's `amr`, two-factor
  step-up, and remembered devices (§8).
- **Related:**
  - [`contracts/authn/specs.py`](../src/forze/application/contracts/authn/specs.py)
    (`AuthnMethod` `:11`, `AuthnSpec` `:18`),
    [`ports/authn.py`](../src/forze/application/contracts/authn/ports/authn.py) (`AuthnPort`,
    whose docstring names WebAuthn as a non-breaking addition, `:22`),
    [`ports/lifecycle.py`](../src/forze/application/contracts/authn/ports/lifecycle.py)
    (`TokenLifecyclePort`),
    [`value_objects/identity.py`](../src/forze/application/contracts/authn/value_objects/identity.py)
    and [`value_objects/assertion.py`](../src/forze/application/contracts/authn/value_objects/assertion.py),
    [`events.py`](../src/forze/application/contracts/authn/events.py) (`AuthnEventKind`,
    `login_digest`);
  - [`integrations/authn/orchestrator.py`](../src/forze/application/integrations/authn/orchestrator.py)
    (the password path `:157-237`, its lockout reset `:224`) and
    [`lockout.py`](../src/forze/application/integrations/authn/lockout.py) (`record_failure`
    `:345`, `record_success` `:368`);
  - [`forze_identity/authn/services/access_token.py`](../src/forze_identity/authn/services/access_token.py)
    (`AccessTokenClaims` `:99`, the flat-claim cache rule `:42`, `:322-329`),
    [`services/_hmac_token.py`](../src/forze_identity/authn/services/_hmac_token.py),
    [`adapters/token_lifecycle.py`](../src/forze_identity/authn/adapters/token_lifecycle.py)
    (`issue_tokens` `:105`, `refresh_tokens` `:306`),
    [`verifiers/forze_jwt_token.py`](../src/forze_identity/authn/verifiers/forze_jwt_token.py),
    [`domain/models/session.py`](../src/forze_identity/authn/domain/models/session.py),
    [`adapters/password_reset.py`](../src/forze_identity/authn/adapters/password_reset.py) (the
    single-use token precedent),
    [`adapters/credential_deactivation.py`](../src/forze_identity/authn/adapters/credential_deactivation.py),
    [`execution/deps/configs.py`](../src/forze_identity/authn/execution/deps/configs.py)
    (peppers and the reused-secret refusal);
  - [`forze_kits/aggregates/authn/handlers/handlers.py`](../src/forze_kits/aggregates/authn/handlers/handlers.py)
    (`AuthnPasswordLogin` `:50`), [`factories.py`](../src/forze_kits/aggregates/authn/factories.py)
    (`build_authn_registry`), [`operations.py`](../src/forze_kits/aggregates/authn/operations.py),
    [`dto.py`](../src/forze_kits/aggregates/authn/dto.py);
  - [`forze_fastapi/routes/authn.py`](../src/forze_fastapi/routes/authn.py)
    (`_cookie_token_endpoint` `:116`, `attach_authn_routes` `:450`) and
    [`security/cookies.py`](../src/forze_fastapi/security/cookies.py) (`apply` `:109`);
  - [`integrations/crypto/codec.py`](../src/forze/application/integrations/crypto/codec.py)
    (`_aad` `:277`), [`crypto/wiring.py`](../src/forze/application/integrations/crypto/wiring.py),
    [`contracts/crypto/ports.py`](../src/forze/application/contracts/crypto/ports.py)
    (`BytesCipherPort`);
  - [`contracts/cache/ports.py`](../src/forze/application/contracts/cache/ports.py),
    [`contracts/counter/ports.py`](../src/forze/application/contracts/counter/ports.py);
  - [`hooks/authn/plans.py`](../src/forze/application/hooks/authn/plans.py) (`AuthnRequired`);
  - [`forze_mock/adapters/identity/authn.py`](../src/forze_mock/adapters/identity/authn.py);
  - [`pages/docs/integrations/authn.md`](../pages/docs/integrations/authn.md),
    [`identity-tenancy-enc/identity.md`](../pages/docs/identity-tenancy-enc/identity.md) and
    [`recipes/provision-identity-postgres.md`](../pages/docs/recipes/provision-identity-postgres.md);
  - RFC 8176 (`amr` values), RFC 6238 and RFC 4226 (TOTP, HOTP), RFC 9470 (step-up, the
    `insufficient_user_authentication` error), W3C WebAuthn Level 3 §7.1–7.2 (ceremony
    verification), [RFC 0080](0080-shipped-schema-migrations-for-forze-owned-tables.md)
    (schema for forze-owned tables), [RFC 0081](0081-authentication-eligibility-without-an-authorization-plane.md)
    (eligibility).
- **Discussion:** [#988](https://github.com/morzecrew/forze/issues/988) (multi-factor login),
  [#987](https://github.com/morzecrew/forze/issues/987) (TOTP),
  [#986](https://github.com/morzecrew/forze/issues/986) (passkeys).

---

## 1. Summary

- **The context comes first, because everything else writes or reads it.** `AuthnContext`
  holds the `amr` values, the `auth_time` and the issuer's session id. A verifier sets it on
  `VerifiedAssertion`, the orchestrator copies it onto `AuthnIdentity.context`, and every
  transport that binds the identity carries it with no change. The access token gains `amr`
  and `auth_time`. The refresh token carries them in a second segment covered by its digest,
  so a refresh copies them and a Postgres app adds no column (§5.1).
- **Step-up is a guard and an operation.** `RecentAuthRequired(max_age, amr=...)` refuses an
  identity whose last check is too old or used none of the named methods. `reauthenticate`
  checks one factor and rotates the current session the way a refresh does, with the new
  context (§5.2, §5.3).
- **TOTP and recovery codes are the first second factor.** The algorithm is about twenty lines
  of the standard library, tested against RFC 6238 Appendix B. The last accepted step is
  updated by a revision-checked write, so of two concurrent requests with one code exactly one
  passes. The secret is sealed through the keyring with no tenant, because the field codec
  binds the invocation's tenant and enrolment and login run under different ones (§5.5).
- **The multi-factor login is a ticket and two operations.** With a policy other than `off`,
  a passed first factor no longer completes the login: `password_login` answers with a ticket,
  and `mfa_verify` checks the second factor and issues the tokens in the login's own
  transaction scope. The step that completes the login resets the lockout window. Without that
  rule, a password holder resets the counter between TOTP guesses (§5.6).
- **Passkeys are a fourth family, shaped like passwords.** forze writes the verification
  order itself over `fido2`'s parsers, and consumes each ceremony before verifying it. A
  passkey with user verification carries `mfa` and completes a `required` login alone, unless
  the policy says otherwise (§5.7, §5.8).

## 2. Motivation

**A second factor has nowhere to go.** `AuthnPasswordLogin` verifies the password and issues
tokens in one call: `authenticate_with_password`, then `issue_tokens` inside `self.tx()`
(`handlers.py:64-77`). Nothing records "the first factor passed, the second is pending", no
spec or principal says a second factor is required, and an issued token does not say how its
holder authenticated. The access token carries `iss`, `aud`, `sub`, `iat`, `exp` and, when
configured, `tid`, `sid`, `fam` and `pep` (`access_token.py:99-113`). `AuthnIdentity` carries
the principal and an actor (`identity.py:11-24`). A handler therefore cannot ask for a recent
strong check before a destructive operation.

**Apps rebuild the ceremonies beside forze, and lose what the password path has.** An app
that wants passkeys today stores challenges, credentials and sign counters in its own tables
and calls `TokenLifecyclePort.issue_tokens` by hand (#986). That path skips the lockout guard,
the authn events and the eligibility check, which `AuthnOrchestrator.authenticate_with_password`
applies in one place (`orchestrator.py:157-237`). TOTP is the same story with subtler
mistakes: a comparison that is not constant-time, a code accepted twice in its window, a
secret stored in plain text (#987).

**The case behind all three** is a small self-hosted admin app run by one operator or a small
team. One stolen session can do everything there, so a passkey, or a re-check before the few
destructive actions, is cheap and worth it.

## 3. Current state

### 3.1 The authn flow, and where a factor would go

- **Verification and resolution are separate seams.** A verifier per credential family emits
  a `VerifiedAssertion` (issuer, subject, `claims`), the principal resolver turns it into an
  `AuthnIdentity`, and the eligibility port gates the principal (`orchestrator.py:199-202`).
  The resolvers build the identity from the principal id alone, for example
  `AuthnIdentity(principal_id=principal_id)` (`resolvers/jwt_native_uuid.py:41`), and apps
  write their own. A field that resolvers must fill would break every custom resolver; one the
  orchestrator attaches after resolution, as it already attaches `actor`
  (`orchestrator.py:255-262`), does not.
- **The password path owns lockout and events.** The lockout is checked against
  `login_digest(login)` before verification, so unknown logins lock exactly like real ones
  (`:175-197`). A credential-shaped failure records a failure and emits `LOGIN_FAILED`
  (`:204-221`). Success **resets** the window bucket and emits `LOGIN_SUCCEEDED`
  (`:223-231`). `record_success` replaces the current bucket with 0 (`lockout.py:368-381`).
- **Login checks the password outside the transaction.** "Hashing inside one would hold a
  connection for the whole hash" (`handlers.py:70-71`). Only `issue_tokens` runs in the
  `tx_scope` on `tx_route` (`factories.py:120-126`), so an issue's locking eligibility read
  holds until the session commits.
- **`change_password` re-checks the current password with no lockout**
  (`password_lifecycle.py:110-140`). A stolen session can therefore guess the current password
  through it at Argon2 speed. This RFC does not change it (§8), but `reauthenticate` does not
  copy it.

### 3.2 Tokens, sessions and refresh

- **A session row per rotation.** `issue_tokens` creates a `Session` (principal, tenant,
  family, refresh digest, expiry) and signs an access token whose `sid` names it
  (`token_lifecycle.py:105-182`). `refresh_tokens` finds the old row by the refresh token's
  peppered HMAC digest, creates a new row in the same family from the old row's fields, marks
  the old one rotated, and applies reuse detection and its grace (`:306-443`).
- **Three call sites issue tokens**: password login (`handlers.py:75`), the tenant switch,
  which re-mints from the bound identity (`aggregates/tenancy/handlers.py:101`), and the mock
  lifecycle (`forze_mock/adapters/identity/authn.py:477`).
- **The verify cache holds flat claims only.** A verified token's claims are reused for up to
  `verify_cache_ttl` only when every value is a `str`, `int`, `float` or `None`
  (`access_token.py:42`, `:322-329`), because the caller gets a shallow copy. An array claim
  such as `amr` would turn caching off for every token that carries one.
- **The JWT verifier hands every claim to the assertion** (`claims=dict(claims)`,
  `forze_jwt_token.py:83-91`) and, with session binding, refuses a token whose session row is
  revoked or rotated (`:134-138`).
- **The refresh token is opaque**: `base64url(32 random bytes)`, and its digest is
  `HMAC-SHA-256(pepper, raw bytes)`, which "must stay byte-identical across releases"
  (`_hmac_token.py:27-51`).
- **Adding a field to `Session` is a migration.** Postgres refuses at startup a document whose
  declared fields lack columns (`validate_schema.py:167-188`; `required_column_missing` in
  `lifecycle/owned_schema.py:31-46`).

### 3.3 Storage primitives for short-lived single-use state

- **The cache cannot consume once.** `CachePort` offers `get`, `get_many`, `exists`, `set*`
  with a per-entry `ttl`, and `delete*` (`cache/ports.py:14-94`). Get-then-delete is two calls,
  and two concurrent readers both get. A search of `src/forze/application/contracts` for
  `getdel`, `set_if_absent`, `setnx`, `nx=True`, `def pop`, `def consume` and `def take` finds
  only the queue port's `consume`.
- **The counter is atomic but holds integers.** `incr` returns the new value, a `ttl` starts
  when an increment creates the counter, and every backend but a Postgres table without its
  `expires_at` column can expire (`counter/ports.py:1-36`). It can mark something used, but it
  cannot hold a challenge or express "greater than the last accepted step".
- **Documents give single use by revision.** `DocumentCommandPort.update(id, rev, dto)` is
  revision-conditional, and the password reset is the precedent: a row with the token's HMAC
  digest, `expires_at` and `used_at`, consumed "rev-conditional (optimistic concurrency)
  against double use" (`password_reset.py:255-320`, `models/reset.py`).
- **Field encryption binds the invocation's tenant.** The encrypting codec's AAD is
  `"{label}|field={field}|tenant={tenant_id}"` (`codec.py:277-290`), and the Postgres document
  factory passes `ctx.inv_ctx.get_tenant` as the tenant provider for every spec, tenant-aware
  or not (`postgres/execution/deps/factories/document.py:89`). A spec that declares encrypted
  fields without a keyring is refused at wiring (`crypto/wiring.py:79-92`). The identity
  documents are read before any tenant is bound (`application/constants.py:20`).

### 3.4 Transports and the identity

- The FastAPI security middleware binds `authn_res.identity` as the verifier and orchestrator
  produced it (`middlewares/security.py:224`), and `InvocationContext.bind_identity` stores
  that object (`execution/context/invocation.py:361`).
- MCP rebuilds an identity from its own token (`forze_mcp/auth.py:171`). The Temporal codec
  and the Inngest context carry a principal and actor ids only
  (`forze_temporal/interceptors/codecs.py:76-123`). A durable run executes as a configured
  service identity, verified by an API key or not at all
  (`forze_kits/integrations/durable/operation_bridge.py:114-140`). A field on `AuthnIdentity`
  therefore reaches HTTP handlers and is absent across those boundaries.
- The cookie carrier sets a cookie only for a token present in the response
  (`security/cookies.py:116-138`), and login, refresh and logout apply the access cookie's
  CSRF gate first (`routes/authn.py:116-165`).

### 3.5 What forze lacks, by search

Run over `src/` with `grep -rnil`:

| Pattern | Hits |
|---|---|
| `mfa` | none |
| `second.factor\|multi.factor\|two.factor\|2fa` | `forze_dst/misuse.py` only ("second factory") |
| `totp\|hotp\|otpauth` | only `snapshotPort` substrings in the search contracts |
| `webauthn\|passkey\|fido` | only the `AuthnPort` docstring |
| `"amr"\|\bamr\b`, `auth_time` | none |
| `recovery.code` | none |
| `step.up\|reauthenticat\|recent_auth\|max_age` | unrelated: cookie `Max-Age`, the Telegram widget's `auth_date` age, cache and mailbox ages |

forze has no second factor, no pending login, no authentication context and no step-up guard.
The orchestrator's external-IdP verifiers set no `amr` or `auth_time` either.

### 3.6 Packaging

- `cryptography` is a core dependency (`pyproject.toml` `dependencies`), locked at 50.0.2. The
  identity plane is the `authn` extra (`argon2-cffi`, `email-validator`, `pyjwt[crypto]`).
- On PyPI on 2026-11-30, `webauthn` (py_webauthn) 3.0.1 requires `pyasn1`, `pyasn1-modules`,
  `cbor2`, `cryptography>=49` and `pyOpenSSL`. `fido2` 2.2.1 requires `cryptography>=2.6,<52`
  and nothing else outside an optional `pcsc` extra.
- `forze_mock` may not import `forze_identity` (import-linter, "forze_mock never imports a
  sibling integration package").
- Every new authn `DepKey` must be claimed in the conformance manifest. The identity plane's
  keys sit in the `no-engine-matrix` exemption group, since forze_identity runs over whichever
  document store the app wired (`pyproject.toml:813-840`).

## 4. Goals / Non-goals

**Goals**

- Every issue's security requirements and acceptance criteria, except where §5.10 records a
  departure and its reason.
- An app with the default policy behaves as before: same routes, same OpenAPI, same tables,
  same login responses.
- The second-factor path reuses the password path's lockout, events, eligibility and
  transaction scope, in one place each.
- Each phase ships on its own and is one PR.

**Non-goals**

- **An authorization model for step-up.** The guard reads the context. Which operations need
  it is the app's call.
- **A UI.** forze returns WebAuthn options JSON and the `otpauth://` URI. Rendering the QR code
  and calling `navigator.credentials` are the client's job.
- **A restricted "enrolment session".** Under `required`, enrolment rides the ticket (§5.6).
- **Generic factor plug-ins.** The factors are password, TOTP, recovery codes and passkeys. A
  fifth one is a future RFC.

## 5. Design

### 5.1 The authentication context (P1)

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnContext:
    """How and when the credential's holder last proved who they are."""

    amr: frozenset[str] = frozenset()
    """RFC 8176 authentication method references (``pwd``, ``otp``, ``hwk``, ``swk``, ``mfa``,
    and the private ``recovery``)."""

    auth_time: datetime | None = None
    """When the oldest factor of that check passed; timezone-aware, whole seconds."""

    session_id: str | None = None
    """The issuer's session, when it has one (forze: the access token's ``sid``)."""


class AuthnIdentity:  # existing
    ...
    context: AuthnContext | None = attrs.field(default=None, eq=False)


class VerifiedAssertion:  # existing
    ...
    context: AuthnContext | None = attrs.field(default=None)
```

- **Who sets it.** The verifier sets `VerifiedAssertion.context`, since it alone knows what it
  verified. The orchestrator copies it onto the resolved identity, as it attaches `actor`:
  - the **password** path defaults it to `amr={"pwd"}`, `auth_time=utcnow()` when the
    verifier left it unset, so a custom password verifier needs no change;
  - the **token** path copies `assertion.context`. `ForzeJwtTokenVerifier` builds one only
    when the token carries `amr` or `auth_time`, from those and `sid`. A token carrying `sid`
    alone reads as no context in P1; P2 changes that one case (§5.3). An external verifier
    leaves it `None`;
  - the **API-key** path sets none. A key is not an interactive check, so it never passes
    step-up.
- **Equality ignores it** (`eq=False`). Two identities of one principal and actor stay equal
  however they authenticated, and hashing is unchanged.
- **The access token** gains `amr` (an array of strings, sorted) whenever the identity has a
  context, and `auth_time` (whole Unix seconds) only when that context has one.
  `AccessTokenClaims` gains both as `NotRequired`. From P2, a context holding only a session
  id (§5.3) is written as none.
- **The verify cache** learns one more value shape: any claim that is a list of strings (`amr`,
  and a list `aud` too), stored as a tuple and returned as a fresh list on every hit, so
  caching stays on for tokens that carry one.
- **The JWT verifier** refuses as `invalid_access_token` a malformed `amr` (not a list of at
  most 8 strings of at most 32 characters) or `auth_time` (not a finite integer).
- **The refresh token carries the context, and its digest covers it.**

  ```text
  today:  <b64url(32 random bytes)>
  P1:     <b64url(32 random bytes)>.<b64url(compact JSON {"amr": [...], "at": <unix s>})>

  digest  HMAC-SHA-256(pepper, random)                      a token minted before P1, unchanged
          HMAC-SHA-256(pepper, random || b"." || ctx json)  a token minted from P1 on
  ```

  - **Integrity.** A refresh finds the session by the presented token's digest, so a changed or
    stripped context segment misses the row and answers `Invalid refresh token`.
  - **Shape.** The `at` member is left out when the context has no `auth_time`. Both parts of
    the new format must be canonical unpadded base64url, so `seg.`, `seg=`, `random=.seg` and
    extra dots never refresh like the real token. The pre-P1 format keeps its lenient decode,
    so its digests do not change.
  - **Malformed input.** A refresh token that decodes in neither format answers
    `Invalid refresh token`, never a 500.
  - **Old tokens.** A token minted before P1 has no segment and refreshes into tokens with no
    context.
  - **Rotation.** The new session is created from the old row's fields, as today, and the new
    refresh token carries the same context bytes.
- **Nothing but a factor check sets the context.** Login (P1), `reauthenticate` (P2) and
  `mfa_verify` (P4) write a new one. Refresh copies it from the presented token, and the tenant
  switch copies it from the caller's own bound identity, so neither raises `amr` nor moves
  `auth_time`. `issue_tokens` with an identity that has no context issues tokens with no
  context, and step-up reads that as "no check".
- **The `amr` values:**

  | Factor | `amr` |
  |---|---|
  | password | `pwd` |
  | TOTP | `otp` |
  | recovery code | `recovery` (private: RFC 8176 registers none) |
  | passkey, backup-eligible flag clear | `hwk` |
  | passkey, backup-eligible flag set | `swk` |
  | passkey with user verification | adds `mfa` |
  | a login completed with two factors | the union of both, plus `mfa`; `auth_time` is the first factor's |

  The backup-eligible flag is self-reported without attestation, so `hwk` means "a
  device-bound key", not "proven hardware" (§9).
- **Mock.** `MockTokenLifecyclePort` stores the context on its in-memory sessions, puts it in
  its tokens, and copies it on refresh. Mock-backed app tests can then exercise step-up.

### 5.2 The step-up guard (P1)

```python
@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class RecentAuthRequired(BeforeFactory):
    """Require a bound identity whose last check is recent and used an accepted method."""

    max_age: timedelta
    amr: frozenset[str] = frozenset()   # any one of these; empty accepts any method

    def to_step(self, *, step_id: StrKey = "authn.recent", ...) -> BeforeStep: ...
```

- It lives in `forze.application.hooks.authn` beside `AuthnRequired`. Its step requires the
  `authn.principal` capability and runs at priority 20, after `AuthnRequired` (10) and before
  authorization (`AuthzBeforeAuthorize`, 50).
- It refuses, in this order:
  1. no bound identity: `auth_required`, as `AuthnRequired` does;
  2. a delegated identity: the human at the keyboard did not re-check, an agent did;
  3. no context or no `auth_time`;
  4. an `auth_time` more than the token leeway (10 s) in the future;
  5. `utcnow() - auth_time > max_age`;
  6. `amr` given and disjoint from the context's.

  Cases 2 to 6 raise `exc.authentication("Recent authentication required",
  code="insufficient_user_authentication")`, the error name RFC 9470 gives step-up. It is a
  401 by its kind. An app whose client refreshes on every 401 maps the code to 403 through
  `ErrorRendering.status_by_code`, which exists for this (§9).
- An identity bound by MCP, Temporal, Inngest or a durable run has no context (§3.4), so the
  guard refuses it. It fails closed off HTTP.

### 5.3 Reauthentication (P2)

```python
PasswordFactor = attrs-frozen(password: str (repr=False))
TotpFactor = attrs-frozen(code: str (repr=False))                    # P3
RecoveryCodeFactor = attrs-frozen(code: str (repr=False))            # P3
WebAuthnAssertionCredentials = attrs-frozen(ceremony_id, credential)  # P5
FactorCredentials = PasswordFactor | TotpFactor | RecoveryCodeFactor | WebAuthnAssertionCredentials


class ReauthenticationPort(Protocol):
    def reauthenticate(
        self, identity: AuthnIdentity, credentials: FactorCredentials
    ) -> Awaitable[AuthnContext]:
        """Check one factor of identity's principal; return the context of that check."""


class TokenLifecyclePort(Protocol):  # existing, gains:
    def reissue_tokens(self, identity: AuthnIdentity) -> Awaitable[IssuedTokens]:
        """Rotate the session ``identity.context.session_id`` names into a new session of the
        same family carrying ``identity.context``, as a refresh rotates one."""
```

- **The handler** (`AuthnReauthenticate`, kernel op `reauthenticate`, `POST /reauthenticate`)
  works in four steps:
  1. it requires an own identity (`require_own_identity`);
  2. it refuses one without a session id with `reauthentication_unavailable`, since an API key
     or an external IdP token has no forze session to rotate;
  3. it calls the port **outside** the transaction, as login hashes outside it;
  4. it runs `reissue_tokens(attrs.evolve(identity, context=new))` inside `tx_scope`.

  In cookie mode the route uses `_cookie_token_endpoint`, so the CSRF gate runs and both
  cookies rotate.
- **Sessions minted before P1.** Their access tokens carry `sid` but no `amr`, and their
  refresh tokens have no context segment. As P1 reads such a token, the identity has no
  context and no session id, and a refresh never adds one. Such a session could therefore
  never reauthenticate, however long its family keeps rotating.
  - So P2 makes `ForzeJwtTokenVerifier` build `AuthnContext(session_id=sid)` for a token
    that carries `sid` alone: no `amr`, no `auth_time`.
  - The guard still refuses it (no `auth_time`), but `reauthenticate` can rotate it into a
    session with a full context.
  - Issuing writes such a context as none, so a tenant switch does not mint `"amr": []`.
- **The identity adapter** (`ReauthenticationAdapter`). Wiring refuses it without a
  `LoginLockoutGuard` unless the app passes `acknowledge_no_lockout=True`, so it never repeats
  `change_password`'s unthrottled re-check (§3.1).
  1. It checks the lockout on a principal key, `login_digest(f"principal:{principal_id}")`.
     A locked key raises `login_locked` (429) before any check.
  2. It checks the factor for the principal. For a password, it finds the principal's active
     account and verifies the hash; with no account, it verifies against
     `password_svc.timing_dummy_hash()` and refuses, as the Argon2 verifier does for an unknown
     login (`argon2_password.py:84`).
  3. A failure records a lockout failure and emits `LOGIN_FAILED` with
     `details={"stage": "reauthenticate", "factor": ...}`, then raises the uniform
     `invalid_credentials`.
  4. Success resets the principal key, emits `REAUTHENTICATED`, and returns
     `AuthnContext(amr=<that factor's values>, auth_time=utcnow(), session_id=<unchanged>)`.
- **`amr` is replaced, not merged.** A merge would let a password re-check now satisfy
  `RecentAuthRequired(amr={"otp"})` with an OTP from hours ago, because one `auth_time` cannot
  say which method in a merged set was recent.
- **`reissue_tokens`** reads the named session under a lock in the transaction and refuses
  (`session_revoked`) one that is missing, revoked, rotated, of another principal, or expired.
  It refuses a delegated identity (`delegate_denied`), as `issue_tokens` does. It holds the
  epoch and checks eligibility as an issue does. It then creates the successor row in the same
  family and tenant, marks the old row rotated into it, and signs a token with the new context.
  The old access token's session is now rotated, so session binding refuses it. Reuse detection
  and its grace apply to the old refresh token exactly as after a refresh.
- **Reauthentication factors** are password, TOTP (P3) and passkeys (P6). Recovery codes are
  not one: they replace a lost device at login, they are not a routine re-check, and spending
  them on step-ups would empty the set.
- **Registration.** The op registers only when `AuthnSpec.mfa.reauthentication` is true (it
  defaults to false), so an existing app's routes and OpenAPI do not change. `AuthnDepsModule`
  wires `ReauthenticationDepKey` for the routes whose spec asks for it.

### 5.4 The challenge store (P3)

There is one tenant-unaware document, `authn_challenges`, for every short-lived single-use
server-side state in this RFC:

```python
ChallengeKind = Literal[
    "totp_enrolment", "mfa_ticket", "webauthn_registration", "webauthn_login", "webauthn_assertion"
]

class AuthnChallenge(Document):          # immutable unless marked
    kind: ChallengeKind
    token_digest: str                    # HMAC-SHA-256 under challenge_token_pepper
    principal_id: UUID | None            # None only for a discoverable passkey login
    expires_at: datetime
    payload: dict[str, Any]              # small; the sealed TOTP secret, the WebAuthn challenge, ...
    attempts: int = 0                    # mutable
    used_at: datetime | None = None      # mutable
```

- **Tokens** come from an `HmacTokenService` with its own `challenge_token_pepper`: 32 random
  bytes, base64url. A token is looked up by its digest (unique index), and the digest is then
  compared with the row's by `hmac.compare_digest`, as reset tokens are.
- **`find_live(kind, token)`** returns the row only if the kind matches, `used_at` is unset and
  `expires_at` is in the future. Anything else is "no row", so callers raise one uniform error.
- **`claim_attempt(row, budget)`** is a revision-checked `attempts + 1`, refused at the budget,
  and returns the row as written. A stale write means a concurrent attempt took the slot, and
  is refused too.
- **`consume(row)`** is a revision-checked write of `used_at`, given the latest row the caller
  holds: after a claim, the row `claim_attempt` returned, never the one first read, whose
  revision the claim has moved. Of two concurrent consumers, exactly one wins.
- **`purge_expired(limit)`** deletes up to `limit` rows past `expires_at` (indexed). A lifecycle
  background step that P3 ships calls it (row 37).
- The spec is `sensitive=True`, with the cache and history forbidden through
  `forbid_cache_and_history`, and it joins `AUTHN_TENANT_UNAWARE_DOCUMENT_SPEC_NAMES`.

### 5.5 TOTP and recovery codes (P3)

**Contracts** (`forze.application.contracts.authn`):

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class TotpEnrolment:
    enrolment_id: str = attrs.field(repr=False)   # a challenge token, single use
    secret: str = attrs.field(repr=False)         # base32, no padding; returned only here
    uri: str = attrs.field(repr=False)            # otpauth://totp/<issuer>:<account>?secret=...
    expires_at: datetime


class TotpLifecyclePort(Protocol):
    def begin_enrolment(self, identity, *, account: str | None = None) -> Awaitable[TotpEnrolment]: ...
    def confirm_enrolment(self, identity, enrolment_id: str, code: str) -> Awaitable[None]: ...
    def disable(self, identity) -> Awaitable[None]: ...
    def reset(self, principal_id: UUID) -> Awaitable[None]: ...          # admin


class TotpVerifierPort(Protocol):
    def verify_totp(self, principal_id: UUID, code: str) -> Awaitable[VerifiedAssertion]: ...


class RecoveryCodesPort(Protocol):
    def generate(self, identity) -> Awaitable[Sequence[str]]: ...       # shown once; revokes the old set
    def consume(self, principal_id: UUID, code: str) -> Awaitable[None]: ...
    def remaining(self, identity) -> Awaitable[int]: ...
```

**The algorithm** (`forze_identity.authn.services.totp`, standard library only):

- `HOTP(K, C) = truncate(HMAC(K, C as 8-byte big-endian)) mod 10^digits`, with RFC 4226
  dynamic truncation; `T = floor(unix_now / period)`.
- The defaults are SHA-1, 6 digits and 30 s, since SHA-1 is the one algorithm every
  authenticator app supports. SHA-256 and SHA-512 are allowed, digits 6 to 8.
- The window is ±1 step by default, configurable from 0 to 2.
- The secret comes from `secrets.token_bytes` and is as long as the hash's output: 20, 32 or
  64 bytes, so never under 160 bits.
- The URI is `otpauth://totp/<issuer>:<account>?secret=<b32>&issuer=<issuer>&algorithm=…
  &digits=…&period=…`, with the label and parameters percent-encoded. `account` defaults to the
  principal's password-account login, or its id when it has none.

**Verification of a code for a principal:**

1. The input is normalized (spaces removed), and anything but exactly `digits` ASCII digits is
   refused. Every refusal below is the same `invalid_credentials`, and each counts toward the
   lockout of the caller's key.
2. The principal's active `TotpCredential` is read, and its secret unsealed.
3. Codes are computed for every step in `[T - w, T + w]` and compared with the input by
   `hmac.compare_digest`. The matched step is `s`.
4. `s <= last_step` is refused. That refuses a code used once, and any earlier code in the
   window once a later one was used.
5. `update(id, rev, last_step=s)` is revision-checked. A stale write means a concurrent
   request with the same code won, and is refused. Of two concurrent requests, exactly one
   passes.

**Documents** (tenant-unaware, `sensitive=True`, cache and history forbidden):

- `TotpCredential`: `principal_id` (unique index), `secret` (sealed), `algorithm`, `digits`,
  `period`, `last_step`, `is_active`, and `created_at` from the document.
  - **A row exists only once confirmed.** A pending enrolment is an `authn_challenges` row of
    kind `totp_enrolment`, whose payload holds the sealed secret and the parameters, and which
    expires after `enrolment_ttl` (10 minutes).
  - `confirm_enrolment` requires the challenge to belong to the identity's principal and a
    valid code at a step above none. It then consumes the challenge and creates the row with
    `last_step=s`, moving the sealed secret over without re-sealing it.
  - `begin_enrolment` refuses while an active credential exists (`totp_already_enrolled`), so
    the user disables first.
  - `disable` and `reset` delete the row, so no sealed secret lingers. The principal
    deactivation cascade sets `is_active=False`, as it does for passwords and API keys.
- `RecoveryCodeSet`: `principal_id` (unique index) and `codes: list[{digest, used_at}]`.
  - `generate` writes ten new entries over the old set, so the old codes stop working at once.
  - `consume` computes the code's HMAC once and compares it with **every** unused entry by
    `compare_digest`, with no early exit. It then marks the match used with a revision-checked
    write, re-reading once on a stale write: a concurrent use of another code is not a failure
    of this one.

**Codes:** ten of them, each ten Crockford base32 characters (50 bits), shown as
`XXXXX-XXXXX`. Input is uppercased, separators are dropped, and `O`, `I` and `L` read as `0`,
`1` and `1`. The keyed hash is HMAC-SHA-256 under `recovery_code_pepper`. Using one emits
`RECOVERY_CODE_USED`.

**The secret at rest:**

- It is sealed by the keyring's `BytesCipherPort.encrypt(secret, tenant=None,
  aad=b"forze:authn:totp|principal=" + principal_id)`, not through `FieldEncryption`.
- The field codec would seal it under the tenant bound at enrolment and open it with the tenant
  bound at login: none, since the identity documents are read before a tenant is bound. The
  AAD would then differ and every login would fail (§3.3).
- Sealing with no tenant keeps one key for a principal-level credential, which is what the
  identity documents already are.
- **Wiring refuses TOTP without `KeyringDepKey`** (`configuration`, `totp_keyring_missing`)
  unless `TotpConfig(acknowledge_plaintext=True)`, the name the rotating credential store and
  the archive exporter already use.
- A sealed adapter refuses to read a plain-text row, and a plain-text adapter refuses a sealed
  one, so a development row never reaches production silently.

**The fresh check.** Disabling TOTP and generating recovery codes need a fresh check (#987).
Their kit operations carry `RecentAuthRequired(max_age=TotpConfig.recheck_window)` (5
minutes). The check is a login, or a `reauthenticate` with any factor, TOTP included, within
that window. The port methods take only the identity (§5.10).

**Lockout.** Failures count on the caller's key: the principal key from §5.3 for confirming
an enrolment and for reauthentication, and the ticket's key in the multi-factor login (§5.6).
TOTP codes hold about 20 bits, so the lockout is part of the design, not an option: the TOTP
adapter, like the reauthentication adapter (§5.3), refuses wiring without a
`LoginLockoutGuard` unless the app passes `acknowledge_no_lockout=True`.

**Operations and routes** (registered when `"totp"` or `"recovery_code"` is in
`AuthnSpec.mfa.factors`):

| Op | Route | Guard |
|---|---|---|
| `totp_enrol` | `POST /totp/enrolment` | `AuthnRequired` |
| `totp_confirm` | `POST /totp/enrolment/confirm` (204) | `AuthnRequired` |
| `totp_disable` | `DELETE /totp` (204) | `RecentAuthRequired` |
| `totp_reset` | `DELETE /admin/principals/{id}/totp` (204) | `admin_guards` |
| `generate_recovery_codes` | `POST /recovery-codes` (201) | `RecentAuthRequired` |
| `count_recovery_codes` | `GET /recovery-codes` | `AuthnRequired`, a query |

The responses carrying the secret, the URI or the codes are, like token responses, body
material that the stock logging middleware never logs.

### 5.6 The multi-factor login (P4)

**The policy** (core, framework-free; `AuthnSpec.mfa`; each phase adds its own fields):

```python
MfaMode = Literal["off", "optional", "required"]
SecondFactor = Literal["totp", "webauthn", "recovery_code", "password"]

@attrs.define(slots=True, kw_only=True, frozen=True)
class MfaPolicy:
    mode: MfaMode = "off"                                    # P4
    factors: frozenset[SecondFactor] = frozenset()           # P3: offered factors; drives registration
    reauthentication: bool = False                           # P2: registers `reauthenticate`
    passkey_uv_satisfies_mfa: bool = True                    # P4
    ticket_ttl: timedelta = timedelta(minutes=5)             # P4: 0 < ttl <= 15 min
    ticket_attempts: int = 3                                 # P4: 1..10
```

The policy refuses at construction, with `configuration` and code `mfa_policy_unsatisfiable`:

- a mode other than `off` whose `factors` hold nothing that can be asked of a principal
  (`totp`, `webauthn` or `password`). Recovery codes alone never trigger a second factor, so
  `{"recovery_code"}` would turn the mode into a no-op;
- `required` whose `factors` hold nothing a principal can **enrol** at login (`totp`, or
  `webauthn` from P6). An unenrolled principal could otherwise reach neither a usable factor
  nor an enrolment, and never log in to generate codes;
- `required` with `webauthn` among `enabled_methods`, `passkey_uv_satisfies_mfa=False`, and no
  `totp` offered: a passkey first factor would have nothing left to enrol but another passkey.

Until P6 merges, `webauthn` in `factors` is refused too. `recovery_code` is never a first
factor, and there is no list of first factors: `AuthnSpec.enabled_methods` already says which
families can start a login.

**Contracts:**

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class MfaPending:
    ticket: str = attrs.field(repr=False)
    factors: tuple[SecondFactor, ...]   # usable now, or enrollable when enrolment_required
    enrolment_required: bool
    expires_at: datetime


class MfaPort(Protocol):
    def begin(self, result: AuthnResult, *, lockout_key: str | None) -> Awaitable[MfaPending | None]:
        """After a first factor: None when the login is complete, else a pending login."""

    def challenge(self, ticket: str, factor: SecondFactor) -> Awaitable[TotpEnrolment | WebAuthnCeremony]:
        """What the client needs before it verifies: WebAuthn options, or a TOTP enrolment."""

    def verify(self, ticket: str, credentials: FactorCredentials) -> Awaitable[AuthnResult]:
        """Check the second factor (or confirm an enrolment), consume the ticket, and return
        the completed result, whose identity carries the full context."""
```

**Login with a policy other than `off`** (`AuthnPasswordLogin`, and in P6 the passkey login):

1. `authenticate_with_password` runs as today, except that the orchestrator, built with
   `completes_login=False` from the spec, neither resets the lockout window nor emits
   `LOGIN_SUCCEEDED`. It still checks the lockout first and counts failures.
2. `mfa.begin(result, lockout_key=login_digest(login))`.
3. `begin` works out the principal's **usable factors**: each factor in `MfaPolicy.factors`
   that the principal holds and that is not the first factor's family. A principal holds
   `totp` with a confirmed TOTP credential, `webauthn` with an active passkey, `password` with
   an active password account, and `recovery_code` with codes left. A factor the principal holds
   but the policy does not offer is not usable, and never asks for anything.
4. It returns `None`, so the login is complete, when either holds:
   - the first factor's `amr` holds `mfa` and `passkey_uv_satisfies_mfa` is set;
   - the mode is `optional` and no usable factor other than `recovery_code` exists.

   `begin` then resets the lockout key and emits `LOGIN_SUCCEEDED`, and the handler issues
   tokens in `tx_scope`, as today.
5. Otherwise it creates an `mfa_ticket` row and emits `SECOND_FACTOR_REQUIRED`. The row holds
   the principal, `expires_at = now + ticket_ttl`, and a payload with:
   - the first factor's `amr` and `auth_time`;
   - the lockout key;
   - the factors it lists;
   - whether it is an enrolment ticket.

   It answers with no tokens:

   ```json
   {"mfa_required": true, "ticket": "…", "factors": ["totp", "recovery_code"],
    "enrolment_required": false}
   ```

   - With a usable factor other than `recovery_code`, `factors` lists every usable factor,
     `recovery_code` included when codes remain.
   - Under `required` with none, it is an enrolment ticket: `enrolment_required` is true, and
     `factors` lists the offered factors that can be enrolled and are not the first factor's
     family (`totp`; `webauthn` from P6).
   - The validation above leaves one way for that list to be empty: a passkey first factor
     without user verification, under a WebAuthn config whose `user_verification` is not
     `required`, with only `webauthn` enrollable. `begin` then refuses the login with
     `mfa_factor_unavailable`, which names no factor, rather than hand out a ticket that cannot
     complete.

**The response type.** `AuthnLoginResponseDTO` subclasses `AuthnTokenResponseDTO` and adds
`mfa_required`, `ticket`, `factors` and `enrolment_required`, all optional and `None` by
default.

- It is the declared output of `mfa_verify`, and of `password_login` (and P6's passkey login)
  only when the mode is not `off`.
- With the mode `off`, login still declares `AuthnTokenResponseDTO`, so both the body and the
  generated OpenAPI schema are unchanged. `refresh_tokens` and the tenant switch keep the base
  DTO under every mode.
- The routes drop `None` fields (`exclude_none=True`), so a completed MFA login's body is the
  token body.
- The cookie carrier sets no cookie for a response without tokens, so "no cookie before every
  factor passed" holds by construction. Its `model_copy` keeps the subclass. The ticket stays
  in the body, where the client needs it.

**`mfa_verify(ticket, factor, …)`** — the order, with no shortcuts:

1. `find_live("mfa_ticket", ticket)`. No live row (unknown, expired, used, wrong kind) raises
   `mfa_ticket_invalid`.
2. The factor must be one the ticket lists and the policy still offers. Anything else raises
   `factor_unavailable` before an attempt is claimed or a credential checked, so a recovery
   code is never tried when the ticket offered only TOTP.
3. `attempts >= ticket_attempts` raises `mfa_ticket_invalid`.
4. The lockout is checked on the ticket's key. A locked key raises `login_locked` (429).
5. `claim_attempt` runs before the factor is checked, so concurrent guesses cannot exceed the
   budget. It returns the row as written, and a stale claim raises `mfa_ticket_invalid`.
6. The factor is checked for the ticket's principal. The checks are TOTP (§5.5), a recovery
   code, a password, or a passkey assertion against a ceremony bound to this ticket (P6). On an
   enrolment ticket, the step instead confirms the pending TOTP enrolment (or, in P6, the
   passkey registration) that `mfa_challenge` started. A credential of another principal (its
   recovery code, its passkey) fails like a wrong one.
7. A failure records a lockout failure and emits `LOGIN_FAILED` with
   `details={"stage": "second_factor", "factor": ...}`, then raises `invalid_credentials`.
8. `consume` runs on the row step 5 returned, not the one step 1 read, whose revision the
   claim has already moved. A stale write raises `mfa_ticket_invalid`.
9. The context is built. `amr` is the first factor's, the second factor's and `mfa`, plus
   `recovery` for a recovery code. `auth_time` is the **first factor's**, read from the ticket:
   the older of the two times, so the context never says a factor is fresher than it is (row
   3). Then the lockout key is reset, `LOGIN_SUCCEEDED` is emitted with the `amr` in
   `details`, and `RECOVERY_CODE_USED` too for a recovery code.
10. The handler issues tokens in the login's own `tx_scope`, through the same
    `issue_tokens(identity)` as login. A failed issue after step 8 costs the user a new login.

`mfa_challenge(ticket, factor)` runs steps 1 to 4 and then:

- on an enrolment ticket, it starts the enrolment (a TOTP secret and URI; passkey creation
  options in P6) and records its id on the ticket row;
- for `webauthn`, it creates a `webauthn_assertion` ceremony bound to the ticket's principal
  (P6);
- for `totp`, `recovery_code` and `password`, there is nothing to start, and it answers
  `factor_unavailable`.

**Why the lockout rule matters.** A password holder guessing TOTP codes would otherwise
alternate: a few wrong codes, then a correct password, whose success resets the window, and
again. With a policy other than `off`, only the step that completes the login resets it. The
ticket carries the login digest of the first factor, so second-factor failures lock the
password login itself. A passkey first factor has no login string; its ticket carries the
principal key.

**Routes**, both anonymous, both in `anonymous_paths`:

- `POST /mfa/challenge` answers the TOTP enrolment or the WebAuthn options.
- `POST /mfa/verify` answers tokens. In cookie mode it is a `_cookie_token_endpoint`, with
  the CSRF gate and cookies set on success.

The two ops register only when the mode is not `off`.

**Ticket refusals are one code, and wrong factors are another.**

- `mfa_ticket_invalid` tells the client to start the login again.
- `invalid_credentials` tells it to ask for the code again.
- `factor_unavailable` tells it the factor was not offered.

None of them says anything about the account, since the caller already passed the first factor.
Before that, nothing changes: a wrong password answers as it does today, and no response names
an enrolled factor.

### 5.7 WebAuthn: contracts and identity (P5)

**Contracts** (core, framework-free):

```python
AuthnMethod = Literal["password", "token", "api_key", "webauthn"]

@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnCeremony:
    ceremony_id: str = attrs.field(repr=False)   # a challenge token
    options: Mapping[str, Any]                   # PublicKeyCredential{Creation,Request}OptionsJSON

class WebAuthnAssertionCredentials: ceremony_id: str; credential: Mapping[str, Any]
class WebAuthnRegistrationCredentials: ceremony_id: str; credential: Mapping[str, Any]
class WebAuthnCredentialInfo: credential_id: str; label: str | None; created_at; last_used_at;
    backup_eligible: bool; backup_state: bool; transports: tuple[str, ...]; is_active: bool

class AuthnPort:                    # gains
    def authenticate_with_webauthn(self, credentials: WebAuthnAssertionCredentials) -> Awaitable[AuthnResult]: ...

class WebAuthnVerifierPort:         # issuer "forze:webauthn", subject = the credential's principal
    def verify_webauthn(self, credentials: WebAuthnAssertionCredentials) -> Awaitable[VerifiedAssertion]: ...

class WebAuthnCeremonyPort:
    def begin_registration(self, identity, *, label: str | None = None) -> Awaitable[WebAuthnCeremony]: ...
    def finish_registration(self, identity, credentials: WebAuthnRegistrationCredentials) -> Awaitable[WebAuthnCredentialInfo]: ...
    def begin_login(self, login_hint: str | None) -> Awaitable[WebAuthnCeremony]: ...

class WebAuthnCredentialLifecyclePort:   # as ApiKeyLifecyclePort
    list(identity), rename(identity, credential_id, label), revoke(identity, credential_id),
    list_principal(principal_id), revoke_principal(credential_id)
```

The verifier's assertion carries the context: `hwk` or `swk` from the backup-eligible flag,
plus `mfa` when the UV flag is set. The existing resolvers then resolve the subject, since it
is a principal id, as for passwords.

**The orchestrator** gains a `webauthn_verifier` and `authenticate_with_webauthn`, shaped like
the password path: the method gate, the lockout check before verification, the uniform failure
with `LOGIN_FAILED`, eligibility after resolution, and `completes_login` (§5.6) if P4 merged
first. Its lockout key is `login_digest("webauthn:" + rawId)`, read from the response before
verification; the orchestrator never reads a ceremony row.

**Config**, validated when the adapter is built, so a bad config refuses startup:

| Setting | Default | Refused |
|---|---|---|
| `rp_id`, `rp_name` | required | an IP address (v4 or v6); a dotless id other than `localhost`; non-ASCII (use punycode) |
| `origins` | required, an exact allowlist | anything but `scheme://host[:port]`; a scheme other than `https`, except `http://localhost[:port]`; a host that is neither `rp_id` nor a subdomain of it |
| `user_verification` | `required` | values outside `required`, `preferred`, `discouraged` |
| `attestation` | `none` | anything else (§8) |
| `resident_key` | `preferred` | values outside the three |
| `algorithms` | ES256 (-7), EdDSA (-8), RS256 (-257) | an empty set; ids `fido2` cannot verify |
| `timeout`, `challenge_ttl` | 5 min each | non-positive, or over 15 min |
| `max_credentials` | 10 | below 1 |
| `login_hints` | `False` | — |
| `decoy_id_lengths` | 16, 32, 48 and 64 bytes | empty; a length outside 16–1023 |

A public suffix as `rp_id` (`co.uk`) is not detected without the Public Suffix List. A browser
refuses such a config, so it can never authenticate anyone (§8).

**Documents** (tenant-unaware, `sensitive=True`, cache and history forbidden):
`WebAuthnCredential` holds:

- `principal_id` (indexed) and `credential_id` (base64url, **unique index**);
- `public_key` (COSE, base64url), `alg`, `sign_count`, `transports` and `aaguid`;
- `backup_eligible`, `backup_state` and `uv_at_registration`;
- `user_handle`, `label`, `last_used_at` and `is_active`.

The user handle is 32 random bytes per principal. A registration reuses the handle of one of
the principal's active credentials, and the first registration mints one, so the handle on the
authenticator says nothing about the principal id.

**Ceremonies.** Every ceremony is an `authn_challenges` row holding the 32-byte challenge, its
kind, and the principal whenever one is known (not for a discoverable login, nor for a hint
that names no principal). Each is **consumed before it is
verified**, so a ceremony gets one try. A replay finds a used row, and the challenge comparison
offers no timing oracle across attempts.

**Assertion verification**, in forze's adapter over `fido2`'s parsers, every failure the same
`invalid_credentials`:

1. The ceremony is consumed (`webauthn_login`, or `webauthn_assertion` bound to a principal).
2. `clientDataJSON.type == "webauthn.get"`.
3. The challenge: `compare_digest(decoded clientData.challenge, stored challenge)`.
4. `origin` is in `origins` by exact string equality, with no prefix or suffix matching.
5. `compare_digest(rpIdHash, SHA-256(rp_id))`.
6. UP is set, and UV too when `user_verification == "required"`.
7. The credential is found by `rawId`: active, of the ceremony's principal when it has one.
   For a discoverable login, `userHandle` must be present and equal the credential's
   (`compare_digest`); for a hinted one, it must equal it when present.
8. The signature over `authenticatorData || SHA-256(clientDataJSON)`, with the stored key and
   algorithm.
9. The counter: when either the stored or the received count is non-zero and the received one
   is not greater, the assertion is refused and `WEBAUTHN_SIGN_COUNT_REGRESSION` is emitted.
   The check runs after the signature, so the event names only authentic assertions.
10. `sign_count`, `backup_state` and `last_used_at` are written by a revision-checked update,
    re-read once on a stale write.

The library check is not relied on: forze passes it no stored count and applies the rule
itself, since the event needs to know why an assertion failed.

**Registration** follows the same steps 1 to 6 with `webauthn.create` and a ceremony bound to
the identity's principal. Then:

- the attestation format must be `none` with an empty statement;
- the attested credential data must be present, with an algorithm from `algorithms`;
- the credential id must be at most 1023 bytes;
- the principal must be under `max_credentials`;
- no credential with that id may exist, for anyone. The unique index is the final arbiter: a
  conflict on insert is the same refusal;
- `excludeCredentials` in the options lists the principal's existing credentials.

Every registration failure is one `webauthn_registration_failed`.

**Hinted login is opt-in** (`login_hints`, off by default).

- **Why it is opt-in.** A hinted login must list the principal's real credential ids before
  any factor has passed. Their lengths are the authenticator's choice, anywhere from 16 to
  1,023 bytes. So #986's criterion (a hint logs in with a non-discoverable credential) and
  #988's rule (nothing before the first factor reveals an enrolled factor) cannot both hold
  exactly.
- **Decoys cannot be fully disguised.** A decoy must be stable per login, or comparing two
  answers singles out the real ids. A stable decoy cannot follow the lengths real credentials
  have, because that set changes as authenticators register.
- **The default satisfies #988.** With hints off, `begin_login` refuses a hint with
  `validation` (`webauthn_login_hint_disabled`), whatever the login. Usernameless login works
  as before, and a non-discoverable passkey still serves as a second factor and for
  reauthentication, where `allowCredentials` is built after the first factor.
- **With hints on**, `begin_login(login_hint)` resolves the hint through the password-account
  login, the only login-to-principal map identity has.
  - `allowCredentials` lists the principal's active credential ids, padded with decoys to
    exactly `max_credentials` entries, in an order keyed by the login.
  - Decoy `i` is `HMAC(challenge_token_pepper, f"decoy:{i}:" + login)`, stretched with HKDF
    to a length chosen, keyed by login and slot, from `decoy_id_lengths`. So it is stable
    across calls and processes.
  - Every hinted answer has the same count and the same stability, whether the login is
    unknown, has no passkey or has several. The authenticator signs with the id it holds and
    ignores the rest.
  - **The residual:** a real id whose length is not in `decoy_id_lengths` shows that a passkey
    exists. An app that turns hints on sets the lengths its authenticators produce, and the
    docs name the residual (§9).
  - With no password-account store wired, turning hints on refuses startup.

**Deactivation.** `AuthnCredentialDeactivationHelper` gains a WebAuthn leg and a TOTP leg,
paged and revision-checked as the API-key leg is. A deactivated principal's credentials are
then inactive, and step 7 refuses them with the uniform error.

**Logs** carry `sha256(credential_id)[:16]` and the same for user handles, never the raw
values.

**The library is `fido2`, behind a new `webauthn` extra** (`fido2>=2.2,<3`). It is imported in
one adapter module behind an import guard. §5.9 gives the comparison.

**The software authenticator** is `forze_identity.authn.testing.SoftwareAuthenticator`:

- It makes ES256 credentials, answers `create(options)` and `get(options)` with the browser's
  JSON, and has knobs for UV, the backup-eligible flag, the counter (increment, fixed or zero),
  the origin, the RP id and a corrupted signature.
- It encodes CBOR and COSE with its own forty-line encoder over `cryptography`, deliberately
  not with `fido2`. A parser and an encoder from one library can share a mistake and agree;
  an independent encoder catches it.
- It lives in the identity plane, not `forze_mock`. `forze_mock` cannot import
  `forze_identity`, and its identity stubs have no WebAuthn verifier to drive.
- `MockAuthnPort` gains `authenticate_with_webauthn`, raising "not configured" as its siblings
  do. The mock module's orchestrator refuses a spec that enables `webauthn` with the existing
  "enabled but no verifier was wired" error. A mock-backed app tests passkeys by wiring
  forze_identity's adapters over the mock document store, as `tests/support/authn_stacks.py`
  already wires the identity plane.

### 5.8 WebAuthn: operations, routes and passkeys as a factor (P6)

| Op | Route | Notes |
|---|---|---|
| `webauthn_register_begin` | `POST /webauthn/register/options` | `AuthnRequired` |
| `webauthn_register_finish` | `POST /webauthn/register` (201) | `AuthnRequired`; emits `FACTOR_ENROLLED` |
| `webauthn_login_begin` | `POST /webauthn/login/options` | anonymous |
| `webauthn_login_finish` | `POST /webauthn/login` | anonymous; a cookie token endpoint |
| `list_webauthn_credentials` | `GET /webauthn/credentials` | a query |
| `rename_webauthn_credential` | `PATCH /webauthn/credentials/{id}` (204) | |
| `revoke_webauthn_credential` | `DELETE /webauthn/credentials/{id}` (204) | emits `FACTOR_REMOVED` |
| `list_principal_webauthn_credentials` | `GET /admin/principals/{id}/webauthn-credentials` | `admin_guards` |
| `revoke_principal_webauthn_credential` | `DELETE /admin/webauthn-credentials/{id}` (204) | `admin_guards` |
| `reauthenticate_begin` | `POST /reauthenticate/options` | `AuthnRequired` |

- `webauthn_login_finish` issues tokens exactly as `password_login` does. The assertion is
  verified outside the transaction, `mfa.begin` runs when the policy is not `off`, and the
  issue runs in `tx_scope`.
- The ops register when `"webauthn"` is in `enabled_methods` (login) or in `MfaPolicy.factors`
  (second factor, step-up). The admin ops register only with `admin_guards`.
- **Passkeys in the multi-factor login:**
  - `mfa_challenge(ticket, "webauthn")` answers request options whose `allowCredentials` is
    the ticket's principal's;
  - on an enrolment ticket, it answers creation options instead, and `mfa_verify` registers
    the passkey and completes the login with `amr` holding `pwd`, `hwk` or `swk`, and `mfa`;
  - a UV passkey as the first factor completes a `required` login alone, unless
    `passkey_uv_satisfies_mfa=False`.
- **Passkeys as a reauthentication factor.** `ReauthenticationPort` gains
  `begin_reauthentication(identity) -> WebAuthnCeremony`, a `webauthn_assertion` ceremony bound
  to the principal. `reauthenticate` accepts `WebAuthnAssertionCredentials` and returns `amr`
  of `hwk` or `swk`, plus `mfa` with UV.
- **Rate limits.** The two anonymous begin routes write a challenge row per call. Like
  `/password-reset/request`, they are unauthenticated writes to rate-limit at the edge, and
  the route docstrings say so.

### 5.9 Alternatives considered

**Where the context rides.**

- *A sibling `ContextVar` on `InvocationContext`.* Every transport would bind a second value
  beside the identity, and one that forgot would fail closed silently. The field rides every
  existing binding for free.
- *Only on `AuthnResult`.* Handlers never see `AuthnResult`, so it would not reach them.

**Where a refresh finds the context.**

- *Two nullable columns on `authn_token_sessions`.* This is the simpler data model, and it
  would let an admin view show how a session was established. It lost because it is a
  migration for every Postgres app, the policy-off ones included: Postgres refuses a declared
  field without a column at startup (§3.2), and the issue's default rule says nothing changes
  for them.
- *The context in the refresh token, covered by its digest.* An app changes nothing, and
  integrity follows from the lookup by digest. The cost is a format branch in the digest
  function, pinned by tests (§6).

**The `auth_time` of a two-factor login.**

- *The second factor's time.* That was the first draft, and it was wrong: it stamped the
  password check with the TOTP check's time, so a short guard accepted an old password.
- *A time per method in `AuthnContext`.* This is exact, but it changes the shape P1 ships, the
  token claims and the guard.
- *The older of the two.* It needs no change to the shape. It errs toward refusing, and is
  bounded by the ticket lifetime (at most 15 minutes). Chosen.

**Where tickets and challenges live.**

- *The cache.* It has no atomic consume (§3.3), so two concurrent readers both win.
- *A stateless ticket*, sealed by an AEAD with a counter as its used-marker and attempt
  counter. It needs no table and no purge, and an anonymous begin writes nothing. It lost on
  three counts:
  - it keeps the challenge on the client, where #986 says challenges are kept server-side and
    never live only with the client;
  - it adds an encryption key and a counter route for state that has a natural row;
  - an outstanding ticket cannot be revoked.
- *A table per kind.* It means four tables with one shape and the same consume code.

**Where the TOTP last step lives.**

- *A counter.* `incr` cannot express "greater than the last accepted step"; one counter per
  step only refuses that exact step again.
- *A locking read in a transaction.* This works on Postgres, but the revision check works on
  every document store without a transaction.

**The WebAuthn library.**

| | `fido2` 2.2 (Yubico, BSD-2) | `webauthn` 3.0 (py_webauthn, Duo, BSD-3) |
|---|---|---|
| New dependencies | none (`cryptography`, already core, capped `<52`) | `cbor2`, `pyOpenSSL`, `pyasn1`, `pyasn1-modules` |
| Shape | parsers (`CollectedClientData`, `AuthenticatorData`, `AttestationObject`, `CoseKey`) and a `Fido2Server` | one-call `verify_registration_response` and `verify_authentication_response` |
| Verification order | written in forze over the parsers, in the issue's order | inside the library |
| Counter rule | none; forze applies it (needed anyway for the event) | built in; forze would bypass it for the event |
| Attestation | `none` is all this RFC uses; full verification exists | full verification; the reason for `pyOpenSSL` |

`fido2` wins on dependencies and on keeping the security order in forze's code, where the
tests pin it. py_webauthn is the close second: less forze code, and its 3.0 line is five months
old. Either sits behind the adapter, so a switch touches one module.

**Enrolment under `required`.**

- *A restricted session* that can reach only enrolment would need a second kind of access
  token, and a guard on every other operation that knows about it.
- *The ticket* authorizes exactly two operations already, so it is the lighter choice.

**The login response.**

- *A union `AuthnTokenResponseDTO | AuthnMfaPendingDTO`.* It breaks generated clients for
  every app, MFA or not.
- *Optional fields on the existing DTO.* With `None` dropped the body is the same, but the
  OpenAPI schema of login, refresh and the tenant switch would gain four properties in every
  app, MFA off included.
- *A subclass, `AuthnLoginResponseDTO`, declared only where a pending login is possible.* The
  policy-off body and schema stay unchanged, and an MFA app's clients see the fields only on
  the operations that can return them. Chosen.

### 5.10 Departures from the issues, and what an app changes

**Departures:**

- **#988, "lists which factors count as first".** No such list: `enabled_methods` already
  says which families start a login. `MfaPolicy.factors` lists the second factors.
- **#987, `disable(identity, code)`.** It becomes `disable(identity)` behind
  `RecentAuthRequired`. The issue's own rule, "the current code, or another enrolled factor",
  is a reauthentication with any factor. Taking the code in `disable` would make a user who
  lost the phone unable to disable it, which is the moment they most need to.
- **#987, "a confirmed flag".** A pending enrolment is a challenge row, so a `TotpCredential`
  exists only once confirmed and needs no flag.
- **#987, the secret "through the keyring's field encryption".** It goes through the
  keyring's `BytesCipherPort` with no tenant, not the `FieldEncryption` codec, which binds the
  invocation's tenant and would make every login fail to open a secret sealed at enrolment
  (§5.5).
- **#987, `totp_login`** (TOTP as the sole factor) **is not in this RFC.** It needs a
  login-to-principal map that only password accounts provide, a 20-bit code alone is a weak
  factor even behind the lockout, and a passkey serves the loopback admin case. It is
  demand-gated (§8).
- **#986, the counter rule "both non-zero".** It becomes WebAuthn §7.2 step 21's "either
  non-zero". A stored count of 5 followed by a received 0 is refused; the issue would accept it.
  A received 0 after a stored 0 is still accepted, so synced passkeys work.
- **#986, login with a hint.** It is opt-in (`login_hints=False` by default), because
  #986's hint criterion and #988's no-enumeration rule cannot both hold exactly: a real
  credential id's length is the authenticator's, and a stable decoy cannot match every length
  (§5.7). With hints on, #986's criterion holds with a documented residual. With them off,
  #988's rule holds, and non-discoverable passkeys still work as second factors and for
  reauthentication.
- **#986, attestation opt-in.** Only `none` is accepted, and any other value refuses startup.
  The issue's rule, that opting in is explicit config never implied, holds trivially. The
  opt-in itself is demand-gated (§8).

**What an app changes:**

| Phase | Change | Who acts |
|---|---|---|
| P1 | Access tokens gain `amr` and `auth_time`; refresh tokens gain a segment. | Nobody, unless something parses forze's tokens (they are documented as opaque). |
| P2 | The JWT verifier builds a session-id-only context for a token carrying `sid` alone. | Nobody: the guard still refuses such an identity. |
| P2 | `TokenLifecyclePort` gains `reissue_tokens`. **Breaking** for third-party implementers. | Implement it, or raise `reauthentication_unavailable`. |
| P3 | New tables `authn_challenges`, `authn_totp_credentials` and `authn_recovery_codes`; new secrets `challenge_token_pepper` and `recovery_code_pepper`; a keyring and a lockout guard, each unless acknowledged. | Apps that put `totp` or `recovery_code` in `MfaPolicy.factors`; DDL in the recipe. |
| P4 | `password_login` may answer without tokens, and then declares `AuthnLoginResponseDTO`. A policy that cannot be satisfied refuses startup. | Apps that set a mode other than `off`; their client handles `mfa_required`. |
| P5 | `AuthnPort` gains `authenticate_with_webauthn`. **Breaking** for third-party implementers. `AuthnMethod` gains `webauthn`. New table `authn_webauthn_credentials`; new extra `webauthn`. | Implementers add the method (raise `method_disabled`); exhaustive matches on `AuthnMethod` add a case. |
| P6 | New routes when `webauthn` is enabled. | Apps that enable it; anonymous begin routes go into `anonymous_paths` and edge rate limits. |

## 6. Tests

Each phase's tests land in its PR. The DST and conformance angle: the identity plane runs over
the mock document store in the unit suite and over Postgres in `tests/integration/test_forze_authn`,
with the same scenarios.

- **P1, the context:**
  - a password login's token carries `amr=["pwd"]` and an `auth_time` within a second of the
    login; the bound identity's context matches it;
  - a refresh keeps both byte for byte, including after the reuse grace path;
  - a tenant switch copies them;
  - a refresh token whose context segment is altered, stripped or appended to answers
    `Invalid refresh token`;
  - a refresh token minted in the pre-P1 format refreshes into tokens with no context, and its
    digest equals a fixed vector;
  - the new format refuses non-canonical parts (`seg.`, `seg=`, `random=.seg`, an extra dot),
    and a token that decodes in neither format answers `Invalid refresh token`, not a 500;
  - a context without `auth_time` writes no `auth_time` claim and no `at` member;
  - the verify cache hits for a token with `amr`, and for one with a list `aud` (pinned by the
    hit counter), and a mutation of a returned list does not reach the cache;
  - the JWT verifier refuses a malformed `amr` or `auth_time`.
- **P1, the guard:** each of the six refusals of §5.2 on a frozen clock, including a delegated
  identity and an identity rebuilt from ids, as the Temporal codec rebuilds one. The guard passes inside `max_age` and
  fails one second past it.
- **P2:**
  - the guard refuses a stale session and passes it after `reauthenticate` (#988's step-up
    criterion), over the mock store and Postgres;
  - the old access token is refused after the reissue (its session is rotated);
  - the old refresh token answers `refresh_superseded` within the grace and reuse detection
    after it;
  - `reauthenticate` with an API-key identity answers `reauthentication_unavailable`;
  - an access token minted before P1 (`sid`, no `amr`) is refused by the guard, reauthenticates,
    and the new tokens carry a full context; a tenant switch from it writes no `amr` claim;
  - five wrong passwords lock the principal key, and a sixth correct one answers 429;
  - an unknown account and a wrong password take the same branch (the timing dummy is called);
  - `amr` is replaced, not merged: after a login with `pwd` and `otp` and a password re-check,
    `RecentAuthRequired(amr={"otp"})` refuses.
- **P3, TOTP:**
  - the RFC 6238 Appendix B vectors pass for SHA-1, SHA-256 and SHA-512;
  - ±1 step passes and ±2 fails at the default window;
  - the same code twice is refused, and an earlier step's code inside the window is refused
    after a later one was used;
  - two concurrent verifications of one code, released together by a gate, pass exactly once,
    on the mock store and on Postgres;
  - the stored secret is ciphertext, a plain-text row is refused by a sealed adapter, and
    wiring without a keyring refuses startup unless `acknowledge_plaintext=True`;
  - an enrolment expires after `enrolment_ttl`, and a second confirm of one enrolment fails;
  - an enrolment of another principal fails.
  - One hand check, recorded in the PR: a QR code of the URI scanned into a phone
    authenticator app confirms, logs in and disables.
- **P3, recovery codes:**
  - ten are generated, each works once, a new set invalidates the old, and `remaining` is
    correct after each use;
  - two concurrent uses of two different codes both pass;
  - the comparison visits every entry (a spy on `compare_digest` counts ten calls);
  - disabling and generating are refused without a recent check and pass after one.
- **P4:**
  - **combinations**: password with TOTP; password with a recovery code (with
    `RECOVERY_CODE_USED`, and `recovery` in `amr`);
  - **ticket refusals**: a replayed ticket, an expired one, one whose attempts ran out, and a
    factor of the wrong principal (another principal's recovery code) are each refused, the
    first three with `mfa_ticket_invalid`;
  - concurrent `mfa_verify` calls never exceed the attempt budget;
  - no `Set-Cookie` and no token in any response before the second factor passes;
  - **lockout**: wrong codes on tickets lock the password login, and a correct password between
    them does not reset the count;
  - **events**: `LOGIN_SUCCEEDED` fires once, at completion;
  - **defaults**: with the policy `off`, the login response, the registry and the OpenAPI
    document equal today's (a snapshot), and no MFA dep is resolved;
  - **`required`**: a principal with nothing enrolled gets an enrolment ticket, enrols TOTP
    through `mfa_challenge` and `mfa_verify`, and gets tokens with `amr` holding `pwd`, `otp`
    and `mfa`;
  - **`optional`**: a principal with only recovery codes logs in without a ticket, and so does
    a principal whose only factor is one the policy does not offer (a passkey under a TOTP-only
    policy);
  - **offered factors**: a recovery code on a ticket that listed only TOTP answers
    `factor_unavailable` and claims no attempt (the attempt counter is unchanged);
  - **one success, no stale write**: a correct code completes the login on the first try (pins
    consuming the row `claim_attempt` returned);
  - **`auth_time`**: password at T and TOTP at T+4 min give `auth_time` T, so
    `RecentAuthRequired(max_age=10 s, amr={"pwd"})` refuses right after the login;
  - **policy validation**: `required` offering only `recovery_code` (or only `password`),
    `optional` offering only `recovery_code`, and `required` with a passkey first factor,
    `passkey_uv_satisfies_mfa=False` and no `totp` each refuse construction;
  - the `mfa_factor_unavailable` backstop: a passkey without UV, under a config not requiring
    UV, with only `webauthn` enrollable, is refused instead of handed a dead ticket;
  - **schema**: with the mode `off`, login declares `AuthnTokenResponseDTO`, and refresh's
    schema never gains the MFA fields;
- **P5, verifier refusals** with the software authenticator, each the uniform error:
  - a replayed ceremony and an expired one;
  - a wrong origin, and an origin that is a prefix or a suffix of an allowed one;
  - a wrong `rpIdHash`;
  - a missing UV flag under `required`;
  - a counter regression, with the event, and a regression on a bad signature without it;
  - a credential registered twice, for the same principal and for another;
  - a deactivated principal;
  - a tampered signature;
  - a discoverable login with a missing or wrong `userHandle`.

  Startup refuses each misconfiguration in §5.7's table. Lockout and events fire on the passkey
  path. The adapter test asserts the check order by feeding responses that fail two steps and
  checking which error detail is logged.
- **P6:**
  - a principal registers two passkeys, logs in with either, lists both, revokes one, and the
    revoked one is refused;
  - usernameless login works with a discoverable credential, and with `login_hints=True`
    hinted login works with a non-discoverable one;
  - with hints off, a hinted begin is refused alike for an unknown login and a known one;
  - password with a passkey completes a `required` login;
  - a UV passkey alone satisfies `required` with the default policy, and with
    `passkey_uv_satisfies_mfa=False` it gets a ticket;
  - a passkey re-check satisfies `RecentAuthRequired(amr={"hwk", "swk"})`;
  - with hints on, hinted logins for an unknown login, a login without passkeys and a login
    with two passkeys (ids of lengths in `decoy_id_lengths`) each answer `max_credentials`
    ids, with lengths from the set, stable across calls and processes, and the two-passkey one
    still logs in.
- **Every phase:** the recipe DDL test (`test_pg_identity_docs_ddl.py`) covers its new tables,
  `just conformance-check` claims its new dep keys, and `just quality -s` passes.

## 7. Docs

- `pages/docs/identity-tenancy-enc/identity.md` gains a paragraph on the authentication
  context beside verify-then-resolve (P1): what `amr` and `auth_time` mean, and where they are
  dropped.
- `pages/docs/integrations/authn.md` (the identity plane's authentication page) gains four
  sections, one per user-visible phase:
  - **Step-up** (P1, P2): the context, `RecentAuthRequired`, `reauthenticate`, and the 401
    remap;
  - **TOTP and recovery codes** (P3): enrolment, the fresh check, sealing and its opt-out;
  - **Multi-factor login** (P4): the policy table, the login response, the ticket flow, and
    enrolment under `required` with its first-factor-only window stated plainly;
  - **Passkeys** (P6): config, the ceremonies, the routes, rate-limiting the anonymous begin
    routes, and why hinted login is off by default and what it discloses when on.
- `pages/docs/recipes/provision-identity-postgres.md` gains each new table's DDL in the phase
  that adds it.
- Each phase's changelog entry follows the `keep-a-changelog` skill. P2 and P5 carry their
  **Breaking** note for port implementers.
- Wording that must stay honest:
  - `hwk` means a device-bound key as the authenticator reports it, not proven hardware;
  - under `required`, a principal that has not enrolled is protected by its first factor alone
    until it enrols;
  - step-up does not pass over MCP, Socket.IO connections opened before the re-check, or
    durable runs.

## 8. Out of scope

- **TOTP as the sole factor (`totp_login`).** It needs a login-to-principal map beyond
  password accounts, and 20 bits alone is a weak factor. Demand-gated: a request naming the
  map it would use reopens it.
- **Attestation verification and trust roots.** `none` only. An app that must restrict
  authenticator models reopens it, with explicit roots per #986.
- **SMS and e-mail codes.** They need a delivery seam and carry their own phishing and SIM
  risks. Not requested.
- **An external IdP's `amr` and `auth_time`.** The seam exists (`VerifiedAssertion.context`),
  but forze's OIDC verifiers do not fill it. Mapping an IdP's claims is a trust decision per
  IdP.
- **Two-factor step-up**, where `reauthenticate` checks two factors to yield `mfa`. Demand-gated.
- **Remembered devices**, where a second factor is skipped on a known browser. It is a second
  credential with its own theft model.
- **A public-suffix check on `rp_id`.** It needs the PSL. A browser refuses such a config
  anyway.
- **`change_password`'s re-check bypassing the lockout** (§3.1). It is a real gap, and the fix
  belongs in its own change, so this RFC does not widen.
- **Step-up over MCP and realtime connections.** The context does not cross those boundaries,
  so the guard refuses there. Carrying it across is a per-transport design.
- **A session listing that shows `amr`.** The context is not stored on session rows (§5.9).

## 9. Risks

- **The refresh-token format branch.** The digest function gains a second format, and its
  stability across releases is a documented invariant. The P1 tests pin both formats' digests
  to fixed vectors, so a change to either fails.
- **Enrolment at first login under `required`.** Someone holding only the password of a
  principal that has not enrolled can enrol their own TOTP and get in. This is inherent to
  enrolling at login. The docs say so and point to enrolling before switching the mode on.
- **Hinted login, when an app turns it on.**
  - Decoys hide the count of passkeys, and lengths from `decoy_id_lengths` hide most real ids.
    A real id of any other length still shows that the login has a passkey.
  - A platform that offers every listed id to the user shows the padding.
  - Both are why hints are off by default, and why an app that turns them on sets the lengths
    its authenticators produce.
- **Anonymous begin routes write rows.** A flood grows `authn_challenges` until the purge runs.
  The mitigations are edge rate limits (documented as for password-reset requests) and
  `purge_expired` (row 37).
- **Step-up as a 401.** A naive client that refreshes on every 401 refreshes, retries and gets
  401 again. The code is distinct, and `status_by_code` remaps it to 403.
- **`hwk` and `swk` are self-reported.** Without attestation, an authenticator can claim a
  clear backup-eligible flag. An app's step-up rule must not treat `hwk` as proof of hardware.
- **A spent recovery code without tokens.** Two concurrent `mfa_verify` calls on one ticket,
  one with a code and one with a recovery code, can both pass their factor while only one
  consumes the ticket. The loser's recovery code is spent. This is accepted, as a
  double-submission by the same person.
- **Two lockout budgets for TOTP.** Guesses through `mfa_verify` count on the login digest, and
  guesses through `reauthenticate` count on the principal key. An attacker holding both a
  password and a stolen session gets twice the threshold per window. That is still bounded,
  and stated in the docs.
- **`fido2` caps `cryptography` below 52.** Installing the extra pins core's open range. If
  `fido2` lags a `cryptography` major, the extra blocks the upgrade until it catches up.
- **Realtime connections hold connect-time context.** A socket opened before a re-check still
  fails step-up until it reconnects.
- **A conservative `auth_time` after two factors.** It is the first factor's time, so a
  guard whose `max_age` is shorter than the gap between the factors refuses right after the
  login, and the user re-checks once. That is the safe direction; per-method times would be
  exact but change `AuthnContext` (§5.9).
- **Misreading `optional`.** "Optional" is per principal (whoever enrolled is asked), not per
  login. The policy table in the docs says it in those words.

## 10. Unresolved questions

- Nothing blocks the design. The issues' acceptance criteria map to the tests in §6, and
  each departure is recorded in §5.10.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **The authentication context is `AuthnContext(amr, auth_time, session_id)` on `AuthnIdentity.context`** (default `None`, outside equality), set by verifiers on `VerifiedAssertion.context` and copied by the orchestrator. It beat a sibling `ContextVar` (a second binding in every transport) and a field on `AuthnResult` alone (handlers never see it). Every later phase reads or writes it. Boundaries that rebuild an identity drop it, and the guard reads that as no check. |
| 2 | `LOCKED` | **Only a factor check sets the context**: login, `mfa_verify` or `reauthenticate`. Refresh copies it from the presented token and the tenant switch from the caller's identity, so neither raises `amr` nor moves `auth_time` (#988). |
| 3 | `ASSUMED` | **`amr` values**: `pwd`, `otp`, `hwk` or `swk` by the backup-eligible flag, `mfa` for a two-factor login or a UV passkey, and the private `recovery`. API keys carry no context. `auth_time` is when the **oldest** factor of the check passed, in whole seconds: a two-factor login takes the first factor's time from its ticket, so no method looks fresher than it is. It beat the second factor's time (stamped an old password fresh) and a time per method (changes P1's `AuthnContext`). |
| 4 | `ASSUMED` | **A refresh finds the context inside the refresh token**, a second segment that its digest covers, so an altered segment misses the session row. It beat two nullable session columns, a migration for every Postgres app including policy-off ones. A pre-P1 token refreshes into tokens with no context. Both parts of the new format must be canonical unpadded base64url, the pre-P1 format keeps its lenient decode so its digests do not change, the segment drops `at` when there is no `auth_time`, and a malformed token answers `Invalid refresh token`, never a 500. |
| 5 | `ASSUMED` | **The access token carries `amr` whenever the identity has a context, and `auth_time` only when the context has one.** From P2, a session-id-only context is written as none. The verify cache holds any list-of-strings claim (`amr`, a list `aud`), returned as a fresh list per hit, since an array would otherwise turn caching off. |
| 6 | `ASSUMED` | **The step-up guard is `RecentAuthRequired(max_age, amr=…)`** in `forze.application.hooks.authn`. It refuses a missing, delegated, context-less, future-dated, stale or method-mismatched identity with `insufficient_user_authentication` (401; remappable through `status_by_code`). Its step runs at priority 20, between `AuthnRequired` (10) and authorization (50). |
| 7 | `ASSUMED` | **`reauthenticate` replaces `amr` with the factor it checked and sets `auth_time` to now**, rather than merging: one `auth_time` cannot say which member of a merged set was recent. |
| 8 | `ASSUMED` | **Reauthentication rotates the current session through `TokenLifecyclePort.reissue_tokens(identity)`**, keyed by the context's session id, with refresh's reuse detection and grace. **Breaking** for third-party implementers. Without a session id it answers `reauthentication_unavailable`. P2 makes the JWT verifier build a session-id-only context for a token carrying `sid` alone, so a session minted before P1 can reauthenticate instead of being stuck until its next login (refreshes never add a context). |
| 9 | `ASSUMED` | **Reauthentication factors are password, TOTP and passkeys, not recovery codes.** Failures count on a principal lockout key. |
| 10 | `ASSUMED` | **Nothing new registers under the default `MfaPolicy()`**: `reauthenticate` needs `reauthentication=True`, the TOTP and recovery ops need their factor in `factors`, the MFA ops need a mode other than `off`, and the passkey ops need `webauthn` enabled or offered. Existing apps' routes, response bodies and OpenAPI schemas do not change (row 17). |
| 11 | `ASSUMED` | **`MfaPolicy` on `AuthnSpec`**: `mode`, `factors`, `reauthentication`, `passkey_uv_satisfies_mfa` (True), `ticket_ttl` (5 min) and `ticket_attempts` (3). There is no first-factor list, since `enabled_methods` is one (a departure from #988). |
| 12 | `LOCKED` | **With mode `off`, the login never enters the MFA path**: no `MfaPort` is resolved and the handler runs today's code. |
| 13 | `ASSUMED` | **Tickets, ceremonies and pending TOTP enrolments share one tenant-unaware table, `authn_challenges`**, keyed by the peppered HMAC of a 256-bit token, with single use by a revision-checked `used_at`. It beat the cache (no atomic consume), an AEAD ticket with a counter marker (client-held content contrary to #986, a key and a counter route, no revocation) and a table per kind. |
| 14 | `ASSUMED` | **A ticket attempt is claimed before the factor is checked, and the ticket is consumed after it passes**, through the row `claim_attempt` returned, whose revision is current. A dead ticket answers `mfa_ticket_invalid` and a wrong factor `invalid_credentials`. |
| 15 | `ASSUMED` | **`mfa_verify` checks outside the transaction and issues in the login's own `tx_scope`**, as `password_login` does. A failed issue after the consume costs a new login. |
| 16 | `LOCKED` | **With a mode other than `off`, a first factor's success neither resets the lockout window nor emits `LOGIN_SUCCEEDED`; the step that completes the login does both.** Second-factor failures count on the ticket's key: the first factor's login digest, or the principal key after a usernameless passkey. Without this, a password holder resets the count between TOTP guesses. |
| 17 | `ASSUMED` | **A pending login answers `AuthnLoginResponseDTO`, a subclass of `AuthnTokenResponseDTO`** with optional `mfa_required`, `ticket`, `factors` and `enrolment_required`, declared only by `mfa_verify` and by login when the mode is not `off`. It beat a union (breaks generated clients) and optional fields on the base DTO (the body stays the same, but the login, refresh and tenant-switch schemas would change for every app). |
| 18 | `ASSUMED` | **Enrolment under `required` rides an enrolment ticket**: `mfa_challenge` starts it, and `mfa_verify` confirms it and completes the login. There is no restricted session. |
| 19 | `ASSUMED` | **A second factor is asked only when the principal has a usable one**: offered by `MfaPolicy.factors`, held by the principal, and not the first factor's family. Under `optional`, no usable factor but recovery codes completes the login. Under `required`, it yields an enrolment ticket. A ticket always lists something the principal can complete. |
| 20 | `ASSUMED` | **A UV passkey carries `mfa`, and with `passkey_uv_satisfies_mfa` it completes the login alone.** |
| 21 | `ASSUMED` | **TOTP uses the standard library**: SHA-1, SHA-256 or SHA-512; 6 to 8 digits; a 30 s period; a window of ±1, configurable from 0 to 2; a secret as long as the hash output; the RFC 6238 Appendix B vectors. |
| 22 | `ASSUMED` | **The TOTP last step is checked and updated by a revision-checked write on the credential row**, and a stale write is a refusal. It beat a counter, which cannot express "greater than". |
| 23 | `ASSUMED` | **The TOTP secret is sealed through the keyring's `BytesCipherPort` with no tenant and a principal AAD**, not the `FieldEncryption` codec, which binds the invocation's tenant (a departure in mechanism from #987). Wiring refuses TOTP without a keyring unless `acknowledge_plaintext=True`. |
| 24 | `ASSUMED` | **A `TotpCredential` exists only once confirmed, one per principal**; a pending enrolment is a challenge row (a departure from #987's confirmed flag). Disable and reset delete the row; deactivation sets `is_active=False`. |
| 25 | `ASSUMED` | **Disabling TOTP and generating recovery codes require `RecentAuthRequired`**, and the port methods take only the identity (a departure from #987's `disable(identity, code)`). |
| 26 | `ASSUMED` | **Recovery codes**: ten codes of 50 bits in Crockford base32, HMAC-SHA-256 under `recovery_code_pepper`, one document per principal, compared against every unused entry, and marked used by a revision-checked write with one re-read. Generating replaces the set. |
| 27 | `ASSUMED` | **The WebAuthn library is `fido2` behind a new `webauthn` extra (`fido2>=2.2,<3`)**, confined to one adapter module. It brings no new transitive dependencies, and forze writes the verification order over its parsers. py_webauthn 3.0 is the close second (four new dependencies, including `pyOpenSSL`). |
| 28 | `ASSUMED` | **Each ceremony is consumed before verification, and the order is forze's**: type, challenge by `compare_digest`, exact origin, `rpIdHash`, UP and UV, the credential, the signature, then the counter, so the regression event names only authentic assertions. **Narrowed by rows 83 and 84** for the kit's registrations. |
| 29 | `ASSUMED` | **The counter rule is WebAuthn §7.2's "either non-zero"**, stricter than #986's "both non-zero", which would accept a stored 5 followed by a received 0. |
| 30 | `ASSUMED` | **Relying-party config is validated when the adapter is built**, refusing the misconfigurations in §5.7. A public suffix as `rp_id` is not detected. |
| 31 | `ASSUMED` | **Attestation is `none` only in this RFC**; any other value refuses startup. |
| 32 | `ASSUMED` | **Hinted passkey login is opt-in (`login_hints=False`).** With it on, the hint resolves through the password-account login, and `allowCredentials` is padded with stable keyed decoys to `max_credentials` entries, of lengths from `decoy_id_lengths`. A real id of another length still shows a passkey exists, which is why it is off by default (a departure from #986, §5.10). It beat 16-byte decoys always on (any longer real id gave a passkey away) and decoy lengths drawn from the store (they change as authenticators register, which would single out the stable real ids). |
| 33 | `ASSUMED` | **The user handle is 32 random bytes per principal**, kept on each credential row and reused from an active one. |
| 34 | `ASSUMED` | **The software authenticator is `forze_identity.authn.testing.SoftwareAuthenticator`**, with its own CBOR encoder over `cryptography` and not `fido2`, so the verifier is checked by an independent encoder. `forze_mock` gains only the context and `reissue_tokens`, and refuses `webauthn` through the orchestrator's existing wiring error. |
| 35 | `ASSUMED` | **Events reuse `LOGIN_FAILED` and `LOGIN_SUCCEEDED` with `details`**, and add `SECOND_FACTOR_REQUIRED`, `FACTOR_ENROLLED`, `FACTOR_REMOVED`, `RECOVERY_CODES_GENERATED`, `RECOVERY_CODE_USED`, `REAUTHENTICATED` and `WEBAUTHN_SIGN_COUNT_REGRESSION`. |
| 36 | `ASSUMED` | **Two new secrets, `challenge_token_pepper` and `recovery_code_pepper`**, join `AuthnKernelConfig` and its reused-secret refusal. |
| 37 | `ASSUMED` | **`authn_challenges.purge_expired` runs as a lifecycle background step on `BackgroundLoopControl`**, which P3 ships beside the table, as the mailbox and stored-file kits purge theirs. An app-scheduled operation lost: an app that forgot to schedule it would let the anonymous begin routes of P6 grow the table without bound. |
| 38 | `ASSUMED` | **The adapter uses `fido2`'s parsers alone (`>=2.2,<3`, row 27), not `Fido2Server`.** forze then owns the check order (row 28) and the exact-origin allowlist outright, where `Fido2Server` brings its own origin check and ordering that the adapter would have to override and re-test on every `fido2` release. |
| 39 | `ASSUMED` | **TOTP as the sole factor, attestation opt-in, two-factor step-up and an external IdP's `amr` are out of this RFC** and demand-gated (§8). |
| 40 | `ASSUMED` | **Phasing as in §12, one PR per phase.** P4 and P5 run in parallel; P3 may be built alongside P2 but merges after it. Whichever of P4 and P5 merges second wires the passkey path to `completes_login`. |
| 41 | `ASSUMED` | **The reauthentication and TOTP adapters refuse wiring without a `LoginLockoutGuard`** unless `acknowledge_no_lockout=True`: #987 makes the lockout mandatory for a 20-bit code, and a password re-check without one would repeat `change_password`'s gap. |
| 42 | `ASSUMED` | **`mfa_verify` refuses a factor its ticket did not list, or the policy no longer offers, with `factor_unavailable`, before it claims an attempt or checks a credential.** A recovery code is never tried on a ticket that offered only TOTP. |
| 43 | `ASSUMED` | **An unsatisfiable policy refuses construction** (`mfa_policy_unsatisfiable`): a mode other than `off` with nothing that can be asked (`totp`, `webauthn`, `password`); `required` with nothing that can be enrolled (`totp`, `webauthn` from P6); and `required` with a passkey first factor, `passkey_uv_satisfies_mfa=False` and no `totp`. The one case a spec cannot see (a WebAuthn config not requiring UV) is refused per login with `mfa_factor_unavailable`, not given a dead ticket. |
| 44 | `ASSUMED` | **The per-principal lockout key is `principal_digest(id)` = `sha256("lockout-principal:" + id)`, a key space apart from the login's.** A key built with `login_digest` from a derived string equals the key of a password login typed as that string, and failed logins for unknown names count by design, so anyone could lock it. WebAuthn's keys take a separately prefixed digest for the same reason. Overrides §5.3 step 1 and §5.7's `login_digest("webauthn:" + rawId)`. Accepted by the maintainer on 2026-12-01. (see EXECUTION-LOG.md, D-397) |
| 45 | `ASSUMED` | **A password re-check also counts on the account's logins**: on the principal key and on `login_digest` of its username and email; any locked key refuses, with the latest end as `retry_at`; a success resets them all. A stolen session then gets no password guesses beyond what logging in allows, as `change_password` counts. Widens row 9. Accepted by the maintainer on 2026-12-01. (D-398) |
| 46 | `ASSUMED` | **`forze_mock` gains a re-check port** (`MockReauthenticationPort`), so mock-backed apps can register `reauthenticate` and the mock-coverage gate holds. Narrows row 34. Accepted by the maintainer on 2026-12-01. (D-399) |
| 47 | `ASSUMED` | **`reauthentication_unavailable` is a 403; a reissue that loses its revision check answers `session_revoked`; a locked re-check emits `LOGIN_LOCKED` with `stage="reauthenticate"`; the request body is `{"password": ...}`, widened later by optional fields.** Accepted by the maintainer on 2026-12-01. (D-400) |
| 48 | `ASSUMED` | **`recheck_window` lives on `MfaPolicy`**, since the kit that attaches `RecentAuthRequired` cannot import `forze_identity`. Overrides §5.5's `TotpConfig` field. Accepted by the maintainer on 2026-12-01. (D-401) |
| 49 | `ASSUMED` | **The second-factor specs are opt-in for the inventory** (`SECOND_FACTOR_SPECS`, `spec_contributions(second_factors=True)`), since a catalogued spec nothing binds fails assembly. Holds row 10. Accepted by the maintainer on 2026-12-01. (D-402) |
| 50 | `ASSUMED` | **A missing keyring refuses through the registry's requirement** (`dependency_requirement_unbound`, naming `acknowledge_plaintext`); the adapter raises `totp_keyring_missing` only when built directly without one. Fills in row 23. Accepted by the maintainer on 2026-12-01. (D-403) |
| 51 | `ASSUMED` | **TOTP details:** a confirmation does not reset the principal key; a code matching two steps spends the later; the purge is a module function; P3 adds only `RECOVERY_CODE_USED`; no `TotpVerifierDepKey`; disabling or resetting nothing answers 204; the refusals are `totp_enrolment_invalid` (401), `totp_already_enrolled` (409), `totp_secret_unreadable` and `totp_lockout_missing`. Fills in rows 22, 35, 37 and 41. Accepted by the maintainer on 2026-12-01. (D-404) |
| 52 | `ASSUMED` | **`SecondFactor` and `MfaPolicy` grow by phase**: P3 names `totp` and `recovery_code` with `factors` and `recheck_window`, P2 adds `reauthentication`, P4 `password` and the mode, P6 `webauthn`. Accepted by the maintainer on 2026-12-01. (D-405) |
| 53 | `ASSUMED` | **A success resets only the keys of the factor that passed; the principal key, shared across factors, is never reset by a success and expires with its window**, so a right password never clears another factor's guessing run and §9's bound holds. Narrows row 45. Accepted by the maintainer on 2026-12-01. (see EXECUTION-LOG.md, D-406) |
| 54 | `ASSUMED` | **A passkey's lockout key is `sha256("lockout-webauthn:" + rawId)`**, apart from the login's key space and with the id's case kept, since `login_digest` lowercases and base64url ids differ by case. Overrides §5.7's key, as row 44 foresaw. Accepted by the maintainer on 2026-12-01. (D-407) |
| 55 | `ASSUMED` | **Flags and response shape are checked as registered:** `hwk`/`swk` follows the stored backup-eligible flag and an assertion that flips it is refused, as is backed-up without eligible; `crossOrigin: true` fails the origin step; `id` must equal `rawId`, binary fields are canonical unpadded base64url, and `rawId` is capped at 1,023 bytes on assertions too. Fills in rows 3 and 28. Accepted by the maintainer on 2026-12-01. (D-408) |
| 56 | `ASSUMED` | **Startup also refuses** an `rp_id` that is not a lowercase host name, an origin with its scheme's default port or port 0, and a bare string as `origins`. Widens row 30. Accepted by the maintainer on 2026-12-01. (D-409) |
| 57 | `ASSUMED` | **`webauthn_registration_failed` is a `validation` error (400)**, since a 401 would read as the session ending; labels are capped at 256 characters (`webauthn_label_invalid`). Accepted by the maintainer on 2026-12-01. (D-410) |
| 58 | `ASSUMED` | **After a stale counter write the re-read applies the counter rule again**, so a lower count is never written; a race's loser may be refused as a regression. Fills in row 29. Accepted by the maintainer on 2026-12-01. (D-411) |
| 59 | `ASSUMED` | **The passkey adapters emit `FACTOR_ENROLLED` and `FACTOR_REMOVED`** at registration finish and revoke; P5 adds those two kinds to `AuthnEventKind`, P6's operations do not emit them again, and TOTP joins with P4's events. Fills in row 35. Accepted by the maintainer on 2026-12-01. (D-412) |
| 60 | `ASSUMED` | **An ineligible principal's valid assertion gets the eligibility gate's own error**, a deactivated principal's passkeys being inactive under the cascade; `excludeCredentials` lists only active passkeys; the unique `credential_id` is a `required_indexes` entry, enforced by Postgres, with a pre-check on every store. Accepted by the maintainer on 2026-12-01. (D-413) |
| 61 | `ASSUMED` | **Hint decoys assume an exact login lookup**, as shipped; an app with a case-insensitive lookup that turns hints on can single out real ids, and the docs say so. Fills in row 32. Accepted by the maintainer on 2026-12-01. (D-414) |
| 62 | `ASSUMED` | **An enrolment ticket's `enrolment_id` is the TOTP enrolment's own token**: `mfa_challenge` starts the enrolment for the ticket's principal, `mfa_verify` takes the id back with the first code and confirms it through `confirm_enrolment`, and a foreign, expired or missing enrolment fails like a wrong code. Fills in §5.6's `mfa_challenge`. Accepted by the maintainer on 2026-12-01. (D-415) |
| 63 | `ASSUMED` | **Before P6, `mfa_challenge` answers a TOTP enrolment only**, with the TOTP enrolment body; the WebAuthn options join with P6. Accepted by the maintainer on 2026-12-01. (D-416) |
| 64 | `ASSUMED` | **The verify body names its factor by its field**: `ticket` and exactly one of `totp_code` and `recovery_code`, plus `enrolment_id` on an enrolment ticket, as the reauthenticate body does, instead of `factor` with a code; no `password` field until a ticket can list it. Overrides §5.6's `mfa_verify(ticket, factor, …)` shape. Accepted by the maintainer on 2026-12-01. (D-417) |
| 65 | `ASSUMED` | **A pending login's body also carries `"access_token_type": "Bearer"`**, the base response's non-null field, which `exclude_none` keeps; there is no ticket `expires_at`. Overrides §5.6's sample body. Accepted by the maintainer on 2026-12-01. (D-418) |
| 66 | `ASSUMED` | **`factor_unavailable` is a `precondition` error (400)**, since the non-disclosing posture could render an `authorization` error as a 404 without its code; `mfa_ticket_invalid` and `invalid_credentials` are 401 and `login_locked` 429. Fills in row 42. Accepted by the maintainer on 2026-12-01. (D-419) |
| 67 | `ASSUMED` | **A route whose policy offers `totp` or `recovery_code` without wiring it refuses construction** (`mfa_factor_unwired`), when the adapter is built, since the module does not see specs; otherwise `optional` would let every login through on the password. Widens row 43. Accepted by the maintainer on 2026-12-01. (D-420) |
| 68 | `ASSUMED` | **A ticket's failures count on its key and on the principal key, and a completed login resets the ticket's key only, never the principal key, even when the two are one**: both keys are checked before an attempt; a first factor with no login string keys its ticket by the principal key; a TOTP enrolment's confirmation, which counts on the principal key itself, adds only the ticket's. A password re-check then resets the login keys (row 45) but not the run on the principal key (row 53). Overrides §5.6 steps 4, 7 and 9 and its lockout paragraph. Accepted by the maintainer on 2026-12-01. (D-421) |
| 69 | `ASSUMED` | **A locked ticket emits `LOGIN_LOCKED` with `details={"stage": "second_factor"}`**, and `SECOND_FACTOR_REQUIRED` carries `factors` (comma-joined) and `enrol`; TOTP's confirmation emits `FACTOR_ENROLLED`, its disable and reset `FACTOR_REMOVED` with `revoked_by`, and recovery-code generation `RECOVERY_CODES_GENERATED` with `count`, the kinds row 51 and row 59 left to P4. P4 adds the three kinds, P5 the first two as well, and whichever merges second keeps one definition. Fills in row 35. Accepted by the maintainer on 2026-12-01. (D-422) |
| 70 | `ASSUMED` | **P4 ships no passkey rule**: the `required` validation with `webauthn` and `passkey_uv_satisfies_mfa=False`, the `mfa_factor_unavailable` backstop, the UV-passkey shortcut in `begin`, `webauthn` as a factor and `password` after a passkey wait for P5 and P6; `passkey_uv_satisfies_mfa` exists and nothing reads it yet. Row 40 holds for wiring the passkey login. Accepted by the maintainer on 2026-12-01. (D-423) |
| 71 | `ASSUMED` | **The user handle is the principal's first passkey's, revoked or not, and a principal without one gets an HMAC of the relying party id and the principal id under the challenge pepper**, so racing ceremonies, an enrolment after revoking every passkey or a pepper rotation once a passkey exists never name a second account on the authenticator; a rotation before the first passkey changes the keyed handle, so a registration abandoned on the authenticator can stay beside the next. The handle does not reveal the principal id, and it differs for each relying party. Overrides row 33 and §5.7's random handle. Accepted by the maintainer on 2026-12-01. (D-424) |
| 72 | `ASSUMED` | **A response is held to its ceremony more strictly**: the client data's `challenge` must be the issued spelling, compared in constant time, and a non-ASCII one is refused; client data carrying `topOrigin` fails the origin step; a hinted ceremony stores the ids its options listed and accepts no other; a registration requires byte-string `authData` before the attestation object is parsed, and a public key a signature can be checked with. Overrides §5.7's step 3 and widens steps 4 and 7 and its registration checks. Accepted by the maintainer on 2026-12-01. (D-425) |
| 73 | `ASSUMED` | **Startup also refuses** a non-integer `max_credentials` or decoy length, a `timeout` or `challenge_ttl` that is not a `timedelta`, an `rp_id` a browser reads as an IPv4 address (`127.1`), an origin whose host is not a lowercase host name, and passkey routes without both document ports of the ceremonies and the passkeys (`dependency_requirement_unbound`). Widens rows 30 and 56. Accepted by the maintainer on 2026-12-01. (D-426) |
| 74 | `ASSUMED` | **A principal's passkeys are read a page at a time with no cap**, each page after the last id read, since revoked rows stay; **the count and the insert are separate writes**, so simultaneous registrations can overrun `max_credentials`, and a hinted login then lists only the oldest `max_credentials` real ids. Atomic enforcement waits for a per-principal lock. Fills in §5.7's registration cap and the lifecycle list. Accepted by the maintainer on 2026-12-01. (D-427) **Fulfilled by rows 81 and 84** on Postgres with `tx_route` set; elsewhere this row still holds. |
| 75 | `ASSUMED` | **A passkey login's ticket counts on the passkey's own lockout key (row 54), not the principal key**, as `password_login` hands `mfa.begin` its login's key, so the step completing the login resets the passkey's failures as it does under `off`; with the principal key they would never reset, since a multi-factor mode leaves the reset to the completing step. Overrides row 68's principal key for a passkey first factor and §5.6's ticket carrying it. Accepted by the maintainer on 2026-12-02. (D-428) |
| 76 | `ASSUMED` | **Registering a passkey, at its begin and at its finish, and revoking one need a factor check within `recheck_window`** (`RecentAuthRequired`) beside `AuthnRequired`: a passkey logs in alone, so a stolen session that registered its own would keep the account past every session revocation. The guard runs as each operation starts, so a finish that starts after the check lapsed is refused; the window can end only during the finish's own run. Overrides §5.8's guards on `webauthn_register_begin`, `webauthn_register_finish` and `revoke_webauthn_credential`. Accepted by the maintainer on 2026-12-02. (D-429) |
| 77 | `ASSUMED` | **A passkey check after a first factor is bound to what began it**: the ceremony lists the principal's active passkeys and stores `mfa:<ticket id>` for a second factor or `reauthenticate:<session id>` for a re-check, and it is consumed before the binding is compared, so it answers no other check and gets one try. A principal with no active passkey gets `factor_unavailable`, and a re-check begun without a session `reauthentication_unavailable`. A registration begun for an enrolment ticket carries that ticket's binding and completes only it; one begun on the self-service route completes no ticket. Fills in §5.6's ceremony bound to the ticket and §5.8's bound to the principal. Accepted by the maintainer on 2026-12-02. (D-430) |
| 78 | `ASSUMED` | **A password after a passkey also counts on the account's login keys**: before the password is checked, a locked `login_digest` of the account's username or email refuses it (`login_locked`) beside the ticket's key (the passkey's, row 75) and the principal key; a wrong one counts on each of them, and the step completing the login resets the login keys and the ticket's key but never the principal key (row 53), as a re-check does (row 45), so a passkey holder gets no password guesses beyond what logging in allows. Widens §5.6's lockout paragraph. Accepted by the maintainer on 2026-12-02. (D-431) |
| 79 | `ASSUMED` | **The shapes of passkeys in the multi-factor login**: on a route offering `webauthn`, `mfa_challenge` declares `AuthnMfaChallengeDTO`, the TOTP enrolment's fields with `ceremony_id` and `options`, all optional; any other route keeps `AuthnTotpEnrolmentDTO`. `mfa_verify` takes `password`, and it and `reauthenticate` take `ceremony_id` with `credential`; an answer carrying an `attestationObject` is a registration, and the ticket decides which kind it accepts. A blank secret on either is malformed, never a wrong guess. A passkey rename requires `label`, and `null` clears it. `mfa_factor_unavailable` is a `precondition` (400). Overrides rows 63 and 64 and fills in row 43. Accepted by the maintainer on 2026-12-02. (D-432) |
| 80 | `ASSUMED` | **P6 is breaking for port implementers**: `ReauthenticationPort` gains `begin_reauthentication`, `FactorCredentials` gains `WebAuthnAssertionCredentials`, and `MfaPort.challenge` and `verify` widen to passkey ceremonies and registrations; the changelog carries the **Breaking** note, as P2's and P5's do. Widens §5.10's P6 row, which names only the new routes. Accepted by the maintainer on 2026-12-02. (D-433) |
| 81 | `ASSUMED` | **Creating a credential locks its principal's row**: a passkey registration and an API-key issue or rotation read the principal's policy row `for_update` before they write, a deactivation takes that row right after the password account, and a session issue takes it before its caller's API key, to match. The kit runs `webauthn_register_finish` and `issue_api_key` in a transaction on `tx_route`, so the lock lasts until the credential commits; a passkey registered while enrolling in the multi-factor login is stored by `mfa_verify` before its transaction opens, so its lock lasts only its own statement. It serializes on Postgres at read committed; Mongo, the mock store, `eligibility="allow_all"`, `tx_route=None` and a gate that ignores `for_update` take no lock. The lock row 74 waited for is the row an issue already locks. Fulfils row 74. Accepted by the maintainer on 2026-12-02. (D-442) **Widened by row 84.** |
| 82 | `ASSUMED` | **An enrolment ticket is spent right before its passkey is stored**, by a revision-checked write, so two verifications racing on one ticket store one passkey on every store; if the store then fails, the ticket stays spent. Closes the race Unit 47 left open. Accepted by the maintainer on 2026-12-02. (D-443) **Narrowed by row 84.** |
| 83 | `ASSUMED` | **The kit checks a standalone passkey registration's response inside its transaction**: on `webauthn_register_finish` a refused registration rolls back the ceremony's consumption, and the ceremony stays usable until it expires. With `tx_route=None` a refused one spends it, and so does a refused registration while enrolling in the multi-factor login, which `mfa_verify` checks before its transaction, as it does every factor. Narrows row 28 for that route. Accepted by the maintainer on 2026-12-02. (D-444) **Widened by row 84.** |
| 84 | `ASSUMED` | **A passkey enrolled at login registers in the kit's transaction too**: `MfaPort.verify` takes `registration_tx`, which the kit sets to its `tx_route` transaction. The ceremony's consumption, the principal's row lock, the ticket's spend and the passkey commit or roll back together, and the ticket's attempt and a failure are counted outside it. So rows 81 and 83 hold at `mfa_verify` as on `webauthn_register_finish`, and there a store failing after the spend leaves the ticket live; row 82's spent ticket remains only under `tx_route=None`. Widens rows 81 and 83 and narrows row 82. Accepted by the maintainer on 2026-12-03. (D-445) |

## 12. Phasing

| Phase | Ships | Gated on |
|---|---|---|
| **P1** | `AuthnContext`; the context fields on `AuthnIdentity` and `VerifiedAssertion`; orchestrator stamping; `amr` and `auth_time` claims and the cache change; the refresh-token context segment; the JWT verifier's parsing; the mock lifecycle's context; `RecentAuthRequired`; docs (step-up, part 1); changelog `Added` | nothing |
| **P2** | `ReauthenticationPort`, `PasswordFactor`, `ReauthenticationAdapter`; `reissue_tokens` in the identity and mock lifecycles; the session-id-only context for `sid`-only tokens; `MfaPolicy(reauthentication=)`; the `reauthenticate` op and route; docs (step-up, part 2); changelog `Added` and **Breaking** | P1 |
| **P3** | `authn_challenges` and its store; the TOTP service, documents, ports and adapters; recovery codes; `MfaPolicy.factors`; the TOTP and recovery ops and routes; TOTP as a reauthentication factor; the deactivation leg; peppers; recipe DDL; docs (TOTP section) | P1; merges after P2 |
| **P4** | `MfaPolicy.mode`, the ticket fields and the policy validation; `MfaPort`, `MfaPending` and `MfaAdapter`; `AuthnLoginResponseDTO`; `completes_login` on the orchestrator; `mfa_challenge` and `mfa_verify` with routes; enrolment under `required` for TOTP; the new events; docs (multi-factor section) | P3 |
| **P5** | `AuthnMethod` `webauthn`; `authenticate_with_webauthn`; the WebAuthn ports and value objects; `WebAuthnConfig` validation; the credential document; the `fido2` adapter; the ceremony and lifecycle adapters; the deactivation leg; `SoftwareAuthenticator`; the `webauthn` extra; recipe DDL; changelog `Added` and **Breaking** | P3 (challenge store); parallel with P4 |
| **P6** | The passkey ops and routes; passkeys in `mfa_challenge` and `mfa_verify` (second factor, enrolment, UV as both); `begin_reauthentication` and passkey re-checks; docs (passkeys section) | P4 and P5 |

An app can stop after any phase. After P2 it has step-up with a password re-check. After P3
it has TOTP and recovery codes as step-up factors. After P4 it has a multi-factor login with
TOTP. After P6 it has passkeys everywhere.
