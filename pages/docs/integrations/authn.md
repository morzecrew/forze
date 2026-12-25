---
title: Authentication
icon: lucide/key-round
summary: First-party authentication — passwords, tokens, API keys and passkeys
---

`forze[authn]` is the built-in authentication stack — the `forze_identity.authn`
plane. It implements the verify-then-resolve seam from [Identity &
access](../identity-tenancy-enc/identity.md): password (Argon2), bearer-token (Forze JWT),
API-key and passkey verifiers, paired with resolvers that map a `VerifiedAssertion` to a
`UUID` principal.

## Install

```bash
uv add 'forze[authn]'
```

It's document-backed — the account, session, and identity-mapping stores are
ordinary document specs you wire to a database.

## Wire it

`AuthnDepsModule` registers a first-party stack per route. `authn` enables the
credential families a route accepts; `kernel` carries the signing/secret config:

```python
from forze.application.execution import DepsRegistry
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig

deps = DepsRegistry.from_modules(
    AuthnDepsModule(
        kernel=AuthnKernelConfig(...),
        authn={"api": frozenset({"token", "api_key"})},
    ),
)
```

A route's [`AuthnSpec`](../identity-tenancy-enc/identity.md) selects verifiers and a resolver
by profile name; override the defaults via `token_verifiers`, `resolvers`, etc. Each override
must name a route in `authn`, and a verifier override a method that route enables; any
other is refused when the module is built. A `token_verifiers` override also needs a
`resolvers` override on its route: the default resolver would take an external token's
subject as an internal principal id.

### Principal eligibility

Before every authentication, credential issue and credential change, authn asks whether the
principal may still authenticate. `eligibility=` chooses what answers, for every route the
module wires:

| `eligibility=` | Reads | Admits |
|---|---|---|
| `"policy_principal"` (default) | the authz plane's `policy_principal` document, row-locked on issue | an active row, so a deactivation takes effect on the next check |
| a gate factory | the registry you name | what your gate admits |
| [`local_identity_deps`](../recipes/local-identity.md#principal-eligibility)'s default | the policy-principal document where it resolves, otherwise the preset's key file | an active row; or, from the key file, a principal named on an API key |
| `"allow_all"` | nothing | every principal: nobody is checked |

The default is for deployments running the authz plane, whose policy principals are the
principal registry. A deployment with a registry of its own, such as a users table, passes a
factory that builds a gate over it:

```python
from typing import final

import attrs

from forze.application.contracts.authn import AuthnSpec, PrincipalEligibilityPort
from forze.application.execution import ExecutionContext
from forze_identity.authn import AuthnDepsModule


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableUserEligibility:
    """Build the gate over the application's own users table."""

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> PrincipalEligibilityPort:
        return UserEligibility(users=ctx.doc.query(user_spec))  # refuses unknown or inactive


AuthnDepsModule(
    kernel=kernel,
    authn={"api": frozenset({"token"})},
    eligibility=ConfigurableUserEligibility(),
)
```

The gate must:

- refuse a principal it does not know with `authentication`, as it refuses an inactive one;
- read state that is not tenant-aware, because eligibility runs before a tenant is bound;
- read the row locked when asked `for_update` inside a transaction, if an issue should
  serialize with the gate's own deactivation.

Only the default gate skips its read after a
[fast-path admission](#skip-the-eligibility-read). A factory's gate reads on every check.

The default gate needs its document. If `authz_policy_principals` has neither its own route nor
a plain document fallback, the boot is refused (`dependency_requirement_unbound`), naming the
route and the three ways out: wire the document, pass a gate, or declare `allow_all`. A plain
fallback, as on the mock, satisfies the check even when it holds no policy principals, so there
an unseeded principal still gets `Principal not found`. `principal_deactivation` routes are
checked the same way: each needs the authz principal registry on `authz_route` and a token
lifecycle on its own route, and a plain registration of either counts.

`allow_all` is a declared decision, never a fallback. With it, deactivating a principal no
longer blocks token issuance, so revocation rests on credential lifecycle alone: session revoke
and API-key revoke. It logs a warning when the module is constructed, and it is a
[production posture](../running-in-prod/production-posture.md) finding: under a production
posture each route refuses the boot unless an `Exempt` names `authn_eligibility:<route>` with
its reason, whether the module or its built `Deps` (as `local_identity_deps` returns) is
passed. Any other string, or a value that is not callable, is refused when the module is
constructed (`authn_eligibility_invalid`).

[`local_identity_deps`](../recipes/local-identity.md#principal-eligibility) chooses its gate by
what is wired.

## What it provides

| Capability | Default implementation | Dep key |
|------------|------------------------|---------|
| Orchestrator | `AuthnOrchestrator` | `AuthnDepKey` |
| Token verifier | `ForzeJwtTokenVerifier` | `TokenVerifierDepKey` |
| Password verifier | `Argon2PasswordVerifier` | `PasswordVerifierDepKey` |
| API-key verifier | `HmacApiKeyVerifier` | `ApiKeyVerifierDepKey` |
| Principal resolver | `JwtNativeUuidResolver` | `PrincipalResolverDepKey` |
| TOTP enrolment | `TotpAdapter` | `TotpLifecycleDepKey` |
| Recovery codes | `RecoveryCodesAdapter` | `RecoveryCodesDepKey` |
| Passkey verifier and ceremonies | `WebAuthnAdapter` | `WebAuthnVerifierDepKey`, `WebAuthnCeremonyDepKey` |
| Passkey management | `WebAuthnCredentialLifecycleAdapter` | `WebAuthnCredentialLifecycleDepKey` |
| Multi-factor login | `MfaAdapter` | `MfaDepKey` |
| Knowledge factor (the password re-check and second factor) | `PasswordAccountKnowledgeFactor` | none: `AuthnDepsModule(knowledge_factors=...)` |

## Step-up

A stolen session can do everything its holder can. For the few operations that should need a
recent login, such as deleting a workspace, guard them with `RecentAuthRequired`. It reads how
and when the caller last proved who they are, and refuses when that was too long ago.

```python
from datetime import timedelta

from forze.application.hooks.authn import AuthnRequired, RecentAuthRequired

registry = (
    registry.bind(ns.key("delete_workspace"))
    .bind_outer()
    .before(
        AuthnRequired().to_step(),
        RecentAuthRequired(max_age=timedelta(minutes=5)).to_step(),
    )
    .finish(deep=True)
    .freeze()
)
```

Its step requires the `authn.principal` capability, so it runs after `AuthnRequired`. Pass
`amr=frozenset({...})` to also require that the check used one of those methods.

**What it reads.** A password login records an `AuthnContext` on the identity: `amr` is `pwd`
and `auth_time` is when the password passed (with several factors, the oldest one). The access
token carries both as the `amr` (a sorted list) and `auth_time` (Unix seconds) claims, and the
refresh token carries them in a second segment that its digest covers. A refresh and a tenant
switch copy them, so neither moves `auth_time` forward. Changing the segment makes the token an
invalid refresh token.
Postgres needs no new column. The tokens stay opaque to clients.

**What it refuses.**

| Caller | Error code |
|---|---|
| no bound identity | `auth_required` |
| a delegated identity: an agent acted, the human did not re-check | `insufficient_user_authentication` |
| no context, or no `auth_time`: an API key, an external IdP's token, or a session issued before the context existed | `insufficient_user_authentication` |
| an `auth_time` more than 10 seconds in the future | `insufficient_user_authentication` |
| an `auth_time` older than `max_age` | `insufficient_user_authentication` |
| an `amr` that shares nothing with the guard's `amr` | `insufficient_user_authentication` |

Every refusal is an `authentication` error, so it answers 401, and the error code is the one
[RFC 9470](https://www.rfc-editor.org/rfc/rfc9470) gives step-up. A client that refreshes on
every 401 would refresh, retry and fail again. Map the code to 403 with
`ErrorRendering(status_by_code={"insufficient_user_authentication": 403})`
([error rendering](fastapi.md)).

**Where it fails closed.** MCP, Temporal and durable runs rebuild the identity from
ids, so the context is gone and the guard refuses. A realtime connection keeps the context it
connected with. The mock token lifecycle carries the context like the real one, so mock-backed
tests can exercise the guard.

### Reauthenticate

When the guard refuses, the client asks for the password again and calls `reauthenticate`
instead of logging in. It checks the password for the caller's own session and rotates that
session into one whose `auth_time` is now. Turn it on in the spec and give the module a lockout:

```python
from forze.application.contracts.authn import AuthnSpec, MfaPolicy
from forze.application.integrations.authn import LockoutConfig
from forze_identity.authn import AuthnDepsModule

spec = AuthnSpec(
    name="main",
    enabled_methods=frozenset({"password", "token"}),
    mfa=MfaPolicy(reauthentication=True),
)

module = AuthnDepsModule(
    kernel=kernel,
    authn={"main": frozenset({"password", "token"})},
    token_lifecycle={"main"},
    reauthentication={"main"},
    lockout=LockoutConfig(),
)
```

`build_authn_registry(spec)` then registers `reauthenticate` behind `AuthnRequired`, and
`attach_authn_routes` serves it as `POST /reauthenticate` with a `{"password": ...}` body, or
`{"totp_code": ...}` on a route that also offers TOTP (`MfaPolicy(factors={"totp"})` and
`AuthnDepsModule(totp=...)`). On a route with [passkeys](#passkeys), `reauthenticate_begin`
(`POST /reauthenticate/options`) answers request options listing the principal's passkeys and
a `ceremony_id`, bound to the caller's session; the browser's answer goes to
`POST /reauthenticate` as `{"ceremony_id": ..., "credential": ...}`. It answers a token pair
like login. In cookie mode it rotates
both cookies behind the same CSRF gate. Without `MfaPolicy(reauthentication=True)` nothing registers, so the routes and the
OpenAPI document stay as they were.

**What changes.** The new tokens carry the checked factor's `amr` alone, `pwd`, `otp`, or a
passkey's `hwk` or `swk` (with `mfa` when it verified the user), and an `auth_time` of now. The methods are replaced, not merged: one `auth_time` cannot say which of several methods was
recent, so a password re-check after a two-factor login does not satisfy a guard asking for
`otp`. The old session is marked rotated, as a refresh marks it. Its access token stops
verifying at once, except under `session_binding="family"`, where it verifies until it expires,
as after a refresh. Its refresh token answers `refresh_superseded` within the reuse grace and
counts as reuse after it. The new session stays in the same family and tenant.

**Lockout.** A valid session gets no password guesses beyond what logging in already allows.
Every wrong password counts on a lockout key for the principal and on the keys of every login
the account accepts, its username and its email, which failed logins count on too; with a
[source limit](#limits-per-source) and a client address, on those logins' backstops, which a
right password never resets. Once any of
them is locked, a re-check answers 429 `login_locked`, even with the right password, until the
latest window ends. So failed logins and wrong re-checks reach the threshold together, and
guessing here locks the password login as well. A right password resets the login keys; the
principal key is shared with the other factors and only expires with its window, so a right
password never clears another factor's guessing run. To check a secret your app holds
instead of the password account, see [Your own knowledge factor](#your-own-knowledge-factor).
A principal
without a password account counts on its principal key alone, and so do a TOTP code and a
passkey, which have no login string: wrong ones lock re-checks, not the password login. A code is accepted
once, so one already used to confirm or re-check is refused. With a
[source limit](#limits-per-source) and a client address, every re-check, whatever its factor,
also spends its source's budget, ahead of the lockout: a wrong one keeps its unit, and a source
over its limit answers 429 `source_limited` before any lockout key is read. `AuthnDepsModule` refuses
`reauthentication` routes without `lockout` (`reauthentication_lockout_missing`) unless you pass
`acknowledge_no_lockout=True`, and routes missing from `token_lifecycle`
(`reauthentication_token_lifecycle_missing`).

**What it refuses.**

| Caller | Error code |
|---|---|
| no bound identity | `auth_required` (401) |
| a delegated identity | `delegate_denied` (403) |
| no session to rotate: an API key or an external IdP's token | `reauthentication_unavailable` (403) |
| a wrong password, or a principal without a password account | `invalid_credentials` (401) |
| a wrong, spent or unenrolled TOTP code, or any code on a route without TOTP | `invalid_credentials` (401) |
| a passkey that fails, answers another session's ceremony, or any passkey on a route without them | `invalid_credentials` (401) |
| `reauthenticate_begin` for a principal without a passkey | `factor_unavailable` (400) |
| a body without exactly one of `password`, `totp_code` and `credential`, or a `credential` without its `ceremony_id` | validation error (422) |
| a locked principal | `login_locked` (429) |
| a source over its [limit](#limits-per-source) | `source_limited` (429) |
| a session revoked, rotated or expired since the token was issued | `session_revoked` (401) |

A session issued before the context existed carries only its session id. The guard refuses
it, and `reauthenticate` can rotate it into a session with a full context. A tenant switch
from it writes no `amr` claim.

Events: a wrong factor emits `LOGIN_FAILED` with `details` `stage="reauthenticate"` and
`factor` `"password"`, `"totp"` or `"webauthn"`, and a right one `REAUTHENTICATED`. The mock
module serves the operation over its seeded passwords, refuses every TOTP code and passkey,
starts no passkey check, and counts on its own `lockout`;
without one it refuses the same way,
unless `MockDepsModule(acknowledge_no_lockout=True)`.

## TOTP and recovery codes

A principal can enrol an authenticator app (TOTP, RFC 6238) and keep a set of single-use
recovery codes. This section covers enrolling and managing them; to ask for them at login,
see [Multi-factor login](#multi-factor-login).

Offer them on the route's spec, and wire them in the deps module:

```python
from datetime import timedelta

from forze.application.contracts.authn import AuthnSpec, MfaPolicy
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    LockoutConfig,
    TotpConfig,
    authn_challenge_purge_lifecycle_step,
)

spec = AuthnSpec(
    name="api",
    enabled_methods=frozenset({"password", "token"}),
    mfa=MfaPolicy(factors=frozenset({"totp", "recovery_code"})),
)

AuthnDepsModule(
    kernel=AuthnKernelConfig(
        ...,
        challenge_token_pepper=secrets["challenge_pepper"],
        recovery_code_pepper=secrets["recovery_pepper"],
    ),
    authn={"api": spec.enabled_methods},
    totp={"api"},
    recovery_codes={"api"},
    totp_config=TotpConfig(issuer="Acme"),
    lockout=LockoutConfig(),
)

lifecycle_steps = [authn_challenge_purge_lifecycle_step()]
```

The two peppers are secrets of their own, at least 32 bytes each, and rotate like the others
(see [Peppers](#peppers)). They join the kernel's refusal of a revocation-state MAC key that
reuses another authn secret.

`build_authn_registry(spec)` then registers these operations, and `attach_authn_routes`
mounts them:

| Operation | Route | Guard |
|---|---|---|
| `totp_enrol` | `POST /totp/enrolment` | a bound identity, not an agent's |
| `totp_confirm` | `POST /totp/enrolment/confirm` (204) | a bound identity, not an agent's |
| `totp_disable` | `DELETE /totp` (204) | a factor check within `MfaPolicy.recheck_window` |
| `totp_reset` | `DELETE /admin/principals/{id}/totp` (204) | `admin_guards`, registered only with them |
| `generate_recovery_codes` | `POST /recovery-codes` (201) | a factor check within `MfaPolicy.recheck_window` |
| `count_recovery_codes` | `GET /recovery-codes` | a bound identity; a query |

With the default `MfaPolicy()` none of them is registered, and no new table or secret is
needed.

**Enrolment.** `totp_enrol` answers the secret (base32), an `otpauth://totp/` URI for a QR
code, and an `enrolment_id`, valid for `TotpConfig.enrolment_ttl` (10 minutes). Rendering the
QR code is the client's job. `totp_confirm` takes the `enrolment_id` and the code the app
shows. Only then does the credential exist, and the confirming code cannot be used again. A
principal holds one credential: enrolling again answers `totp_already_enrolled` (409) until
it is disabled. An unknown, expired, used or foreign `enrolment_id` answers
`totp_enrolment_invalid`, and a wrong code `invalid_credentials`, both 401.

**Codes.** The defaults are SHA-1, 6 digits and 30-second steps, which every authenticator
app supports; `TotpConfig` takes SHA-256 or SHA-512, 6 to 8 digits, and a `window` of 0 to 2
steps either side for clock drift (1 by default). A code is accepted once, and never a code
older than the last accepted one. Two requests with one code, at the same moment, pass once.

**Recovery codes.** `generate_recovery_codes` answers ten codes shaped `XXXXX-XXXXX`, shown
once; the previous set stops working at once. Each works once. Input ignores case, dashes
and spaces, and reads `O`, `I` and `L` as `0`, `1` and `1`. Only keyed hashes are stored,
under `recovery_code_pepper`. Generating a set emits `RECOVERY_CODES_GENERATED`, and spending
one emits `RECOVERY_CODE_USED`. Confirming TOTP emits `FACTOR_ENROLLED`, and disabling or
resetting it `FACTOR_REMOVED` with `revoked_by` (`owner` or `admin`).

**The fresh check.** Disabling TOTP and generating codes need a factor check within
`MfaPolicy.recheck_window` (5 minutes): a login, or a [reauthentication](#reauthenticate) with
the password or a TOTP code. An older session answers `insufficient_user_authentication`, as
[step-up](#step-up) describes. Disabling takes no code,
so someone who lost the phone can still disable it after logging in.

**Sealing.** The secret is sealed by the keyring with no tenant and the principal in the
associated data, so a secret copied to another principal's row does not open. Without a
keyring (`CryptoDepsModule`) the boot is refused, unless `TotpConfig(acknowledge_plaintext=True)`
stores secrets in the clear. A sealing adapter refuses a plain row and the reverse
(`totp_secret_unreadable`), so a development row never reaches production silently.

**Lockout.** A code holds about 20 bits, so wrong confirmations count on the module's
`lockout`, keyed per principal. Once locked, a confirmation answers `login_locked` (429)
before the code is checked. With a [source limit](#limits-per-source) and a client address, a
confirmation spends its source's budget first: a wrong code keeps its unit, and a source over
its limit answers `source_limited` (429) before the lockout is read. Without `lockout` the
module is refused, unless `TotpConfig(acknowledge_no_lockout=True)`.

**Storage.** Three tenant-unaware, sensitive documents: `authn_challenges` (pending
enrolments), `authn_totp_credentials` and `authn_recovery_codes`; on Postgres, create them
from [the recipe](../recipes/provision-identity-postgres.md#second-factors). Catalogue them with
`spec_contributions(second_factors=True)`. Expired challenges are refused at once and deleted
by `authn_challenge_purge_lifecycle_step()` on an interval. Disabling or resetting TOTP
deletes the row, and deactivating a principal marks its credential inactive.

## Multi-factor login

A password alone lets in anyone who learned it. A multi-factor login asks a principal that
enrolled TOTP or a passkey for it after the password, asks a passkey login for the password
or a code, and can require every principal to enrol a factor. Until the second factor passes,
the login issues no tokens and sets no cookie.

Set a mode on the policy, and add the route to `mfa` beside its TOTP, passkey and
recovery-code routes:

```python
from forze.application.contracts.authn import AuthnSpec, MfaPolicy
from forze_identity.authn import AuthnDepsModule, LockoutConfig, TotpConfig

spec = AuthnSpec(
    name="api",
    enabled_methods=frozenset({"password", "token"}),
    mfa=MfaPolicy(mode="optional", factors=frozenset({"totp", "recovery_code"})),
)

AuthnDepsModule(
    kernel=kernel,
    authn={"api": spec.enabled_methods},
    token_lifecycle={"api"},
    totp={"api"},
    recovery_codes={"api"},
    mfa={"api"},
    totp_config=TotpConfig(issuer="Acme"),
    lockout=LockoutConfig(),
)
```

Tickets live in `authn_challenges`, the table [TOTP](#totp-and-recovery-codes) already needs,
so there is no new table or secret.

**The policy.**

| Field | Default | Meaning |
|---|---|---|
| `mode` | `"off"` | `off`: never ask. `optional`: ask a principal that holds an offered factor; one that holds none, or only recovery codes, logs in with its first factor. `required`: ask everyone, and have a principal without a factor enrol TOTP or a passkey while logging in |
| `factors` | `frozenset()` | the second factors offered: `totp`, `webauthn`, `recovery_code`, `password` |
| `ticket_ttl` | 5 minutes | how long a login waits for its second factor, at most 15 minutes |
| `ticket_attempts` | 3 | second-factor attempts one login gets, from 1 to 10 |
| `passkey_uv_satisfies_mfa` | `True` | whether a passkey that verified its user completes a login alone, as two factors in one check |

`optional` is per principal, not per login: whoever enrolled is always asked. A factor of the
first factor's own family is never asked: a password login is not asked for the password, nor
a passkey login for a passkey. A policy that can never ask is refused when it is built
(`mfa_policy_unsatisfiable`): a mode other than `off` without `totp`, `webauthn` or
`password` among the factors, since recovery codes alone never ask, and `required` without
`totp` or `webauthn`, since a principal without a factor could then never log in. The spec
also refuses a mode other than `off` on a route with password logins without `totp` or
`webauthn`, and `required` on a route with passkey logins, `passkey_uv_satisfies_mfa=False`
and no `totp`: such a passkey login could enrol nothing but another passkey. With `off`, the
default, nothing registers, the login's body and OpenAPI schema stay as they were, and no
`MfaDepKey` is resolved.

**The login.** With a mode other than `off`, `password_login` and `webauthn_login_finish`
declare `AuthnLoginResponseDTO`, the token response plus four optional fields. When a second
factor is due they answer them and no tokens:

```json
{"mfa_required": true, "ticket": "…", "factors": ["totp", "recovery_code"],
 "enrolment_required": false, "access_token_type": "Bearer"}
```

`factors` lists what the principal can use: TOTP when it holds one, a passkey when it holds
an active one, the password after a passkey when the principal has a password account (or
[your own knowledge factor](#your-own-knowledge-factor) holds a secret for it), and
recovery codes when some are left. A passkey that verified its user completes the login
alone, unless `passkey_uv_satisfies_mfa=False`. When the login needs nothing more, it answers
tokens as before. `refresh_tokens`
and the tenant switch keep the plain token response under every mode.

**Completing it.** Two anonymous operations take the ticket in the body, so list both paths in
`anonymous_paths`, like `/login`:

| Operation | Route | Body | Answers |
|---|---|---|---|
| `mfa_verify` | `POST /mfa/verify` | `ticket` and one of `totp_code`, `recovery_code`, `password`, or `ceremony_id` with `credential`; plus `enrolment_id` for a TOTP enrolment | the token pair; in cookie mode it sets both cookies behind the CSRF gate, like login |
| `mfa_challenge` | `POST /mfa/challenge` | `ticket` and `factor` (`totp` or `webauthn`) | for `webauthn`, request options listing the principal's passkeys and a `ceremony_id`, bound to the ticket; on an enrolment ticket, creation options for `webauthn`, or for `totp` a TOTP enrolment: the secret, its URI and an `enrolment_id`, returned once |

On a route offering passkeys, `mfa_challenge` declares `AuthnMfaChallengeDTO`, which holds
either answer, and the route drops the fields of the other; any other route keeps the TOTP
enrolment's own body. The tokens carry `amr` holding both factors and `mfa`: `pwd` and `otp`,
`hwk` or `swk` for a passkey, `recovery` for a recovery code. `auth_time` is the first
factor's. That is the older check, so a [step-up](#step-up) guard shorter than the gap between
the two factors refuses right after the login, and the user re-checks once.

**Enrolment under `required`.** A principal with no factor to ask gets an enrolment ticket
(`enrolment_required` is true, and `factors` lists the offered `totp` and `webauthn`, never
the first factor's family). For TOTP, the client calls `mfa_challenge` for the secret, shows
the QR code, and sends the first code with the `enrolment_id` to `mfa_verify`, which confirms
the enrolment and completes the login. For a passkey, `mfa_challenge` answers creation
options, and `mfa_verify` stores the passkey the browser created and completes the login; a
registration begun on `/webauthn/register/options` does not answer the ticket, nor the
ticket's on `/webauthn/register`. The ticket is spent just before the passkey is stored, so of
two `mfa_verify` calls racing on one ticket only the one that gets tokens stores a passkey.
The kit checks and stores it in a transaction on `tx_route`, as on `/webauthn/register`: the
principal's row lock lasts until the passkey commits, and a refused registration rolls back
its ceremony and the ticket's spend, while the ticket's attempt and the failure still count.
With `tx_route=None` a refused registration spends its ceremony, and a store failing after the
spend, on a credential id registered meanwhile, needs a new login. A
passkey that did not verify its user, on a route whose passkeys need not, with nothing but
another passkey to enrol, is refused with `mfa_factor_unavailable` rather than handed a ticket
that could never complete. Until a principal enrols, its first factor alone protects it:
whoever holds that password can enrol their own authenticator and get in. Have users enrol
before you switch the mode to `required`.

**Lockout.** A ticket carries the first factor's lockout key, the password login's or the
passkey's, so wrong second factors count on the same key as wrong first factors, and enough
of them lock that login itself. With a [source limit](#limits-per-source) and a client
address, that login counted on its (login, source) pair, so the ticket counts on the pair
instead: wrong second factors lock that login from that source, as wrong first factors from it
would, and events still carry the login's own key. A wrong password after a passkey also counts on the keys of
the account's logins, as a failed login does, or with a [source limit](#limits-per-source) and
a client address on their backstops, which completing the login never resets. They
also count on the principal's own key, which every login of the account shares, as
`reauthenticate` does, so starting tickets under the username and then the email buys no more
guesses. Only the step that completes the login resets the login key, or its pair, which it
also makes familiar: a right password between wrong codes does not. The principal's key only
expires with its window. Each verification also spends its source's budget, ahead of the
lockout: a wrong factor keeps its unit, and a source over its limit answers `source_limited`
(429). Without
`lockout` the module is refused (`mfa_lockout_missing`) unless you pass
`acknowledge_no_lockout=True`, and so are `mfa` routes missing from `token_lifecycle`
(`mfa_token_lifecycle_missing`) or from both `totp` and `webauthn` without enabling the
`webauthn` method (`mfa_factor_unwired`). A policy offering a factor the route does not wire
(recovery codes on a route missing from `recovery_codes`, say, passkeys on a route that only
enables the method, or `password` with neither `kernel.password` nor a `knowledge_factors`
entry) is refused when the route's operations are built.

**What it refuses.** Every check runs in this order, and none of the answers says anything
about the account: the caller already passed the first factor.

| Case | Error code |
|---|---|
| an unknown, expired or used ticket, another route's, or one whose attempts ran out | `mfa_ticket_invalid` (401): start the login again |
| a factor the ticket did not list, or the policy no longer offers; `mfa_challenge` with nothing to start | `factor_unavailable` (400), before an attempt is spent |
| a locked login or principal key | `login_locked` (429) |
| a wrong, spent or another principal's code, another principal's enrolment, a wrong password, a passkey that fails or answers another ticket's ceremony, a failed passkey registration | `invalid_credentials` (401): ask for the factor again |
| a body without exactly one factor, a blank code or password, or a `credential` without its `ceremony_id` | validation error (422), before an attempt is spent |

Each verification spends one attempt before the code is checked, so concurrent guesses never
exceed `ticket_attempts`, and of two requests completing one ticket only one gets tokens. A
recovery code is never tried on a ticket that did not list it. Recovery codes are never a
re-check factor: `reauthenticate` refuses one as `invalid_credentials`.

Events: a pending login emits `SECOND_FACTOR_REQUIRED` with the listed `factors`; a wrong
second factor `LOGIN_FAILED` with `details` `stage="second_factor"` and its `factor`; a
locked one `LOGIN_LOCKED`. `LOGIN_SUCCEEDED` fires once, when the login completes, with the
`amr` in `details`; a recovery code also emits `RECOVERY_CODE_USED`. The mock module does not
implement the multi-factor login.

## Your own knowledge factor

The password re-check and the `password` second factor read the principal's password account
and check its Argon2 hash. If your app checks that secret itself, say a passphrase that opens
the user's key file, a second hash of it in a password account must change with every
passphrase change, and a stale one keeps accepting the old passphrase. Implement
`KnowledgeFactorPort` instead and give the route an entry in `knowledge_factors`:

```python
from collections.abc import Sequence
from uuid import UUID

import attrs

from forze.application.contracts.authn import KnowledgeFactorPort


@attrs.define(frozen=True, kw_only=True)
class KeyFileFactor(KnowledgeFactorPort):
    key_files: KeyFileStore  # your own store

    async def enrolled(self, principal_id: UUID) -> bool:
        return await self.key_files.exists(principal_id)

    async def logins(self, principal_id: UUID) -> Sequence[str]:
        # The passphrase is also what the password login takes, under these logins.
        return await self.key_files.logins_of(principal_id)

    async def verify(self, principal_id: UUID, secret: str) -> bool:
        return await self.key_files.opens(principal_id, secret)
```

```python
module = AuthnDepsModule(
    kernel=kernel,  # no password section
    authn={"main": frozenset({"password", "token", "webauthn"})},
    password_verifiers={"main": key_file_login},
    knowledge_factors={"main": lambda ctx, spec: KeyFileFactor(key_files=key_files)},
    token_lifecycle={"main"},
    reauthentication={"main"},
    webauthn={"main"},
    mfa={"main"},
    webauthn_config=webauthn_config,
    lockout=LockoutConfig(),
)
```

A route with an entry needs no `kernel.password`, and neither does a password login whose
verifier is in `password_verifiers`. An entry for a route in neither `reauthentication` nor
`mfa` is refused when the module is built. A route without one checks the password account
through `PasswordAccountKnowledgeFactor`, from `forze_identity.authn.adapters`, which you can
wrap, to accept either secret during a migration for example.

| Method | Answers | Asked by |
|---|---|---|
| `enrolled(principal_id)` | whether the principal has a secret a check could pass | the multi-factor login, to list `password` on a ticket |
| `logins(principal_id)` | the logins the password login accepts with this same secret | both checks, to count on those logins' lockout keys |
| `verify(principal_id, secret)` | whether the secret is the principal's | both checks |

**What stays the same.** forze keeps everything around the check: the lockout keys and what
resets them, the events, the uniform `invalid_credentials` and the context. The factor is
still `password` in `MfaPolicy`, in the `reauthenticate` and `mfa_verify` bodies and in event
`details`, and it still adds `pwd` to `amr`, so `RecentAuthRequired(amr={"pwd"})` guards pass
as before. A login whose `amr` holds `pwd`, through your own password verifier too, is never
asked for it: two secrets the user knows are one factor.

**Which logins to name.** A check counts on the principal's lockout key and on the key of each
login `logins` returns, which failed logins under that login count on too (with a source limit
and an address, its backstop). Name exactly the
logins the password login opens with this same secret. Naming none when the secret is also
the login password gives a stolen session a budget of its own on the principal's key, twice
the guesses per window. Naming another principal's login lets this principal's wrong guesses
lock it.

**Timing and errors.** forze calls `verify` whatever `enrolled` would say, so take the same
time for a principal without a secret as for a wrong one. What `verify` answers decides what
counts:

| `verify` | Counted on every key, with `LOGIN_FAILED` | The caller gets |
|---|---|---|
| `True` | no | the check passes |
| `False`, or a `CoreException` of kind `authentication` | yes | `invalid_credentials` (401) |
| a `CoreException` of kind `infrastructure` or `timeout` | no | the error as it is |
| any other exception | yes | the error as it is |

Raise an outage of your store as `exc.infrastructure(...)`, or `exc.timeout(...)` for an
elapsed deadline. Anything else counts toward the lockout, so a store failing with a driver
error locks the principal's re-checks and the logins it names for a window; in exchange, an
adapter that lets a wrong key escape as an exception never gives unthrottled guesses. In the
multi-factor login the ticket's attempt is spent either way.

## Passkeys

A passkey is a key pair held by the user's device or security key: the browser signs a
server-chosen challenge with it, so there is no shared secret to phish or leak. A passkey logs
a principal in alone, completes a [multi-factor login](#multi-factor-login) as either factor,
and serves as a [re-check](#reauthenticate).

Install the extra beside `authn`. It brings Yubico's `fido2`, whose parsers forze uses:

```bash
uv add 'forze[authn,webauthn]'
```

Enable the method on the route's spec, and wire the passkey routes and their configuration:

```python
from forze.application.contracts.authn import AuthnSpec
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    LockoutConfig,
    WebAuthnConfig,
)

spec = AuthnSpec(name="api", enabled_methods=frozenset({"password", "token", "webauthn"}))

module = AuthnDepsModule(
    kernel=AuthnKernelConfig(challenge_token_pepper=secrets["challenge_pepper"]),
    authn={"api": spec.enabled_methods},
    webauthn={"api"},
    webauthn_config=WebAuthnConfig(
        rp_id="example.com",
        rp_name="Acme",
        origins={"https://app.example.com"},
    ),
    lockout=LockoutConfig(),
)
```

The challenge pepper is the one TOTP uses, at least 32 bytes. A route enabling `webauthn` gets
the verifier (`WebAuthnVerifierDepKey`), which the orchestrator calls from
`AuthnPort.authenticate_with_webauthn`. A route in `webauthn` gets the ceremonies
(`WebAuthnCeremonyDepKey`: `begin_registration`, `finish_registration`, `begin_login`) and
management (`WebAuthnCredentialLifecycleDepKey`: list, rename and revoke, your own or any as an
administrator). A ceremony answers the options JSON the browser passes to
`navigator.credentials.create()` or `.get()`, and a single-use `ceremony_id` to send back with
the browser's response.

**Operations and routes.** `build_authn_registry(spec)` registers the passkey operations for a
spec that enables `webauthn` or offers it in `MfaPolicy.factors`; the login only where it is
enabled, and the admin operations only with `admin_guards`. `attach_authn_routes` serves them:

| Operation | Route | Guard |
|---|---|---|
| `webauthn_register_begin` | `POST /webauthn/register/options` | `AuthnRequired`, and a factor check within `recheck_window` |
| `webauthn_register_finish` | `POST /webauthn/register` (201) | `AuthnRequired`, and a factor check within `recheck_window` |
| `webauthn_login_begin` | `POST /webauthn/login/options` | anonymous |
| `webauthn_login_finish` | `POST /webauthn/login` | anonymous; in cookie mode it sets both cookies behind the CSRF gate, like login |
| `list_webauthn_credentials` | `GET /webauthn/credentials` | `AuthnRequired` |
| `rename_webauthn_credential` | `PATCH /webauthn/credentials/{id}` (204) | `AuthnRequired` |
| `revoke_webauthn_credential` | `DELETE /webauthn/credentials/{id}` (204) | `AuthnRequired`, and a factor check within `recheck_window` |
| `list_principal_webauthn_credentials` | `GET /admin/principals/{id}/webauthn-credentials` | `admin_guards` |
| `revoke_principal_webauthn_credential` | `DELETE /admin/webauthn-credentials/{id}` (204) | `admin_guards` |
| `reauthenticate_begin` | `POST /reauthenticate/options` | `AuthnRequired`; with `MfaPolicy(reauthentication=True)` |

A passkey logs in alone, so adding one asks for a recent factor check, as removing one does:
a stolen session cannot plant its own. The finish is checked as it starts too, so a check
that lapsed after the begin stores nothing. `{id}` is the `credential_id` the listing answers.
The login completes as `password_login` does: the assertion is checked outside the
transaction, the [multi-factor](#multi-factor-login) step runs under a mode other than `off`,
and the tokens are issued inside it. List both login paths in `anonymous_paths`. Each call to
`/webauthn/login/options` writes a ceremony row before any factor passes, so rate-limit it at
the edge, as `/password-reset/request`; so does each `/mfa/challenge` for a passkey, for the
life of its ticket.

**Configuration.** `WebAuthnConfig` refuses at startup what a browser could never accept:

| Setting | Default | Refused |
|---|---|---|
| `rp_id`, `rp_name` | required | an IP address, in any spelling a browser reads as one (`127.1`); a dotless id other than `localhost`; non-ASCII (give punycode); anything but a lowercase host name |
| `origins` | required | anything but an exact `scheme://host[:port]` with a lowercase host name (no percent escapes); a scheme other than `https`, except `http://localhost`; a host that is neither `rp_id` nor under it; a default port, which the browser never sends |
| `user_verification` | `required` | values outside `required`, `preferred`, `discouraged` |
| `attestation` | `none` | anything else: attestation is not verified |
| `resident_key` | `preferred` | values outside the three; set `required` for usernameless-only logins |
| `algorithms` | ES256, EdDSA, RS256 | an empty set; an algorithm the verifier cannot check |
| `timeout`, `challenge_ttl` | 5 minutes each | not a `timedelta`; non-positive, or over 15 minutes |
| `max_credentials` | 10, per relying party | not an integer; below 1 |
| `login_hints` | off | — |
| `decoy_id_lengths` | 16, 32, 48 and 64 bytes | empty; a length that is not an integer from 16 to 1023 |
| `extra_relying_parties` | none | an id named twice, the primary's included; an origin under two relying parties; an extra relying party whose id or origins fail the checks above against its own id, or with no origins ([several names](#several-names)) |

A public suffix as `rp_id` (`co.uk`) is not detected; a browser refuses it anyway.

**Algorithms.** `algorithms` lists the COSE algorithms a new passkey may use, in the order the
browser offers them; an authenticator takes the first it supports. Each passkey keeps the one it
was registered with, which the listing reports as `alg`:

| `alg` | Algorithm | Family |
|---|---|---|
| -7 | ES256 | classical, in the defaults |
| -8 | EdDSA | classical, in the defaults |
| -257 | RS256 | classical, in the defaults |
| -48, -49, -50 | ML-DSA-44, -65, -87 | post-quantum, opt-in |

The defaults leave ML-DSA out: where the installed `cryptography` cannot verify it, listing it
refuses the module at wiring. List one to accept it, as in
`WebAuthnConfig(..., algorithms=(-49, -7, -8, -257))`. Registering an algorithm does not mean
authenticators implement it: a browser or authenticator without ML-DSA picks the next one
listed. ML-DSA-87 requests are large: a registration body measures about 4.1 KB and a login
about 6.7 KB, up to 8.2 KB and 9.5 KB with a 1,023-byte credential id, so an
[edge](fastapi.md#guard-the-edge) body cap on the passkey routes must allow at least 10 KB. Moving a user to an
ML-DSA passkey is an enrolment, not a conversion: they register one beside the old passkey, log
in with it, then revoke the old one.

**What a login checks.** The ceremony is consumed first, so it gets one try and a replay finds
it spent. Then, in this order: the client data's `type`, its challenge (in constant time), its
origin, by exact equality with one in `origins` and never from a cross-origin frame nor with a
`topOrigin`; the RP id
hash; the user-present flag, and the user-verified flag when `user_verification` is `required`;
the passkey, active, listed by a hinted login's options and, for a usernameless login, with a
matching user handle; the signature,
with the stored key; and last the signature counter. Every failure is the same
`invalid_credentials` (401), and the log names the failed step with a digest of the credential
id, never the id itself.

**The counter.** When the stored or the received count is non-zero, the received one must be
greater, or the login is refused and `WEBAUTHN_SIGN_COUNT_REGRESSION` is emitted: the sign of a
cloned authenticator. Synced passkeys always report 0, and 0 after 0 passes. The check runs
after the signature, so the event names only an authentic assertion.

**What a login records.** The identity's `amr` is `hwk` for a key the authenticator reports as
device-bound, or `swk` for one it reports as syncable, plus `mfa` when it verified the user.
The authenticator reports these flags itself and nothing attests them, so `hwk` means a
device-bound key as reported, not proven hardware. A login counts on the module's `lockout`,
keyed by the credential id in a space of its own, and emits `LOGIN_SUCCEEDED`, `LOGIN_FAILED`
and `LOGIN_LOCKED` with `method` and `credential` in their details, as passwords do. A
deactivated principal is refused by eligibility. Under a [multi-factor](#multi-factor-login)
mode other than `off`, a passkey is a first factor like a password: a right one neither resets
its lockout key nor emits `LOGIN_SUCCEEDED`, which the step completing the login does, unless
it verified the user and completes the login alone.

**Registration.** `begin_registration` answers creation options whose `excludeCredentials`
lists the principal's passkeys. `finish_registration` checks the same first steps with
`webauthn.create`, then requires attestation `none`, a key algorithm from `algorithms`, a
public key a signature can be checked with and of at most 4,096 bytes in CBOR, a credential id
of at most 1023 bytes, fewer than `max_credentials` passkeys, and an id no one has registered. Every failure is
`webauthn_registration_failed`. Before it counts, it reads the principal's eligibility, which
refuses an inactive principal as a login does; inside a transaction on Postgres, as the kit runs
it on `tx_route` on `/webauthn/register` and at `mfa_verify`, under a row lock that lasts until the passkey commits, so registrations of one
principal count one after the other and a concurrent deactivation closes the new passkey or
refuses it. That needs read committed, the Postgres default: at repeatable read or serializable
the count reads a snapshot taken before the lock's wait. Outside a transaction, or on Mongo, the count
and the insert are separate writes and concurrent registrations can overrun `max_credentials`.
A hinted login lists exactly that many ids. A refused registration in the kit's transaction
leaves its ceremony unspent until it expires.
The user handle stored on the authenticator is the same for each of the principal's passkeys
and never its id: its first passkey's, revoked or not, so a new passkey replaces one left on the
authenticator, or for its first an HMAC of `rp_id` and the principal id under the handle key.
A registration emits `FACTOR_ENROLLED`; a revocation emits `FACTOR_REMOVED`.

**The handle key** keys a new principal's user handle and a hinted login's decoys. It is
`AuthnKernelConfig.webauthn_handle_key`, at least 32 bytes, or without one the challenge
pepper's active secret, so both move when the challenge pepper rotates. A passkey already
registered keeps its stored handle either way. Before rotating the challenge pepper with
`login_hints` on, set `webauthn_handle_key` to the challenge secret in use and keep it from then
on: the decoys stay where they were. With `login_hints` on, a challenge ring that has a previous
pepper and no handle key is refused when the module is built (`webauthn_handle_key_missing`). The
refusal cannot see a handle key dropped after the previous pepper is removed, so keep it in the
configuration for good.

**Hinted login is off by default.** `begin_login(None)` starts a usernameless login with a
discoverable passkey. With `login_hints=True`, `begin_login(login)` resolves the login through
the password accounts (the boot is refused without them) and lists the principal's credential
ids, padded with decoys to exactly `max_credentials`, so an unknown login, one without
passkeys and one with several answer alike, the same way on every call. A real id whose length
is not in `decoy_id_lengths` still shows that the login has a passkey, so set the lengths your
authenticators produce before turning hints on. The decoys are keyed by the login as typed, so
an account's username and email list the same real ids among different decoys: comparing the
two answers singles out the real ids, whatever their lengths. Turn hints on only if that is
acceptable. With hints off, a hint is refused
(`webauthn_login_hint_disabled`) whatever the login.

**Storage.** Passkeys live in the tenant-unaware, sensitive `authn_webauthn_credentials`
document and their ceremonies in `authn_challenges`; on Postgres, create them from
[the recipe](../recipes/provision-identity-postgres.md#passkeys), and catalogue them with
`spec_contributions(webauthn=True)`. A revoked passkey stays as an inactive row, so its id
cannot be registered again, and deactivating a principal marks its passkeys inactive.
`authn_challenge_purge_lifecycle_step()` deletes expired ceremonies.

**Testing.** `forze_identity.authn.testing.SoftwareAuthenticator` answers creation and request
options with the browser's JSON, with knobs for the flags, the counter, the origin, the RP id,
discoverability, a corrupted signature and the key's algorithm, ML-DSA included. Like a browser, it refuses to create a credential
the options exclude, and refuses options whose RP id is neither the host of its `origin` nor a
parent of it. It encodes CBOR on its own rather than through `fido2`, so the
verifier is checked against an independent encoder.

### Several names

**A passkey works only at the name it was registered at.** One configuration can serve several
relying parties, each with its own RP id and origins, as an app answering at
`http://localhost:8400` and at a public `https://` name does. A user then registers a passkey at
each name they use: one registered at `localhost` is never offered nor accepted at the public
name, nor the reverse. The browser enforces the same, since a page may use only an RP id equal
to its own host or a parent of it.

`rp_id`, `rp_name` and `origins` stay the **primary** relying party, and
`extra_relying_parties` adds the others. Every other setting is shared, so a passkey's `amr`
means the same at each name:

```python
from forze_identity.authn import WebAuthnConfig, WebAuthnRelyingParty

webauthn_config = WebAuthnConfig(
    rp_id="manager.example.com",
    rp_name="Manager",
    origins={"https://manager.example.com"},
    extra_relying_parties=(
        WebAuthnRelyingParty(rp_id="localhost", origins={"http://localhost:8400"}),
    ),
)
```

An extra relying party's `rp_name` defaults to the primary's.

**The page's origin picks the relying party.** `begin_registration`, `begin_login`,
`MfaPort.challenge` and `ReauthenticationPort.begin_reauthentication` take an `origin` keyword,
and the relying party is the one whose `origins` list it exactly. The routes that start a
ceremony (`/webauthn/register/options`, `/webauthn/login/options`, `/mfa/challenge` and
`/reauthenticate/options`) fill it from the request's `Origin` header, which a browser's `fetch`
sends on every `POST`, so a browser front end needs no change. An `origin` in the body wins, for
a backend-for-frontend that forwards the browser's. `Host` and `X-Forwarded-Host` are never read:
a proxy may rewrite them, and an API served apart from its page has a host of its own.
`/reauthenticate/options` still accepts a request with no body. With extra relying parties, a
start with no origin (none, empty, or `null`) is refused with 422 `webauthn_origin_required`,
and one no relying party lists with 422 `webauthn_origin_unknown`, before any ceremony is
written. With none, the origin is not read.

The origin only selects. The ceremony records its relying party, and the answer must carry an
origin of that relying party, never of another, its RP id hash, and a passkey registered under
it, or it is the same `invalid_credentials`. A forged origin can make a ceremony fail, never
pass. Take nested ids, `example.com` beside `app.example.com`: a page at `app.example.com` may
use the RP id `example.com`, but a ceremony begun for `example.com` refuses its answer, since
the browser reports the app's origin.

**Each passkey records its relying party.** A passkey registered before relying parties were
recorded has none, and belongs to the primary, so existing passkeys keep working where they were
registered. Listing reports each passkey's `rp_id`, and management works from any name. On
Postgres, add the column before the release boots
([the recipe](../recipes/provision-identity-postgres.md#passkeys)); Mongo and the mock read a
missing field as none. Before you make another relying party the primary, give the old
primary's id to the passkeys that have none, or they stop working at their name:

```sql
UPDATE app.authn_webauthn_credentials SET rp_id = 'localhost' WHERE rp_id IS NULL;
```

```javascript
db.authn_webauthn_credentials.updateMany({ rp_id: null }, { $set: { rp_id: "localhost" } })
```

Changing the primary also changes the hinted answers at both relying parties once, so comparing
answers from before and after singles out the real ids.

**What is kept per relying party.** The user handle: the principal's first passkey's at that
relying party, or an HMAC of its own id. `max_credentials`, at the start and at the store. The
passkeys `excludeCredentials` and `allowCredentials` list. A hinted login's decoys: the
primary's are the ones it gave before, and each extra relying party's are keyed by its id, so
two answers for one login share no id. A ceremony whose relying party has since left the
configuration is refused, and its passkeys stay stored and listed, neither offered nor accepted.

**A second factor at another name.** The multi-factor ticket is issued before any origin is
known, so it lists `webauthn` when the principal holds a passkey at any name, and never enrols
one for a principal who does: a password alone must not plant a second factor at each new name.
`/mfa/challenge` and `/reauthenticate/options` for a passkey list the principal's passkeys at the
origin's relying party, and answer `factor_unavailable` when there are none. So a principal whose
only second factor is a passkey at one name cannot complete a `required` login at another:
registering there needs a session there. TOTP or a recovery code gets them in, and a passkey for
that name can be registered from there.

**Trust `localhost` as you trust the host.** Any local process that binds the port is that
origin, and its page can run ceremonies for the `localhost` passkeys.

## Purge expired sessions

Every login, refresh and reauthentication adds a session row, and nothing deletes one until
you add the purge step:

```python
from forze_identity.authn import authn_session_purge_lifecycle_step

lifecycle_steps = [authn_session_purge_lifecycle_step()]
```

It deletes a session 30 days after the session expires, not at once, because a rotated refresh
token presented again is caught as reuse, and revokes its family, only while its row is kept.
That sets the detection horizon: a replayed token is caught until its refresh lifetime plus
those 30 days have passed since it was issued, 37 days with the default 7-day lifetime. Once
the next tick after that deletes the row, the token is refused as an invalid refresh token, and
nothing is revoked. So a client that comes back later than that, holding a token someone else
already refreshed, no longer logs that someone out.

`retention=` sets the 30 days: a shorter one keeps fewer rows, and a longer one catches older
replays. Zero or less is refused when the step is built, since a replay would then stop being
reuse as soon as the token expires. The rest runs as the challenge purge does: up to `limit`
rows a batch every `interval`, on every replica, over a session route that is not
tenant-scoped. On Postgres, the [recipe's](../recipes/provision-identity-postgres.md)
`expires_at` index serves it. On `MockDepsModule`, it deletes the stand-in token lifecycle's
sessions by the same rule, so a test or simulation keeps no session production would not.

## Limits per source

The lockout protects one login at a time. Someone guessing across thousands of logins stays
under every login's threshold, and someone who knows a login can lock its owner out from
anywhere. A limit per source counts failed credential checks per client address as well, and
moves the lockout onto (login, source) pairs so a stranger's failures stop locking the owner
out.

```python
from datetime import timedelta

from forze.application.integrations.authn import LockoutConfig
from forze_identity.authn import AuthnDepsModule, SourceLimitConfig

AuthnDepsModule(
    ...,
    lockout=LockoutConfig(),
    source_limit=SourceLimitConfig(threshold=20, window=timedelta(minutes=15)),
    source_limit_counter_route="authn_source_limit",  # omit for the in-process store
)
```

The address comes from the edge: `InvocationMetadataMiddleware` binds it to the request, and
behind a proxy it needs [`trusted_proxies`](fastapi.md#the-client-address). A source is an IPv4
address or an IPv6 /64 (`ipv4_prefix`, `ipv6_prefix`), after an IPv4-mapped address is
unmapped. A call with no address, such as any surface other than HTTP, is admitted and counted
nowhere, so it behaves exactly as without a source limit.

**How it counts.** Each credential check forze runs reserves one failure for its source before
the check runs: a password or passkey login, the current password of a password change, a
reauthentication with any factor, a TOTP confirmation and a second factor. The check is refused
when the reservation would pass `threshold`. A failure the lockout counts keeps its unit, a
wrong credential above all, and so does a refused attempt: the source is at its limit already,
and a burst past it stays refused until the window ends. A success, a lockout refusal and an
infrastructure error give the unit back. API keys, access tokens and reset tokens are not
limited: each carries far more entropy than a guesser could cover. Because the count goes up first, no number of concurrent
requests from one source gets more than `threshold` failed checks in a window, on one process
or across a fleet. Windows are fixed. A success never resets a source.

**The refusal.** A source over its limit gets `throttled`, code `source_limited` (HTTP 429), with
`details["retry_at"]` at the window's end, which the edge sends as `Retry-After`. The refusal
runs before the lockout and the verifier, so it reads no account counter. It emits
`SOURCE_LIMITED` with `details["source"]`, the first 16 hex characters of the source's digest;
a check other than a login adds `details["stage"]`: `password_change`, `reauthenticate`,
`totp_confirmation` or `second_factor`.
The default threshold of 20 is four lockouts' worth: a carrier NAT, an office or a VPN exit
puts many people behind one IPv4 address, and a stranger there spends their budget.

**What it changes in the lockout.** With `lockout` set too, a login with an address counts its
lockout on the (login, source) pair rather than the login alone. The login alone counts on a
backstop over every source (`login_backstop`, default `LockoutConfig(threshold=20)`), so many
sources still cannot guess one login without limit. A completed login resets its pair, never
the backstop, and makes the pair familiar for `familiar_for` (30 days, restarted by each
completed login). A familiar pair skips the backstop check, though its failures still count
toward it, so the owner keeps logging in from a known network while strangers fill the
backstop. On a route with a multi-factor policy the ticket counts on the first factor's pair, so
wrong second factors lock that login from their source alone, and the step completing the login
resets the pair and makes it familiar; a right first factor between wrong second factors clears
neither. On a new network during such an attack the owner meets the
backstop; a passkey is the way in, since it counts on its own credential, not the login. Counts already on bare login
keys stop applying to calls with an address, and anything reading lockout counters directly
sees new keys. A password checked outside a login with an address (the current password of a
password change, a reauthentication, a password second factor after a passkey) counts on the
backstop of each login the account accepts, not on their bare keys, so a valid session or a
passkey holder gets no guesses beyond the backstop. A pass never resets it, and no source is
familiar there: while strangers hold the backstop, the owner still logs in from a known
network but passes those checks only after the window. Principal keys and the other second
factors count on the lockout as before.

**Stores.** Without `source_limit_counter_route` the counts live in a bounded in-process store,
one per module, holding up to `max_sources` sources (65,536 by default) and dropping the least
recently used. It suits one process and a modest population: a client rotating through more
sources than that in one window resets each one's count. A fleet, or a service facing the open
internet, names a counter route instead: every process then shares one count per source, and
nothing is evicted. Give that route a backend with expiry. Keys carry a `ttl` of the window
plus `LOCKOUT_TTL_SKEW`, and on a backend without expiry every source's bucket for every window
stays, as the lockout's buckets do. On Postgres schedule
`postgres_counter_purge_lifecycle_step(specs=[CounterSpec(name="authn_source_limit")])`. A
counter that is down refuses every check, as the lockout does. A tenant-aware route is refused
when the limiter is first built (`source_limit_route_tenant_aware`): a source is counted over
every tenant. `source_limit_counter_route` without `source_limit` is refused when the module is
built (`source_limit_route_without_config`).

**Your own checks.** The module registers one limiter under `SourceLimitDepKey`, shared with its
logins, so a check forze does not own spends the same budget:

```python
from forze.application.contracts.authn import SourceLimitDepKey
from forze.base.exceptions import CoreException, ExceptionKind

limiter = ctx.deps.provide(SourceLimitDepKey)(ctx)

async with limiter.attempt(ctx.inv_ctx.get_client_address()) as attempt:
    try:
        await check_the_credential()
    except CoreException as error:
        if error.kind is ExceptionKind.AUTHENTICATION:
            attempt.fail()
        raise
```

`limiter.forget(address)` clears a source's current window, for an operator unblocking an
office. A check in flight when its source is cleared, or dropped from the in-process store,
returns its reservation to the newest count when it succeeds, and frees one failed attempt
there. Each clearing lets up to `threshold` more checks start, so repeated clearings in one
window add up. `MockDepsModule(source_limit=..., source_limit_counter_route=...)` wires the same
limiter around the mock's password logins, password changes and re-checks.

**What an address costs.** A source is stored only as a pseudonymous digest, in counter keys and
in events. The source limit adds no log field; the access log already records the raw address.

## Check sessions and API keys from Redis

By default every token verification reads its session row, and every API-key verification
its key row. With `revocation_states` on the kernel, a token carries its session's family
(`fam`) and the principal's epoch (`pep`), and the verifier checks them against states cached
in Redis, reading Postgres only for what Redis misses. With `key_mac` too, every live cached
state is signed, and API keys are checked the same way, from a state cached under the key's
digest. The eligibility read stays for both, except that a token's, and a cached API key's,
is skipped when the authz kernel carries the same configuration
([below](#skip-the-eligibility-read)).

```python
from datetime import timedelta

from forze.application.contracts.authn import RevocationStatesDepKey
from forze.application.contracts.resilience import PortPolicy
from forze_identity.authn import AuthnKernelConfig, RevocationStates, StateMacKeys
from forze_postgres import PostgresPrincipalEpochConfig
from forze_redis import RedisRevocationStatesConfig

kernel = AuthnKernelConfig(
    access_token_secret=secret,
    refresh_token_pepper=pepper,
    api_key_pepper=api_key_pepper,
    revocation_states=RevocationStates(
        route="authn-revocations",
        ttl=timedelta(minutes=5),
        key_mac=StateMacKeys(active=mac_key),  # optional: signed states, API keys too
    ),
)
states = {"authn-revocations": RedisRevocationStatesConfig(namespace="authn-revocations")}
epochs = PostgresPrincipalEpochConfig(relation=("public", "authn_principal_epochs"))
breaker = PortPolicy(
    key=RevocationStatesDepKey,
    policy="authn-revocations",
    methods=("read", "read_api_key"),
)
```

Wire `states` as `RedisDepsModule(revocation_states=...)`, `epochs` as
`PostgresDepsModule(principal_epochs=...)`, on the database that holds the sessions, and
`breaker` in `ResilienceDepsModule(port_policies=...)` under a policy with a circuit
breaker, so a Redis outage stops costing every verification its `timeout` (50 ms by
default). Bind it to the reads only: an open breaker on the writes would fail every attempt
of a revocation's write-through at once. The states route is resolved by `RevocationStatesSpec`
under `RevocationStatesDepKey`, and the epochs under `PrincipalEpochDepKey`. Apply the epochs
table yourself, as `forze schema sql` prints it or as
[Store table schema](../reference/store-schema.md#principal-epochs) shows it, and never
delete its rows.

- **Without `key_mac`, Redis is trusted for sessions.** The session states and epochs then
  carry no MAC, so whoever can write the states' namespace can restore a `live` state or an
  older epoch, and a revoked token is admitted until its own `exp`. Let nothing but the
  identity plane write that namespace. With `key_mac`, each epoch and live family or session
  state carries a MAC and a not-after, as an API key's state does ([below](#api-keys)): one
  forged, copied from another principal or session, or cached before `key_mac` was set is
  read from Postgres, and one replayed over a newer state stops verifying `ttl` after it was
  cached. Its MAC covers the states route, the principal and the state key, not the
  namespace, so give every deployment its own `key_mac`.
- **Transactions are required.** With the fast path on, issuing and revoking sessions refuse
  to run outside a transaction (`authn_revocation_requires_transaction`), so keep `tx_route`
  set on both registries. They refuse the same way, before writing, in a transaction that does
  not hold every store they write (the epochs, and for a deactivation or a password change the
  credentials and sessions too): a store on another database would commit on its own. The
  Postgres stores report it; one that cannot is not checked. Issue and logout serialize on the
  epoch's row on Postgres only, with the revocation at read committed (the default); a
  revocation at repeatable read or serializable is refused (`authn_epoch_isolation`). On
  Postgres, a raise of the epoch (a logout everywhere, a password change or reset) first locks
  the policy principal's row, as an issue does before it holds the epoch, so a deactivation of
  that row later in the same transaction, through SQL or its document port, waits for a
  concurrent login instead of deadlocking with it. The authn deactivation takes the password
  account, then the principal's row, then the other credentials, and ends with `revoke_tokens`
  itself, so do not call `revoke_tokens` before it. Revoking an API key needs no transaction: its state is written once the key's row has
  committed, whichever way it runs.
- **`session_binding`.** `"session"` (the default) refuses a token once a refresh replaced its
  session, as without the fast path; `"family"` admits it until its own `exp` while the
  family is live. A logout, a family revocation and refresh-token reuse refuse it either way.
- **Minting re-reads the credential.** A session, an API key, a password account or an invite
  issued in a request that authenticated with an access token re-reads that token's session and
  epoch from Postgres first, whoever it is issued for, so a token admitted inside the window
  mints nothing that outlives it. The same mints in a request that authenticated with an API key
  (with `key_mac` set) re-read the key's row the same way (`api_key_revoked`). A session is
  issued only inside a transaction (above), where the re-read takes locks; above read committed,
  a revocation committed since the transaction's snapshot fails it with a serialization error.
  An API key, a password account or an invite can be minted outside one, `tx_route=None`
  included: the re-read then takes no lock but reads the latest commit, and a revocation
  committing after it is ordered after the mint, which it leaves in place, as it would a locked
  mint it waited for. Revoking a credential never revokes what was minted from it before. A
  WebSocket or Socket.IO connection carries what its handshake (or its last reauth) verified to
  each command, so a command that mints re-reads that credential the same way: once a revocation
  ends it, or a refresh elsewhere rotates the token's session (under `"session"` binding), the
  socket's mints are refused until it reauths.
- **Redis down.** A Redis error or timeout makes the same checks from Postgres, so an outage
  never admits a credential the fast path would refuse. Tokens issued before the fast path
  carry no `fam` or `pep`, and keep the session-row check until they expire.

### API keys

A key's cached state is the only proof the key exists: a hit reads no row, and the
verifier takes the principal, the delegation actor and the expiry from the state. So
everything able to write the states' Redis namespace is kept from minting a key:

- **Each live state carries a MAC** under `key_mac`, over the states route, the state's full
  Redis key (its namespace included), the key's digest and every field. A state forged
  without the key, copied onto another key's digest, or copied in from another namespace
  fails it and is read from Postgres. `revoked` carries none: forging it can refuse a key,
  never admit one.
- **Each live state carries a not-after**, the earlier of the key's own expiry and `ttl`
  after the lookup read Redis's clock. It is checked against Redis's clock from the same read,
  so a live state replayed over `revoked`, with no expiry of its own, stops verifying no later
  than any other state would. A state the application's clock puts more than `ttl` past its
  not-after is a miss too, so a Redis server that lies about its clock cannot stretch it
  further. The key's expiry is still checked on the application's clock.
- **A state that fails either check stays a miss** until it expires or is deleted: a lookup
  never overwrites a state, so a tampered key costs one row read per verification, never an
  admission. Keys nobody issued are never cached.

**Give every deployment its own `key_mac`.** The MAC binds a state to its route and
namespace, so deployments that share one Redis are kept apart; but two deployments with the
same namespace name and the same `key_mac`, a staging copy of production or customers served
from one secrets bundle, accept each other's states, and a state copied from one admits its key
in the other without a row read. Never reuse another secret as `key_mac` either: the kernel
refuses one equal to any pepper of any of its rings, `webauthn_handle_key`, its token secret or
an HS256 signer's secret (`authn_state_mac_key_reused`). It cannot see a key held by an asymmetric or KMS-backed signer;
what makes any reuse harmless is that each MAC key is used only through a key derived from it.

A states store of your own needs `ApiKeyStatesPort` as well as `RevocationStatesPort` for
API keys: with `key_mac` set, the build refuses one without it
(`authn_api_key_states_unsupported`). The Redis and mock stores implement both.

`StateMacKeys` takes keys of at least 32 bytes. To rotate one, make the new key `active`
and move the old one to `previous`, on every process that verifies or revokes; after `ttl`,
when every state signed under the old key has expired, drop it. A state signed under a key
no longer configured is read from Postgres, so dropping it early costs reads, not
admissions. A key carries no tenant, cached or not, and a deactivated principal's keys are
still refused, by the eligibility read or, where it is [skipped](#skip-the-eligibility-read),
by the epoch the deactivation raised, except within the replay window under
[The window](#the-window).

### The window

A revocation writes its states to Redis once it commits: `revoked` for each family, session
or API key it ended, or the raised epoch for a logout, a password change or reset, or a
deactivation. A revoked credential stays admitted for at most `ttl` after that commit, on
Redis's clock, and only when one of these leaves a stale state in place:

- **The write-through never lands.**
  - Every one of `write_attempts` failed. It is logged at error level and counted;
    revoking an API key again writes its state again.
  - The process died between the commit and the write. Nothing logs it.
  - The process that revoked was not configured, for example during a rolling deploy, from
    another service, or without `key_mac` for an API key. Nothing logs it.
  - The credential was revoked around the authn adapters, through its document port. Nothing
    logs it.
- **Redis lost the revocation's key while an earlier lookup was still writing:** an eviction,
  a flush, a restart, or a failover that dropped an acknowledged write. Nothing logs these.
- **Whoever can write Redis replayed a state cached before the revocation.** With `key_mac`,
  it verifies until its not-after, `ttl` after it was cached. Nothing logs it. Without
  `key_mac`, nothing bounds a replay but the token's own `exp`, as said above.

An access token is also bounded by its own `exp`; an API key may have no expiry, so its
window is `ttl` alone. Configure every process that verifies or revokes, and give the states
a Redis namespace nothing else flushes or evicts.

**Redis's clock.** Every expiry and every not-after is set on Redis's clock, from `TIME` in
the script that reads or writes the state or relative to it with `PX`, so the bound has no
skew term against the application's clock. It does lean on the Redis primary's clock: a
failover to a replica whose clock lags lengthens every state by the lag, and moving the
primary's clock back does the same. Keep its clock synchronized, and let only operators change
it. The application's clock caps an API-key state at `ttl` past its not-after, so with the
application two `ttl` or more ahead of Redis every key state is refused as soon as it is
written, and every key verification reads its row; each such refusal is counted as
`clock_skew`.

### Metrics

`instrument_revocation_states({"default": kernel.revocation_states})` exports five counters,
labelled by credential (`session` or `api_key`):

| Counter | Counts |
|---|---|
| `forze.authn.revocation_states.hits` | verifications answered from Redis alone, refusals included |
| `forze.authn.revocation_states.misses` | verifications that read Postgres for a state Redis lacked or could not trust |
| `forze.authn.revocation_states.fallbacks` | verifications whose Redis read failed, timed out or met an open breaker |
| `forze.authn.revocation_states.write_failures` | revocations whose write-through failed every attempt |
| `forze.authn.revocation_states.clock_skew` | API-key states refused because the application's clock is two `ttl` or more ahead of Redis's |

Alert on any `write_failures`: each is a revoked credential admitted for up to `ttl`. A rising
`fallbacks` rate is Redis being down for verifications, a steady `clock_skew` is a clock to
fix, and `misses` against `hits` is what the cache saves. The [metrics reference](../reference/metrics.md#revocation-states) lists them with
the rest.

### Skip the eligibility read

Every verification also reads the policy principal, to refuse a deactivated one. Pass the same
`RevocationStates` to the authz kernel, and a token the fast path admitted on its principal's
current epoch skips that read too, as does an API key whose cached state recorded that epoch:

```python
from forze_identity.authz import AuthzDepsModule, AuthzKernelConfig

states_config = RevocationStates(
    route="authn-revocations",
    ttl=timedelta(minutes=5),
    key_mac=StateMacKeys(active=mac_key),
)
authn_kernel = AuthnKernelConfig(..., revocation_states=states_config)
authz_kernel = AuthzKernelConfig(revocation_states=states_config)
```

With it, every write that may deactivate a policy principal raises the principal's epoch in its
transaction and writes it through to Redis after commit, whichever path writes it: the authz
registry's `deactivate_principal`, the authn deactivation, or your own update, bulk patch,
upsert or delete of the `policy_principal_spec` document through its document port. A token
issued before is then refused by its epoch, so the eligibility read has nothing left to catch.

- **Signed epochs only.** The skip trusts the cached epoch, so the authz kernel refuses
  `revocation_states` without `key_mac` (`authn_eligibility_skip_requires_key_mac`), and a
  `PolicyPrincipalEpochHook` registered by hand without it leaves every verification reading.
  Unsigned, an older epoch restored in Redis would admit a deactivated principal's tokens until
  their `exp`.
- **What still reads.** Only the check right after the verification, in the same request, about
  the token's own subject, is skipped. Issuing a session (login, refresh, tenant switch) reads
  under the principal's row lock, and a delegated actor is always read, even when it is the
  subject. Tokens issued before the fast path and passwords read as before.
- **Authorization skips its principal read too.** After such a skip, a decision about the same
  principal later in the request, in the same task and outside a transaction, treats it as
  active without reading it, until the cached epoch the admission relied on expires (`ttl` at
  most), so never longer than authn admits by that epoch. Every other decision reads: about
  another principal, in a task spawned after the verification, inside a transaction (it may
  have raised the epoch itself), in a request whose eligibility check read, a delegated one
  included, and in an authz kernel whose `revocation_states` is not the very object the authn
  kernel admitted under. A deactivation committed during the request reaches its decisions
  within `ttl`.
- **API keys.** A key's state written on a miss records the principal's epoch, read before the
  principal is found active; a later verification whose state carries the principal's current
  cached epoch skips the read, and reads neither the key's row nor the principal. The miss itself
  reads, and so does a key whose principal's epoch has moved since, whose principal was inactive
  when its state was written, or whose state an earlier release wrote. During a rolling deploy,
  a process of an earlier release reads such a state as a miss, from the key's row, until it
  expires.
  - **Inside a transaction, a key always reads.** The transaction may have raised the epoch
    itself, which reaches the cache only after commit.
  - **A missing cached epoch.** The verification compares the database's epoch instead and
    writes it back: as sound, since a deactivation raises the epoch in its own transaction, and
    one read where the eligibility check would make one. If that read fails, it reads
    eligibility.
  - **Two Redis reads.** A key's state and its principal's epoch sit on different Redis Cluster
    slots, so a warm verification reads them one after the other, each bounded by `timeout`:
    twice `timeout` at worst before it falls back to the eligibility read.
- **The same rules as revocations.** Such a write refuses to run outside a transaction, or in
  one that holds neither its own write nor the epoch's (a scope on another route or another
  database), before it writes (`authn_revocation_requires_transaction`); it refuses above read
  committed too (`authn_epoch_isolation`). A deactivation whose write-through never lands is
  enforced within `ttl`. For a logout and a deactivation in one transaction, see
  **Transactions are required** ([above](#check-sessions-and-api-keys-from-redis)).
- **Configure every process that writes policy principals.** A process without the authz
  configuration raises no epoch, and a token it should have ended is admitted until its own
  `exp`, an API key until its cached state expires (`ttl`); so is one deactivated by a write
  around the document port (SQL, or another spec over
  the same table), or one deactivated before you turned this on through a path that raised no
  epoch (the authz registry alone). Logins and refreshes still read eligibility, so none of
  these can be extended. Keep the policy principals on the database whose transaction holds the
  epochs, so a deactivation and its raise commit together.
- **Postgres only.** The skip needs the policy principal on Postgres, where an issue's locking
  read excludes a concurrent deactivation, and the principal epochs there too, so a raise is
  held to the deactivation's transaction; elsewhere, the mock included, every verification
  reads. Without the authz configuration every verification reads, as before. With a
  different one, building the eligibility gate (on the first authentication or issue) is
  refused (`authn_revocation_states_mismatch`).

## Signing keys

Access tokens are signed by `AuthnKernelConfig.access_token_signer`, or, without one, by an
`Hs256Signer` built from `access_token_secret`. `access_token_verifiers` lists signers whose keys
are still accepted, such as the previous key during a rotation. A signer's `kid` goes in the
header of every token it signs, and selects the key on verify:

| The token | Is verified by |
|---|---|
| carries a `kid` | the signer with that `kid`; a token whose `kid` no signer has is refused (`invalid_access_token`) |
| carries no `kid` | the one signer without a `kid`, issuing or verifying; when every signer has one, the issuing signer |

Two signers with the same `kid`, or more than one without a `kid`, are refused with
`configuration` when the module is built.

**What a token must look like.** Before its signature is checked, every access token is parsed
strictly, and anything that fails is `invalid_access_token`, the error every invalid token gets:

- at most `AccessTokenConfig.max_token_bytes`, 8,192 by default, and ASCII only;
- three segments of unpadded, canonical base64url;
- a header of `alg`, `typ` and `kid` alone, with `alg` the selected signer's own, `typ` equal to
  `JWT` in any case when present, and `kid` a string;
- a header and a payload that are JSON objects with no member repeated.

Tokens forze issues pass unchanged. A token minted elsewhere with a shared HS256 secret is
refused if its header carries other members (`cty`, `x5t`, `crit`, …) or a segment is padded:
move that minter to forze's issuer or to an asymmetric signer. With the full claim set, tokens
measure:

| Suite | Bytes |
|---|---|
| HS256 | about 500 |
| ES256, EdDSA | about 540 |
| RS256, 2048-bit key | about 800 |
| RS512, 4096-bit key | about 1,140 |
| ML-DSA-44 | about 3,690 |
| ML-DSA-65 | about 4,870 |
| ML-DSA-87 | about 6,630 |

The default cap leaves room for the largest, ML-DSA-87. A deployment issuing only classical
suites can lower it, for example to 2,048. Uvicorn admits a header of the full cap, with h11 or
httptools; a proxy in front may not. nginx's default `large_client_header_buffers 4 8k` refuses a
header line over 8 KB, so raise it before tokens near the cap pass through.

**Rotate an HS256 secret** by issuing under a new `kid` while the old secret, still without one,
verifies the tokens it issued:

```python
from forze_identity.authn import AuthnKernelConfig
from forze_identity.authn.services import Hs256Signer

kernel = AuthnKernelConfig(
    access_token_signer=Hs256Signer(secret=new_secret, kid="h2"),
    access_token_verifiers=(Hs256Signer(secret=old_secret),),
)
```

Tokens issued before the switch verify under the old secret, and new ones carry `kid: "h2"`.
Drop the old signer once the last of its tokens has expired: `AccessTokenConfig.expires_in` plus
the 10-second verify leeway, 15 minutes and 10 seconds by default. The next rotation goes from
`kid` to `kid`: `"h3"` issues while `"h2"` verifies. On a fleet, first add the new signer to
`access_token_verifiers` on every process, then switch which signer issues, so no process meets a
`kid` it does not know yet.

**After an exposure, rotate without an overlap.** Remove the old signer in the same deploy.
Every access token it signed is then refused, and clients refresh: refresh tokens are keyed by
their own pepper and keep working.

**When another service verifies, sign with an asymmetric key.** An HS256 secret signs as well as
verifies, so each service holding it can issue tokens too. Use `LocalAsymmetricSigner` or a key
held in a KMS, such as [Vault Transit](vault.md), and serve the public keys with
[`attach_jwks_route`](../reference/fastapi-routes.md#infrastructure-routes); `jwks_document`
never includes an HS256 secret.

**Sign with ML-DSA for machine clients.** `MlDsaSigner` signs access tokens with ML-DSA-44, -65
or -87, the signature [`cryptography` implements](../identity-tenancy-enc/encryption.md#post-quantum-primitives)
to FIPS 204, in the JOSE form of RFC 9964: the algorithm is the key's parameter set, each token
is signed over its exact signing input with the empty context, and the JWKS document carries the
public key as an `AKP` JWK. Build the key from the 32-byte seed you keep sealed, and give it a
`kid`, which is required:

```python
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze_identity.authn.services import MlDsaSigner

signer = MlDsaSigner(signing_key=MlDsaSigningKey.from_seed("ml-dsa-65", seed), kid="m1")
```

A `cryptography` build that does not run ML-DSA refuses the key at boot
(`core.crypto.native_unsupported`). Forze verifies these tokens itself, since PyJWT has no
ML-DSA yet; the verifier the token's `kid` selects fixes the algorithm, as for every suite.
Verifying runs on the event loop and costs about 1.4 times an ES256 verify for ML-DSA-65, and
twice for ML-DSA-87; a token verified within `verify_cache_ttl` is not verified again. Issuing
one costs fifteen to eighteen times an ES256 token, and varies from call to call. An ML-DSA-65
or ML-DSA-87 token is too large for a cookie, and an ML-DSA-44 one, at about 3.6 KB, leaves
little of the 4,096 bytes a cookie may hold. The cookie carrier refuses every ML-DSA token
(`authn_cookie_suite_refused`): issue it on routes whose clients send `Authorization: Bearer`.
Browsers keep a classical token until opaque server-side sessions exist.

**One app, two suites.** One `AuthnDepsModule` issues one suite. To give machine clients ML-DSA
and browsers a classical token, wire a module per audience, each with its own route and signer.
The two merge in one registry and share the documents:

```python
from forze.application.execution import DepsRegistry
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig

machine = AuthnDepsModule(
    kernel=AuthnKernelConfig(access_token_signer=ml_dsa_signer, refresh_token_pepper=pepper),
    authn={"machine": frozenset({"token", "password"})},
    token_lifecycle={"machine"},
)
browser = AuthnDepsModule(
    kernel=AuthnKernelConfig(access_token_signer=es256_signer, refresh_token_pepper=pepper),
    authn={"browser": frozenset({"token", "password"})},
    token_lifecycle={"browser"},
)
registry = DepsRegistry.from_modules(machine, browser)
```

A route verifies only its own module's signers; list the other module's signer in
`access_token_verifiers` where a route should accept both. Serve one JWKS document over both:
`jwks_document(es256_signer, ml_dsa_signer)`. Give every key its own `kid`: each module checks
only its own signers, and the document refuses two different keys under one `kid`
(`configuration`). To limit failed checks per source on both, build one limiter and give it
to each module, so a source has one budget across both audiences and the application's own
checks:

```python
from forze.application.integrations.authn import ConfigurableSourceLimit, SourceLimitConfig

limit = ConfigurableSourceLimit(config=SourceLimitConfig(), counter_route="authn_source_limit")
machine = AuthnDepsModule(..., source_limit=limit)
browser = AuthnDepsModule(..., source_limit=limit)
```

Each module registers it as the application's `SourceLimitDepKey`, and the registry keeps it
once. Two modules given a `SourceLimitConfig` each build their own limiter and are refused when
the registry is frozen (`Conflicting plain dependencies: authn_source_limit`).

**Move an issuer to ML-DSA** in four steps. Before step 1, list every relying party that reads
your JWKS, and check that each loads a mixed set.

1. **Publish.** Add the `MlDsaSigner` to `access_token_verifiers` on every process, and to the
   JWKS document beside the classical keys, while the classical signer still issues. PyJWT skips
   an `AKP` key it cannot read and keeps verifying the classical ones, but refuses a document of
   `AKP` keys alone, so the document keeps a classical key while such relying parties remain. A
   relying party that refuses a mixed set is upgraded first, or reads a classical-only document
   that a second `attach_jwks_route` serves at a path of its own.
2. **Upgrade every verifier.** Inside forze, an authn route's one `AccessTokenService` serves
   HTTP, WebSocket and Socket.IO alike, and MCP takes API keys. Each relying party outside must
   verify RFC 9964 before step 3.
3. **Issue.** Make the `MlDsaSigner` the `access_token_signer`, and keep the classical signer in
   `access_token_verifiers`:

    ```python
    kernel = AuthnKernelConfig(
        access_token_signer=ml_dsa_signer,
        access_token_verifiers=(classical_signer,),
    )
    ```

    Tokens issued before the switch verify under the classical signer until they expire:
    `expires_in` plus the 10-second leeway, 15 minutes and 10 seconds by default. A classical
    signer without a `kid` keeps verifying the tokens it issued without one.
4. **Retire.** Drop the classical signer from `access_token_verifiers`, then its key from the
   JWKS document once no relying party needs it. Its tokens are refused from then on.

## Peppers

Six peppers key the digests stored for the credentials the kernel mints:
`refresh_token_pepper`, `invite_token_pepper`, `reset_token_pepper`, `api_key_pepper`,
`challenge_token_pepper` and `recovery_code_pepper`. Each takes `bytes` or a `PepperRing`. A
`bytes` value is a ring of one unnamed pepper, which stores each digest as 64 hex characters, as
earlier releases did.

A `PepperRing` holds one `active` pepper and up to two `previous` ones. A `Pepper` has a `secret`
of at least 32 bytes and an `id` matching `[a-z0-9][a-z0-9-]{0,15}`, or none. A digest under a
named pepper is stored as `<id>:<hex>`, and one under the unnamed pepper stays bare hex. New
digests are written under `active`. A lookup tries the digest under `active`, then under each
`previous` pepper, and a comparison uses the pepper the stored digest's id names. Construction
refuses with `configuration` more than two previous peppers, two peppers with one id, two unnamed
peppers, and two named peppers with one secret.

**Rotate a pepper** by making a new named pepper active while the old one stays in `previous`:

```python
from forze_identity.authn import AuthnKernelConfig, Pepper, PepperRing

kernel = AuthnKernelConfig(
    refresh_token_pepper=PepperRing(
        active=Pepper(secret=new_pepper, id="r2"),
        previous=(Pepper(secret=old_pepper),),
    ),
)
```

Rows stored before the switch are found under the old pepper, and new ones carry `r2:`. The next
rotation goes from id to id: `"r3"` writes while `"r2"` is read. On a fleet, first add the new
pepper to `previous` on every process, then make it `active`, so no process meets a row it
cannot find. The unnamed pepper may share its secret with one named pepper, so the secret in use
can take an id without a new secret and without a reissue:
`PepperRing(active=Pepper(secret=old_pepper, id="r1"), previous=(Pepper(secret=old_pepper),))`.
Rotating `challenge_token_pepper` with passkey login hints on needs
[the handle key](#passkeys) first.

**Drop the previous pepper** once nothing stored under it is still wanted:

| Kind | What retires the old rows | Drop the previous pepper |
|---|---|---|
| refresh tokens | expiry, then the [session purge](#purge-expired-sessions); a refresh stores its successor under `active` | `RefreshTokenConfig.expires_in` plus the purge's `retention` after the switch, 37 days by default; dropping it sooner ends reuse detection early for sessions stored under it |
| invites | expiry | `InviteTokenConfig.expires_in` after the switch, 7 days by default |
| resets | expiry | `ResetTokenConfig.expires_in` after the switch, 1 hour by default |
| challenges | expiry | the longest challenge lifetime: `TotpConfig.enrolment_ttl` (10 minutes), `WebAuthnConfig.challenge_ttl` and `MfaPolicy.ticket_ttl` (5 minutes each) |
| API keys | revocation, expiry (none by default) or reissue | once every key under it is reissued, or is meant to stop working |
| recovery codes | regeneration | once every set under it is regenerated, or is meant to stop working |

A row under a pepper no longer configured is not found: its session ends, its invite, reset or
challenge stops working, and its API key or recovery code is refused.

**Count what is left.** The digest is `refresh_digest` for sessions, `key_hash` for API keys,
`token_digest` for invites, resets and challenges, and the `digest` of each entry in a recovery
code set's `codes`. On Postgres, the sessions under the pepper named `r1`, and the active API
keys under the unnamed pepper, whose digests have no colon. A session counts until the purge
deletes it, expired or rotated, since reuse detection still reads it:

```sql
SELECT count(*) FROM app.authn_token_sessions
WHERE refresh_digest LIKE 'r1:%';

SELECT count(*) FROM app.authn_api_key_accounts
WHERE key_hash NOT LIKE '%:%' AND is_active AND (expires_at IS NULL OR expires_at > now());
```

A count of zero is what makes the previous pepper safe to drop. Forze runs no such count itself.

**Rotation is for responding**, when a pepper may have been exposed or a policy asks for it;
nothing needs a schedule. Everything minted after the switch is under the new pepper. An exposed
recovery pepper needs more than a rotation: have every principal regenerate their recovery codes.

## Token lengths

Refresh, invite, reset and challenge tokens and API keys draw random bytes from
`secure_random_bytes`. `MIN_TOKEN_BYTES` is the floor a configured `length` may not go under:
16 bytes, 128 bits, in this release. Every shipped default is already 32.

**`MIN_TOKEN_BYTES` moves from 16 to 32 by warn-then-raise.** This release still accepts a
length from 16 to 31, and warns when such a config is built or a token or key is minted under
it, naming the move and the cadence: one release warns, then a later release raises the floor
and refuses lengths under 32 with `configuration`. Configure a length of at least 32 now; the
defaults already are. Verification never checks a token's length, so tokens minted under the
old floor keep verifying until they expire or are revoked. Minting enforces the 16-byte floor
too: a custom config under 16 is refused with `configuration` at token or API-key mint.

## Password costs

`PasswordConfig` sets the Argon2id costs: `time_cost=2` passes, `memory_cost=102_400` KiB
(100 MiB), `parallelism=8` lanes, a 32-byte hash and a 16-byte salt. Each must be an integer, and
construction refuses with `configuration` a `time_cost`, `parallelism` or `hashing_concurrency`
under 1, a `memory_cost` under 8 KiB per lane (`8 × parallelism`), and a `hash_length` or
`salt_length` under 16.

Measure the costs on the host that hashes. argon2-cffi, which `forze[authn]` installs, ships a
benchmark:

```bash
uv run python -m argon2 -t 2 -m 102400 -p 8
```

It prints how long one verification takes with those costs, which a password login pays when
its stored hash was made with them. Raise `time_cost` or `memory_cost` while that stays within
what a login may cost. Memory bounds them as well: each hash in flight holds `memory_cost` KiB,
and at most `hashing_concurrency` (4) run at once, so hashing peaks at
`hashing_concurrency × memory_cost`, about 400 MiB with the defaults.

New costs apply to the hashes written after the change; stored hashes keep their own and still
verify. A verify runs with the costs its stored hash was made with, so after lowering the costs,
logins against older hashes still take their old time and memory until those hashes are
rehashed. With `AuthnDepsModule(password_rehash_on_login=True)`, a successful login whose stored
hash was made with other costs hashes the password again with the current ones and stores that.
A hash nobody logs in with keeps its old costs.

## Crypto evidence

The module reports [crypto evidence](../running-in-prod/production-posture.md#crypto-assurance)
about the secrets its kernel holds, so a crypto policy can judge them at boot. Nothing is judged
without a policy that asks for these purposes, and no default changes, except that a secret
shared across purposes is refused when the runtime is built, with or without a policy
(`core.crypto.shared_secret_reused`; see **Shared secrets** below). The records travel in the
`Deps` the module builds, so a requirement reads the same whether the runtime gets the module or
its built `Deps`, as `local_identity_deps` returns.

| Component | Purpose | Reports |
|---|---|---|
| `authn.refresh_token`, `authn.invite_token`, `authn.reset_token`, `authn.challenge_token`, `authn.api_key` | `bearer_secret` | the configured `length`, with `key_256` from 32 bytes |
| the same, and `authn.recovery_codes` | `mac` | `hmac-sha256`; whether the active pepper is named; how many previous peppers the ring keeps; `shared_with`, the other components holding one of its secrets, or `none` |
| `authn.access_token.issue`, and `authn.access_token.verify` per signer in `access_token_verifiers` | `mac` | for an HMAC signer, its algorithm and whether it has a `kid`; for an `Hs256Signer`, `shared_with` too |
| the same | `signature` | for an asymmetric signer, its `jws/` suite when catalogued, its algorithm and whether it has a `kid`; custody `software` for a `LocalAsymmetricSigner` or an `MlDsaSigner` |
| `authn.webauthn.<rp_id>`, per relying party and per entry in `WebAuthnConfig.algorithms`, when a route verifies passkeys | `signature` | its `cose/` suite when catalogued, the COSE id and `not_enforced`, since the record covers new passkeys while stored ones keep their algorithm; the authenticator holds the key, so custody is not reported |
| `authn.password` | `password_hash` | `argon2id`, its three costs, and `memory_hard` |

**A token under 32 random bytes never passes** a requirement that asks for `key_256`:

```python
from forze.application.contracts.crypto import CryptoProperty, CryptoPurpose, CryptoRequirement

bearer = CryptoRequirement(
    id="bearer_secret",
    purpose=CryptoPurpose.BEARER_SECRET,
    required_properties=frozenset({CryptoProperty.KEY_256}),
)
```

Under it, a 16-byte `RefreshTokenConfig(length=16)` reads `unknown`, and an `enforce` policy
refuses the boot as `crypto:bearer_secret:authn.refresh_token`. The record speaks for tokens
minted with the current configuration. A token minted before a length change keeps its length
until it expires or is revoked.

**What the module cannot see reads `unknown`.** A route whose `api_key_verifiers`,
`password_verifiers` or `token_verifiers` entry reports nothing of its own gets a record of its
own: `authn.api_key:<route>`, `authn.password:<route>` or `authn.access_token.verify:<route>`
(`mac`). An HMAC signer other than `Hs256Signer`, issuing or verifying, hides its key, and the [local preset](../recipes/local-identity.md)'s API keys are
written by an operator, reported as `authn.api_key.local`. Each of these records carries
`unobservable`, so it reads `unknown` under every requirement it matches.

**Shared secrets** are compared across purposes: every pepper of every ring, and each HS256
secret of the access token, issuing or in `access_token_verifiers`. A ring's own peppers are not
compared with each other, nor are the access token's own signers, and neither is
`webauthn_handle_key`, which a challenge-pepper rotation sets to the challenge secret.

**A secret shared across purposes is refused by default**, strict presets or not: building the
runtime raises `configuration` (`core.crypto.shared_secret_reused`) naming the components, never
a value. Give each purpose its own secret. An enforcing policy whose requirements judge
`shared_with` (the strict presets), under a production posture that enforces its findings, owns
that refusal for the records it covers and rejects, so its findings keep their shape; uncovered
shared records are still refused here. An `Exempt` for an exempted shared finding does not lift
this refusal: that record falls back to `core.crypto.shared_secret_reused`.

**Under a strict preset** (`PQ_STANDARD`, `PQ_HIGH` or `PQ_DIVERSE`), `bearer_secret` asks for
`key_256` as above, `password_hash` for `memory_hard`, and `mac` for `key_256` and three
reported facts: the active pepper of each ring is named, `shared_with` is `none`, and each HMAC
access-token signer has a `kid`. A record that reports otherwise fails with
`parameter_mismatch`, and enforcing refuses it as `crypto:mac:<component>`, such as
`crypto:mac:authn.refresh_token` for an unnamed refresh pepper. See
[the strict presets](../running-in-prod/production-posture.md#crypto-assurance).

**Signatures are judged by suite.** An `MlDsaSigner` passes `PQ_STANDARD`'s `signature`
requirement, which asks for `pq_signature`. `PQ_HIGH` also asks for `remote` custody and
`verified` evidence, which an `MlDsaSigner` does not report. A passkey on an ML-DSA algorithm
has the suite, but its record carries `not_enforced` and so reads `unknown`, never `pass`;
classical RS256, ES256 and EdDSA passkey records fail with `property_missing`, and a
`legacy_suites` entry does not change that. To accept a classical suite for a while, name the
suites in the requirement instead:

```python
from datetime import UTC, datetime

from forze.application.contracts.crypto import CryptoPurpose, CryptoRequirement, SuiteId

signature = CryptoRequirement(
    id="signature",
    purpose=CryptoPurpose.SIGNATURE,
    permitted_suites=frozenset({SuiteId("jws/ml-dsa-65"), SuiteId("cose/ml-dsa-65")}),
    legacy_suites=frozenset({SuiteId("jws/es256"), SuiteId("cose/es256")}),
    legacy_allowed_until=datetime(2027, 12, 31, tzinfo=UTC),
    owner="identity",
)
```

Under it an ES256 signer passes with `legacy_until` until the date, then fails with
`legacy_expired`.

**Passkey records carry `not_enforced`, so they never pass.** They read configuration only and
cover the algorithms a new passkey may use. A stored passkey keeps the algorithm it was
registered with and still logs in after that algorithm is removed from
`WebAuthnConfig.algorithms`: login verifies the stored key and its stored `alg`, which the
listing reports ([passkeys](#passkeys)), and no record reports the removed algorithm. A
requirement that would otherwise pass reads `unknown`, never `pass`; one that fails a record
still fails it.

**A crypto policy's `suites` must permit the access token's.** With a policy registered, the
registry refuses to freeze with `configuration` (`core.crypto.policy_denied`) when its `suites`
do not permit the issuing signer's suite for `issue` and `verify`, or a verifier's for `verify`.
The refusal names the component and the operation, and the suite when it is catalogued. It
applies in either `mode`, and no `Exempt` lifts it. A policy that sets `suites`, say for a
keyring's `read`, must also list the access token's suite, `jws/hs256` by default, under both
`issue` and `verify`. A policy that leaves `suites` unset, as the presets do, permits every
catalogued suite, so it refuses only a signer of your own whose algorithm the catalogue does not
hold, such as `PS256` or `HS512`. Without a policy nothing is refused. Passkey algorithms are
reported, never checked against `suites`.

**Moving to a strict preset** from secrets with no `kid` and unnamed peppers passes through two
configurations it refuses. [Rotating the HS256 secret](#signing-keys) to one with a `kid` keeps
the old secret as a verifier with none until its last token expires, and that verifier fails as
`crypto:mac:authn.access_token.verify`. Naming a pepper on a fleet first adds the named pepper to
`previous` on every process while the unnamed one stays active ([peppers](#peppers)), and that
ring fails until the named pepper is active. Run the preset as `PQ_STANDARD.reporting()` through
both, then enforce it.

**Not reported:** pepper ids and secret values, and an asymmetric signer's signatures. Recovery
codes are not bearer secrets here: each holds 50 bits and is typed by a person. They are
single-use, the lockout and the per-source limits bound online guesses, and guessing offline
needs the pepper and the stored digests together.

## Notes

- **Document-backed:** wire the account / session / identity-mapping specs to a
  document store (Postgres, Mongo, …). `kernel` is required only when a route
  mints first-party tokens.
- **Transactions:** the kit's login, refresh, logout, password change and reset, deactivation,
  API-key issue and passkey registration run their writes in a transaction on
  `build_authn_registry(..., tx_route=...)`,
  and the tenant switch on `build_tenancy_registry(..., tx_route=...)`; both default to
  `"default"`. Register a transaction manager on each route you use, for the database
  holding the session and principal documents, e.g. `PostgresDepsModule(..., tx={"default"})`. A deactivation then commits
  whole. On Postgres an issue also reads the principal with a row lock that lasts until its
  session commits, so a concurrent deactivation either revokes the new session or refuses
  the issue; an API-key issue and a passkey registration lock it the same way before they
  write. Mongo's locking read takes no lock, so there the race remains. A password change,
  a reset and a deactivation likewise read the password account with a row lock on Postgres,
  right before they write it, and hash before they take it: of a change or reset and a
  deactivation, the second waits, so the deactivation closes the changed account, or the
  change or reset reads it closed and is refused. The lock goes to the `write` table of the
  password-account route when it differs from `read`, and otherwise to `read`, which must then
  accept `FOR UPDATE`: a table or a single-table view does, a view that joins or groups does
  not, as on a read-only route over such a view. Without the lock (outside a transaction, or on Mongo) a deactivation whose close of
  the password account or of an API key a concurrent write made stale reads it again and
  closes it, a few times at most; a conflict the backend itself reports still fails the
  transaction.
  `tx_route=None` runs the writes without a transaction and gives up these guarantees.
  Refresh refuses to run inside a transaction the caller already opened: a reused refresh
  token's family is revoked in a transaction of its own, which an enclosing one would roll
  back.
- **Repeat bearer tokens:** a token's verified signature and claims are reused for the next
  requests carrying that same token, keyed by its SHA-256, for at most
  `AuthnKernelConfig(access_token=AccessTokenConfig(verify_cache_ttl=...))` (30 s by default,
  at most 5 minutes, `timedelta(0)` to turn it off), in at most `verify_cache_max_entries`
  (1024) tokens. A reuse needs the key, algorithm, issuer and audience the token was verified
  with, so a `kid` dropped from the verifiers, or a key the signer's `verification_key()` no
  longer returns, refuses the token on the next request. `exp`, `iat` and `nbf` are checked
  every time, and the session, revocation-state and eligibility checks run on every request,
  reused or not. Only accepted tokens are kept. A custom `SignerPort` should return the same
  key object, or one that compares equal, while the key is unchanged; otherwise nothing is
  reused.
- **Overlapping refreshes:** presenting a rotated refresh token again is reuse, and its
  whole family is revoked, for as long as its row is kept
  ([Purge expired sessions](#purge-expired-sessions)). Tabs sharing one refresh cookie hit
  that on a benign race.
  `AuthnKernelConfig(refresh_token=RefreshTokenConfig(reuse_grace=timedelta(seconds=10)))`
  refuses a token rotated within the grace, while its successor is unused, with the
  authentication error `refresh_superseded` and revokes nothing. A refresh that loses the
  rotation to a concurrent one gets the same error where the store detects the stale write
  itself, as Postgres does; a backend that aborts the transaction on the conflict, as Mongo
  does, still answers with the conflict. Either way the client refreshes again with the
  token it now holds. A stolen token replayed within the grace mints nothing, and
  its holder learns only that it was just rotated, but it raises `REFRESH_SUPERSEDED`, not
  the `REFRESH_REUSE_DETECTED` theft signal, so keep the grace to seconds. It must be
  shorter than the refresh lifetime; the default `0` keeps strict reuse detection.
- **Audiences:** a refresh token refreshes, and logs out, only under the
  `AccessTokenConfig.audience` it was issued under, so kernels with different audiences can
  share one session store. Elsewhere it is an invalid refresh token, and nothing is revoked.
  A token issued before this binding refreshes once under any audience, into a bound one,
  and replaying it after that counts as reuse under any audience.
- **Issued API keys:** `issue_api_key` returns an `IssuedApiKey`; its raw key, shown only
  at issuance, is `issued.secret`. It stays out of `repr()` and `str()`, so logging the
  result does not log the key.
- **Browser clients:** the generated login/refresh/logout routes can carry their
  tokens in `HttpOnly` cookies instead of response bodies — see
  [cookie mode](../reference/fastapi-routes.md#cookie-mode). Logout revokes the
  sessions from the access cookie's identity or, without one, the refresh cookie (the
  `logout_by_refresh_token` operation, through
  `TokenLifecyclePort.revoke_tokens_by_refresh_token`). The access cookie expires
  first, so the refresh cookie's path must cover the logout route; `runtime_lifespan`
  refuses to start otherwise. A cookie a browser would drop, over 4,096 bytes with its
  name, is refused with `authn_cookie_too_large`, and an ML-DSA access token with
  `authn_cookie_suite_refused`: browsers stay on classical tokens.
- Authorization is a sibling plane — `forze_identity.authz` (`AuthzDepsModule`).
- The conceptual model (verify → resolve, resolver flavors) is in
  [Identity & access](../identity-tenancy-enc/identity.md); this page is the wiring.
- For external IdPs, pair this with the [OIDC](oidc.md) verifier.
