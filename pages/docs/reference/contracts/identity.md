---
title: Identity (authn & authz)
icon: lucide/user-check
summary: The authentication and authorization contracts — every port, its dep key, its methods, and how to replace one
---

Identity splits into **authentication** (who is calling — `ctx.authn.*`) and
**authorization** (what they may do — `ctx.authz.*`), each a family of small ports. The
concepts are in [Identity & access](../../identity-tenancy-enc/identity.md) and the shipped
stack in the [authn](../../integrations/authn.md) / [OIDC](../../integrations/oidc.md)
integrations; this page is the port catalog — what each port promises, the dep key it binds
under, and how to replace one port without the rest.

Every port is routed by its spec's `name`: `ctx.authn.token_lifecycle(spec)` resolves
`TokenLifecycleDepKey` under the route `spec.name`. A provider is a factory
`(ctx, spec) -> port`. A **write** accessor hands back a port that refuses any use inside a
read-only (`QUERY`) operation.

## Authentication

`AuthnSpec` declares which credential families a route accepts:

| Field | Type | Default | Meaning |
|-------|------|---------|---------|
| `name` | `str \| StrEnum` | required | route name — every authn port resolves under it |
| `enabled_methods` | `frozenset[AuthnMethod]` | `{"token"}` | credential families: `password` / `token` / `api_key` / `webauthn`; an empty set is a configuration error, and `AuthnPort` refuses a family the route does not enable |
| `mfa` | `MfaPolicy` | `MfaPolicy()` | `mode` (`MfaMode`: `off`, `optional`, `required`), whether a login asks for a second factor; `factors` (`totp`, `recovery_code`, `password`) the route offers, each registering its operations; `recheck_window` (5 minutes), how recent a factor check must be to disable TOTP or generate codes; `ticket_ttl` (5 minutes, at most 15) and `ticket_attempts` (3, from 1 to 10) of a pending login; `passkey_uv_satisfies_mfa`. A policy whose mode can never ask is refused (`mfa_policy_unsatisfiable`) |

### Ports and dep keys

| Accessor `ctx.authn.<x>(spec)` | Port | Dep key | Write |
|--------------------------------|------|---------|-------|
| `authn` | `AuthnPort` | `AuthnDepKey` | |
| `eligibility` | `PrincipalEligibilityPort` | `PrincipalEligibilityDepKey` | |
| `token_lifecycle` | `TokenLifecyclePort` | `TokenLifecycleDepKey` | yes |
| `password_lifecycle` | `PasswordLifecyclePort` | `PasswordLifecycleDepKey` | yes |
| `password_reset` | `PasswordResetPort` | `PasswordResetDepKey` | yes |
| `api_key_lifecycle` | `ApiKeyLifecyclePort` | `ApiKeyLifecycleDepKey` | yes |
| `password_account_provisioning` | `PasswordAccountProvisioningPort` | `PasswordAccountProvisioningDepKey` | yes |
| `principal_deactivation` | `PrincipalDeactivationPort` | `PrincipalDeactivationDepKey` | yes |
| `event_sink` | `AuthnEventSink` | `AuthnEventSinkDepKey` | |

Eight more keys have no accessor. The orchestrator behind `AuthnDepKey` resolves the first
four for its own route, session issue and revocation resolve the next two, the application
resolves the seventh, and the session purge the last:

| Port | Dep key | Resolved by |
|------|---------|-------------|
| `PasswordVerifierPort` · `TokenVerifierPort` · `ApiKeyVerifierPort` | `PasswordVerifierDepKey` · `TokenVerifierDepKey` · `ApiKeyVerifierDepKey` | the orchestrator, one per enabled family, under `spec.name` |
| `PrincipalResolverPort` | `PrincipalResolverDepKey` | the orchestrator, under `spec.name` |
| `RevocationStatesPort` | `RevocationStatesDepKey` | verification, session issue and revocation, under the route `AuthnKernelConfig.revocation_states` names (a `RevocationStatesSpec`) |
| `PrincipalEpochPort` | `PrincipalEpochDepKey` | session issue and revocation; one store per deployment, unrouted |
| `SourceLimitPort` | `SourceLimitDepKey` | the application, for checks of its own: `ctx.deps.provide(SourceLimitDepKey)(ctx)`, one unrouted limiter per module, the one its own credential checks use |
| `SessionPurgePort` | `SessionPurgeDepKey` | `authn_session_purge_lifecycle_step`, when one is registered, beside the `session_spec` documents: `purge_expired_sessions(limit=, before=)` deletes up to `limit` sessions kept elsewhere that expired at or before `before`, earliest first, and returns how many; unrouted |

### Verifying a credential

The verify-then-resolve seam. A verifier proves a credential and emits a
`VerifiedAssertion`; the resolver maps it to an `AuthnIdentity`; the orchestrator runs both
and then checks eligibility.

| Port | Method | Notes |
|------|--------|-------|
| `AuthnPort` | `authenticate_with_password(credentials)` · `authenticate_with_token(credentials)` · `authenticate_with_api_key(credentials)` | each returns an `AuthnResult`; a family the route does not enable is refused as `authentication` |
| `PasswordVerifierPort` | `verify_password(credentials)` | `PasswordCredentials` → `VerifiedAssertion` |
| `TokenVerifierPort` | `verify_token(credentials)` | `AccessTokenCredentials` → `VerifiedAssertion`; the assertion's `issuer` is what a resolver discriminates on; refresh tokens never reach a verifier |
| `ApiKeyVerifierPort` | `verify_api_key(credentials)` | `ApiKeyCredentials` → `VerifiedAssertion` |
| `PrincipalResolverPort` | `resolve(assertion)` | `VerifiedAssertion` → `AuthnIdentity` — trust the subject as a UUID, derive one from `(issuer, subject)`, or look it up |
| `SourceLimitPort` | `attempt(address)` · `forget(address)` | `attempt` is an async context manager reserving one failure for the address's source before a check; the yielded `SourceAttempt.fail()` keeps it, anything else gives it back, and an address of `None` admits and counts nothing. Refusal: `source_limited` (`throttled`, `details["retry_at"]`); a forze check refused this way emits `SOURCE_LIMITED` with `details["source"]`, and a check other than a login `details["stage"]`. `forget` clears the source's current window |

### Credential lifecycle

| Port | Method | Notes |
|------|--------|-------|
| `TokenLifecyclePort` | `issue_tokens(identity, *, tenant_id=None)` | returns `IssuedTokens`; refuses a delegated identity (`delegate_denied`). Issue and refresh check eligibility with a locking read, so run them in a transaction |
| | `refresh_tokens(refresh_token)` | rotates the pair; a reused token must revoke its family, then raise `RefreshTokenReuseError`, whose raise rolls that revocation back inside your transaction: catch it after the transaction ends and call `revoke_chain_of_tokens(error.principal_id, error.family_id)` in a fresh one, as `AuthnRefreshTokens` does; within a configured reuse grace a just-rotated token is refused as `refresh_superseded` and nothing is revoked |
| | `revoke_tokens(identity)` | logout |
| | `revoke_tokens_by_refresh_token(refresh_token)` | logout holding only a refresh token; an unknown, revoked, rotated or expired one revokes nothing and raises nothing |
| | `revoke_chain_of_tokens(principal_id, family_id)` | revoke every live session of one rotation family |
| | `reissue_tokens(identity)` | rotates the session `identity.context.session_id` names into one of the same family carrying `identity.context`, after a factor check; the old tokens answer as after a refresh: the access token stops verifying (under `session_binding="family"` it verifies until it expires), and the refresh token is superseded, then reuse. Refuses a missing, revoked, rotated, expired or foreign session (`session_revoked`) and a delegated identity; an identity with no session id, or an implementation with no sessions, raises `reauthentication_unavailable` |
| `ReauthenticationPort` | `reauthenticate(identity, credentials)`, `begin_reauthentication(identity)` | checks one factor (`PasswordFactor`, `TotpFactor`, or `WebAuthnAssertionCredentials` answering a ceremony `begin_reauthentication` started) for the identity's principal and returns its `AuthnContext`: `amr` replaced by that factor's, `auth_time` now, the same `session_id`. Wrong factors raise `invalid_credentials`, and so does a `RecoveryCodeFactor`, never a re-check factor; the shipped adapter counts them on a lockout key per principal |
| `PasswordLifecyclePort` | `change_password(identity, current_password, new_password)` | re-authenticates with the current password first |
| `PasswordResetPort` | `request_reset(login)` | returns an `IssuedPasswordReset` carrying the raw token, or `None` for an unknown or ineligible login; a new reset invalidates the previous one. Keeping the *caller's* response uniform is the handler's job |
| | `reset_password(token, new_password)` | an invalid, expired or used token is one uniform `authentication` error; success marks the token used and revokes the principal's sessions (the shipped adapter keeps them only with `revoke_sessions_on_reset=False`) |
| `ApiKeyLifecyclePort` | `issue_api_key(identity, *, actor_principal_id=None, label=None)` · `refresh_api_key(credentials)` | return an `IssuedApiKey` |
| | `list_api_keys(identity)` | the caller's keys as `ApiKeyInfo` descriptors, never secrets |
| | `revoke_api_key(identity, key_id)` · `revoke_many_api_keys(identity, key_ids)` | the caller's own keys |
| | `list_principal_api_keys(principal_id)` · `revoke_principal_api_key(key_id)` | administrator calls: no identity check, so who may make them is the calling operation's authorization to settle; global lookup, since API-key accounts are not tenant-scoped; revoking an unknown key is `not_found` |
| `PasswordAccountProvisioningPort` | `register_with_password(principal_id, credentials)` | create the password account of a known principal id |
| | `provision_password_account(operator, principal_id, credentials)` | the same, on an operator's behalf |
| | `issue_password_invite(operator, principal_id)` · `accept_invite_with_password(invite_token, principal_id, credentials)` | invite flow; the first returns an `IssuedInvite` |

### Second factors

No accessor; the kit resolves them under `spec.name` for the factors `spec.mfa` offers.

| Port | Dep key | Methods |
|------|---------|---------|
| `TotpLifecyclePort` | `TotpLifecycleDepKey` | `begin_enrolment(identity, *, account=None)` returns a `TotpEnrolment` (secret, URI, single-use `enrolment_id`); `confirm_enrolment(identity, enrolment_id, code)`; `disable(identity)`; `reset(principal_id)`, an administrator call |
| `TotpVerifierPort` | — | `verify_totp(principal_id, code)` accepts a code once and returns a `VerifiedAssertion` with `amr` `otp`; the caller counts failures on its own lockout key |
| `KnowledgeFactorPort` | none: a factory per route in `AuthnDepsModule.knowledge_factors` (`KnowledgeFactorDepPort`) | the secret behind the password re-check and the `password` second factor. `enrolled(principal_id)` lists the factor on a ticket; `logins(principal_id)` names the logins the same secret opens, whose lockout keys a check also counts on; `verify(principal_id, secret)` is `False` for a wrong secret or none. An `infrastructure` or `timeout` error propagates uncounted; any other error but `authentication` is counted, then propagates. Without an entry, `PasswordAccountKnowledgeFactor` checks the password account |
| `RecoveryCodesPort` | `RecoveryCodesDepKey` | `generate(identity)` replaces the set and returns the codes once; `consume(principal_id, code)`; `remaining(identity)` |
| `MfaPort` | `MfaDepKey` | resolved only when `spec.mfa.mode` is not `off`. `begin(result, *, lockout_key)` after a first factor: `None` when the login is complete, else an `MfaPending` (single-use `ticket`, `factors`, `enrolment_required`, `expires_at`); `challenge(ticket, factor)` starts an enrolment ticket's `TotpEnrolment`; `verify(ticket, credentials, *, enrolment_id=None, registration_tx=None)` checks a `PasswordFactor`, `TotpFactor`, `RecoveryCodeFactor` or `WebAuthnAssertionCredentials`, or on an enrolment ticket confirms the TOTP enrolment or registers the passkey, and returns the completed `AuthnResult`. Refusals: `mfa_ticket_invalid`, `factor_unavailable`, `invalid_credentials`, `login_locked` |

### Passkeys

No accessor; resolve them under `spec.name`. `AuthnPort.authenticate_with_webauthn(credentials)`
logs in with a `WebAuthnAssertionCredentials` (a `ceremony_id` and the browser's JSON).

| Port | Dep key | Methods |
|------|---------|---------|
| `WebAuthnVerifierPort` | `WebAuthnVerifierDepKey` | `verify_webauthn(credentials)` consumes the ceremony and returns a `VerifiedAssertion` whose context carries `hwk` or `swk`, plus `mfa` with user verification; every failure is `invalid_credentials` |
| `WebAuthnCeremonyPort` | `WebAuthnCeremonyDepKey` | `begin_registration(identity, *, label=None, origin=None)` and `begin_login(login_hint, *, origin=None)` return a `WebAuthnCeremony` (`ceremony_id`, `options`); `finish_registration(identity, credentials)` takes `WebAuthnRegistrationCredentials` and returns a `WebAuthnCredentialInfo`, with the `rp_id` it works at. `origin`, which `MfaPort.challenge` and `ReauthenticationPort.begin_reauthentication` take too, picks the relying party where the configuration serves several; refusals `webauthn_origin_required`, `webauthn_origin_unknown` |
| `WebAuthnCredentialLifecyclePort` | `WebAuthnCredentialLifecycleDepKey` | `list(identity)`, `rename(identity, credential_id, label)`, `revoke(identity, credential_id)`; `list_principal(principal_id)` and `revoke_principal(credential_id)` for an administrator |

### Principal state and events

| Port | Method | Notes |
|------|--------|-------|
| `PrincipalEligibilityPort` | `require_authentication_allowed(principal_id, *, for_update=False)` | raises when the principal is missing or inactive; `for_update` takes a row lock held until the caller's transaction ends. Session issue passes it, so on Postgres a concurrent deactivation either waits for the new session and revokes it, or commits first and the issue is refused |
| `PrincipalDeactivationPort` | `deactivate(principal_id)` | idempotent; cascades logout and closes the password and API-key accounts of every store the application wires; with revocation states wired it must run inside a transaction (`authn_revocation_requires_transaction` otherwise) |
| `AuthnEventSink` | `record(event)` | receives an `AuthnEvent` (`AuthnEventKind`, principal, `login_digest` — never the raw login). Optional and best-effort: flows emit through `resolve_authn_event_emitter`, which treats a missing registration as emission off and a raising sink as a logged warning. `ctx.authn.event_sink(spec)` raises when none is registered |

### Revocation fast path

Postgres stays the truth; these cache what a session or API-key lookup read there, so a
verification can skip the row. A missing or unreadable state means "read Postgres", never
"admitted". Wiring is in [Check sessions and API keys from
Redis](../../integrations/authn.md#check-sessions-and-api-keys-from-redis).

| Port | Method | Notes |
|------|--------|-------|
| `RevocationStatesPort` | `read(principal_id, key)` | the principal's epoch and one family (`f:<id>`) or session (`s:<id>`) state, with the store's clock, in one read |
| | `fill(principal_id, states, *, expire_at_ms)` | set absent keys only; a write landing at or after `expire_at_ms` leaves nothing |
| | `revoke(principal_id, keys, *, ttl)` | overwrite with `revoked` — a revocation always wins |
| | `now_ms(principal_id)` · `raise_epoch(principal_id, epoch, *, expire_at_ms, state=None)` | the store's clock; keep the larger cached epoch |
| `ApiKeyStatesPort` | `read_api_key(digest)` · `fill_api_key(digest, state, *, expire_at_ms)` · `revoke_api_keys(digests, *, ttl)` | opt-in extension of the same store for API keys; the build refuses a states store that lacks it when API keys verify from cached states |
| `PrincipalEpochPort` | `current(principal_id)` | unlocked read; a principal with no row has epoch `0` |
| | `hold(principal_id)` · `advance(principal_id)` | issue creates the row if absent and holds the epoch under a share lock; a revocation raises it by one. Both refuse to run outside a transaction. The epoch only rises, and its row is never deleted while a token might carry it |

## Authorization

`AuthzSpec`:

| Field | Type | Default | Meaning |
|-------|------|---------|---------|
| `name` | `str \| StrEnum` | required | route name |
| `tenancy_mode` | `"global" \| "require_invocation_tenant"` | `"global"` | `global` is one catalog for every tenant, where a principal-role binding holds in every tenant unless it names one (`scope_tenant_id`); use it over documents that are not tenant-aware. `require_invocation_tenant` is a catalog per tenant over tenant-aware documents; it refuses a call with no tenant bound as `tenant_required` (401), which asks the client to select a tenant, not to refresh its token |
| `enforce_principal_active` | `bool` | `True` | refuse a decision for a deactivated principal |
| `enforce_delegation_grant` | `bool` | `False` | a delegated identity (`actor` set) also needs a recorded delegation grant; enabling it with no delegation port wired is a configuration error |

### Ports and dep keys

| Accessor `ctx.authz.<x>(spec)` | Port | Dep key | Write |
|--------------------------------|------|---------|-------|
| `decision` | `AuthzDecisionPort` | `AuthzDecisionDepKey` | |
| `scope` | `AuthzScopePort` | `AuthzScopeDepKey` | |
| `grant_query` | `GrantQueryPort` | `GrantQueryDepKey` | |
| `role_assignment` | `RoleAssignmentPort` | `RoleAssignmentDepKey` | yes |
| `principal_registry` | `PrincipalRegistryPort` | `PrincipalRegistryDepKey` | yes |
| `delegation` | `DelegationPort` | `DelegationDepKey` | |
| `delegation_grant` | `DelegationGrantPort` | `DelegationGrantDepKey` | yes |

A *subject* below is any of `PrincipalRef \| UUID \| AuthnIdentity \| AuthzSubject`, and
`scope` is an optional `AuthzScope` policy partition.

| Port | Method | Notes |
|------|--------|-------|
| `AuthzDecisionPort` | `authorize(request)` | `AuthzRequest` → `AuthzDecision`: may this principal run this operation? |
| `AuthzScopePort` | `scope_document(request)` | `AuthzDocumentScopeRequest` → `AuthzDocumentScope`, a [query-DSL](../query-syntax.md) constraint for list, search and read paths. Scopes the request's subject alone; `AuthzDocumentScopeWrap` walks a delegation chain and conjoins the answers |
| | `authorize_sensitive_resource(request)` | `AuthzSensitiveAccessRequest` → `bool`; a delegated subject passes only when every principal in its chain does |
| `GrantQueryPort` | `resolve_effective_grants(subject, *, scope=None)` | the subject's `EffectiveGrants` |
| `RoleAssignmentPort` | `assign_role(subject, role_key, *, scope=None)` · `revoke_role(…)` | `role_key` names a catalog role. The binding is held in the bound tenant, else in `scope`'s tenant, else in every tenant ([roles in one tenant](../../identity-tenancy-enc/identity.md#roles-in-one-tenant)). A revoke inside a tenant of a role held in every tenant is refused with `conflict`, `authz.role_held_globally` (409) |
| | `revoke_tenant_roles(subject, *, tenant_id)` | removes the subject's bindings in that tenant and keeps global ones; what `detach_principal` calls, from whichever tenant is bound; it runs with `tenant_id` bound, so storage that follows the bound tenant reaches its rows |
| | `list_roles(subject, *, scope=None)` | `frozenset[RoleRef]`: global roles plus the bound tenant's |
| `PrincipalRegistryPort` | `ensure_principal(principal_id, kind, *, is_active=True)` | idempotent create-or-return; `kind` is `"user"` or `"service"` |
| | `create_principal(kind)` · `get_principal(principal_id)` | a new `PrincipalRef`; a known one, or `None` |
| | `deactivate_principal(principal_id)` | mark inactive for policy |
| `DelegationPort` | `may_act(actor_id, subject_id, *, scope=None)` | the pairwise grant check, consulted only when `enforce_delegation_grant` is set |
| `DelegationGrantPort` | `grant_delegation(actor, subject, *, scope=None)` · `revoke_delegation(…)` | grant is idempotent |
| | `list_delegators(actor, *, scope=None)` | the principal ids `actor` may act for |

## Replacing one port

Register your factory under the port's key and the route, and leave that route out of the
module field that would register the shipped one. Two registrations of one key on one route
are refused when the deps merge (`Conflicting routed dependencies for '<key>': <route>`), so
the shipped default and yours never race:

```python
from forze.application.contracts.authn import PasswordLifecycleDepKey
from forze.application.contracts.deps import Deps
from forze.application.execution import DepsRegistry
from forze_identity.authn import AuthnDepsModule

deps = DepsRegistry(
    modules=(
        AuthnDepsModule(
            kernel=kernel,
            authn={"main": frozenset({"password", "token"})},
            token_lifecycle=["main"],  # password_lifecycle unset: that slot is yours
        ),
    ),
    deps=(Deps.routed({PasswordLifecycleDepKey: {"main": build_password_lifecycle}}),),
)
```

Which field registers each shipped port, and the exceptions to the rule:

| Dep key | Registered by | To replace it |
|---------|---------------|---------------|
| `AuthnDepKey` | `AuthnDepsModule.authn` | register your own orchestrator for a route you leave out of `authn` |
| `TokenVerifierDepKey` · `PasswordVerifierDepKey` · `ApiKeyVerifierDepKey` | `AuthnDepsModule.authn`, per enabled family | pass `token_verifiers` / `password_verifiers` / `api_key_verifiers` for the route; a token-verifier override also needs a `resolvers` override |
| `PrincipalResolverDepKey` | `AuthnDepsModule.authn` | pass `resolvers` for the route |
| `TokenLifecycleDepKey` · `PasswordLifecycleDepKey` · `PasswordResetDepKey` · `ApiKeyLifecycleDepKey` · `PasswordAccountProvisioningDepKey` · `PrincipalDeactivationDepKey` | the `AuthnDepsModule` field of the same name | leave the route out of that field |
| `PrincipalEligibilityDepKey` | `AuthnDepsModule`, for every route it wires | on those routes, choose `eligibility="policy_principal"` or `"allow_all"`; a second registration conflicts |
| `AuthnEventSinkDepKey` | `AuthnDepsModule.events`, for every route it wires | leave `events` unset and register a sink per route, or one unrouted sink for all |
| `SourceLimitDepKey` | `AuthnDepsModule.source_limit`, unrouted | the module's checks keep its own limiter; register another only for checks of your own, with `source_limit` unset |
| `RevocationStatesDepKey` · `PrincipalEpochDepKey` | `RedisDepsModule(revocation_states=…)` · `PostgresDepsModule(principal_epochs=…)` | register another store in their place |
| `SessionPurgeDepKey` | `MockDepsModule`, for its stand-in token lifecycle; nothing in `forze_identity`, whose sessions are documents | register one for a token lifecycle of your own that keeps sessions outside the documents |
| `AuthzDecisionDepKey` · `AuthzScopeDepKey` · `GrantQueryDepKey` · `RoleAssignmentDepKey` · `PrincipalRegistryDepKey` · `DelegationDepKey` · `DelegationGrantDepKey` | the `AuthzDepsModule` field named for the accessor (`decision`, `scope`, …) | leave the route out of that field |

Keep the contract obligations above when you replace a port — in particular the refresh
reuse signal, the uniform reset error, and the locking eligibility read — since the shipped
flows and kits rely on them. `forze_mock` implements every port on this page for tests.
