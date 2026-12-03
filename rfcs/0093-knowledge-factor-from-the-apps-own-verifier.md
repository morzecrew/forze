# RFC 0093 — The knowledge factor from the app's own verifier

- **Status:** 📝 Draft (execution-ready — one PR)
- **Scope:** Lets an app check the secret behind the `password` factor itself, for the
  multi-factor login and for reauthentication, instead of forze reading a
  `password_account_spec` row and running `kernel.password` on it. A new port,
  `KnowledgeFactorPort`, has three methods: whether a principal has a secret, which logins the
  same secret opens, and whether a given secret is right. The password-account check moves
  behind it as the default adapter, so a route with no override behaves exactly as today. A
  route opts in with `AuthnDepsModule.knowledge_factors`, keyed by route like
  `password_verifiers`. forze keeps everything around the check: the lockout keys, the events,
  `amr=pwd`, `auth_time`, the ticket and the rule that a password never follows a password. A
  route with an override no longer needs `kernel.password`. Contract changes: one new port and
  its factory alias in `forze.application.contracts.authn`, and no new dep key. **Breaking**
  for code that constructs `ReauthenticationAdapter` or `MfaAdapter` directly: their
  `password_svc` and `pa_qry` fields become `knowledge`. Not covered: password change and
  reset with a custom secret, a reauthentication route with no knowledge factor, a
  custom `amr`, and the mock (§8).
- **Related:**
  - [`adapters/mfa.py`](../src/forze_identity/authn/adapters/mfa.py) (`_AMR` `:54`,
    `_first_factor` `:104`, `_wired` `:233`, `_usable` `:324`, `verify` `:379`,
    `_check_password` `:504`, `_admit` `:553`, `_complete` `:612`);
  - [`adapters/reauthentication.py`](../src/forze_identity/authn/adapters/reauthentication.py)
    (`_refuse_if_locked` `:152`, `_refuse` `:175`, `_recheck_password` `:260`);
  - [`execution/deps/module.py`](../src/forze_identity/authn/execution/deps/module.py)
    (`password_verifiers` `:128`, `reauthentication` `:179`, `mfa` `:215`, the module-level
    `mfa_factor_unwired` `:354`, the reauthentication and MFA wiring `:748`, `:816`);
  - [`execution/deps/configs.py`](../src/forze_identity/authn/execution/deps/configs.py)
    (`validate_route_methods` `:267`, `validate_shared_matches_route_sets` `:299`);
  - [`execution/deps/deps.py`](../src/forze_identity/authn/execution/deps/deps.py)
    (`ConfigurableReauthentication` `:941`, `ConfigurableMfa` `:1236`);
  - [`integrations/authn/orchestrator.py`](../src/forze/application/integrations/authn/orchestrator.py)
    (the password path `:282`, `_record_failure` `:231`, `_password_context` `:502`);
  - [`contracts/authn/ports/factors.py`](../src/forze/application/contracts/authn/ports/factors.py)
    (`TotpVerifierPort` `:69`), [`contracts/authn/events.py`](../src/forze/application/contracts/authn/events.py)
    (`login_digest` `:113`, `principal_digest` `:133`),
    [`contracts/authn/specs.py`](../src/forze/application/contracts/authn/specs.py)
    (`SecondFactor` `:17`, `MfaPolicy` `:36`);
  - [RFC 0086](0086-second-factors-step-up-multi-factor-login-totp-and-passkeys.md), which this
    extends: rows 3 (`amr`), 19 (usable factors), 44 (the principal key), 45 and 78 (a password
    check counts on the account's logins), 53 and 68 (what a success resets), 51 (no
    `TotpVerifierDepKey`);
  - [authn integration docs](../pages/docs/integrations/authn.md) (Reauthenticate, Multi-factor
    login).
- **Discussion:** [#1041](https://github.com/morzecrew/forze/issues/1041).

---

## 1. Summary

An app whose knowledge factor is a passphrase that opens its own key file writes an adapter:

```python
@attrs.define(frozen=True, kw_only=True)
class KeyFileFactor(KnowledgeFactorPort):
    key_files: KeyFileStore  # the app's own

    async def enrolled(self, principal_id: UUID) -> bool:
        return await self.key_files.exists(principal_id)

    async def logins(self, principal_id: UUID) -> Sequence[str]:
        # The passphrase is also what the password login takes, under this login.
        return await self.key_files.login_of(principal_id)

    async def verify(self, principal_id: UUID, secret: str) -> bool:
        return await self.key_files.opens(principal_id, secret)
```

and wires it per route, beside the password login verifier it already overrides:

```python
AuthnDepsModule(
    kernel=AuthnKernelConfig(...),  # no `password` section needed
    authn={"main": frozenset({"password", "webauthn"})},
    password_verifiers={"main": key_file_login},
    knowledge_factors={"main": key_file_factor},
    reauthentication={"main"},
    mfa={"main"},
    ...
)
```

`POST /reauthenticate {"password": ...}` and the `password` second factor after a passkey then
call `verify`. forze checks and counts the principal key and each returned login's key around
that call, emits the same events, and stamps `amr=pwd` with the same `auth_time`. With no entry
in `knowledge_factors`, a route uses `PasswordAccountKnowledgeFactor`, which is the code that
reads the password account today, moved out of the two adapters.

## 2. Motivation

- **A second hash of one secret.** When an app checks its knowledge factor some other way,
  by opening a key file for example, forze's step-up and MFA password checks still read a
  `password_account_spec` row. The app has to store an Argon2 hash of the same passphrase there
  and update it whenever the passphrase changes. If it falls behind, the two checks disagree,
  and a stale hash keeps accepting an old passphrase.
- **The override covers login only.** `password_verifiers` swaps the verifier for the password
  login (`module.py:128`, registered at `:638-645`). Nothing else reads it. The two places that
  check a password after login, the MFA `password` factor and the reauthentication password
  re-check, call `PasswordService.verify_password` on the account's hash directly
  (`mfa.py:504-523`, `reauthentication.py:260-286`).
- **Reauthentication cannot be built without the password plane.** `ConfigurableReauthentication`
  refuses without `kernel.password` (`deps.py:966-967`) and resolves the password account
  document unconditionally (`deps.py:971`). MFA checks first whether that document is wired
  (`deps.py:1273-1278`). An app that never wires password accounts therefore gets no
  `/reauthenticate`, not even for TOTP or passkey re-checks.

## 3. Current state

Verified against `origin/main` at `50021e0` (v0.26.0 plus #1033). Issue #1041's claims checked:

- **Correct:** `password_verifiers` overrides the password login only (`module.py:128`).
- **Correct:** the MFA `password` factor and reauthentication check `kernel.password` against a
  `password_account_spec` row (`mfa.py:190-195`, `:341-345`, `:389-401`, `:504-523`;
  `reauthentication.py:71-75`, `:260-286`).
- **Overstated:** "or it can't use `MfaPolicy` … at all". Take a login made of a passphrase
  checked through `password_verifiers` and then a TOTP code: it works today. A first factor
  whose `amr` holds `pwd` is never offered `password` as its second (`mfa.py:104-115`, `:328`),
  and TOTP is keyed by principal, not by password account. The MFA `password` factor is only
  reachable after a passkey first factor: a passkey that did not verify its user, or any
  passkey under `passkey_uv_satisfies_mfa=False`. What the app cannot do today is offer its
  passphrase there, or as a re-check.
- **Missing from the issue:** a route whose password login is overridden still needs
  `kernel.password` (`configs.py:280-282`). API-key and token overrides skip that requirement
  for their own services (`configs.py:284`, `:288`).

What a password check does today, in both adapters:

- **Lockout keys.** It always counts on the principal key, `principal_digest(id)`
  (`events.py:133`), and also on `login_digest` of the username and the email of the active
  password account (`reauthentication.py:270-271`, `mfa.py:397-401`), deduplicated by digest.
  MFA adds the ticket's key, which is the first factor's key (`mfa.py:574-575`). The keys are
  checked before the hash. Any locked key raises `login_locked` with the latest end as
  `retry_at`, and emits `LOGIN_LOCKED` (`reauthentication.py:152-173`, `mfa.py:580-593`).
- **A wrong password** counts a failure on every key, emits `LOGIN_FAILED` with
  `stage="reauthenticate"` or `"second_factor"` and `factor="password"`, and raises
  `invalid_credentials` (`reauthentication.py:175-190`, `mfa.py:597-610`).
- **A right password** resets the login keys, and in MFA the ticket's key too, but never the
  principal key (`reauthentication.py:294-297`, `mfa.py:627-630`; RFC 0086 rows 53 and 68).
- **A missing or inactive account** is checked against `password_svc.timing_dummy_hash()`
  (`password.py:112`) and refused. It counts on the principal key alone, because such an account
  accepts no logins (`reauthentication.py:270-286`, `mfa.py:511-523`).
- **Usable factors.** MFA lists `password` when the policy offers it, the first factor was not
  a password, and the principal has an active password account (`mfa.py:328`, `:341-345`).
- **Context.** A re-check returns `amr={"pwd"}`, `auth_time` now, and the unchanged session id
  (`reauthentication.py:306-310`), and emits `REAUTHENTICATED` with `factor="password"`
  (`:299-304`). In MFA, a password adds `pwd` to the first factor's `amr`, together with `mfa`,
  and the login keeps the first factor's `auth_time` (`mfa.py:54-58`, `:118-126`, `:422-426`).
- **The family rule.** `_first_factor` reads `pwd` as the password family and `hwk`/`swk` as
  the passkey family (`mfa.py:104-115`). The family the login started with is removed from what
  the policy offers (`:328`). The orchestrator stamps `amr={"pwd"}` after any password verifier
  whose assertion carries no context of its own (`orchestrator.py:502-508`), so a login through
  `password_verifiers` counts as the password family too.
- **Wiring.** `MfaAdapter` treats `password` as wired when it has both `password_svc` and
  `pa_qry` (`mfa.py:243`), and refuses a policy that offers it without them
  (`mfa_factor_unwired`, `:221-231`). `validate_shared_matches_route_sets` requires
  `kernel.password` for any reauthentication route (`configs.py:340-348`).
- **Errors.** The orchestrator counts a verifier's error toward the lockout only when its kind is
  `authentication`. An infrastructure error counts for nothing (`orchestrator.py:246`). The MFA
  adapter counts a fixed set of wrong-factor codes (`mfa.py:70-72`, `:412-416`).
- **The kit** builds `PasswordFactor` from the `password` field of the `mfa_verify` and
  `reauthenticate` bodies (`forze_kits/.../factors.py:264-265`, `handlers.py:277-278`). It never
  touches the account.

## 4. Goals / Non-goals

**Goals**

- An app checks the secret behind the `password` factor itself, for MFA and for re-checks, and
  stores no second hash.
- Everything forze does around the check stays the same: lockout keys and their reset rules,
  events, `amr`, `auth_time`, tickets, the family rule.
- A route with no override behaves exactly as today, through the same code path as one with an
  override.
- A route whose knowledge factor and password login are both the app's needs no
  `kernel.password`.

**Non-goals**

- **Not a new factor.** The wire, `MfaPolicy` and guards keep calling it `password`. The new
  name lives only in the port that checks it (§5.6).
- **Not a second login path.** The port is never asked who a login belongs to.
  `password_verifiers` stays the login seam.
- **Not timing equalization inside an app's check.** forze cannot know how long the app's check
  takes. The default adapter keeps its dummy hash, and the docs state the contract (§5.1).

## 5. Design

### 5.1 The port

In `forze/application/contracts/authn/ports/factors.py`, beside `TotpVerifierPort`:

```python
class KnowledgeFactorPort(Protocol):  # pragma: no cover
    """A principal's knowledge factor: the secret the ``password`` factor checks in the
    multi-factor login and in reauthentication. The caller keeps the lockout, the events and
    the context; the port answers only for the secret."""

    def enrolled(self, principal_id: UUID) -> Awaitable[bool]:
        """Whether the principal has a secret a check could pass."""
        ...

    def logins(self, principal_id: UUID) -> Awaitable[Sequence[str]]:
        """The logins a password login accepts with this same secret; a check also counts on
        their lockout keys. Empty when the secret opens no login, or the principal has none."""
        ...

    def verify(self, principal_id: UUID, secret: str) -> Awaitable[bool]:
        """Whether *secret* is the principal's. ``False`` for a wrong secret and for a
        principal without one, taking the same time either way. An outage of the adapter's
        store raises ``infrastructure`` or ``timeout``; any other exception is counted as a
        failed check."""
        ...
```

and in `contracts/authn/deps.py`, beside `PasswordVerifierDepPort` (`:38`):

```python
KnowledgeFactorDepPort = ConfigurableDepPort[AuthnSpec, KnowledgeFactorPort]
```

- **Why three methods.**
  - `enrolled` feeds the usable-factor list. Without it, a ticket would offer `password` to a
    principal who has no secret, and RFC 0086 row 19 ("a ticket always lists something the
    principal can complete") would break.
  - `logins` lets the default keep rows 45 and 78 through the port. It also lets an app whose
    passphrase is also its login secret share the login's lockout budget.
  - `verify` is the check.
- **Why a principal id and not an identity.** The MFA ticket stores the principal and nothing
  more (`mfa.py:389`), and `TotpVerifierPort.verify_totp` takes a principal id for the same
  reason.
- **Why logins and not raw keys.** forze digests each login with `login_digest`, so every key a
  check adds is one that a password login already counts on. A key the app made up could land
  in the login namespace by accident. That is how row 44's collision happened.
- **Errors.** Settled by the maintainer, 2026-12-03 (row 9). What `verify` returns or raises
  falls into one of four cases:
  - `True`: the check passes.
  - `False`, or a `CoreException` of kind `authentication`: a wrong secret. It is counted on
    every key, emits `LOGIN_FAILED`, and is answered with the uniform `invalid_credentials`.
  - A `CoreException` of kind `infrastructure` or `timeout`: an outage. It propagates and
    counts for nothing, as with the orchestrator's verifiers (`orchestrator.py:246`), so an
    outage of the app's store never locks users out.
  - Anything else, a `CoreException` of another kind or any other exception such as a
    `ValueError` from a decryption library: counted on every key with `LOGIN_FAILED`, as a
    wrong secret is, then re-raised unchanged. The event goes with the count so the lockout
    and the event stream agree (settled by the maintainer, 2026-12-03). An adapter that lets "wrong key" escape as an
    exception is still throttled, so its bug can never give unthrottled guesses.

  This departs from the orchestrator, which counts only `authentication` errors. The knowledge
  factor is an app's own code, and reauthentication has no ticket budget to bound a guess that
  goes uncounted. The maintainer's answer also named an `unavailable` kind, which
  `ExceptionKind` does not have (`forze/base/exceptions/model.py:18-43`); `timeout` takes its
  place (settled by the maintainer, 2026-12-03).
- **Timing.** forze calls `verify` whatever `enrolled` would say. Reauthentication never calls
  `enrolled`. The caller has already proven the principal, by a session or by a passed first
  factor, so slow timing can only show whether this principal has a secret. The ticket's
  factor list shows that already. The docs still ask an adapter to take the same time either
  way.

### 5.2 The default adapter

`PasswordAccountKnowledgeFactor(password_svc, pa_qry)` in
`forze_identity/authn/adapters/knowledge_factor.py` holds what the two adapters do today:

- it refuses a cached or history-keeping account spec (`forbid_cache_and_history`), as both
  adapters do now;
- `enrolled`: an active password account exists for the principal;
- `logins`: the active account's username and email, leaving out blanks; empty without an
  active account;
- `verify`: Argon2 against the active account's hash, or against `timing_dummy_hash()` when
  there is none, and `False` for any principal without an active account.

The caller still deduplicates keys by digest, so a username equal to the email up to case is
charged once (`reauthentication.py:267-271`).

The default reads the account twice per check (`logins`, then `verify`) where today it reads
once. That costs one indexed read next to an Argon2 hash. Row 17 leaves folding them to
implementation.

### 5.3 The multi-factor login

`MfaAdapter` replaces `password_svc` and `pa_qry` with `knowledge: KnowledgeFactorPort | None`:

- `_wired("password")` is `knowledge is not None`.
- `_usable` lists `password` when it is offered, is not the first factor's family, and
  `knowledge.enrolled(principal_id)` is true.
- `verify` with a `PasswordFactor` reads `knowledge.logins(principal_id)` and digests them as
  the login keys. `_admit` then checks the ticket's key, the principal key and the login keys,
  as now. After the attempt is claimed, `_check` calls `knowledge.verify`. A wrong secret
  becomes `invalid_credentials`, which `verify` already counts on every key. An unclassified
  error is counted on the same keys and re-raised; an `infrastructure` or `timeout` error
  propagates uncounted, with the attempt already spent (§5.1).
- A pass completes the login as now: the ticket's key and the login keys reset, the principal
  key does not, `LOGIN_SUCCEEDED` carries the `amr`, and the context adds `pwd` and `mfa` and
  keeps the first factor's `auth_time`.

`_check_password` and the account lookups in `verify` and `_usable` are deleted.

### 5.4 Reauthentication

`ReauthenticationAdapter` replaces `password_svc` and `pa_qry` with a required
`knowledge: KnowledgeFactorPort`. `_recheck_password` becomes:

1. The keys are the principal key, plus `login_digest` of each `knowledge.logins(principal_id)`,
   deduplicated.
2. Any locked key refuses before the check (`login_locked`, `LOGIN_LOCKED`), as now.
3. `knowledge.verify(principal_id, password)`. A wrong secret counts on every key, emits
   `LOGIN_FAILED` (`factor="password"`) and raises `invalid_credentials`. An unclassified error
   is counted the same way and re-raised unchanged; an `infrastructure` or `timeout` error
   propagates uncounted (§5.1).
4. A pass resets the login keys, never the principal key, emits `REAUTHENTICATED`
   (`factor="password"`) and returns `amr={"pwd"}`, `auth_time` now, and the unchanged session
   id.

The account lookup and the dummy hash move into the default adapter. TOTP, passkey and
recovery-code re-checks do not change.

### 5.5 Wiring

```python
@attrs.define(slots=True, frozen=True, kw_only=True)
class AuthnDepsModule(DepsModule):
    knowledge_factors: StrKeyMapping[KnowledgeFactorDepPort] | None = attrs.field(
        default=None, converter=MappingConverter.to_str_key_frozen,
    )
    """Optional per-route knowledge factors for the ``password`` second factor and the
    password re-check; routes without an entry check the password account."""
```

- **Keys** must be routes in `reauthentication` or `mfa`. Any other key is refused at
  construction through `refuse_undeclared_overrides` (`_routes.py:20`), as `password_verifiers`
  keys are refused outside `authn`.
- **No dep key.** The module hands each route's factory to `ConfigurableReauthentication` and
  `ConfigurableMfa` as `knowledge=`, and they call it with `(ctx, spec)`. TOTP's verifier
  works the same way, with no `TotpVerifierDepKey` (RFC 0086 row 51). A new dep key would also
  need a conformance plane entry and a contracts-page row for a port that only these two
  factories resolve.
- **`ConfigurableReauthentication`** builds the override, or else
  `ConfigurablePasswordAccountKnowledgeFactor(shared)`, which raises `internal` without
  `kernel.password`, as the adapter's factory does today (`deps.py:966-967`).
- **`ConfigurableMfa`** builds the override. Without one, it builds the default when
  `kernel.password` is set and the password account document is resolvable, which is today's
  condition (`deps.py:1273-1278`), and otherwise passes `None`. If the policy offers
  `password` with nothing wired, it still refuses (`mfa_factor_unwired`), and the message
  names both remedies: `kernel.password`, or a `knowledge_factors` entry.
- **`validate_shared_matches_route_sets`** takes `knowledge_factor_overrides`. A
  reauthentication route needs `kernel.password` only when it has no override.
- **`validate_route_methods`** gains `skip_password_service` for a route with a
  `password_verifiers` override, as `skip_api_key_service` and `skip_token_service` already
  exist (`configs.py:284`, `:288`). Without this, an app whose login and knowledge factor are
  both its own would still configure an Argon2 section that nothing uses. It rides in P1
  (row 14).

### 5.6 What does not change

- `SecondFactor`, `MfaPolicy` and its validation (`specs.py:17`, `:36`); the request bodies;
  every refusal code.
- `amr` values and `auth_time` rules (RFC 0086 row 3); the events and their `details`.
- The lockout rules of RFC 0086 rows 44, 45, 53, 68 and 78, now applied to the logins the port
  names.
- **The family rule.** A knowledge factor is never offered after a first factor whose `amr`
  holds `pwd`, whichever verifier checked either one. A login through a custom
  `password_verifiers` entry records `pwd` unless the verifier sets its own context
  (`orchestrator.py:502-508`). The rule holds even when the knowledge factor is a different
  secret from the login password: both are something the user knows, and calling that `mfa`
  would overstate the login.
- The kit handlers and routes; `forze_mock`, whose reauthentication checks seeded passwords
  and which has neither an MFA adapter nor a password verifier override
  (`forze_mock/adapters/identity/authn.py:1069`, `execution/module.py:672`).

### 5.7 Alternatives considered

- **Reuse `password_verifiers` as the knowledge factor.** No new field, and a route would get
  "the same check as login" without saying so. It lost on four counts:
  - `PasswordVerifierPort` is keyed by a login string and returns an assertion for the
    resolver, but MFA and reauthentication know a principal. forze has no map from principal
    to login for a custom verifier.
  - The Argon2 verifier has side effects meant for login: it forgets the admitted session
    (`argon2_password.py:101`) and rehashes.
  - An app could no longer pair a custom login with the default knowledge factor, or the other
    way round.
  - One class of the app's can still implement both ports.
- **`verify(identity, secret) -> bool` alone, as #1041 sketched.** One method instead of three.
  It lost on three counts:
  - Without `enrolled`, `optional` would ask a principal with no secret instead of letting the
    login complete, and `required` would hand them a ticket they cannot finish instead of an
    enrolment.
  - Without `logins`, the default could not keep rows 45 and 78.
  - The MFA ticket has no identity to pass.
- **Let the adapter name raw lockout keys.** Most flexible, and it is how row 44's collision
  happened. Logins passed through `login_digest` cover every key a check should share.
- **Let the adapter choose the `amr` (`kba`, `pin`).** More precise about what was checked,
  but `_first_factor`, the family rule and every `RecentAuthRequired(amr={"pwd"})` guard read
  `pwd`, and clients would see a new method. Out of scope (§8).
- **Keep the password path in the adapters and add the port only as an override.** A smaller
  change to `mfa.py` and `reauthentication.py`, but it leaves two code paths for one factor. The
  default would then never run through the contract that apps implement, and the lockout
  handling would either branch or be written twice. Moving the default behind the port deletes
  the account code from both adapters instead.

## 6. Tests

- **Reauthentication** (`tests/unit/test_forze_identity/authn/test_reauthentication.py`), with
  a fake port:
  - a right secret returns `pwd` with `auth_time` now, emits `REAUTHENTICATED`, resets the login
    keys and leaves the principal key alone;
  - a wrong one counts on the principal key and on each login's digest, deduplicated by case;
  - a locked login key refuses without calling `verify`;
  - empty `logins` counts on the principal key alone;
  - an `authentication` error from `verify` counts like `False`;
  - a `ValueError` from `verify` counts on every key, emits `LOGIN_FAILED`, and propagates
    unchanged;
  - an `infrastructure` or a `timeout` error propagates uncounted, with no event.
- **MFA** (`test_mfa_adapter.py`):
  - `password` is listed only when `enrolled` is true;
  - it is never listed after a `pwd` first factor that came from a custom password verifier;
  - a wrong secret counts on the ticket's key, the principal key and the login keys, and so does
    a `ValueError` from `verify`, which then propagates; an `infrastructure` or `timeout`
    error counts nothing;
  - a pass after a passkey yields `{hwk|swk, pwd, mfa}` with the passkey's `auth_time`;
  - a policy offering `password` with no knowledge factor refuses (`mfa_factor_unwired`).
- **The default adapter.** Today's password tests in both files pass unchanged through
  `PasswordAccountKnowledgeFactor`. They cover:
  - the dummy hash for a missing or inactive account;
  - an inactive account being neither enrolled nor accepting logins;
  - a cached account spec being refused.
- **The module**:
  - a `knowledge_factors` key outside `reauthentication ∪ mfa` is refused;
  - a reauthentication route with an override and no `kernel.password` builds, and one without
    an override still refuses as today;
  - a password route with a `password_verifiers` override and no `kernel.password` builds.
- **End to end** (`tests/unit/test_forze_kits/test_authn_reauthenticate_flow.py`,
  `test_authn_mfa_login.py`), with a custom port and no password account rows:
  - `reauthenticate {"password": ...}` rotates the session;
  - a passkey without user verification, followed by the password, completes the login.
- **Sabotage before merge**:
  - drop the login keys from the re-check, and the lockout test fails;
  - list `password` without `enrolled`, and the ticket test fails;
  - stop catching the `authentication` error, and its counting test fails;
  - let unclassified errors through uncounted, and the `ValueError` test fails.

## 7. Docs

- `pages/docs/integrations/authn.md` gets "Your own knowledge factor", linked from both
  Reauthenticate and Multi-factor login. It covers:
  - the port and its three methods;
  - that `logins` names only logins the password login accepts with this same secret, and
    what happens either way: naming none gives a stolen session its own budget on the
    principal key, and naming another principal's login lets that session lock it;
  - the timing contract and the error rule, including that an adapter wraps an outage of its
    store as `infrastructure` or `timeout`, since any other exception counts toward the
    lockout;
  - that no `kernel.password` is needed;
  - that the factor is still `password` on the wire and `pwd` in `amr`.
- `pages/docs/reference/contracts/identity.md`: a row for `KnowledgeFactorPort` and
  `knowledge_factors`.
- `CHANGELOG.md` `[Unreleased]`: `Added` for the port and the field. **Breaking** for the
  adapters' constructor fields.

## 8. Out of scope

- **Password change and reset with a custom secret.** `change_password` and the reset flow
  manage password accounts. An app with a key file changes its passphrase in its own code.
  Reopened if an app asks forze to rotate a secret it does not store.
- **A reauthentication route with no knowledge factor.** Today every reauthentication route
  takes a password, and it still will. A route for TOTP and passkeys alone needs a policy field
  saying the password is off, so that wiring can tell a deliberate omission from a forgotten
  one. Demand-gated.
- **An `amr` the adapter chooses.** See §5.7. Reopened with a request naming the guard it would
  serve.
- **Other readers of the password account.** The TOTP enrolment label (`totp.py:230-235`, which
  takes `account=`) and hinted passkey login (`WebAuthnConfig.login_hints`) are not knowledge
  factor checks.
- **The mock.** It has no password verifier override and no MFA adapter. An app tests its own
  adapter directly, and the flows through `forze_identity` over in-memory documents.
- **A tenant on the port.** The MFA ticket does not carry one. Per-tenant secrets would need the
  ticket to store a tenant first.

## 9. Risks

- **An outage that is not classified locks users out.** An adapter that lets its store's
  failure escape as an `OSError` or a driver error, rather than as `infrastructure` or
  `timeout`, has every
  check counted during the outage. The principal's re-checks and its logins' keys then lock
  for a window. The maintainer accepted this (2026-12-03) over the alternative, in which an
  adapter that raises on a wrong key would give unthrottled guesses at `/reauthenticate`. The
  docs tell adapters to wrap outages as `infrastructure`, or `timeout` for an elapsed deadline.
- **Wrong `logins`.** Naming none when the secret is also the login secret gives an attacker
  holding a stolen session and the login twice the threshold per window. That is bounded, and
  it is the same trade RFC 0086 §9 accepts for TOTP. Naming another principal's login lets
  this principal's guesses lock that login. Both are documented.
- **An adapter whose timing differs.** It can show whether a principal has a secret, but only
  to a caller who has already authenticated as that principal.
- **Breaking constructors.** `ReauthenticationAdapter` is exported from
  `forze_identity.authn.adapters`, and code that builds it directly breaks. The changelog names
  the replacement: `knowledge=PasswordAccountKnowledgeFactor(...)`.
- **A custom password verifier that sets its own context.** Without `pwd` or `hwk`/`swk` in
  that context, `begin` raises `internal` (`mfa.py:255-259`), as it does today. This RFC does
  not change that, and the docs say a custom password verifier should leave the context to the
  orchestrator.

## 10. Unresolved questions

- **Errors forze has not classified** (row 9). Settled by the maintainer, 2026-12-03: they are
  counted on every key, with `LOGIN_FAILED`, and re-raised; only an outage propagates
  uncounted (§5.1).
- **Which kinds count as an outage** (row 9). Settled by the maintainer, 2026-12-03:
  `infrastructure` and `timeout`. `ExceptionKind` has no `unavailable` member
  (`forze/base/exceptions/model.py:18-43`), so `timeout`, an elapsed deadline, takes its place.
- **Names** (row 3). Settled by the maintainer, 2026-12-03: `KnowledgeFactorPort` and
  `knowledge_factors` are accepted.
- **Row 14 in P1.** Settled by the maintainer, 2026-12-03: it rides in P1.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **The knowledge factor stays the `password` factor everywhere a client or a guard sees it**: `SecondFactor` `"password"`, `MfaPolicy.factors`, the `password` field of the `mfa_verify` and `reauthenticate` bodies, `amr` `pwd`, and `factor="password"` in events. Only where the secret is checked changes. Reversing it is a client-visible API change and breaks `RecentAuthRequired(amr={"pwd"})` guards. |
| 2 | `LOCKED` | **The first-factor family rule is unchanged**: the knowledge factor is never offered after a first factor whose `amr` holds `pwd`, whichever verifier checked either. A custom password verifier records `pwd` unless it sets its own context (`orchestrator.py:502-508`). Two secrets the user knows are one family, and `mfa` would overstate the login. |
| 3 | `ASSUMED` | **`KnowledgeFactorPort` in `forze.application.contracts.authn`, with `enrolled(principal_id) -> bool`, `logins(principal_id) -> Sequence[str]` and `verify(principal_id, secret) -> bool`**, plus `KnowledgeFactorDepPort`. `enrolled` feeds the usable-factor list (RFC 0086 row 19), `logins` the lockout keys, `verify` the check. It beat #1041's `verify(identity, secret)` alone, which could neither list factors nor keep rows 45 and 78. The names were accepted by the maintainer, 2026-12-03. |
| 4 | `ASSUMED` | **The methods take a principal id, not an identity**: the MFA ticket holds only the principal (`mfa.py:389`), as `TotpVerifierPort.verify_totp` takes one. Per-tenant secrets would first need a tenant on the ticket. |
| 5 | `ASSUMED` | **The port is separate from `password_verifiers`**: a login verifier is keyed by a login string, while these checks know a principal; the Argon2 verifier's side effects (`argon2_password.py:101`, rehash) belong to login; and a route can pair either kind of login with either kind of knowledge factor. One class of the app's may implement both. |
| 6 | `ASSUMED` | **The password-account check becomes the default adapter, `PasswordAccountKnowledgeFactor(password_svc, pa_qry)`**: `enrolled` is an active account, `logins` its username and email, and `verify` runs Argon2 against its hash, or against the timing dummy with `False` when there is no active account. `MfaAdapter` and `ReauthenticationAdapter` swap `password_svc` and `pa_qry` for `knowledge` (optional on MFA, required on reauthentication), so both kinds of route run one path. **Breaking** for direct constructors. |
| 7 | `ASSUMED` | **Lockout keys are the principal key plus `login_digest` of each login `logins` returns**, deduplicated by digest, with the ticket's key in MFA. Any locked key refuses before `verify` (latest end as `retry_at`). A wrong secret counts on every key. A pass resets the login keys and the ticket's key, never the principal key. RFC 0086 rows 45, 53, 68 and 78 hold through the port, and an empty `logins` means the principal key alone, which is today's case for a principal without an account. |
| 8 | `ASSUMED` | **An adapter names logins, never raw keys.** forze digests them with `login_digest`, so every added key is one a password login already counts on. A key the app made up could collide, as in RFC 0086 row 44. |
| 9 | `LOCKED` | **`True` passes. `False`, or a `CoreException` of kind `authentication`, is a wrong secret**: counted on every key, with `LOGIN_FAILED`, and answered with the uniform `invalid_credentials`. **A `CoreException` of kind `infrastructure` or `timeout` is an outage**: it propagates and counts for nothing. **Any other exception**, including a non-`CoreException` such as a `ValueError` from a decryption library, **is counted on every key, with `LOGIN_FAILED`, then re-raised unchanged**, so an adapter's bug can never give unthrottled guesses. This departs from the orchestrator, which counts only `authentication` (`orchestrator.py:246`). Settled by the maintainer, 2026-12-03, including `timeout` as an outage in place of `unavailable`, which is not an `ExceptionKind`, and `LOGIN_FAILED` with every counted failure. |
| 10 | `ASSUMED` | **Timing**: forze calls `verify` whatever `enrolled` would say, and reauthentication never calls `enrolled`. The default keeps the timing dummy hash. A custom adapter's timing is its own, documented as equal for a missing and a wrong secret. forze cannot equalize the app's check, and the caller has already proven the principal. |
| 11 | `ASSUMED` | **Events and context are unchanged**: `LOGIN_LOCKED`, `LOGIN_FAILED` and `REAUTHENTICATED` with `factor="password"`, and `LOGIN_SUCCEEDED` with the `amr`. A re-check returns `amr={"pwd"}` with `auth_time` now. In MFA the second factor adds `pwd` and `mfa` to the first factor's `amr`, and the login keeps the first factor's `auth_time`. |
| 12 | `ASSUMED` | **Wiring is `AuthnDepsModule.knowledge_factors: StrKeyMapping[KnowledgeFactorDepPort]`**, whose factories are called with `(ctx, spec)` like `password_verifiers`. Its keys must be routes in `reauthentication` or `mfa` and are refused otherwise through `refuse_undeclared_overrides`. **No dep key**: the module hands each route's factory to `ConfigurableReauthentication` and `ConfigurableMfa`, as TOTP's verifier has none (RFC 0086 row 51), so there is no conformance plane entry. |
| 13 | `ASSUMED` | **A reauthentication route with a `knowledge_factors` entry no longer needs `kernel.password`.** An MFA route offering `password` is wired by an entry, or by the default when `kernel.password` is set and the password account document is resolvable (today's condition, `deps.py:1273-1278`). `mfa_factor_unwired` names both remedies. Without an entry, everything behaves as today. |
| 14 | `ASSUMED` | **A password route with a `password_verifiers` override no longer needs `kernel.password`**, as API-key and token overrides already skip their services (`configs.py:284`, `:288`). It rides in P1, as settled by the maintainer, 2026-12-03. |
| 15 | `ASSUMED` | **Every reauthentication route keeps a knowledge factor**: the password re-check stays available wherever `reauthenticate` registers, as today. A route for TOTP and passkeys alone needs a policy field and is out of scope (§8). |
| 16 | `ASSUMED` | **`forze_mock` is unchanged.** It has no password verifier override and no MFA adapter, and its reauthentication checks seeded passwords. |
| 17 | `OPEN` | **Whether the default adapter reads the account once per check rather than twice** (`logins`, then `verify`), and whether `PasswordAccountKnowledgeFactor` is exported so an app can wrap it, for example to accept a stored hash or a key file during a migration. Implementation decides: by measurement for the first, and for the second by whether the docs recipe needs the export. |

## 12. Phasing

- **P1 (one PR):** §5.1–§5.5: the port and its alias, the default adapter, both adapters moved
  onto it, the module field and the validation changes (row 14 included), the tests in §6, the
  docs in §7 and the changelog.
