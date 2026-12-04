# RFC 0095 — Per-source limits on credential checks

- **Status:** ✅ Complete — P1 (#1066) and P2 (#1074) shipped; P3 is demand-gated (§12).
- **Scope:** Adds a limit on failed credential checks per request **source**: a client address,
  with IPv6 grouped by its /64. It sits beside the per-account lockout and does not replace it.
  The FastAPI edge works out the client address: the direct peer, or the address named by
  proxies the app trusts. The address reaches authn code through the invocation context. A
  `SourceLimitPort` admits or refuses a check, and counts it as failed when the check fails. It
  is built on the counter contract, with an in-process store bounded in memory and a counter
  store for fleets. `AuthnDepsModule(source_limit=...)` wires it. In P1, forze's password and
  passkey logins consult it, and with it wired those logins count their lockout per (login,
  source), with a backstop on the login alone and a pass for sources the account has logged in
  from before. That is what keeps a stranger's guesses from locking the account owner out. An app
  resolves the same limiter for its own checks, such as a passphrase unlock. P2 adds the MFA,
  TOTP, reauthentication and password-change checks, and P3 an opt-in "one check at a time per
  source". With no client address (background jobs, MCP, the CLI, tests), every check behaves
  exactly as it does today. Not in scope: limiting request rates (as against failures), and the realtime and
  MCP surfaces. One new contract (`SourceLimitPort`); everything else is additive: a context
  accessor, an event kind, and fields on the middleware and the authn and mock modules.
- **Related:** [`lockout.py`](../src/forze/application/integrations/authn/lockout.py)
  (`LockoutConfig` :106, `LoginLockoutGuard` :157);
  [`orchestrator.py`](../src/forze/application/integrations/authn/orchestrator.py)
  (`_refuse_locked` :201, `_record_failure` :231, `authenticate_with_password` :282);
  [`events.py`](../src/forze/application/contracts/authn/events.py) (`login_digest` :113,
  `principal_digest` :133); [`module.py`](../src/forze_identity/authn/execution/deps/module.py)
  (`lockout` :285); [counter port](../src/forze/application/contracts/counter/ports.py);
  [`invocation.py`](../src/forze/application/execution/context/invocation.py);
  [FastAPI `InvocationMetadataMiddleware`](../src/forze_fastapi/middlewares/invocation.py);
  [`bounded_lru_map.py`](../src/forze/base/primitives/bounded_lru_map.py);
  [RFC 0086](0086-second-factors-step-up-multi-factor-login-totp-and-passkeys.md) (the lockout
  keys this RFC composes with); [authn integration docs](../pages/docs/integrations/authn.md).
- **Discussion:** [#1043](https://github.com/morzecrew/forze/issues/1043)
- **Origin:** An app serves an operator console to the internet behind a reverse proxy. It wants
  a stranger's guesses never to lock the operator out, each source capped at N failed checks a
  window, and an IPv6 client counted by its /64. Its own passphrase unlock (Argon2id) should
  share the same limit.

---

## 1. Summary

The edge binds the client address to the invocation:

```python
app.add_middleware(
    InvocationMetadataMiddleware,
    ctx_dep=ctx_dep,
    trusted_proxies=["10.0.0.0/8"],   # the reverse proxy in front of the app
)
```

The authn module limits failed checks per source:

```python
AuthnDepsModule(
    ...,
    lockout=LockoutConfig(),
    source_limit=SourceLimitConfig(threshold=20, window=timedelta(minutes=15)),
    source_limit_counter_route="authn_source_limit",   # omit for the in-process store
)
```

Each forze credential check runs inside `limiter.attempt(address)`. Entering reserves one failure
for the source in the current window. The reservation is an atomic increment, and the attempt is
refused (`throttled`, code `source_limited`, `Retry-After` at the window's end) when it would go
past the threshold. A failed credential keeps the reservation. A success, a refusal (its own or
the account lockout's) and an infrastructure error give it back. Because the count goes up before the
check runs, no number of concurrent requests from one source gets more than `threshold` failed
checks in a window, on one process or across a fleet. An app's own check does the same:

```python
limiter = ctx.deps.provide(SourceLimitDepKey)(ctx)

async with limiter.attempt(ctx.inv_ctx.get_client_address()) as attempt:
    try:
        keys = await run_cpu(key_file.unlock, passphrase)
    except CoreException as error:
        if error.kind is ExceptionKind.AUTHENTICATION:
            attempt.fail()
        raise
```

A source is an IPv4 address or an IPv6 /64, after an IPv4-mapped IPv6 address is unmapped. With
no client address the attempt admits everything and counts nothing, so every non-HTTP surface
keeps today's behaviour. When a source limit is wired and the call has an address, the
first-factor lockout changes too: it counts per (login, source), a backstop counts on the login
alone, and a source the account has logged in from before skips the backstop. That is what keeps
a stranger from locking the owner out. A source limit beside an unchanged lockout would not: the
lockout would still lock a login for everyone once anyone reached its threshold.

## 2. Motivation

- **A stranger can lock the account owner out, by design.** The lockout counts login strings,
  not accounts and not sources (`lockout.py:171-174`). Five wrong passwords from anywhere lock the
  login for the rest of the window, for everyone (`LockoutConfig.threshold` :119). That was chosen
  so that unknown and real logins lock alike and nothing gives away which accounts exist. The
  price is that anyone who knows an operator's login can keep the operator out, one request every
  few minutes.
- **Nothing caps one source.** The same stranger can spread guesses across every login on the
  service. Each login string gets five a window, and the source gets five times the number of
  logins it knows. Nothing in forze counts per client (§3.3).
- **A gate that counts after the check leaks under concurrency.** The issue proposes `wait` before
  the check and `fail` after it. An Argon2 check takes tens of milliseconds or more, and every
  request from the same source that arrives in that time passes a gate whose count has not moved
  yet. "At most N failed checks a window" would then hold only for clients that send one request at
  a time.
- **An app's own checks have nothing to share.** A passphrase unlock derives its key with Argon2id
  at about 0.4 s and 256 MiB per attempt, and the docs say "forze does not count failed attempts —
  throttle the unlock route yourself" ([kms.md](../pages/docs/integrations/kms.md) :292;
  `PassphraseKeyFile.unlock`, `forze_kms/local/key_file.py:228`). An app that writes its own
  counter gets a second budget, kept differently from forze's.
- **The edge has the address and drops it.** The only reader of the client address is the access
  log (`forze_fastapi/middlewares/logging.py:129-131`). The authn routes tell apps to rate-limit at
  the edge (`forze_fastapi/routes/authn.py:30`, `:41`). A typical proxy limit counts requests, not
  failed logins, so it also throttles people who type their password right.

## 3. Current state

### 3.1 The lockout

- `LockoutConfig` (`lockout.py:106`) is `threshold` (5), `window` (15 min) and an optional
  `lock_for`. It lives in the integrations layer, not in `contracts/authn/events.py`; that file
  holds the key functions, `login_digest` (:113) and `principal_digest` (:133).
- `LoginLockoutGuard` (`lockout.py:157`) is a fixed-window counter over `CounterPort`, keyed
  `authn_lockout:{digest}:{bucket}` (:226). `locked_until` reads with `incr(0)` (:251), which never
  creates a key (counter ports docstring, `contracts/counter/ports.py:14-17`). `record_failure`
  increments (:345), and `record_success` resets the current bucket (:368). Buckets carry a ttl of
  `window + LOCKOUT_TTL_SKEW` on backends that can expire keys (:202-212). A backend that refuses a
  ttl is retried without one, with one warning per table (:307-341).
- Three key families exist, not two: the login digest (password logins), the principal digest
  (reauthentication, TOTP confirmation, the principal side of an MFA ticket), and
  `webauthn_lockout_key` of a passkey's credential id (`orchestrator.py:55`).
- The guard is built inside each port factory from the module's config
  (`forze_identity/authn/execution/deps/deps.py:535`, and :925, :972, :1199, :1279 for the other
  adapters). It is stateless, so building it per factory call is harmless. An in-process store
  built the same way would lose its state whenever ports are not cached
  (`ExecutionRuntime.cache_resolved_ports`, `execution/runtime.py:189`).
- Only `AUTHENTICATION`-kind errors count (`orchestrator.py:246`): "an outage must not lock users
  out". A locked login is refused with `throttled`, code `login_locked`, and `retry_at` in the
  details (`orchestrator.py:225-229`). The FastAPI edge turns that into `Retry-After`
  (`forze_fastapi/exceptions.py:213`, `:294`).
- `AuthnDepsModule` refuses reauthentication, TOTP and MFA routes without a lockout unless the app
  acknowledges it (`module.py:331-351`).

### 3.2 Counters, locks and bounded maps already in the codebase

- `CounterPort` (`contracts/counter/ports.py:46`) has atomic `incr`, `decr` and `reset` with an
  optional ttl that only the creating write sets. Adapters exist for Redis, Postgres, Mongo,
  Firestore and the mock (`forze_*/adapters/counter.py`). The lockout already relies on all of
  this, and the shared counter conformance battery pins it.
- Counter routes can be tenant-aware (`forze_redis/execution/deps/factories/counter.py:33`,
  `:55`). A tenant-aware route prefixes keys with the bound tenant.
- `BoundedLruMap` (`base/primitives/bounded_lru_map.py:11`) is an O(1) LRU map with an optional
  `evictable` predicate. The resilience stores cap per-key state with it
  (`execution/resilience/store.py:33`, `DEFAULT_MAX_STATE_ENTRIES = 4096`). `CacheLane`
  (`base/primitives/lanes.py:17`) is a FIFO cache with a ttl.
- `DistributedLockCommandPort` (`contracts/dlock/ports.py:42`) has Redis, Postgres and mock
  adapters.
- The Argon2 pool is bounded by `PasswordConfig.hashing_concurrency`
  (`forze_identity/authn/services/password.py:79-86`), but its queue is not. One source can queue
  as many hashes as it can send requests, and everyone else waits behind them.

### 3.3 Inbound limits and the client address

- **No inbound per-client limiter exists.** `RateLimitStore`
  (`contracts/resilience/stores.py:112`) is the resilience executor's token bucket, keyed by
  `(policy, route)` (:44), around calls the process makes to its ports. It counts attempts, not
  failures, and its Redis store falls back to memory when Redis fails
  (`forze_redis/adapters/rate_limit.py:47`). It cannot be the source limiter: a source limit must
  not charge correct passwords, and must not fail open.
- **The address reaches no application code.** `InvocationMetadataMiddleware` mints metadata from
  headers it treats as advisory (`middlewares/invocation.py:122-130`) and binds metadata, the
  idempotency key and the deadline (:207-213). `InvocationContext` carries metadata, identity,
  tenant, idempotency key and the read-only flag (`execution/context/invocation.py:121-160`). It
  has no client address. `_metadata_log_fields` binds the metadata's fields into every log line
  (`invocation.py:305-317`).
- **Forwarded headers are read in one place.** The docs page reads `X-Forwarded-Proto` and
  `X-Forwarded-Host` to build its server URL, and only with `trust_forwarded_host`
  (`forze_fastapi/docs.py:51`, `:77`). `X-Forwarded-For` is read nowhere, and nothing parses
  addresses or prefixes for keying.

## 4. Goals / Non-goals

**Goals**

- One source makes at most `threshold` failed credential checks a window, however many requests it
  sends at once, on one process or across a fleet.
- A client cannot choose its own source. Forwarded headers count only behind proxies the app names.
- IPv6 counts by /64, and IPv4 clients reached through a dual-stack socket count by their own
  address, not as one shared prefix.
- The same budget covers forze's own checks and an app's checks.
- No client address means today's behaviour, unchanged.
- A stranger's guesses do not lock the account owner out from a source the owner has logged in from
  before.

**Non-goals**

- **Not a request-rate limiter.** Limiting attempts per source (password-reset requests, the
  passkey options route) charges successes too and belongs at the edge or in a token bucket. The
  source key built here would serve one, but it is not built (§8).
- **Not a replacement for the account lockout.** Without the lockout, a stranger holding many
  sources gets `threshold × sources` guesses at one account. TOTP holds about 20 bits; it needs the
  per-principal key whatever happens per source.
- **Not bot detection.** No reputation lists, no CAPTCHA, no behavioural scoring.
- **Not geography or device fingerprinting.** The "familiar source" of §5.7 is an address the account
  logged in from, nothing more.

## 5. Design

### 5.1 The client address at the edge

`InvocationMetadataMiddleware` gains two fields and binds the client address for every HTTP
request it handles:

```python
trusted_proxies: Sequence[str] = ()       # networks ("10.0.0.0/8", "fd00::/8") or "unix"
forwarded_header: str = "X-Forwarded-For"
```

Derivation, as a pure function `client_address(scope, headers, trusted) -> IPv4Address |
IPv6Address | None` exported for apps with their own middleware:

1. Start from the peer, `scope["client"][0]`. A peer that is not an IP address (Starlette's
   `TestClient` reports `"testclient"`) gives no address. A missing peer (a Unix socket) counts as
   trusted only when `trusted_proxies` lists `"unix"`.
2. While the current hop is trusted and the forwarded list has entries left, take the
   **rightmost** remaining entry as the new current hop. All instances of the header are joined
   and split on commas; an entry may carry a port (`198.51.100.7:4711`, `[2001:db8::1]:443`).
3. The first untrusted hop is the client. If every hop is trusted, the leftmost is.
4. A malformed entry where an address is needed ends the walk with **no address**, and a warning
   is logged once per process. A trusted proxy writes the entry to the left of its own, so a
   malformed one means the proxy is misconfigured; no address keeps today's protection.
5. An IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) is unmapped to IPv4, and a zone id is dropped.

Walking from the right means a client can only add entries on the left, which the walk never
reaches while hops are trusted. `trusted_proxies` refuses `0.0.0.0/0`, `::/0` and any network that
would trust every peer (`configuration`, code `source_trust_all_refused`). With no trusted proxies
the address is the peer. If that peer is loopback or private, a warning is logged once per
process, since that usually means a proxy sits in front and every client would share its address.

An ASGI server's own proxy handling (uvicorn's `--proxy-headers`) may already have rewritten
`scope["client"]`. The walk only moves left from whatever the server reports, so the two never
widen trust together, but the docs tell an app to configure one of them, not both.

### 5.2 How the address travels

`InvocationContext` gains a context variable with the same shape as the idempotency key:

```python
def bind_client_address(self, address: IPv4Address | IPv6Address | None) -> ContextManager[None]: ...
def get_client_address(self) -> IPv4Address | IPv6Address | None: ...
```

It is not a field of `InvocationMetadata`. Every boundary mints metadata, and its fields are bound
into every log line (`invocation.py:305-317`). An IP address is personal data that the access log
already records once per request; as a variable of its own it reaches no log unless code reads it
on purpose. The address is not copied into outbox, inbox or durable envelopes either. It
belongs to one inbound request, so a background job, a relay pass, a durable step, an MCP tool call
or a CLI command has none.

The orchestrator and the adapters are in the integrations layer and cannot import execution
(`pyproject.toml` import-linter layers). They take `client_address: Callable[[], IPv4Address |
IPv6Address | None]`, and the identity plane's factories pass `ctx.inv_ctx.get_client_address`.
They call it **per check, never at construction**, because a built port is cached for the process.

### 5.3 Sources

A source is the client address grouped by prefix: IPv4 by `ipv4_prefix` (default 32, one address),
IPv6 by `ipv6_prefix` (default 64). Counter keys never hold the address. The suffix is
`authn_source:{digest}:{bucket}`, where `digest = sha256("lockout-source:" + str(network))`. Like
`login_digest`, that is a pseudonym and not a secret: the IPv4 space can be enumerated.

Unmapping comes first because every IPv4-mapped address shares one /64 (`::/64`). Grouping
`::ffff:203.0.113.7` by /64 directly would count every IPv4 client of a dual-stack socket as one
source, and one stranger would throttle them all.

/64 is the narrowest unit that never splits a subscriber. It is not one subscriber: end sites are
often given a /56 or a /48, which is 256 or 65,536 /64s. A deployment worried about that can widen
`ipv6_prefix`, at the cost of grouping neighbours on providers that share a prefix among customers.

### 5.4 The port

```python
# forze.application.contracts.authn
class SourceAttempt(Protocol):
    def fail(self) -> None:
        """Mark this attempt as a failed credential check; its reservation is kept."""

@runtime_checkable
class SourceLimitPort(Protocol):
    def attempt(
        self, address: IPv4Address | IPv6Address | None
    ) -> AbstractAsyncContextManager[SourceAttempt]:
        """Reserve one failure for the address's source in the current window, or refuse."""

    def forget(self, address: IPv4Address | IPv6Address) -> Awaitable[None]:
        """Clear the source's current window (an operator unblocking a source)."""

SourceLimitDepPort = SimpleDepPort[SourceLimitPort]
SourceLimitDepKey = DepKey[SourceLimitDepPort]("authn_source_limit")
```

This replaces the issue's `wait` / `fail` / `forget`. A check has to reserve its failure before
it runs, or concurrency gets past the bound (§2), and the reservation has to be given back on
every way out: success, a lockout refusal, an infrastructure error, cancellation. A context manager
does that in one place. Three separate calls leave the give-back to every caller.

Semantics, in `forze.application.integrations.authn.source_limit` beside the lockout:

- **Enter:** `n = incr(1, suffix, ttl=window + LOCKOUT_TTL_SKEW)`. If `n > threshold`, give the
  unit back and raise
  `exc.throttled("Too many attempts", code="source_limited", details={"retry_at": window_end})`.
  The give-back matters: `n` counts checks in flight as well as failures, so honest logins behind
  one address can be refused only because others are in flight, and keeping their units would
  count them as failures for the rest of the window.
- **Exit without `fail()`:** `decr(1)` on the **same bucket** the entry incremented, even if the
  window has rolled over since. Decrementing the new bucket would hand out a free attempt.
- **Exit after `fail()`:** nothing. The reservation stays as the failure.
- **Errors:** a counter error on entry propagates, so the check fails closed, as the lockout does
  today. A counter error or cancellation during the give-back is logged and never raised: it must
  not replace the outcome of the check. Such a lost give-back costs the source one unit until the
  window ends.
- **`address is None`:** the attempt admits, reserves nothing, and `fail()` does nothing.

The count at any moment is failures plus checks in flight, and the entry refuses once that passes
`threshold`. So the bound holds exactly under concurrency, and one source never has more than
`threshold` checks in flight. That also caps how much of the Argon2 queue one source can take.
Round trips stay close to the lockout's today: a failure costs one write, where the lockout costs
a read and a write; a success costs two writes, where the lockout costs a read and a reset; a
refusal costs two writes, where the lockout costs one read.

`forget` resets the current bucket to 0. forze's own checks never call it. **A successful check
never resets a source**, because returning a reservation is not a reset. Otherwise anyone with
one account of their own could clear their source between guesses at other accounts by logging in
to it.

### 5.5 Stores

- **Counter store** (`source_limit_counter_route="..."`): the port above over
  `ctx.counter(CounterSpec(name=route))`. It works on every counter backend and is exact across a
  fleet, since each backend increments atomically. The ttl handling is the lockout guard's: no ttl
  on a backend without expiry, and a retry without one on `counter_ttl_unsupported`. Those helpers
  (`lockout.py:202-212`, `:307-341`) move to module functions that both use. The route must not be
  tenant-aware. A tenant-aware route would split a source's budget per tenant, and an anonymous
  login has no tenant (row 25).
- **In-process store** (no route, the default): the same limiter over a private bounded counter.
  It implements `incr` and `decr` with the counter contract's ttl rules over
  `BoundedLruMap[str, tuple[int, float]]` (value, expiry instant on `utcnow`), capped at
  `max_sources` (default 65,536). It is private: registering it as a counter backend would invite
  sequence numbers into a store that forgets. Eviction is plain LRU, which is O(1). A source still
  sending is touched by every attempt, so it stays at the recent end, and a key from an earlier
  window is older than any key touched in this one. The ceiling is in §9: a client rotating
  through more than `max_sources` sources in one window gets each one's count reset when it is
  evicted. A `decr` that finds no entry does nothing, so the give-back of an evicted count never
  leaves a negative one that would hand the source extra attempts.

The limiter instance, and its in-process store, belong to the `AuthnDepsModule` instance. Every
route's factory and the `SourceLimitDepKey` factory hand out that one instance, so the budget is
shared by every route, every check and the app, and survives `cache_resolved_ports=False`. With the
counter store, sharing goes through the counter keys, and the module still owns the per-process
slots of P3.

A fleet on the in-process store keeps one budget per replica, so a source gets `threshold` failures
on each. The counter store is the answer for a fleet, and the docs say so.

### 5.6 Composition with the lockout (P1, P2)

For a password login (`orchestrator.py:282`), and the same for a passkey login (:333):

1. `async with self.source_limit.attempt(self.client_address()) as attempt:` refuses
   `source_limited` before any account work. A source over its limit reads no account counter and
   learns nothing about any login.
2. `_refuse_locked(key)` works as today. A `login_locked` refusal leaves the block without
   `fail()`, so the reservation comes back: no credential was checked.
3. Verify. An `AUTHENTICATION`-kind error calls `attempt.fail()` next to `lockout.record_failure`
   (`orchestrator.py:246-250`). Other errors give the reservation back.
4. Success runs `record_success` as today, and the block gives the reservation back.

Non-disclosure holds. The source step's answer and timing depend on the source, never on the login
or the account, and it does the same work for real and unknown logins. `retry_at` is a window
boundary shared by every source. `source_limited` and `login_locked` are different codes: the first
describes the client, the second a login string that locks the same way whether or not it exists,
so neither tells anyone whether an account exists.

A refusal emits a new `AuthnEventKind.SOURCE_LIMITED`, re-emitted on every refused attempt as
`LOGIN_LOCKED` is, with `details={"source": <16 hex of the digest>}`.

P2 wraps the other checks the same way, each around its existing lockout gate:
`ReauthenticationPort` (`reauthentication.py:158`, `:180`), the TOTP confirmation (`totp.py:190`,
`:280`), MFA verification (`mfa.py:580`, `:600`), and the current-password check of a password
change (`password_lifecycle.py:154`, `:173`). API keys, access tokens and reset tokens are not
consulted. They carry far more entropy than anything a source could guess, and their verification
is not a guess at a human-chosen secret.

When a check runs on the `http` surface with no client address, a warning is logged once per
process. That catches a middleware order that binds no address and so turns the limit off without
saying so.

### 5.7 Keeping a stranger from locking the owner out (P1)

A source limit beside an unchanged lockout does not deliver the first need. Five failures lock a
login for everyone, and five is below any sensible per-source cap. So P1 also changes how
first-factor logins key the lockout **when both `lockout` and `source_limit` are set and the call
has a client address**. Nothing changes for an app that does not set `source_limit`, or for a call
without an address:

- **Pair key.** The password and passkey lockout keys count on
  `sha256("lockout-pair:" + key + ":" + source_digest)` instead of the bare key, with the module's
  `lockout` config. A stranger's failures fill the stranger's pair, never the owner's.
- **Backstop.** The login alone also counts, against `SourceLimitConfig.login_backstop`, a
  `LockoutConfig` with a higher threshold, by default `LockoutConfig(threshold=20)` over the same
  15-minute window. It bounds a guesser holding many sources at one account. It counts on a key of
  its own (a `lockout-backstop:` digest), so it never shares a bucket with the bare key that a call
  without an address counts on under `lockout`.
- **Familiar sources.** A completed login marks its pair as familiar for `familiar_for`, by default
  30 days: a counter key reset to 1 with that ttl, so each completed login from the pair starts the
  30 days again. A familiar pair skips the backstop check but still counts toward it. The owner
  on a usual network is then never locked out by strangers. A stranger on the owner's own network
  (the same IPv4 address, the same /64) is not a stranger in network terms; that is accepted. The
  owner on a new network during an attack meets the backstop, which is when caution is due, and a
  passkey's key is the credential id, which strangers do not know.
- **Second factors are untouched.** The principal keys of TOTP, MFA tickets and reauthentication
  stay unpaired. Their callers have already passed a factor, and pairing them would give a holder
  of many sources five TOTP guesses per source.
- **Success.** A completed login resets the pair key and marks it familiar. It does not reset the
  backstop, which runs out with its window. The owner never needs it reset, since a familiar pair
  skips it, and a reset would hand guessers on other sources a fresh budget every time the owner
  logs in.
- **MFA tickets.** A ticket carries the pair key in its existing first-factor field (`mfa.py:250`)
  and no backstop key. Second-factor failures count on the ticket's key and the principal key, as
  RFC 0086 row 68 has it, and completion does not reset the backstop, so nothing needs the
  backstop key later. The step completing the login resets the pair key and marks it familiar.
  Where a password after a passkey counts on the account's login keys (RFC 0086 row 78), those
  keys are paired and backstopped like a password login's.

All three keys are computed for real and unknown logins alike, and the familiar read happens on
every attempt, so the extra counter work is the same for both and discloses nothing. Turning the
limit on starts the pair keys empty; counts already on bare keys apply only to calls without an
address.

The backstop threshold, `familiar_for`, the backstop surviving a success and the ticket's single
key are proposed defaults (row 22). Implementation may change one and logs why.

### 5.8 One check at a time per source (P3)

`SourceLimitConfig(one_at_a_time=True)` holds a per-source slot for the length of an attempt: an
`asyncio.Lock` in `BoundedLruMap(max_sources, evictable=lambda lock: not lock.locked())`, owned by
the module. A second attempt from the same source waits up to `slot_wait` (default 2 s) and is then
refused `source_limited` with `retry_after`. The slot is per process **on purpose**. The failure
bound is already exact through the counter (§5.4), so what the slot protects is CPU and memory,
which are per process: one source runs one Argon2 hash at a time on each replica. A distributed
lock would add two round trips per check to protect a resource that is not shared.

### 5.9 Configuration

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class SourceLimitConfig:
    threshold: int = 20                          # failed checks per source per window
    window: timedelta = timedelta(minutes=15)
    ipv4_prefix: int = 32                        # 8..32
    ipv6_prefix: int = 64                        # 32..128
    max_sources: int = 65_536                    # in-process store and P3 slots
    login_backstop: LockoutConfig = LockoutConfig(threshold=20)
    familiar_for: timedelta = timedelta(days=30)
    one_at_a_time: bool = False                  # P3
    slot_wait: timedelta = timedelta(seconds=2)  # P3
```

Validation happens in `__attrs_post_init__` and raises `configuration`: a positive threshold, a
window and a `familiar_for` within the counter's ttl cap as `LockoutConfig` checks it, prefixes in
range, and `max_sources >= 1`. `AuthnDepsModule` gains `source_limit: SourceLimitConfig | None =
None` and `source_limit_counter_route: StrKey | None = None`, and registers `SourceLimitDepKey`
when `source_limit` is set. `MockDepsModule` gains the same two fields, over the mock counter when a
route is given.

### 5.10 Alternatives considered

- **`wait` / `fail` / `forget` as three calls (the issue).** Simple, and it is what the lockout
  does. But it bounds failures only for sequential clients (§2), and the issue's "one at a time"
  bonus becomes the thing that makes the bound true, at the cost of a lock on every check. The
  reservation gives the bound with the counter alone.
- **Reuse `RateLimitStore`.** It is a token bucket over attempts, falls back to memory when Redis
  fails, and is keyed for port calls. It would charge correct passwords and fail open.
- **Reuse `LoginLockoutGuard` over source digests.** It almost fits: a fixed window over
  `CounterPort`. But it does not reserve before the check, and its `record_success` resets the
  window, which for a source is the self-clearing hole in §5.4. Its expiry helpers are reused
  instead.
- **Drop the account lockout and rely on sources.** It meets the first need and leaves an account
  open to `threshold × sources` guesses, and reauthentication, TOTP and MFA refuse to run without a
  lockout (`module.py:331-351`).
- **Pairing without a backstop.** It meets the first need with no lock to trip at all, but a holder
  of a /48 (65,536 /64s) gets five guesses at an account from each one, every window.
- **Bind the source, not the address.** Binding the grouped network at the edge would put the
  prefix policy in the middleware, apart from the thresholds it trades against. Binding the address
  keeps "who is the client" at the edge and "how many clients count as one" with the limit.
- **A dedicated in-process limiter class.** It would mean two implementations of the reservation
  rules and a battery to keep them equal. A private counter under one limiter class keeps the rules
  written once, and the existing counter battery checks the store.

## 6. Tests

- **The concurrency witness (P1, the property this RFC exists for):** 50 concurrent wrong passwords
  from one address with `threshold=5` and a verifier slowed by an event. Exactly 5 reach the
  verifier and 45 are refused `source_limited`, on the in-process store and on the mock counter.
  Run with `orchestrator`-level wiring, and with the counter store against Redis and Postgres in
  integration.
- **Give-backs:** a success, a `source_limited` refusal, a `login_locked` refusal, an
  infrastructure error from the verifier, and a cancellation each leave the count where it was. A
  give-back after the window rolls over decrements the old bucket. A failing give-back is logged
  and the check's own outcome is raised.
- **No address:** with `get_client_address()` returning `None`, a login under `source_limit` makes
  exactly the counter calls it makes today. Pin this with the mock counter's call record. A check
  on the `http` surface warns once.
- **Edge derivation (unit, pure function):** peer only; one trusted hop; several; every hop
  trusted; a spoofed left entry ignored; a malformed entry gives no address and one warning;
  ports and brackets; several header instances; `"unix"`; `::ffff:` unmapped; zone ids dropped;
  `0.0.0.0/0` and `::/0` refused; the private-peer warning.
- **Grouping:** two addresses in one /64 share a budget, two /64s do not; two IPv4-mapped addresses
  do not share one.
- **In-process store:** passes the counter conformance battery for `incr`/`decr`/ttl; an entry
  past `max_sources` is evicted LRU; a source touched in this window outlives one from an earlier
  window.
- **Shared instance:** one budget across two authn routes and an app's `SourceLimitDepKey` call,
  with `cache_resolved_ports=False`.
- **Cached ports:** one built orchestrator used under two bound addresses counts on two sources.
- **Mock:** `MockDepsModule(source_limit=...)` refuses with the same code, as conformance with the
  real module.
- **DST:** a workload of concurrent logins from a few sources, with the oracle "no source exceeds
  `threshold` verifier calls in any window", under the simulated clock.
- **Pair keys (P1):** a stranger's failures never lock the owner's familiar pair; the backstop locks
  unfamiliar pairs and survives a completed login; a completed login resets its pair and refreshes
  its familiarity; real and unknown logins make the same counter calls; TOTP still counts on the
  unpaired principal key; an MFA ticket completes on its pair key; without `source_limit` or
  without an address the counter calls are today's.
- **One at a time (P3):** a second attempt from one source waits, and is refused after
  `slot_wait`; slots do not grow past `max_sources` plus the number in flight.

## 7. Docs

- The authn integration page gets a "Limits per source" section: what it adds to the lockout, the
  wiring, the stores (in-process for one process, the counter store for a fleet), the codes, and
  what wiring it changes in the lockout: pair keys, the backstop, familiar sources, and a passkey as
  the owner's way in from a new network during an attack.
- The FastAPI page gets `trusted_proxies`: name the proxy networks, never every network, and
  configure either this or the server's own proxy-header handling. Without it, behind a proxy,
  every client shares the proxy's address and is throttled together.
- The KMS page replaces "forze does not count failed attempts — throttle the unlock route
  yourself" with the unlock wrapped in `attempt`, as in §1.
- The errors reference gets `source_limited`. The events reference gets `SOURCE_LIMITED`.
- The docs say what an address costs: a source is a pseudonymous digest in counters and events, the
  access log already records the raw address, and the source limit adds no log field.

## 8. Out of scope

- **Request-rate limits per source.** A token bucket keyed by the same source would serve the
  password-reset request and passkey options routes. Not built: it counts successes too, a proxy
  does it today, and nothing asked for it. Named as the follow-up if one is asked for.
- **Realtime, Socket.IO and MCP surfaces.** None of them runs a guessable credential check that
  forze owns: they verify tokens and API keys. Binding a peer address there is demand-gated.
- **The `Forwarded` header (RFC 7239).** P1 reads comma-separated address lists only. Demand-gated
  (row 24).
- **Coarser aggregates** (counting /48s or IPv4 /24s at a second, higher threshold). They would
  catch one client rotating through a large allocation. Not built: one prefix per family is enough
  for the need, and a second limit doubles the counter work. Demand-gated.
- **How the account lockout handles concurrent attempts.** It is being fixed separately and does
  not change here. The reservation in §5.4 belongs to the source limit only. Settled by the
  maintainer, 2026-12-03.

## 9. Risks

- **Shared addresses.** A carrier-grade NAT, an office or a VPN exit puts many people behind one
  IPv4 address. A stranger there spends their budget. The default threshold of 20 is four lockouts'
  worth for that reason, and the docs say so.
- **The proxy misconfiguration.** Without `trusted_proxies`, every client behind a proxy shares one
  source, and twenty failures by anyone throttle everyone for the rest of the window. The
  private-peer warning (§5.1) is the only guard. Accepted, and documented first on the FastAPI page.
- **The in-process store's ceiling.** A client rotating through more than `max_sources` sources in
  one window resets each one's count when it is evicted. A /48 holds 65,536 /64s, which is the
  default cap. Accepted for the in-process store, which is for one process and a modest population;
  the counter store has no eviction, and the docs point internet-facing fleets there. Eviction can
  also drop a count while one of that source's checks is in flight, so its next check reserves
  from zero. That needs `max_sources` other sources to arrive between one check's reservation and
  its give-back, and is the same ceiling.
- **A counter backend without expiry keeps every bucket.** On a backend that refuses a ttl, the
  counter store retries without one, as the lockout does, so each source's bucket for each window
  stays. Storage then grows with every source ever seen, as the lockout's login buckets already do
  on such a backend. The docs point the counter store at a backend with expiry (row 29).
- **Counter outage fails closed.** With the counter store, a counter backend that is down refuses
  every check, as the lockout already does on the same backend. The in-process store has no such
  dependency.
- **Wiring the limit changes the lockout.** Setting `source_limit` moves first-factor lockout counts
  onto pair keys and the backstop. Counts already on bare keys stop applying to calls with an
  address, and anything reading lockout counters directly sees new keys. The docs and the changelog
  say so.
- **The owner on a new network during an attack.** An unfamiliar source meets the backstop, so the
  owner can be refused there while guessers on other sources keep it full. Accepted: a familiar
  source and a passkey both still work.
- **A lost give-back costs a unit.** A process killed between the reservation and the give-back
  leaves one counted failure until the window ends. That fails closed by one, and is accepted.
- **Grouping by /64 under-groups.** One subscriber with a /56 has 256 budgets (§5.3). The prefix is
  configurable.

## 10. Unresolved questions

- **Whether the pair keys belong in P1** (row 21). Settled by the maintainer, 2026-12-03: they do.
- **The default threshold, window and prefixes** (rows 4, 17). Settled by the maintainer,
  2026-12-03: threshold 20, window 15 minutes, IPv4 /32, IPv6 /64.
- **The account lockout's concurrency handling** (row 28). Settled by the maintainer, 2026-12-03:
  out of this RFC, fixed separately.
- **Pair-key details** (row 22): the backstop threshold, `familiar_for`, the backstop surviving a
  success, and the ticket's single key. Open for implementation, with the defaults §5.7 proposes.
- **Tenant-aware counter routes** (row 25): refuse one at startup, or document it. Settled in P1.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **With no client address, every check behaves exactly as today**: the attempt admits and counts nothing, and the lockout keys as before. Background jobs, durable steps, MCP, the CLI and tests have no address, and a degraded edge falls back to today's protection, never below it. Refusing sourceless checks instead would break every non-HTTP surface. |
| 2 | `LOCKED` | **A check reserves its failure before it runs** (an atomic `incr`) and gives it back on success, on a refusal (its own or the lockout's), on a non-credential error and on cancellation; it is never counted after the fact. This is what makes "at most N failed checks a window" true under concurrency and across a fleet. Going back to check-then-count gives up that guarantee. |
| 3 | `LOCKED` | **A client never chooses its own source.** Forwarded headers count only behind proxies the app lists, walked from the right; a list trusting every peer is refused (`source_trust_all_refused`). Loosening this lets anyone pick a fresh source per request. |
| 4 | `ASSUMED` | IPv4 groups by `ipv4_prefix` (default 32) and IPv6 by `ipv6_prefix` (default 64). An IPv4-mapped IPv6 address is unmapped first, since every mapped address shares `::/64`; zone ids are dropped. Defaults accepted by the maintainer on 2026-12-03. |
| 5 | `ASSUMED` | The address travels as a context variable on `InvocationContext` (`bind_client_address`, `get_client_address`), not a field of `InvocationMetadata`, whose fields go into every log line; an address is personal data. It is not copied into any envelope. |
| 6 | `ASSUMED` | `InvocationMetadataMiddleware` binds the address for every HTTP request, from `trusted_proxies` and `forwarded_header` (default `X-Forwarded-For`). The derivation is an exported pure function. With no trusted proxies and a loopback or private peer, a warning is logged once per process. |
| 7 | `ASSUMED` | A malformed forwarded entry where an address is needed gives no address and a warning once per process, never the proxy's address. A trusted proxy wrote that entry, so it is a misconfiguration; counting on the proxy would throttle everyone together. |
| 8 | `ASSUMED` | `SourceLimitPort` and `SourceLimitDepKey` live in `forze.application.contracts.authn`, with one implementation in `forze.application.integrations.authn.source_limit`. The protocol exists because the dep key must be typed in contracts, which cannot import integrations, not because two implementations are expected. |
| 9 | `ASSUMED` | The port is `attempt(address)`, an async context manager yielding a handle with `fail()`, plus `forget(address)`. It replaces the issue's `wait` / `fail` / `forget`, because the give-back must happen on every way out and a context manager puts it in one place. It takes the address, and the limit applies its own prefixes. |
| 10 | `ASSUMED` | A successful check never resets a source; returning a reservation is not a reset. `forget` exists for an operator, and forze's checks never call it. A reset on success would let anyone with one account clear their source between guesses. |
| 11 | `ASSUMED` | Fixed windows, as the lockout uses, with `retry_at` at the window's end, a boundary shared by every source. No `lock_for` in P1. |
| 12 | `ASSUMED` | A refused source raises `throttled` (429), code `source_limited`, a uniform message, and `retry_at` so the edge sends `Retry-After`. It is a different code from `login_locked`; neither discloses whether an account exists. |
| 13 | `ASSUMED` | Order: the source attempt first, then the lockout gate, then verification. A source over its limit reads no account counter. A `login_locked` refusal inside the attempt gives the reservation back. |
| 14 | `ASSUMED` | Only `AUTHENTICATION`-kind failures call `fail()`, the rule the lockout already uses (`orchestrator.py:246`); an infrastructure error gives the reservation back. **Amended by row 30.** |
| 15 | `ASSUMED` | Two stores under one limiter: the counter store when `source_limit_counter_route` is set, and otherwise an in-process store, a private bounded counter over `BoundedLruMap` (plain LRU, `max_sources` default 65,536, expiry on `utcnow`). The private counter is never registered as a counter backend. |
| 16 | `ASSUMED` | A counter error on entry propagates and refuses the check, as the lockout does; an error or cancellation during the give-back is logged and never raised. |
| 17 | `ASSUMED` | Defaults: `threshold=20`, `window=15 min`. Twenty is four lockouts' worth, to leave room for shared addresses. Accepted by the maintainer on 2026-12-03. |
| 18 | `ASSUMED` | The limiter and every piece of per-process state belong to the `AuthnDepsModule` instance, shared by all routes and the app's dep key. Built ports read the address per check through a callable, never at construction, because ports are cached for the process. |
| 19 | `ASSUMED` | Counter keys and events carry `sha256("lockout-source:" + network)`, a pseudonym and not a secret. A refusal emits `SOURCE_LIMITED` with 16 hex characters of it, on every refused attempt. No other event changes in P1. |
| 20 | `ASSUMED` | A check on the `http` surface with no client address logs a warning once per process, so a middleware order that binds nothing does not turn the limit off silently. |
| 21 | `ASSUMED` | Phasing: P1 covers the password and passkey logins, as source-limited checks and with pair-keyed lockout (row 23), and an app's own checks; P2 the MFA, TOTP, reauthentication and password-change checks; P3 `one_at_a_time`. API keys, access tokens and reset tokens are never consulted. The pair keys in P1 were settled by the maintainer on 2026-12-03. |
| 22 | `OPEN` | Pair-key details, each with a default so P1 can be built: the backstop is `LockoutConfig(threshold=20)` over a 15-minute window; `familiar_for` is 30 days, restarted by each completed login from the pair; a completed login resets the pair key and marks it familiar but leaves the backstop to run out with its window; an MFA ticket carries the pair key in its existing first-factor field and no backstop key, and a password after a passkey pairs and backstops the account's login keys (RFC 0086 row 78). Implementation may change a default against RFC 0086 rows 68, 75 and 78, and logs why. |
| 23 | `ASSUMED` | In P1, when `lockout` and `source_limit` are both set and the call has an address, first-factor lockout keys (password and passkey) count per (key, source); the login alone counts on a backstop key of its own; a familiar pair skips the backstop check while still counting toward it. Second-factor and principal keys stay unpaired. Without `source_limit`, or without an address, the keys are today's. |
| 24 | `OPEN` | Parsing the `Forwarded` header (RFC 7239) next to address lists. P1 parses comma-separated lists only; added when an app's proxy sends nothing else. |
| 25 | `OPEN` | A tenant-aware counter route for the source limit: refuse it at startup (`source_limit_route_tenant_aware`), or document that it splits budgets per tenant. Settled in P1 by whether the counter config is readable at wiring. |
| 26 | `ASSUMED` | P3's `one_at_a_time` is a per-process slot (`asyncio.Lock` in a `BoundedLruMap` that never evicts a held lock), waiting up to `slot_wait` (2 s) before refusing `source_limited`. No distributed lock: the counter already makes the failure bound exact, and the slot protects CPU and memory, which are per process. |
| 27 | `ASSUMED` | The mock module gains `source_limit` and `source_limit_counter_route` with the same refusals. Tests bind an address with `ctx.inv_ctx.bind_client_address(...)`, and the DST oracle is "no source exceeds `threshold` verifier calls in a window". |
| 28 | `ASSUMED` | How the account lockout handles concurrent attempts is out of this RFC and fixed separately; the reservation of row 2 applies to the source limit only. Settled by the maintainer on 2026-12-03. |
| 29 | `ASSUMED` | On a counter backend without expiry, the counter store keeps working as the lockout does: a retry without a ttl, one warning per route, and every bucket kept. Refusing that backend would make the limit stricter about storage than the lockout on the same route. The docs say to use a backend with expiry. |
| 30 | `ASSUMED` | **A check calls `fail()` exactly where its lockout counts a failure**: an `authentication`-kind error, and for a knowledge factor any error but an outage (`infrastructure`, `timeout`), since an app's verifier may let a wrong secret escape as an exception; anything else gives the reservation back. Amends row 14. Accepted by the maintainer on 2026-12-05. (D-586) |

## 12. Phasing

- **P1:** §5.1–§5.7 for the password and passkey logins. That covers edge derivation and
  `trusted_proxies`, the context accessor, the port with both stores, the module and mock wiring,
  `SourceLimitDepKey` for apps, `SOURCE_LIMITED`, the pair-keyed lockout with its backstop and
  familiar sources, the concurrency witness, and the docs, including the KMS unlock. This is enough
  for an app behind a proxy to cap each source across forze's logins and its own unlock, and to
  keep a stranger from locking the owner out.
- **P2:** the MFA, TOTP, reauthentication and password-change checks consult the same limiter.
- **P3 (demand-gated):** `one_at_a_time` (§5.8).
