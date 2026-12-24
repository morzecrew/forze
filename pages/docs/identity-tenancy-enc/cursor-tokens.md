---
title: Cursor tokens
icon: lucide/ticket-check
summary: Signing or sealing keyset pagination cursors — tamper-evidence, confidentiality, and binding a cursor to the query that minted it
---

A [cursor page](../data-events/reading-data.md#pagination-the-method-suffix) hands
the client a token that encodes where the next page starts. That token is
**client-held query state**: by default it is readable base64-JSON — the sort
keys, directions, and the boundary row's sort values — and the client sends it
back verbatim. Nothing stops a client from *editing* it: forging boundary values
to probe rows its filter never matched, or replaying a cursor minted under one
query against another. For a public API that is an integrity gap, and when sort
keys carry values the row projection doesn't return, a confidentiality gap too.

Cursor-token protection closes both, the same way the rest of this section
works: declared once, applied by the runtime everywhere, **off by default** —
and when it is off, tokens are byte-for-byte what they always were.

## Two modes

| Mode | Token on the wire | Gives you | Reach for it when |
|------|-------------------|-----------|-------------------|
| **Signed** — `CursorTokenSigner` | `2.<payload>.<hmac>` | tamper-evidence (HMAC-SHA256, constant-time verify) | you need integrity only; the payload staying readable is fine |
| **Encrypted** — `CursorTokenCipher` | `~2.<nonce‖ciphertext>` | confidentiality **and** integrity (AEAD) | boundary sort values must stay hidden, or you don't want cursor internals introspected |

A signed token starts with the version marker `2.` and ends with an HMAC over
the marker and the encoded payload, so the version cannot be changed without
failing verification; the payload itself stays readable base64-JSON. An
encrypted token is prefixed `~2.` and hides the whole payload behind
AES-256-GCM, under a fresh random 96-bit nonce per token (swap the `aead` for
ChaCha20-Poly1305 on hosts without AES-NI). The AEAD tag already authenticates,
so a cipher **supersedes** a signer — configure both and the cipher wins; there
is no signed-and-encrypted stack.

Both take a `secret` of at least 32 bytes. Each derives its own 32-byte key from
that secret once, when it is built, with HKDF-SHA256 under a fixed salt and a
label naming the use: `mac|hmac-sha256` for the signer, `aead|<algorithm>` for
the cipher. Give both the same secret and their keys are still unrelated;
switch the cipher's `aead` and its key changes too. Both are static-secret,
deliberately not KMS-backed: a cursor is short-lived query state, not data at
rest, so it doesn't earn a key-management round-trip. The flip side: rotating
the secret invalidates every in-flight cursor (see
[the cutover](#enabling-is-a-hard-cutover)).

## Turning it on

Set the signer (or cipher) on the `ExecutionRuntime`; it binds per scope, so
every keyset mint and verify inside that runtime uses it — across the document,
search, and hub-search paths at once, with no per-backend wiring:

```python
from forze.application.contracts.querying import CursorTokenSigner
from forze.application.execution import ExecutionRuntime

runtime = ExecutionRuntime(
    deps=deps.freeze(),
    lifecycle=lifecycle.freeze(),
    cursor_token_signer=CursorTokenSigner(secret=load_secret("cursor-hmac")),
)
```

For confidentiality, pass `cursor_token_cipher=CursorTokenCipher(secret=...)`
instead. The binding is context-scoped: two runtimes in one process each mint
and verify with their own key rather than clobbering a shared global. Outside a
runtime — a script, a custom host — `configure_cursor_signer` /
`configure_cursor_cipher` set it for the current context at startup (like
`configure_logging`), and `bind_cursor_signer` / `bind_cursor_cipher` are the
scoped, auto-restoring variants.

The scope also holds the signer and cipher set on its runtime for the whole
process while it is open, so they apply to requests: an ASGI server runs the
lifespan holding the scope in a task of its own and starts every request from
somewhere else. Code that binds no signer of its own uses the one the open
scopes hold. A key bound *around* a scope stays in that scope's task; it is
never held.

Open scopes agree when their keys are equal: two runtimes built with the same
secret share one protection. When open scopes hold different keys, or one
holds a key and another none, code that binds none cannot tell which runtime
it serves: minting and verifying there fail with `cursor_protection_ambiguous`
rather than pick one. That is a `configuration` error, a server
misconfiguration answered with a 500, not a client error. Give the runtimes
the same key, or bind one around that code with `bind_cursor_signer` /
`bind_cursor_cipher`. A custom host holding its own scope does the same with
`hold_cursor_signer` / `hold_cursor_cipher`.

`configure_cursor_signer(None)` / `configure_cursor_cipher(None)` clear the
current context's own key, so the one the open scopes hold applies again.
`bind_cursor_signer(None)` / `bind_cursor_cipher(None)` turn protection off
for the block, whatever the scopes hold — for tests, or for cursors you
deliberately leave public.

The everywhere-at-once semantics is the point: because every mint and verify
falls back to the one bound signer, there is no way to end up minting signed
tokens on one path and accepting unsigned ones on another from a missed call
site.

## What the token is bound to

Under a signer or cipher, each token also embeds an authenticated digest of the
query context it was minted against:

- the **spec** name (the search or query spec, when the path has one),
- the **tenant** bound at mint time,
- a deterministic **fingerprint of the filter** (canonicalized, so the same
  filter fingerprints identically across pages and processes).

Verification recomputes the digest from the *current* request and rejects a
mismatch — so a validly-signed cursor cannot be replayed against a different
spec, another tenant, or a changed filter. The **sort** is not part of the
digest because it is already checked structurally: a cursor whose keys,
directions, or null placement don't match the active sort is rejected on every
path, signed or not.

Without a signer or cipher the binding is not embedded at all — unauthenticated,
a client could recompute it, so it would be integrity theater. That is also what
keeps the unprotected token byte-identical to what it was before the feature
existed.

## Enabling is a hard cutover

Verification under a signer rejects **any unsigned token**, and under a cipher
**any unencrypted one**. There is no accept-both grace mode: a grace window
would let a forged unsigned cursor through for exactly as long as it lasted,
which is the attack the feature exists to stop.

So when you enable protection (or rotate the cipher secret), cursors minted
before the flip fail their next use with the framework's `validation` error —
`core.validation`, HTTP 422 — and the client restarts pagination from page one.
That is the whole blast radius: cursors are ephemeral by nature, nothing stored
is affected, and every token minted after the flip carries protection.

### Version 2 tokens and the version 1 overlap

Decode reads the marker and uses exactly one key: `2.` verifies under the
signer's key, `~2.` opens under the cipher's. Every signed or sealed token
forze mints is version 2; an unprotected token carries no marker and is
unchanged. A version 1 token, `<payload>.<hmac>` or `~<body>` minted by an
earlier release, is read under the old key only while the signer's or cipher's
`accept_v1` is on, for one overlap release:

| Release | Version 1 tokens |
|---------|------------------|
| the one that introduces version 2 | accepted: `accept_v1` defaults to `True` |
| the next minor (this release) | refused by default; pass `accept_v1=True` for the last overlap release |
| the release after | refused: the version 1 branch is gone |

Since this release a version 1 token is refused unless the signer or cipher is
constructed with `accept_v1=True`. That is a **breaking change** for anyone
still holding a version 1 cursor minted before the upgrade: pagination restarts
from page one.

The overlap covers tokens, not the methods underneath. `sign`, `verify`, `seal`
and `open` see no marker, so they use the version 2 key only: a version 1
signature passed to `verify`, or a version 1 body passed to `open`, fails even
while `accept_v1` is on. Only code calling them directly sees this.

During a rolling deploy, an instance still on the earlier release cannot read a
version 2 token. A client whose requests reach both old and new instances can
get a 422 each time it restarts pagination, until the last old instance stops.
That is the same window as enabling protection or rotating the secret.

!!! note "Tampered means invalid, nothing more"

    Every rejection — bad HMAC, failed AEAD open, binding mismatch, a forged
    value of the wrong type — surfaces as the same uniform *invalid cursor
    token* validation error. The response never distinguishes *why* the token
    failed, so a probing client learns nothing about the crypto layer or the
    query it tried to replay against.

Signed cursors keep integrity problems out of your result sets; what the rows
themselves expose is governed by [encryption](encryption.md) — and how a cursor
walk behaves under writes is part of
[reading data](../data-events/reading-data.md).
