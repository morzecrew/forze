---
title: Errors
icon: lucide/triangle-alert
summary: The exception kinds, their egress policy, and how to raise them
---

The narrative is in [Errors & failures](../writing-operation/errors.md); this is the
exhaustive surface — every `ExceptionKind`, how to raise it, and the egress
policy each carries.

## Raising

Every failure is a `CoreException`, raised through the `exc` factory — the kind is
the method:

```python
from forze.base.exceptions import exc

raise exc.domain("A shipped order is final.")
raise exc.conflict("Email already registered.", code="email_taken")
```

`exc.<kind>(summary, *, code=None, details=None, resource_type=None)` — `code`
defaults to `core.<kind>`. A `CoreException` carries `kind`, `summary`, `code`, and
optional `details` and `resource_type` (see [Non-disclosing denials](#non-disclosing-denials)).

## The kinds

Each kind has an **egress policy** with two flags: `expose_details` (are details
safe to return to a caller?) and `retryable` (is the failure transient?). Only
the retryable kinds may appear in a [resilience](../running-in-prod/resilience.md) retry
policy.

| Kind | Meaning | Exposes details | Retryable | HTTP status | Default code |
|------|---------|:---:|:---:|:---:|--------------|
| `validation` | malformed input | ✅ | — | 422 | `core.validation` |
| `domain` | a business rule was violated | ✅ | — | 400 | `core.domain` |
| `precondition` | a required state wasn't met (e.g. stale revision, a bad query field) | ✅ | — | 400 | `core.precondition` |
| `conflict` | the change collides with current state | ✅ | — | 409 | `core.conflict` |
| `concurrency` | transient contention | ✅ | ✅ | 409 | `core.concurrency` |
| `not_found` | the target doesn't exist | ✅ | — | 404 | `core.not_found` |
| `authentication` | who is calling | — | — | 401 | `core.authentication` |
| `authorization` | what they may do | — | — | 403 | `core.authorization` |
| `configuration` | the app is wired wrong | — | — | 500 | `core.configuration` |
| `infrastructure` | a backing system failed | — | ✅ | 500 | `core.infrastructure` |
| `throttled` | a rate limit rejected the call | — | ✅ | 429 | `core.throttled` |
| `timeout` | the invocation's [time budget](../running-in-prod/deadlines.md) ran out | — | — | 504 | `core.timeout` |
| `unavailable` | it works, but is switched off right now (a feature flag, a maintenance window, an instance draining for shutdown) | — | ✅ | 503 | `core.unavailable` |
| `internal` | an unexpected bug | — | — | 500 | `core.internal` |

`unavailable`'s summary and code reach clients unmasked, as a 4xx kind's do, so keep the
summary generic. Being retryable, it is redelivered like `throttled`: a
[queue consumer](../recipes/transactional-outbox.md#consuming-on-the-other-side) or a
[commit-stream consumer](../integrations/kafka.md#poison-and-rebalance) retries it with no
cap of its own on some paths, so pair a long-lived switch-off with pausing the consumer.

## Outcomes

Handlers return a result or raise. Where code needs the *outcome* rather than a
raise — a `finally_` stage hook — it receives an `Outcome`: `Success(value)` or
`Failure(exc)`, from `forze.application.contracts.execution`.

## At the edge

Core owns the canonical kind→status mapping (the column above, via
`http_status_for_kind`), but applies it at no transport itself. The
[FastAPI](../integrations/fastapi.md) exception handlers turn a `CoreException`
into a response — the status from the kind, the `code` on an error-code header,
and details exposed only when `expose_details` is set; kinds with no status of
their own (`configuration`, `infrastructure`, `internal`) map to `500`. Every
transport masks a `>= 500` error's summary and logs it as a server error, except
`unavailable`: its 503 reports a state an operator chose, not a fault, so its
summary reaches the client and nothing is logged as an error. An app can give one code
a status of its own, and render errors as RFC 9457 problem documents, with an
[`ErrorRendering`](../integrations/fastapi.md#problem-documents-and-statuses-per-code);
neither changes what is masked.

## Non-disclosing denials

A 403 for a row you may not see and a 404 for a row that does not exist tell a caller which
ids exist. A `DenialPosture` closes that: for the resource types it names, a denial and a
not-found render as one response — `404`, code `core.not_found`, detail `"Not found"`, no
context — on every transport, because the collapse happens in the shared envelope.

```python
from forze.base.exceptions import DenialPosture

runtime = build_runtime(
    ...,
    denial_posture=DenialPosture(mode="non_disclosing", resource_types={"notes", "invoices"}),
)
```

The runtime sets the posture for the whole process while its scope is entered, and every runtime
in one process must use the same one: a scope asking for a different posture than one already
held is refused. What is covered:

- a denial from the authz before-hook when the hook has a `resource_factory` — it carries the
  resource's `resource_type`;
- a not-found from a document port — it carries the spec name, so name your authz resource
  types after your document specs;
- anything you raise with `resource_type=` yourself. A handler's own
  `exc.not_found("Note 7 not found")` without it renders as written, and that difference is
  itself the leak.

A denial about no particular resource — the hook without a `resource_factory`, a policy scope
that denies a whole list — stays a 403: it says nothing about any row. The server-side
exception keeps its real kind and code, so logs and metrics still tell a denial from a miss.

For the row itself, read it with `owned_by` (see the [document port](contracts/document.md#fetch-one)):
a foreign row is then not found by the read, not by a check after it.

!!! warning "What this does and does not close"
    It closes the **response-shape** oracle. It does not close timing — refusing a row that
    exists can still take a different time than missing one that does not — and it does not
    stop enumeration by volume, which is throttling's job. It is **off** by default, and turning
    it on changes what clients see: any client that tells 403 from 404 will break. Adopt it per
    resource type, and list the types rather than the endpoints, so every route over a type is
    covered at once.

To check it holds across a workload, add `denial_bodies_identical("notes.read", ...)` from
`forze_dst.invariants` to a [simulation](../dst/invariants.md): it fails when one operation refuses
with more than one rendered response.

## Authn cookie codes

`AuthnCookieCarrier.apply` raises these before it sets either cookie, naming the cookie and
never its value ([cookie mode](fastapi-routes.md#cookie-mode)):

| Code | Kind | Raised for |
|------|------|------------|
| `authn_cookie_too_large` | `configuration` | a cookie whose name and value pass 4,096 bytes, which a browser would drop |
| `authn_cookie_suite_refused` | `configuration` | an access token whose header names an ML-DSA algorithm, or a three-part value whose header cannot be read |

## Crypto codes

`core.crypto.*` names cryptographic operations and crypto policy. A refusal saying that a
network leg may not carry data is not in this family, even when a crypto requirement caused
it. The codes from suite lookups, crypto policies, evidence checks and the post-quantum
primitives:

| Code | Kind | Raised by |
|------|------|-----------|
| `core.crypto.unknown_suite` | `validation` | `suite()`, `suite_by_code()`, `v1_suite()`, `CryptoPolicy.require` and the envelope parsers, for a suite id, v2 wire code or v1 label outside the catalogue or belonging to another encoding |
| `core.crypto.aead_uncatalogued` | `configuration` | building a `Keyring` or an `EnvelopeCipher`, or calling a `CryptoDepsModule`, over an AEAD whose name no catalogued suite carries; the message names the class and says to wire `AesGcmAead` or `ChaCha20Poly1305Aead` ([Reading more than one AEAD](../identity-tenancy-enc/encryption.md#reading-more-than-one-aead)) |
| `core.crypto.policy_denied` | `validation`; `configuration` at wiring | `CryptoPolicy.require`, when the policy does not let the operation use the suite; an unsigned portability export, trust-less import or format-2 import under a policy requiring signed archives, and an archive encryption suite the policy forbids; `ensure_evidence()` in enforce mode, when the component's current evidence fails a requirement; the keyring or the deterministic cipher, sealing or opening under a suite the security floor withdrew from that operation; a reader refusing a suite outside its policy read set before any key check or KMS call; as `configuration`, wiring a keyring or `EnvelopeCipher` whose issue suite the policy's read set leaves out, freezing deps whose policy's `suites` do not permit a suite a component uses, such as an access-token signer's |
| `core.crypto.envelope_noncanonical` | `validation` | a v2 envelope with leftover header bytes, a `wrap` other than 0/1, a nonce of the wrong length, an over-bound field or whole-value payload, a bad frame flag, a final frame plaintext length over `chunk_size`, or a frame index at or past the suite's `max_frames`; the v2 writer also raises it when a wrapped data key exceeds the suite's `wrapped_dek` bound or a whole value exceeds `max_payload` |
| `core.crypto.reader_generation_low` | `configuration` | wiring an issue suite whose `reader_generation` is above the configured `min_reader_generation`, or configuring a minimum reader generation above this build's generation (2) |
| `core.crypto.reader_generation_below_floor` | `configuration` | the `crypto.reader_floor` startup below the stored `migration:deployment` reader floor: this build's `CRYPTO_READER_GENERATION` or the configured `min_reader_generation` is lower ([Reader rollout](../running-in-prod/crypto-migration.md#reader-rollout-and-the-minimum-generation)) |
| `core.crypto.reader_floor_write_failed` | `infrastructure` | the rev-checked write of the `migration:deployment` reader floor failed at startup, including when the re-read after it fails, so the process refuses to issue |
| `core.crypto.reader_floor_invalid` | `validation` | a stored `migration:deployment` epoch or configured reader generation that is not an integer of at least 1; a persisted bool, float, numeric string, null, object or array is refused, never coerced |
| `core.crypto.reader_floor_pending` | `configuration` | an issue through the keyring or deterministic cipher before the `crypto.reader_floor` startup step recorded `migration:deployment`; order issue-capable startup hooks with `after=("crypto.reader_floor",)` |
| `core.crypto.key_purpose_mismatch` | `validation` | `CryptoPolicy.require(..., key=...)`, when the key's purpose, or its algorithm where known, does not match the suite |
| `core.crypto.evidence_unknown` | `unavailable` | `ensure_evidence()` in enforce mode, when the component's current evidence is absent, expired or `unknown` under a requirement |
| `core.crypto.policy_declaration` | `configuration` | building a `CryptoRequirement`, `CryptoPolicy` or `CryptoEvidence` that is malformed (an uncatalogued suite, repeated requirement ids, a legacy allowance without a date and an owner, a suite both permitted and legacy, a naive `legacy_allowed_until`, `observed_at` or `expires_at`, an unknown mode or limitation), calling `assess()` with a naive `now`, freezing deps that register something other than a `CryptoPolicy` under `CryptoPolicyDepKey`, a `CryptoDepsModule(security_floor=...)` that is not an `int` of at least `0`, or a `max_grant` or `floor_refresh` that is not positive, or a `floor_refresh` without `floor_record` |
| `core.crypto.policy_below_floor` | `configuration` | building a `CryptoDepsModule` whose `required_crypto` epoch is below its `security_floor`, a missing policy counting as epoch `0`; with `floor_record=True`, a startup whose policy is below the persisted floor and no live grant admits it, and then every seal and open by the keyring or the deterministic cipher in a process left below the floor by a raise or an expired grant; no `Exempt` lifts it ([Security floor](../running-in-prod/security-floor.md)) |
| `core.crypto.shared_secret_reused` | `configuration` | building the runtime, when a secret is shared across purposes and no enforcing policy under a production posture judges it for `shared_with: none`; the message names the components, never a value, and an `Exempt` does not lift it ([authn](../integrations/authn.md#crypto-evidence)) |
| `core.crypto.floor_record_missing` | `configuration` | a startup with a declared `security_floor` above `0` and no `security_epoch` record, or `forze crypto epoch raise` or `grant` with no record |
| `core.crypto.floor_record_exists` | `conflict` | `forze crypto epoch init` when the record exists |
| `core.crypto.floor_regression` | `precondition` | a raise to an epoch at or below the floor, or a named floor written at or below its record |
| `core.crypto.floor_ahead_of_policy` | `precondition` | a raise above the running policy's epoch |
| `core.crypto.floor_store_dependency` | `precondition` | a withdrawal of a suite the floor record's own store reads or writes it through: on SQLite, the keyring's sealing suite for `issue`, and for `read` the suites the record and the store's key are sealed under ([Security floor](../running-in-prod/security-floor.md#withdraw-a-suite)) |
| `core.crypto.floor_grant_refused` | `authorization` | a recovery grant from an unverified identity, with no audit sink bound, over `max_grant`, or whose audit entry failed |
| `core.crypto.floor_input_invalid` | `validation` | a malformed suite pair, reason, epoch or record name; a raise naming nothing; a grant naming both or neither of an epoch and pairs, or re-admitting a pair not withdrawn |
| `core.crypto.native_unsupported` | `configuration` | a key is built for a primitive the installed `cryptography` build did not pass the self-test for |
| `core.crypto.signature_invalid` | `authentication` | an ML-DSA signature does not verify, a signature, context or mu of the wrong length included; a signature set is refused (below); a signed portability archive's manifest signature or key is refused |
| `core.crypto.key_invalid` | `validation` | a public key or seed has the wrong length, the backend refuses it, the parameter set is unknown, or a key is wrapped under another parameter set |
| `core.crypto.pq_argument_invalid` | `validation` | a context over 255 bytes is passed for signing or to `mu_hasher()`, or a mu that is not 64 bytes is passed for signing |

A suite id, code or key can come from a header someone else wrote, and a `validation`
error's details reach the caller. So, as `validation` errors, `unknown_suite`, `policy_denied`
and `key_purpose_mismatch` carry a fixed summary and no details, and never repeat the suite id,
code or key they refused. The `configuration` `policy_denied` raised at wiring reaches an
operator instead, and names the suite when the catalogue holds it, never otherwise.

The [typed ML-DSA keys](../identity-tenancy-enc/encryption.md#post-quantum-primitives) and the
native self-test raise the last four. A length refusal names the expected size; no message carries
key or signature bytes. `core.crypto.key_invalid` is not the AEAD's `core.crypto.aead_key_invalid`.

The [digital signatures](../identity-tenancy-enc/signing.md) raise these, and reuse
`core.crypto.signature_invalid` for every verification failure, a key the keyset does not list,
a suite mismatch, a revoked entry and an unmet policy included, under one summary and no details:

| Code | Kind | Raised by |
|------|------|-----------|
| `core.crypto.signature_domain_invalid` | `configuration` | `signed_message()` and `sign_payload()` for a signing domain that is empty, over 255 characters or not ASCII |
| `core.crypto.signer_refused` | `configuration` | `sign_payload()` for no signers, a signer whose key the keyset does not list as `active` at this time, a message too long for a signer that signs no external mu, or a fresh signature that does not verify; `LocalSigner.sign_mu()` for an Ed25519 key |
| `core.crypto.key_file_purpose_mismatch` | `configuration` | `PrivateKeyFile.unlock()` and `LocalSigner.unlocked()` for a key file of another purpose |
| `core.crypto.private_key_exists` | `conflict` | `PrivateKeyFile.add_key()` for a version the file already holds |
| `core.crypto.private_key_unknown` | `not_found` | `PrivateKeyFile.remove_key()` and `LocalSigner.unlocked()` for a version the file does not hold |

A locked `LocalSigner` raises the existing `core.crypto.locked` (`unavailable`). Building a
`VerificationKey`, `SignatureRequirement`, `SignaturePolicy`, `KeysetEntry` or `Keyset` that is
malformed raises `core.crypto.policy_declaration`, and a public key of the wrong length
`core.crypto.key_invalid`.

## Portability archive codes

Signed portability archives ([Signed archives](../running-in-prod/portability.md#signed-archives))
raise these `precondition` codes and never carry file contents; `archive_rejected` also names the
failing check and path, plus `core.crypto.signature_invalid` for a signature set that does not
verify and `core.crypto.policy_denied` for a policy refusal:

| Code | Kind | Raised for |
|------|------|------------|
| `archive_signature_missing` | `precondition` | a format-3 manifest with no `manifest.sig` |
| `archive_unsigned_refused` | `precondition` | a format-2 archive imported with trust settings and `allow_legacy_unsigned` off |
| `archive_rejected` | `precondition` | a format-3 bounds, parse, path, duplicate, symlink, unlisted-file, size, digest, index, claim or encryption-record check failed |
