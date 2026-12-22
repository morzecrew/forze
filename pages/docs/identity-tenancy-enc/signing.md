---
title: Digital signatures
icon: lucide/signature
summary: Signing artifacts with ML-DSA or Ed25519 keys, and verifying a signature set against a keyset and its policy
---

An archive, an export or a checkpoint often outlives the process that wrote it, and travels to
places that process does not control. A digital signature lets anyone holding the public key
check later that the bytes came from your key and were not edited since, without being able to
sign anything themselves. Forze signs with ML-DSA (FIPS 204) and Ed25519, and checks a set of
signatures against a policy that can require both.

## The model

Three things meet when an artifact is signed and checked:

- **A signer** holds one private key, pinned to one key version, and signs bytes.
- **A keyset** is what a verifier trusts: the public keys, each with a status and an optional
  validity window, and a **policy** saying which signatures a set must carry. It belongs to a
  named **trust domain**, such as `archive`.
- **A domain** names what the bytes are, such as `app.archive/v1`. Every signature covers the
  domain as well as the payload, so a signature made for one kind of artifact never verifies
  as another.

The signer side calls `sign_payload`; the verifier side calls `SignatureVerifier.verify`. Both
read the same keyset.

The first consumer is the portability plane's [signed archives](../running-in-prod/portability.md#signed-archives): format `"3"` manifests signed over their exact bytes in a detached `manifest.sig`.

## Sign and verify

A local signer keeps its key in a passphrase-sealed file, apart from the master-key file:

```python
from forze.application.contracts.crypto.signing import (
    Keyset,
    KeysetEntry,
    SignaturePolicy,
    SignatureRequirement,
)
from forze.application.integrations.crypto.signing import SignatureVerifier, sign_payload
from forze.base.primitives import run_cpu
from forze_kms.local import LocalSigner, PrivateKeyFile

key_file = PrivateKeyFile("/var/lib/app/signing.key")
key_file.create(passphrase, suite="fzsig1/ml-dsa-65", version="archive-2026-12")  # once

async def sign_and_check(data: bytes) -> None:
    signer = await run_cpu(
        LocalSigner.unlocked, key_file, passphrase, version="archive-2026-12"
    )
    keyset = Keyset(
        trust_domain="archive",
        policy=SignaturePolicy(
            requirements=(
                SignatureRequirement(family="ml-dsa", suites=frozenset({"fzsig1/ml-dsa-65"})),
            )
        ),
        entries=(
            KeysetEntry(key=signer.verification_key, status="active", custody="software"),
        ),
    )

    signatures = await sign_payload(
        [signer], keyset=keyset, domain="app.archive/v1", payload=data
    )
    await SignatureVerifier(keyset=keyset).verify(
        domain="app.archive/v1", payload=data, signatures=signatures
    )
```

A verifier elsewhere builds the same keyset from the published public key, with
`VerificationKey(key=..., suite=..., public_key=raw)` or `VerificationKey.from_spki(...)`, and
never needs the key file. Store each `Signature` beside the artifact: it carries the suite, the
key's provider, id and version, and the signature bytes.

## Suites

| Suite | Family | Public key | Signature |
|-------|--------|-----------:|----------:|
| `fzsig1/ml-dsa-65` | `ml-dsa` | 1,952 B | 3,309 B |
| `fzsig1/ml-dsa-87` | `ml-dsa` | 2,592 B | 4,627 B |
| `fzsig1/ed25519` | `ed25519` | 32 B | 64 B |

ML-DSA-65 suits most artifacts and ML-DSA-87 is the higher parameter set. Ed25519 is classical: it pairs
with an ML-DSA requirement or serves where only classical verifiers exist, and it never meets an
`ml-dsa` requirement. Every signature uses the empty context. Lengths are exact, and checked
before any key or signature reaches the backend.

## The signed message

What a signer signs is never the raw payload:

```text
"FZSG" | 0x01 | u8 len(domain) | domain | payload
```

The domain is 1 to 255 ASCII characters; anything else is refused with
`configuration`/`core.crypto.signature_domain_invalid`. Version the domain (`app.archive/v1`) and
change it when the payload's meaning changes. `signed_message(domain, payload)` in
`forze.base.crypto.signatures` builds these bytes.

## The policy

A policy is a list of requirements, one per **family**, and a set passes only when each
requirement is met by exactly one signature, from distinct keys:

- **Two families means one signature from each, never either.** A policy requiring `ml-dsa` and
  `ed25519` refuses a set holding only one of them, so stripping a signature never passes.
- **Nothing extra.** A set with more signatures than requirements, a signature from a key the
  keyset does not list, or two signatures of one family is refused.
- **One requirement may allow several suites** of its family, such as ML-DSA-65 and 87 during a
  migration between them.
- `distinct_custody=True` also requires the keys' `custody` labels to differ, for example a
  local key and a hardware one.

A policy that names a family twice, a requirement with no suite, or a suite of another family
or purpose is refused when it is built.

## Keysets, statuses and claims

A keyset is configuration you deploy, and it is the only source of trust. A signature's provider,
key id and version only select an entry; its suite must equal that entry's suite. Each entry is:

| Status | Signs (`sign_payload`) | Verifies |
|--------|------------------------|----------|
| `active` | inside its window | from `not_before` on |
| `verify_only` | never | from `not_before` on |
| `revoked` | never | never |

`not_before` and `not_after` bound issuance. An entry past `not_after` still verifies, as `verify_only`
does, so old signatures keep checking after a key stops issuing. Every time check reads the process clock
(`forze.base.primitives.utcnow`), never a time from the artifact.

A keyset has an `epoch`, 0 for a static keyset. An artifact may claim a trust domain and an epoch
(`claimed_trust_domain=`, `claimed_epoch=`). A claim can only be refused: another trust domain,
or an epoch above the keyset's. A claimed lower epoch selects no older key or policy; the current
keyset decides, so a key revoked in it stays refused whatever epoch the artifact names. Replacing
the keyset is a deployment change, never something an artifact can carry.

## Signing many bytes

A signer reports `max_message_bytes`. When the framed message is longer and the signer also
implements `ExternalMuSigningPort`, `sign_payload` hashes the message to an ML-DSA external mu
(`mu_for`, or `MuHasher` over parts) and signs that. The result verifies like any other ML-DSA
signature. `ExternalMu` has no public constructor, so no caller-chosen digest reaches a signer
through this path. The local signer has no limit.

`sign_payload` returns the whole set or raises: it refuses a signer whose key the keyset does not
list as `active` at this time, checks each returned signature names the signer's own key, and
verifies each one before returning it. Each of these refusals is
`configuration`/`core.crypto.signer_refused`; an error a signer raises, such as
`core.crypto.locked`, reaches the caller unchanged.

## Refusals and bounds

Every verification failure raises the same `authentication`/`core.crypto.signature_invalid`, with
the summary "Signature verification failed" and no details: an unknown key, a suite mismatch, a
wrong length, a revoked entry, an unmet policy and a bad signature are one answer at a boundary.
The reason is logged at `info` on `forze.crypto.signing`.

Structure and policy are checked before any native call. Native signing and verification run
through [`run_cpu`](../recipes/offload-cpu-work.md), at most `max_concurrent` at once (default 4)
per verifier and per signer, so a flood of forged signatures holds at most that many workers and
the rest wait under the caller's deadline. One verification of a 1 KiB payload takes about
0.15 ms for ML-DSA-65, 0.24 ms for ML-DSA-87 and 0.08 ms for Ed25519 at the median; one ML-DSA
signature takes 0.6 to 0.7 ms, with a tail to about 2.7 ms, since ML-DSA signing retries
internally (measured in process on an Intel i7-11700KF desktop).

## The local key file

`PrivateKeyFile` uses the format of the [master-key file](../integrations/kms.md#keys-sealed-under-a-passphrase),
version 2: the same Argon2id floor, AES-256-GCM with the header as associated data, size cap,
atomic writes and refusal of unsafe files. It stores 32-byte seeds only, each under a `version`
label you choose, and a `purpose` byte in the header:

- `create`, `add_key`, `remove_key` and `change_passphrase` work as on the master-key file.
  Unlocking is as slow, on purpose: run it through `run_cpu` and rate-limit it.
- A file of another purpose is refused with
  `configuration`/`core.crypto.key_file_purpose_mismatch`, and a version 1 reader refuses a
  version 2 file. The purpose is authenticated, so editing it fails the open.
- A key's id is the hex SHA-256 of its suite and public key, and its provider is `local`.
- `LocalSigner.lock()` is synchronous and drops the key, so
  `kms.on_lock(signer.lock)` locks it with the master keys. A locked signer raises
  `unavailable`/`core.crypto.locked`; a sign already running finishes, and none started after the
  lock sees the key. Unlocking again builds a new signer.
- `crypto_evidence()` returns one record with `custody=software`, the custody a crypto policy's
  minimum is checked against.

The seed is overwritten on lock, but the expanded key inside the native object is not reachable
from Python, so nothing promises the memory is cleared.

## What this is not

- **An implementation of FIPS 204, not a certified module.** The primitives come from
  `cryptography` on OpenSSL, and forze implements no primitive itself. See
  [post-quantum primitives](encryption.md#post-quantum-primitives).
- **Revocation is final.** A revoked key's signatures are void, old ones included, and
  re-signing does not rehabilitate them.
- **No SLH-DSA yet.** Hash-based signatures are slow to make, a fraction of a second each, so
  they suit rare artifacts such as archives, checkpoints and keyset records, never a row or a
  token.
- **No cloud signers, signed keyset records or JWS.** Access and refresh tokens keep their own
  signers; see [authn](../integrations/authn.md).

Keys at rest and in envelopes are covered by [encryption](encryption.md) and the
[KMS integrations](../integrations/kms.md).
