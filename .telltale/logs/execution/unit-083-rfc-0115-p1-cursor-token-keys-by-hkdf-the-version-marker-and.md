# Unit 83 · RFC 0115 P1 — cursor token keys by HKDF, the version marker and the v1 overlap (#1140)

Branch `feature/rfc0115-p1`, from `main` at `bb6667c75`. This is §12's P1, one PR:

- the v2 derivation, `_derive_v2_key` (`cursor_token.py`): HKDF-SHA256 under row 1's salt and
  labels, once per signer and cipher, at construction;
- the markers: `~2.` sealed and `2.` signed, the signed HMAC covering `2.` with the payload;
- `accept_v1` on `CursorTokenSigner` and `CursorTokenCipher`, default `True`;
- `decode_keyset_v1` choosing exactly one key from the marker;
- `seal`, `open`, `sign` and `verify` on the v2 keys at once (row 9);
- `crypto_evidence()` on both classes (D-1200, D-1201);
- every §6 test, §7's docs, and the CHANGELOG with the overlap schedule.

Nothing from P2 or P3 is built: `accept_v1` stays on by default, and the v1 branch stays.

Decode runs on every paginated request. Measured against `main` (`bb6667c75`) on Python 3.14.8:
one `encode_keyset_v1` and one `decode_keyset_v1` of a two-key token (`datetime`, `UUID`) with a
`CursorBinding`, median of 15 per-round medians over 2,000 calls each, after 3 warm-up rounds;
`main`, branch, `main`, branch, one process each:

| Protection | Op | `main` run 1 | branch run 1 | `main` run 2 | branch run 2 |
|---|---|---|---|---|---|
| none | encode | 3.68 µs | 3.68 µs | 3.62 µs | 3.64 µs |
| none | decode | 3.06 µs | 3.02 µs | 3.00 µs | 3.01 µs |
| signed | encode | 8.21 µs | 8.29 µs | 8.14 µs | 8.17 µs |
| signed | decode | 7.71 µs | 7.81 µs | 7.75 µs | 7.70 µs |
| sealed | encode | 9.80 µs | 9.61 µs | 9.65 µs | 9.76 µs |
| sealed | decode | 8.54 µs | 8.49 µs | 8.45 µs | 8.47 µs |

The spread between runs of one tree is as large as the difference between trees; p95 and p99
moved the same way. The derivation moved to construction: a `CursorTokenSigner` builds in
3.11 µs (0.31 µs on `main`) and a `CursorTokenCipher` in 3.82 µs (0.84 µs), best of 7 × 2,000.

Thirteen deliberate breaks were each applied and reverted, and the cursor-token tests run against
each: the HMAC not covering the marker; the MAC label, the AEAD label without its algorithm, the
salt and the v2 associated data each drifting; the cipher and the signer each ignoring
`accept_v1`; `open` falling back to the v1 key; `verify` falling back to the raw secret; a v1
signed token read without its `eyJ` start; a sealed v2 token minted without its marker; the
evidence reporting `accept_v1` wrong; the non-ASCII guard removed (D-1202). The first pass caught
eleven. Two needed a test: the v2 associated data was pinned by nothing, and the `eyJ` rule had no
token that reached it. Each now fails its test (`test_a_pinned_v2_token_keeps_opening`, the last
case of `test_another_version_marker_is_refused`).

**Drift count: 0.** There are four entries, D-1200 to D-1203: three `spec-gap` and one
`discovery`. No `LOCKED` row is departed from.

## D-1200 — The signer and cipher report evidence, but nothing collects it yet

- **Touches:** §5 "Evidence": "The cipher and signer report their version, algorithm and
  `accept_v1` to RFC 0099's inventory"; §12, "RFC 0099's inventory picks up the version once both
  exist"; RFC 0100 row 56; RFC 0099 row 29.
- **Built:**
  - `CursorTokenSigner.crypto_evidence()` and `CursorTokenCipher.crypto_evidence()` return one
    `configured` record each, read from configuration alone, as row 56 has components report
    (D-1201 for the shape).
  - Nothing collects them. The freeze polls deps modules and registered providers
    (`registry.py::_crypto_evidence`). The signer and cipher are never in the deps store: they are
    `ExecutionRuntime.cursor_token_signer` and `cursor_token_cipher`, held per scope
    (`hold_cursor_signer`, `hold_cursor_cipher`), or set on a context with
    `configure_cursor_signer` and `configure_cursor_cipher`.
  - `forze crypto inventory --deps` freezes a `DepsRegistry` before any runtime exists
    (`forze_cli/crypto.py::inventory_command`), so neither the registry nor the ledger it holds can
    see them (D-1159).
  - No new channel is built.
- **Evidence:** `test_cursor_token.py::test_each_reports_its_version_algorithm_and_overlap`;
  `registry.py::_crypto_evidence`; `runtime.py::ExecutionRuntime.cursor_token_signer`.
- **Belongs:** a channel from the runtime to the inventory, such as RFC 0099 P3's live export, or a
  deps key for cursor protection. Either is a design change outside this RFC.
- **Class:** `spec-gap`: the composition path the inventory reads was known, and the cursor
  protection was never on it.
- **Proposed row:** "The cursor signer and cipher report through their own `crypto_evidence()`, one
  record each with no secret material. They are installed on `ExecutionRuntime` or a context, not
  in the deps registry, so neither the freeze nor `forze crypto inventory` collects the records
  until a channel from the runtime to the inventory exists. Amends §5 'Evidence' and §12's last
  sentence."

## D-1201 — What each record says

- **Touches:** §5 "Evidence", which names the facts (version, algorithm, `accept_v1`) but not the
  record; RFC 0100 row 57; RFC 0099 row 2.
- **Built:** `_token_evidence` (`cursor_token.py`) builds one `CryptoEvidence`:
  - `component`: `cursor_token_signer` or `cursor_token_cipher`, the runtime field each is set on;
  - `purpose`: `mac` for the signer, `aead_storage` for the cipher, the purpose the encryption
    matrix already gives the cursor cipher;
  - `implementation`: the class name;
  - `parameters`: `version` 2, `algorithm` (`hmac-sha256`, or the AEAD's algorithm lowercased:
    `aes-256-gcm`, `chacha20-poly1305`), and `accept_v1` as `on` or `off`, a string fact like
    the identity plane's `kid: set`;
  - no suite, since none is catalogued for a cursor token; no properties; no limitation.

  The test pins the whole parameter map, so no key or secret can ride along.
- **Evidence:** `test_cursor_token.py::test_each_reports_its_version_algorithm_and_overlap`.
- **Class:** `spec-gap`.
- **Proposed row:** "A cursor signer reports one `mac` record, `cursor_token_signer`, and a cipher one
  `aead_storage` record, `cursor_token_cipher`, each `configured`, with no suite and the parameters
  `version`, `algorithm` and `accept_v1` (`on` or `off`). Amends §5 'Evidence'."

## D-1202 — A non-ASCII token under a signer was a 500

- **Touches:** row 8: every refusal is the uniform `core.validation` "Invalid cursor token"; §6's
  parsing leg: "Decode only ever raises `core.validation`, never another exception."
- **Found:** on `main`, `decode_keyset_v1("eyJ.é", signer=…)` raises `TypeError` ("comparing
  strings with non-ASCII characters is not supported") from `hmac.compare_digest`, so a client
  sending a non-ASCII character in a signed-mode cursor got a 500. Reproduced on `main` before any
  change; §6's Hypothesis leg found it again on the branch.
- **Built:** `decode_keyset_v1` refuses a token that is not ASCII before reading its marker, as an
  invalid cursor token. Every token forze mints is ASCII. A CHANGELOG `Fixed` line records it.
- **Evidence:** `test_cursor_token.py::test_a_non_ascii_token_is_refused_not_a_500` and
  `::test_decode_raises_only_validation_for_any_string`, both red with the guard removed.
- **Class:** `discovery`: the fuzz leg is what reached it.
- **Proposed row:** none. Row 8 already says every refusal is the uniform validation error; this
  makes it hold.

## D-1203 — `accept_v1` is a checked `bool` and part of equality; census and docs beyond §7

- **Touches:** row 4 (the switch), §7 (the docs list), the census (RFC 0099 row 1).
- **Built:**
  - `accept_v1` is an attrs field with `instance_of(bool)`, so `accept_v1="off"`, which is truthy,
    raises `TypeError` instead of reading v1 tokens.
  - It is part of a signer's or cipher's equality. Open runtime scopes that hold protections
    differing only in `accept_v1` are unequal, so a context binding none fails with
    `cursor_protection_ambiguous`, as for different keys: they would accept different tokens.
  - The cipher holds its v1 key whatever `accept_v1` says; decode reads it only while the switch
    is on, which is where row 9 puts the overlap.
  - Two pages §7 does not list stated the old construction, and now state the new one: the
    encryption matrix's cursor-cipher row, and the token shapes in the query-syntax reference.
  - The census (`tests/unit/crypto_census.toml`) gains `_derive_v2_key` (`kdf`, no finding) and
    `CursorTokenSigner._verify_v1` (`mac`, owner RFC 0115). The `CursorTokenCipher` row keeps
    `hash-as-kdf` for the v1 key until P3 removes it.
- **Evidence:** `test_cursor_token.py::test_accept_v1_takes_only_a_bool`;
  `test_crypto_census_guard.py`, green.
- **Class:** `spec-gap`.
- **Proposed row:** "`accept_v1` is a `bool`, refused otherwise, and part of a signer's or cipher's
  equality, so runtime scopes differing in it are ambiguous. The v1 key keeps its `hash-as-kdf`
  census finding until P3. Amends row 4 and §7."

## Close-out: `LOCKED` rows

- **RFC 0115 row 1, honored.** `_CURSOR_V2_SALT = b"forze.cursor.v2"`, `_CURSOR_V2_INFO =
  b"forze.cursor.v2|"`, and the labels `mac|hmac-sha256` and `aead|` + `Aead.algorithm`, as §5's
  sketch writes it: `AES-256-GCM` and `ChaCha20-Poly1305`, the case the AEAD reports. The pinned
  vectors were computed with an RFC 5869 HKDF written on the standard library, apart from the
  module: `test_cursor_token.py::test_the_v2_keys_are_separate_and_pinned`, and the whole v2
  format in `::test_a_pinned_v2_token_keeps_opening`.
- **RFC 0099 row 1, honored.** The census rows stay test-side (D-1203).
- **RFC 0099 row 2, honored.** A record carries no secret, key or token; the test pins its whole
  parameter map (D-1201).
- **RFC 0100 row 3, honored.** No suite is added to the catalogue; the records name none.

**Rows followed as written:**

- row 2: decode reads the marker and uses one key; a v1 signed token must begin `eyJ`;
- row 3: the signed HMAC covers `2.` and the payload (`::test_the_signed_hmac_covers_the_marker`);
- row 4: `accept_v1` defaults to `True` on both classes;
- rows 5, 6 and 7: no `write_version`, no TTL, no `previous_secret`;
- row 8: no new error code;
- row 9: `seal`, `open`, `sign` and `verify` use the v2 keys only
  (`::test_open_and_verify_refuse_v1_even_while_accept_v1_is_on`), a CHANGELOG **Breaking** entry.

The keyset payload stays `{"v": 1, …}`, and `encode_keyset_v1` and `decode_keyset_v1` keep their
names, as §5 says.

## Close-out: drift total

**Drift count: 0.** Four entries, D-1200 to D-1203: three `spec-gap` and one `discovery`.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 83 on 2026-12-08. They are RFC 0115 rows 10
to 12, for D-1200, D-1201 and D-1203; row 12 amends row 4. D-1202 proposed no row.

---
