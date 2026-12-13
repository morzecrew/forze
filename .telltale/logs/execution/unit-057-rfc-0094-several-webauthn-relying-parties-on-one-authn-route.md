# Unit 57 · RFC 0094 — several WebAuthn relying parties on one authn route (#1064)

Branch `feat/webauthn-relying-parties`, PR #1064. The RFC in full, in one PR: §5, the tests in §6
and the docs in §7. Row 8 was `OPEN` and is settled here. No `LOCKED` row was departed from. Row
22's claim that Firestore reads a missing `rp_id` as `None` has no test: Firestore has no passkey
battery to extend.

**Drift count: 0.** Seven entries, D-473 to D-479: two `discovery`, five `spec-gap`.

## D-473 — `/reauthenticate/options` takes an optional body holding `origin`

- **Touches:** row 8 (`OPEN`), rows 6 and 7.
- **Built:** the operation's input is a new `AuthnReauthenticateBeginRequestDTO(origin: str | None
  = None)`, exported from `forze_kits.aggregates.authn`. The route accepts no body, an empty one,
  `{}` or `null`, as before, and fills `origin` from the `Origin` header when the body leaves it
  unset. A body value wins, as on the other three start routes. The handler takes
  `AuthnReauthenticateBeginRequestDTO | None`, so a direct `run_operation(..., None)` keeps
  working.
- **Evidence:** `tests/unit/test_forze_fastapi/test_routes_authn_passkeys.py::test_the_ceremony_starts_take_the_origin_header_when_the_body_has_none`
  (no body and `{}`) and `::test_an_origin_in_the_body_wins_over_the_header`. The existing no-body
  recheck test still passes. A handler that stops passing `origin` fails the body-wins test.
- **Class:** `spec-gap`: the row left the shape open and asked only that today's no-body call keep
  working.
- **Proposed row:** `ASSUMED` — **`reauthenticate_begin` takes an optional body
  `AuthnReauthenticateBeginRequestDTO(origin)`**; no body, `{}` or `null` is still accepted, and
  the `Origin` header fills it as on the other start routes. Supersedes row 8. Awaiting the
  maintainer.

## D-474 — The passkey listing learns the primary's id from the wiring

- **Touches:** row 19.
- **Built:** `WebAuthnCredentialLifecycleAdapter` holds no `WebAuthnConfig`, so it cannot read a
  `NULL` `rp_id` as the primary's id on its own. It and `ConfigurableWebAuthnCredentialLifecycle`
  gain an optional `primary_rp_id: str | None = None`, which `AuthnDepsModule` wires from the
  passkey config's `rp_id`. `WebAuthnCredentialInfo.rp_id` and `AuthnWebAuthnCredentialDTO.rp_id`
  are `str | None`: `None` only for a hand-built lifecycle adapter without `primary_rp_id`, over a
  row that predates the column. A required field would have broken every hand-built adapter.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_webauthn_mock_store.py::test_each_passkey_keeps_its_relying_party_and_a_row_without_one_is_the_primarys`,
  and the same scenario on Postgres and Mongo (`run_relying_party_scenario` in
  `tests/support/webauthn_conformance.py`). Listing `row.rp_id` as stored fails it.
- **Class:** `discovery`: the RFC assumed the listing could see the primary's id, and the adapter
  that lists has no config.
- **Proposed row:** `ASSUMED` — **The deps module passes the primary's id to the passkey listing
  as `primary_rp_id`**, which reads `NULL` as it; `rp_id` is `str | None` on the info and DTO, and
  `None` only from a hand-built adapter without it. Amends row 19. Awaiting the maintainer.

## D-475 — The relying-party checks open each verification, and close the credential lookup

- **Touches:** rows 1, 12 and 20.
- **Built:** `finish_registration` and `verify_webauthn` first resolve the ceremony's relying party
  from the ceremony row, where an absent `rp_id` reads as the primary. A relying party no longer
  configured is refused at step `relying_party`, before the client data is read. Step 4 checks the
  origin against that relying party's origins only, and step 5 its RP id hash. The stored
  passkey's relying party is compared right after the lookup by credential id; a mismatch is
  refused at step `relying_party`, and a `NULL` stored `rp_id` reads as the primary. Every refusal
  stays the uniform `invalid_credentials`.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_webauthn_relying_parties.py::TestCeremonies`:
  a passkey of another relying party, nested ids, another relying party's hash, a registration
  answered from another relying party, a ceremony begun before the upgrade, and a removed
  relying party. Checking step 4 against every relying party's origins fails the nested-ids test;
  dropping the stored passkey's comparison fails the cross-relying-party test and the store
  scenario.
- **Class:** `spec-gap`: the RFC fixes what is checked, not the order or the step names.
- **Proposed row:** none.

## D-476 — The origin reaches the adapter verbatim, which alone reads `null` and empty as absent

- **Touches:** rows 5 and 6.
- **Built:** the route copies the `Origin` header as it arrives, or `None` without one, into the
  DTO. `WebAuthnConfig.relying_party(origin)` is the one place that reads `None`, `""` and
  `"null"` as absent (`webauthn_origin_required`) and an unlisted origin as
  `webauthn_origin_unknown`. With no extra relying parties it returns the primary without reading
  the origin. Every start resolves its relying party before it writes a ceremony, so a refused
  start leaves no row.
- **Evidence:** `test_webauthn_relying_parties.py::TestSelection` (all three starts, no ceremony
  written), `test_webauthn_config.py::test_with_extra_relying_parties_no_origin_or_an_unknown_one_is_refused`
  and `test_routes_authn_passkeys.py::test_a_null_or_missing_origin_counts_as_none`. A selection
  that ignores the origin fails them.
- **Class:** `spec-gap`: the RFC names the absent values, not which layer reads them.
- **Proposed row:** none.

## D-477 — An extra relying party checks itself, and shows the primary's name without its own

- **Touches:** rows 3 and 18.
- **Built:** `WebAuthnRelyingParty` (attrs, frozen) runs the primary's RP id and origin checks
  against its own id in its own `__attrs_post_init__`, and refuses an empty `rp_name`.
  `WebAuthnConfig` also refuses a value in `extra_relying_parties` that is not a
  `WebAuthnRelyingParty`, an id named twice (the primary's included), and an origin under two
  relying parties. Every refusal is `configuration` with code `webauthn_config_invalid`, the code
  the primary's checks already use. An extra relying party's `rp_name` stays `None` on the object,
  and the options show the configuration's `rp_name` in its place.
- **Evidence:** `test_webauthn_config.py` (duplicate id, duplicate origin, a value of another type,
  each relying party's own checks, nested ids with disjoint origins) and
  `test_webauthn_relying_parties.py::TestCeremonies::test_an_extra_relying_partys_own_name_is_shown`.
  Allowing a duplicate id, allowing a duplicate origin and skipping an extra's own checks each
  fail a test.
- **Class:** `spec-gap`: the rows list the refusals, not where they run or their code.
- **Proposed row:** none.

## D-478 — The software authenticator refuses a foreign RP id as a `SecurityError`

- **Touches:** row 21.
- **Built:** `SoftwareAuthenticator.create` and `get` refuse options whose RP id is neither the host
  of the origin nor a parent of it, raising `ValueError("SecurityError: ...")`, as its existing
  refusal of an excluded credential raises `ValueError("InvalidStateError ...")`. No Public Suffix
  List.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_software_authenticator.py`: its own host
  and a parent pass; `other.example.com`, `ample.com`, `example.co` and `localhost` are refused on
  both create and get. Turning the rule off fails it.
- **Class:** `spec-gap`: the RFC does not name the exception.
- **Proposed row:** none.

## D-479 — A registration start reads the principal's passkeys once

- **Touches:** rows 13 and 14.
- **Built:** `begin_registration` reads every passkey of the principal once, and derives from that
  read both the active count at the relying party and the handle (its first passkey there, revoked
  or not). It used to query twice.
- **Evidence:** `test_webauthn_relying_parties.py::TestPerRelyingParty::test_the_handle_is_the_first_passkeys_at_that_relying_party`
  and `::test_the_most_passkeys_are_counted_at_each_relying_party`. A handle not kept per relying
  party, and a count over every relying party, each fail one.
- **Class:** `discovery`: filtering per relying party made the second query redundant.
- **Proposed row:** none.

---
