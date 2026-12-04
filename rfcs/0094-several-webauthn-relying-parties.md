# RFC 0094 — Several WebAuthn relying parties on one authn route

- **Status:** ✅ Complete — shipped (#1064).
- **Scope:** Lets one passkey configuration serve several relying parties (RPs), each with its
  own RP id and origins. An app answering at `http://localhost:<port>` and at a public
  `https://` name then has passkeys at both, and a passkey enrolled at one works only at that
  one. `WebAuthnConfig` keeps its fields as the **primary** RP and gains
  `extra_relying_parties`. A ceremony start picks the RP whose origins hold the page's origin,
  which the FastAPI routes take from the request's `Origin` header. The ceremony records that
  RP, and verification requires the browser's origin, the RP id hash and the credential's
  stored RP to agree with it. Each credential stores the RP id it was registered under, in a
  nullable field; an existing row reads as the primary RP, so no backfill is needed. User
  handles, `max_credentials`, `excludeCredentials`, `allowCredentials` and hinted-login decoys
  become per RP. The passkey checks of the multi-factor login and of reauthentication take the
  origin too. Contract changes: `WebAuthnCeremonyPort.begin_registration` and `begin_login`,
  `ReauthenticationPort.begin_reauthentication` and `MfaPort.challenge` gain an `origin`
  keyword, which breaks third-party implementers; `WebAuthnCredentialInfo` gains `rp_id`. Every
  Postgres deployment with passkeys adds one column before booting the release. A deployment
  with one RP otherwise behaves as today. Not covered: one passkey usable at several names
  (Related Origin Requests), per-RP verification policy, RPs resolved per tenant or at runtime,
  and a configuration per authn route (§8).
- **Related:**
  - [`services/webauthn.py`](../src/forze_identity/authn/services/webauthn.py) (`_check_origin`
    `:72-98`, `WebAuthnConfig` `:109-200`, `user_handle` `:238-242`, `hinted_credential_ids`
    `:245-274`);
  - [`adapters/webauthn.py`](../src/forze_identity/authn/adapters/webauthn.py) (the options
    `:306-327`, `:370-380`, `:441-453`; `_user_handle` `:331-345`; `enrolled` `:403-411`;
    `_check_client_data` `:481-519`; `_check_authenticator_data` `:521-537`; `_store`
    `:653-686`; `_credential` `:775-809`);
  - [`domain/models/webauthn.py`](../src/forze_identity/authn/domain/models/webauthn.py),
    [`adapters/webauthn_credentials.py`](../src/forze_identity/authn/adapters/webauthn_credentials.py),
    [`application/specs.py`](../src/forze_identity/authn/application/specs.py)
    (`webauthn_credential_spec` `:215-230`);
  - [`adapters/mfa.py`](../src/forze_identity/authn/adapters/mfa.py) (`begin` `:247`,
    `_usable` `:324-353`, `challenge` `:358-376`) and
    [`adapters/reauthentication.py`](../src/forze_identity/authn/adapters/reauthentication.py)
    (`begin_reauthentication` `:131-148`);
  - [`execution/deps/module.py`](../src/forze_identity/authn/execution/deps/module.py)
    (`webauthn_config` `:211`) and [`deps.py`](../src/forze_identity/authn/execution/deps/deps.py)
    (`ConfigurableWebAuthn` `:1316-1373`);
  - [`testing.py`](../src/forze_identity/authn/testing.py) (`SoftwareAuthenticator`);
  - contracts: [`ports/webauthn.py`](../src/forze/application/contracts/authn/ports/webauthn.py),
    [`ports/lifecycle.py`](../src/forze/application/contracts/authn/ports/lifecycle.py) (`:58`),
    [`ports/factors.py`](../src/forze/application/contracts/authn/ports/factors.py) (`:138`),
    [`value_objects/webauthn.py`](../src/forze/application/contracts/authn/value_objects/webauthn.py);
  - kit: [`handlers/webauthn.py`](../src/forze_kits/aggregates/authn/handlers/webauthn.py),
    [`handlers/factors.py`](../src/forze_kits/aggregates/authn/handlers/factors.py),
    [`dto.py`](../src/forze_kits/aggregates/authn/dto.py);
    routes: [`forze_fastapi/routes/authn.py`](../src/forze_fastapi/routes/authn.py);
  - [`pages/docs/integrations/authn.md`](../pages/docs/integrations/authn.md#passkeys) and
    [`recipes/provision-identity-postgres.md`](../pages/docs/recipes/provision-identity-postgres.md#passkeys);
  - [RFC 0086](0086-second-factors-step-up-multi-factor-login-totp-and-passkeys.md) (the
    passkey design this extends, §5.7–5.8),
    [RFC 0080](0080-shipped-schema-migrations-for-forze-owned-tables.md) (`forze schema diff`);
  - W3C WebAuthn Level 3 §5.1.3–5.1.4 (the RP id a page may use), §7.1–7.2 (verification),
    §5.11 (Related Origin Requests).
- **Discussion:** [#1042](https://github.com/morzecrew/forze/issues/1042).

---

## 1. Summary

```python
WebAuthnConfig(
    rp_id="manager.example.com",              # the primary RP: today's fields, unchanged
    rp_name="Manager",
    origins={"https://manager.example.com"},
    extra_relying_parties=(
        WebAuthnRelyingParty(rp_id="localhost", origins={"http://localhost:8400"}),
    ),
)
```

- **The page's origin picks the RP.** A ceremony start takes `origin` and picks the RP whose
  origins list it exactly. The FastAPI routes fill it from the request's `Origin` header. With
  no extra RPs, the origin is not consulted, as today (§5.2).
- **The ceremony's RP is the authority at verification.** The ceremony records its RP. Its
  answer must carry an origin from that RP's origins, never the union of all RPs' origins, an
  RP id hash of that RP's id, and a credential stored under that RP (§5.3).
- **Each credential stores its RP.** `rp_id` is a nullable field. An existing row reads as the
  primary RP, so today's passkeys keep working where they were registered, with no backfill.
  Postgres adds one column (§5.4).
- **Everything that lists or counts passkeys works per RP.** That covers user handles,
  `max_credentials`, `excludeCredentials` and `allowCredentials`, and hinted-login decoys, which
  two RPs never share (§5.5).
- **A ticket never enrols a second factor for a principal who holds one at another RP.** A
  passkey check in the multi-factor login or a reauthentication lists the passkeys at the
  origin's RP and answers `factor_unavailable` when there are none (§5.6).

## 2. Motivation

An app runs one process that answers at `http://localhost:<port>` always, and at an `https://`
name that the operator's front serves. Its users want passkeys at both names. A passkey
enrolled at one name only needs to work at that name.

forze cannot express this today. `WebAuthnConfig` takes one `rp_id`, and every origin must be
that id or a subdomain of it (`services/webauthn.py:93-94`). `localhost` is the only dotless id
it accepts (`:65-66`), so `localhost` and a public name cannot share a config. A browser would
refuse the combination anyway: a page may only use an RP id equal to its own host or a parent
of it (WebAuthn §5.1.3), and `localhost` is neither for a public name, nor the reverse. The app
must then pick one name for passkeys, or build passkeys at the other name outside forze. Doing
that loses the lockout, the events and the eligibility check that the orchestrator applies in
one place, which is the reason RFC 0086 §2 brought passkeys into forze.

The authenticator already scopes a credential to the RP id it was created under, so a passkey
from `localhost` can never sign for the public name. The server's job is to offer and check the
right RP for each request. Today it has one RP, read from config at every step.

## 3. Current state

### 3.1 One RP, for the whole module

- `WebAuthnConfig` has one `rp_id` (`services/webauthn.py:119`) and one `origins` set
  (`:126-128`). `__attrs_post_init__` checks every origin against that id (`:174-175`), and
  `_check_origin` refuses a host that is neither the id nor under it (`:93-94`).
- `AuthnDepsModule.webauthn_config` is one config (`module.py:211-213`), validated at `:399-410`.
  The module gives that one config to every route: to the verifier of each route enabling the
  method (`:659-661`) and to the ceremonies (`:743`). So the config is per module, not per
  route.
- Every route shares one credential document, `webauthn_credential_spec` (`deps.py:1363-1364`,
  `specs.py:215-230`). A config per route would not split the passkeys either.

### 3.2 Where a ceremony meets an origin

- **Options never see one.** `begin_registration` writes `rp: {id: config.rp_id, name}`
  (`adapters/webauthn.py:309`). `begin_login` and `begin_assertion` write
  `rpId: config.rp_id` (`:375`, `:446`). None of the port methods takes an origin
  (`ports/webauthn.py:18-55`, `ports/lifecycle.py:58`, `ports/factors.py:138-140`).
- **The kit passes none.** The handlers pass a label or a login hint
  (`handlers/webauthn.py:89`, `:135`), or only the identity (`:294`); the MFA challenge passes the
  ticket and the factor (`handlers/factors.py:210`). The request DTOs carry no origin
  (`dto.py:179-187`, `:434-450`).
- **The routes bind the body alone.** The passkey routes use `body_endpoint`
  (`routes/authn.py:526-536`, `_attach.py:673`), and `/reauthenticate/options` takes no body
  (`:522-523`). Only the cookie wrappers read the `Request`, and only for the CSRF gate
  (`:194-196`).
- **Verification is the first place an origin appears.** The client data's `origin` must equal
  one in `config.origins` exactly (`adapters/webauthn.py:509-519`), and the authenticator data's
  `rpIdHash` must equal `SHA-256(config.rp_id)` (`:524-527`).
- **A ceremony row records no RP.** It holds the challenge, the user handle, the label, the
  binding and the allowed ids (`:294-304`, `:354-368`, `:430-439`). Its `payload` is a free
  dict (`domain/models/factors.py:51`), so recording one needs no schema change.

### 3.3 Credentials

- A stored credential records no RP id (`domain/models/webauthn.py:22-53`).
- A credential is found by its id alone (`webauthn_credentials.py:52-57`). Step 7 checks that it
  is active, its principal, the allowed ids, the user handle and the backup-eligible flag
  (`adapters/webauthn.py:775-809`). It never checks an RP.
- `credential_id` has a unique index across the store, and `principal_id` has a plain one
  (`specs.py:225-229`).
- `principal_credentials` reads every row of a principal, page by page
  (`webauthn_credentials.py:60-73`). Every per-principal path already uses it.
- `max_credentials` counts the principal's active passkeys, at the start of a registration
  (`adapters/webauthn.py:280-284`) and before the insert (`:668-671`).
- `enrolled(principal_id)` asks whether the principal holds any active passkey (`:403-411`). The
  multi-factor login uses it to list usable factors (`mfa.py:334-339`).

### 3.4 User handles

`_user_handle` returns the handle of the principal's first passkey, revoked or not. For a
principal without one, it derives `user_handle(pepper, config.rp_id, principal_id)`
(`adapters/webauthn.py:331-345`). The docstring of `user_handle` promises that "two relying
parties cannot match their handles" (`services/webauthn.py:239-240`). Reusing the first
passkey's handle at a second RP would break that promise.

RFC 0086 §5.7 describes the handle as 32 random bytes. The shipped code derives it, and this
RFC builds on the code.

### 3.5 Hinted login

`hinted_credential_ids` keys each decoy, its length and the list's order by the pepper and the
login only (`services/webauthn.py:245-274`). Suppose two RPs answered one login with decoys
keyed that way. The principal holds a passkey at RP A and none at RP B. A's answer is the real
id plus decoys 0 to 8, and B's answer is decoys 0 to 9. The one id in A's answer that is missing
from B's is the real one.

### 3.6 Second factors and reauthentication

- The multi-factor ticket is issued inside the first factor's login, which carries no origin.
  `_usable` lists `webauthn` when `enrolled` is true (`mfa.py:324-339`). An enrolment ticket is
  issued only when no factor other than recovery codes is usable (`:268`, `:276`).
- `challenge` starts `begin_registration` on an enrolment ticket and `begin_assertion`
  otherwise (`mfa.py:358-376`). `begin_reauthentication` calls `begin_assertion`
  (`reauthentication.py:131-148`). `begin_assertion` lists all the principal's active passkeys
  and answers `factor_unavailable` when there are none (`adapters/webauthn.py:422-427`).

### 3.7 The software authenticator

`SoftwareAuthenticator` holds its credentials per RP id (`testing.py:89`). `create` takes the RP
id from the options (`:156-160`), and `get` signs only with a credential of the options' RP id
(`:243-256`). It hashes its `rp_id` knob, or else the options' id (`:308`), and reports one fixed
`origin` attribute in the client data (`:105-106`, `:284-286`). It does not refuse options whose
RP id is neither the origin's host nor a parent of it, as a browser does. So a server that picks
the wrong RP for an origin still passes a test.

### 3.8 Storage per backend

- Postgres refuses to boot when the model has a field the table lacks
  (`forze_postgres/kernel/catalog/validation/validate_schema.py:177`). The recipe publishes the
  table (`provision-identity-postgres.md:216-241`), and
  `tests/integration/test_forze_authn/test_pg_identity_docs_ddl.py` runs that DDL from the
  page. `forze schema diff` prints the statements a live database lacks
  (`forze_cli/schema.py:400`).
- On Mongo, Firestore and the mock, an absent field reads as the model default.
- Firestore refuses a `$null` filter (`forze_firestore/kernel/query/render.py:170-177`).
  Passkeys have no Firestore leg today: the shared battery runs on the mock, Postgres and Mongo
  (`tests/support/webauthn_conformance.py:1`).

## 4. Goals / Non-goals

**Goals**

- One route serves several RPs, and each passkey is offered and accepted only at the RP it was
  registered under.
- Existing passkeys keep working at their RP without a backfill.
- Verification keeps every check it has, applied to the ceremony's RP.
- A deployment with one RP behaves exactly as today, apart from the Postgres column.

**Non-goals**

- **One passkey usable at several names.** That is Related Origin Requests, a different trust
  model, and the opposite of what #1042 asks (§5.10, §8).
- **Verification policy per RP.** User verification, algorithms, timeouts and hints stay one
  policy per configuration. A passkey's `amr` then means the same at every name (§5.1).
- **RPs resolved per tenant or at runtime.** The RPs are static configuration (§8).

## 5. Design

### 5.1 Configuration

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnRelyingParty:
    rp_id: str                       # checked as WebAuthnConfig.rp_id is today
    origins: frozenset[str]          # each rp_id or under it, as today; at least one
    rp_name: str | None = None       # None: the primary's rp_name

class WebAuthnConfig:                # gains
    extra_relying_parties: tuple[WebAuthnRelyingParty, ...] = ()

    @property
    def relying_parties(self) -> tuple[WebAuthnRelyingParty, ...]: ...   # the primary first
    def relying_party(self, origin: str | None) -> WebAuthnRelyingParty: ...   # §5.2
    def by_id(self, rp_id: str) -> WebAuthnRelyingParty | None: ...
```

`rp_id`, `rp_name` and `origins` stay where they are and describe the **primary** RP. Existing
configs do not change, and existing rows have a home (§5.4). Every other setting is shared by
all RPs: `user_verification`, `resident_key`, `algorithms`, `timeout`, `challenge_ttl`,
`max_credentials` (counted per RP, §5.5), `login_hints` and `decoy_id_lengths`.

Construction refuses, with `webauthn_config_invalid`:

- an RP id that appears twice, the primary's included;
- an origin listed under two RPs, since the start could not tell which RP it means;
- an extra RP with no origins, or whose id or origins fail today's checks against its own id
  (`_check_rp_id`, `_check_origin`).

Nested RP ids, such as `example.com` beside `app.example.com`, are allowed when their origins
are disjoint. The start picks by origin, so each origin still names one RP. `AuthnDepsModule`
does not change: it still takes one `webauthn_config`.

### 5.2 Picking the relying party

```python
def relying_party(self, origin: str | None) -> WebAuthnRelyingParty:
    if not self.extra_relying_parties:
        return self.primary                      # one RP: the origin is not consulted, as today

    if origin in (None, "", "null"):
        raise exc.validation("...", code="webauthn_origin_required")

    rp = self._by_origin.get(origin)             # exact string equality, as at verification

    if rp is None:
        raise exc.validation("...", code="webauthn_origin_unknown")

    return rp
```

- **The selector is the page's origin**, matched exactly against the same allowlists that
  verification reads. The browser knows the origin natively. An RP id would make the client
  know which parent domain the server chose.
- **Both refusals come before any ceremony row is written**, so a junk origin costs no write. On
  the anonymous login options they disclose only whether an origin is configured, and the
  configured origins are the app's own public names.
- **`"null"` counts as absent.** A browser sends `Origin: null` from an opaque origin, such as a
  sandboxed frame.
- **The selector is not an authentication input.** Say a forged origin picks RP B while the page
  is at A. A browser refuses options whose RP id its page cannot use (WebAuthn §5.1.4), and if
  an answer arrives anyway, verification refuses it (§5.3). Picking the RP by the selector can
  make a ceremony fail. It cannot make one pass.

### 5.3 The ceremony and verification

Every ceremony row records `"rp_id": rp.rp_id` in its payload. The options use that RP's
`rp_id` and `rp_name` (`rp` for creation, `rpId` for requests). A row without the key, begun
before the upgrade and at most 15 minutes old, reads as the primary.

Verification resolves the RP from the row, never from the request, and adds the RP to steps 4,
5 and 7 of RFC 0086 §5.7:

```python
rp = self.config.by_id(row.payload.get("rp_id") or self.config.rp_id)
# None: the RP was removed from the config since the ceremony began → refused ("relying_party")

origin in rp.origins                                  # step 4: this RP's origins, never the union
compare_digest(auth.rp_id_hash, sha256(rp.rp_id))     # step 5
(stored.rp_id or self.config.rp_id) == rp.rp_id       # step 7, new: logged as "relying_party"
```

Every mismatch is the uniform `invalid_credentials`, or `webauthn_registration_failed` for a
registration, and the log names the step.

**Why step 4 reads one RP's origins.** Take RPs `example.com` (origin `https://example.com`)
and `app.example.com` (origin `https://app.example.com`). Script on the `app.example.com` page
may ask the browser for RP id `example.com`, which the page is allowed to use. The browser then
signs with an `example.com` credential and reports origin `https://app.example.com`. If the
script began the ceremony for `example.com`, a check against the union of origins would accept
that answer, and a page at one name would answer for another name's passkeys. A check against
the ceremony's RP refuses it. The browser's client-data origin decides what the browser bound,
the ceremony's RP decides what the server offered, and both must agree.

For RPs that do not nest, such as `localhost` and a public name, the browser already refuses the
cross use, since neither page may use the other's RP id. The per-RP check is what holds for
nested ids, and it costs nothing for the others. A client that is not a browser writes its own
client data, so against one only the signature, made with the credential's key, means anything.

### 5.4 Credentials, storage and migration

```python
class WebAuthnCredentialImmutableFields(CoreModel):   # gains
    rp_id: str | None = Field(frozen=True, default=None)
    """The relying party the passkey was registered under; ``None`` for a passkey registered
    before relying parties were recorded, which belongs to the primary."""
```

- **A new row always stores its RP id explicitly**, the primary's included. Only rows written
  before this change are `NULL`, so changing the primary later affects those rows alone.
- **Filtering by RP happens in Python** over the principal's rows, which every per-principal
  path reads in full already (§3.3). The lookup by credential id stays a single-row read, and
  step 7 compares the RP. No index is added, and no query filters on `NULL`, which Firestore
  refuses and which would otherwise need an `$or` with the primary.
- **Credential ids stay unique across the store**, not per RP. The lockout key and the lookup by
  `rawId` both assume one row per id. Authenticators mint random ids of at least 16 bytes, so a
  collision across RPs is not a real case.
- **Postgres.** Add the column before the release boots; the boot is refused otherwise (§3.8):

  ```sql
  ALTER TABLE app.authn_webauthn_credentials ADD COLUMN rp_id text;
  ```

  `forze schema diff` prints the same statement. The recipe's `CREATE TABLE` gains the column in
  the same PR, and its integration test picks the column up from the page.
- **Mongo, Firestore and the mock** read a document without the field as `None`, so they need
  no migration.
- **Changing which RP is primary** would move the `NULL` rows with it. Their passkeys would
  stop being offered where they were registered and would be refused at the new primary. The
  docs therefore give a backfill to run first:

  ```sql
  UPDATE app.authn_webauthn_credentials SET rp_id = 'localhost' WHERE rp_id IS NULL;
  ```

  ```javascript
  db.authn_webauthn_credentials.updateMany({ rp_id: null }, { $set: { rp_id: "localhost" } })
  ```

### 5.5 Per-RP behaviour

- **User handles** are per principal and RP. The handle is the one on the principal's first
  passkey at that RP, revoked or not, with `NULL` rows counting for the primary. Without one,
  it is `user_handle(pepper, rp.rp_id, principal_id)`. For the primary this is exactly today's
  rule, and the promise in the `user_handle` docstring holds across RPs.
- **`max_credentials`** counts the principal's active passkeys at one RP, at both places it is
  read today. Its docstring reads "at one relying party". With one RP nothing changes.
- **`excludeCredentials`** at registration and **`allowCredentials`** in a hinted login, a
  second factor or a reauthentication list only the RP's passkeys. An authenticator ignores ids
  of another RP anyway. Listing them would only lengthen the options.
- **Hinted login** lists the principal's active passkeys at the selected RP, padded with decoys
  to `max_credentials`.
  - **The primary's decoys keep today's derivation byte for byte.** A hinted answer that changed
    at the upgrade would show which ids stayed, which are the real ones.
  - **An extra RP adds its id to every decoy key:** `decoy-length:{rp_id}:{slot}`,
    `decoy:{rp_id}:{slot}` and `decoy-order:{rp_id}`.
  - **Two RPs never share a decoy.** Real ids are disjoint across RPs as well. So comparing the
    answers of two RPs singles out nothing beyond the residuals the docs already name: lengths
    outside `decoy_id_lengths`, and username against email.

### 5.6 Second factors and reauthentication

- **The ticket stays blind to the RP.** The first factor's request carries no origin, so
  `enrolled` keeps meaning "holds an active passkey at any RP". It decides both whether the
  ticket lists `webauthn` and whether the ticket enrols.
- **A ticket never enrols a passkey for a principal who holds one at another RP.** The ticket's
  holder has passed only the first factor. An enrolment there would let a password alone plant a
  second factor at every new name. Today's rule already enrols only a principal with nothing
  usable, and this keeps it.
- **The check runs at the origin's RP.** `MfaPort.challenge(ticket, "webauthn", origin=...)`
  and `ReauthenticationPort.begin_reauthentication(identity, origin=...)` call `begin_assertion`
  with the origin's RP. It lists the principal's passkeys there and answers
  `factor_unavailable` when there are none. The client then offers the ticket's other factors,
  or a password or TOTP re-check.
- **An enrolment ticket registers at the challenge's RP.** Such a ticket exists only for a
  principal with no passkey anywhere, so registering at whatever name the user is on is correct.
- **`verify` and `reauthenticate` take no origin.** The ceremony carries its RP (§5.3).
- **The consequence.** A principal whose only second factor is a passkey at RP A cannot complete
  a `required` login at RP B. Registering at B needs a session at B, and that session needs the
  login. A browser does not carry a session over from A: cookies are per host, and a page cannot
  read another origin's storage. TOTP or a recovery code gets the principal in at B, and a
  passkey at B can be registered from there. The docs say so, and forze does not refuse such a
  configuration at startup (settled by the maintainer, 2026-12-03; row 24).

### 5.7 Management and deactivation

Management works across RPs, because it is not a ceremony. `WebAuthnCredentialInfo` and
`AuthnWebAuthnCredentialDTO` gain `rp_id`, reading a `NULL` row as the primary's id, so a user
sees which name each passkey works at. A user can list, rename and revoke passkeys from any
name, and so can an administrator; the credential id names the passkey. Deactivating a principal
closes its passkeys at every RP, as the existing leg does. When an RP is removed from the
config, its passkeys stay stored and listed, and are neither offered nor accepted.

### 5.8 Contracts, kit and routes

```python
class WebAuthnCeremonyPort:
    def begin_registration(self, identity, *, label: str | None = None, origin: str | None = None): ...
    def begin_login(self, login_hint: str | None, *, origin: str | None = None): ...

class ReauthenticationPort:
    def begin_reauthentication(self, identity, *, origin: str | None = None): ...

class MfaPort:
    def challenge(self, ticket: str, factor: SecondFactor, *, origin: str | None = None): ...
```

- **The kit always passes `origin`.** A third-party implementer of these protocols must accept
  the keyword, and the changelog says so. The mock implements one of the four,
  `begin_reauthentication` (`forze_mock/adapters/identity/authn.py:1163`), which accepts the
  keyword and ignores it. No test double implements any of them.
- **`AuthnWebAuthnRegistrationRequestDTO`, `AuthnWebAuthnLoginRequestDTO` and
  `AuthnMfaChallengeRequestDTO` gain `origin: str | None = None`.**
- **The FastAPI routes for the start operations fill `origin` from the request's `Origin`
  header when the body leaves it unset.** These are `/webauthn/register/options`,
  `/webauthn/login/options`, `/mfa/challenge` and `/reauthenticate/options`.
  - A browser's `fetch` sends the page's real origin on every `POST`, so a browser front end
    needs no change.
  - A body value wins. A backend-for-frontend forwards the browser's origin that way, and the
    value is only a selector (§5.2).
  - The routes read neither `Host` nor `X-Forwarded-Host`. Behind the operator's front, the host
    may be rewritten, and an API served apart from its page has a host other than the page's.
- **How `/reauthenticate/options` gets an origin is open (row 8).** It takes no body today.

### 5.9 The software authenticator

The software authenticator gains the browser's RP-id rule. `create` and `get` refuse, with
`SecurityError`, options whose RP id is neither the host of `origin` nor a parent of it. It
applies no Public Suffix List. A test that serves two RPs sets `origin` between ceremonies, as
it sets the other knobs today. A server that picks the wrong RP for an origin then fails a test,
as it would fail in a browser.

### 5.10 Alternatives considered

- **A mapping `relying_parties={rp_id: origins}`, as #1042 proposes.** It needs a separate way
  to name the primary that existing rows belong to, and the top-level `rp_id` and `origins`
  would then be either a second spelling or a breaking removal. Keeping today's fields as the
  primary costs one new field and no change to any existing config.
- **A list of configs, `webauthn_config=[...]`.** It allows a policy per RP. Then `mfa` in a
  passkey's `amr`, and whether it completes a `required` login alone, would depend on which name
  the user came through. Each config would also carry its own count, hints and decoy lengths,
  and the module's field would change type. One policy with several RPs is the smaller and
  clearer contract.
- **A config per authn route.** The name the user came through belongs to the request, not to
  the route: an app serves both names through one API. The credential document is shared by
  every route (§3.1), so routes would not split the passkeys anyway.
- **Picking by `Host` or `X-Forwarded-Host`.** Rejected in §5.8. The `Origin` header names the
  page, and the page is what the browser binds.
- **Picking only at verification, from the client data's origin, with no RP on the ceremony.**
  Creation options need `rp.id` and the RP's user handle, and request options need `rpId` and
  that RP's `allowCredentials`. So the start has to pick anyway. Recording the pick on the
  ceremony is what lets verification require agreement (§5.3).
- **A required, non-null `rp_id`.** Every Mongo and Firestore row would fail to read until it
  was backfilled. The value differs per deployment, so neither generated DDL nor `forze schema
  diff` could supply it.
- **Filtering by RP in the query.** It needs `$or` with a null check for the primary's legacy
  rows, which Firestore refuses. The rows are already read in full (§5.4).
- **Related Origin Requests (WebAuthn §5.11).** One RP id, plus a `/.well-known/webauthn`
  document listing the other origins, makes one passkey usable at several names. That is a
  different need from #1042's. The browser must fetch the document from the RP id's host, so a
  `localhost` login would depend on the public name being reachable. Browser support is also
  partial. §8 names it as the escape hatch. Settled by the maintainer, 2026-12-03: it stays
  rejected for this RFC (row 25).

## 6. Tests

- **Config:** each refusal in §5.1, and a config without extra RPs behaving exactly as today.
  The existing config tests stay unchanged.
- **Adapter (unit, mock store, two software authenticators):**
  - registration at each RP stores its `rp_id`;
  - a login at A lists only A's passkeys and accepts only them;
  - an A credential answering a B ceremony is refused at `relying_party`;
  - a ceremony begun for `example.com` and answered from `https://app.example.com`, with both
    configured as in §5.3, is refused at `origin`;
  - an `rpIdHash` of A on a B ceremony is refused;
  - a `NULL` row logs in at the primary and is refused at an extra RP;
  - a ceremony row without `rp_id` verifies as the primary;
  - a ceremony whose RP was removed from the config is refused.
- **Selection:** an unknown or absent origin with extra RPs is refused and writes no challenge
  row; the test counts the rows. With one RP, the origin is ignored.
- **Per RP:**
  - the user handle is the first passkey's at that RP, or the HMAC with that RP's id;
  - `max_credentials` is counted per RP;
  - the primary's hinted answers are byte-identical to today's, pinned against values computed
    by the current code;
  - an extra RP's decoys are disjoint from the primary's for the same login.
- **Second factors:** a principal holding a passkey only at A gets a ticket listing `webauthn`.
  `mfa_challenge` at B answers `factor_unavailable` and never an enrolment, and a recovery code
  completes the login at B. Reauthentication at B with no passkey there answers
  `factor_unavailable`.
- **Conformance battery (mock, Postgres, Mongo):** `rp_id` round-trips, and a row stored without
  the field (`NULL` on Postgres, an absent key on Mongo) reads as the primary. The Firestore leg
  stays unclaimed, as today.
- **Routes:**
  - the four start routes take `Origin` when the body omits `origin`;
  - a body value wins;
  - `Origin: null` counts as absent;
  - a single-RP app's existing route tests pass unchanged.
- **Software authenticator:** it refuses options whose RP id its origin cannot use.
- **Sabotage:** point step 4 back at the union of origins, and drop the step 7 RP comparison.
  Each change must fail its cross-RP test, which proves the tests reach the checks.

## 7. Docs

- **[`integrations/authn.md` → Passkeys](../pages/docs/integrations/authn.md#passkeys)** gains a
  "Several names" part.
  - It leads with the rule: a passkey works only at the name it was registered at. A reader
    must not take the feature for one passkey across names.
  - It covers the config example, how the RP is picked (the `Origin` header, or `origin` in the
    body) and the two refusal codes.
  - It explains the primary RP and existing passkeys, and gives the backfill to run before
    changing the primary.
  - It covers per-RP handles and counts, and the dead end in §5.6 together with its way out.
  - It warns about trusting `localhost`: any process that binds the port is that origin.
  - The configuration table gains `extra_relying_parties`, and `max_credentials` reads "per
    relying party".
- **[The recipe](../pages/docs/recipes/provision-identity-postgres.md#passkeys)** gains the
  column in `CREATE TABLE`, and the `ALTER TABLE` for an existing table.
- **CHANGELOG:**
  - **Added:** several relying parties.
  - **Changed:** the Postgres column every passkey deployment adds before booting, and the
    `origin` keyword that implementers of the four port methods must accept.

## 8. Out of scope

- **One passkey usable at several names (Related Origin Requests).** It needs origins outside
  the RP id, which `_check_origin` refuses today, plus a served well-known document. Its trade-off
  is in §5.10. It would be built if an app needs one passkey at several names.
- **Verification policy per RP.** §5.10. It would be revisited if an app needs, say, user
  verification at one name and not at another, and accepts that `amr` then varies by name.
- **RPs resolved per tenant or at runtime,** for example custom domains per tenant. That needs
  a resolver port in place of static config. It is demand-gated.
- **A configuration per authn route.** §5.10.
- **Moving a passkey between RPs.** WebAuthn makes it impossible: the key is bound to its RP id
  on the authenticator.
- **A production-posture finding for an `http://localhost` RP.** The app behind #1042 wants
  `localhost` in production, so the finding would be noise. The trust note in the docs is the
  mitigation.
- **Firestore passkeys.** No leg exists today, and this RFC adds no Firestore-specific
  behaviour (§5.4).

## 9. Risks

- **A Postgres deployment boots the release without the column.** Startup is refused, and the
  error names the column. It fails closed, and the changelog and the recipe lead with it.
- **The primary is changed without the backfill.** The legacy passkeys stop working at the RP
  they were registered under. It is an outage, not a security issue. The docs put the backfill
  next to the field.
- **Changing the primary also changes the hinted answers at both RPs once.** Comparing answers
  from before and after the change singles out real ids, which is the same residual as an
  upgrade that changes decoys. This is accepted, and the docs name it beside the backfill.
- **A `localhost` RP is as trusted as the host's loopback.** A local process that takes the
  port is that origin, and its page can run ceremonies for the `localhost` passkeys. This is
  inherent to WebAuthn on `localhost`, and the docs say so.
- **The header fill is misread as an authentication input.** §5.2 and the route docstrings say
  it only selects. Verification is the authority.
- **A passkey-only principal is stuck at a second name under `required`.** It costs
  availability, not security. Accepted by the maintainer, 2026-12-03 (§5.6, row 24).
- **Breaking for implementers.** A custom `WebAuthnCeremonyPort`, `ReauthenticationPort` or
  `MfaPort` that does not accept `origin` raises `TypeError` on the kit's call. The changelog
  names the four methods.

## 10. Unresolved questions

1. **The passkey-only principal at a second RP under `required` (§5.6).** Settled by the
   maintainer, 2026-12-03: accept it and document TOTP or recovery codes as the way in, with no
   startup refusal (rows 16 and 24).
2. **One passkey at both names (Related Origin Requests).** Settled by the maintainer,
   2026-12-03: it stays rejected for this RFC (§5.10, row 25).
3. **For implementation:** how `/reauthenticate/options` receives the origin (row 8, `OPEN`).

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Verification trusts the ceremony's RP, never the request. A ceremony records the RP it began for. Its answer must carry an origin from that RP's origins, never the union of all RPs' origins, an RP id hash of that RP's id, and a credential stored under that RP. Every mismatch is the uniform refusal. Reversing this lets a page at one configured name answer for another name's passkeys (§5.3). |
| 2 | `LOCKED` | Each credential stores the RP id it was registered under. It is listed in `allowCredentials` and `excludeCredentials`, counted, and accepted only at that RP. This fixes the schema shape on every store, and undoing it means another migration. |
| 3 | `ASSUMED` | `WebAuthnConfig` keeps `rp_id`, `rp_name` and `origins` as the primary RP, and gains `extra_relying_parties: tuple[WebAuthnRelyingParty, ...] = ()`. An extra RP has an `rp_id`, its `origins`, and an `rp_name` that defaults to the primary's. Every other setting is shared. `AuthnDepsModule` is unchanged. |
| 4 | `ASSUMED` | A ceremony start picks the RP whose origins list the page's origin, by exact string equality, against the allowlists that verification reads. |
| 5 | `ASSUMED` | With no extra RPs, the start does not consult the origin, as today. With extra RPs, an absent origin (`None`, empty or `"null"`) is refused with `validation` (`webauthn_origin_required`), and an origin no RP lists with `validation` (`webauthn_origin_unknown`). Both refusals come before any ceremony row is written. |
| 6 | `ASSUMED` | The FastAPI start routes fill `origin` from the request's `Origin` header when the body leaves it unset, and a body value wins. `Host` and `X-Forwarded-Host` are never read. |
| 7 | `ASSUMED` | `WebAuthnCeremonyPort.begin_registration` and `begin_login`, `ReauthenticationPort.begin_reauthentication` and `MfaPort.challenge` gain a keyword `origin: str \| None = None`. The kit always passes it. This breaks third-party implementers, and the changelog names the methods. The register-options, login-options and MFA-challenge DTOs gain `origin`. |
| 8 | `OPEN` | How `reauthenticate_begin`, which takes no body today (`routes/authn.py:522-523`), receives the origin: an optional body DTO holding `origin`, with no body still accepted, or the header alone. Settled in P1 by keeping today's no-body call working. |
| 9 | `ASSUMED` | `rp_id: str \| None` is an immutable field on the credential, and `NULL` reads as the primary RP. A new row always stores its RP id explicitly. No backfill is required. The docs give one to run before changing the primary. |
| 10 | `ASSUMED` | Credential ids stay unique across the store, not per RP. The lockout key and the lookup by `rawId` assume one row per id. |
| 11 | `ASSUMED` | The RP filter runs in Python over the principal's rows, which every path already reads in full. No index is added, and no query filters on `NULL`. |
| 12 | `ASSUMED` | A ceremony's payload records `rp_id`. A row without it, begun before the upgrade, reads as the primary. A ceremony whose RP was since removed from the config is refused. |
| 13 | `ASSUMED` | The user handle is per principal and RP: the handle of the first passkey at that RP, revoked or not, with `NULL` rows counting for the primary. Without one, it is `user_handle(pepper, rp_id, principal_id)`. This is unchanged for the primary. |
| 14 | `ASSUMED` | `max_credentials` counts a principal's active passkeys per RP, at both places it is read. |
| 15 | `ASSUMED` | A hinted login lists the principal's active passkeys at the selected RP. The primary's decoys keep today's derivation byte for byte, and an extra RP adds its id to every decoy key and to the order key, so two RPs never share a decoy. |
| 16 | `LOCKED` | A multi-factor ticket never enrols a passkey for a principal who holds an active passkey at any RP. `enrolled` stays blind to the RP, both for the ticket's factor list and for its enrolment decision. Otherwise a password alone plants a second factor at every new name. |
| 17 | `ASSUMED` | `mfa_challenge(..., origin)` and `begin_reauthentication(..., origin)` list the principal's passkeys at the origin's RP, and answer `factor_unavailable` when there are none. An enrolment ticket registers at the challenge's RP. |
| 18 | `ASSUMED` | Construction refuses an RP id that appears twice, an origin listed under two RPs, and an extra RP with no origins or one that fails today's checks against its own id. Nested RP ids are allowed when their origins are disjoint. |
| 19 | `ASSUMED` | Management works across RPs. `WebAuthnCredentialInfo` and its DTO gain `rp_id`, with `NULL` read as the primary's id. List, rename, revoke and the admin operations work by credential id from any name, and deactivation closes the passkeys at every RP. |
| 20 | `ASSUMED` | An RP removed from the config leaves its passkeys stored and listed. They are neither offered nor accepted. |
| 21 | `ASSUMED` | The software authenticator refuses options whose RP id is neither the host of its origin nor a parent of it, as a browser does, without a Public Suffix List. |
| 22 | `ASSUMED` | Postgres gets one nullable `rp_id text` column, added before the release boots. The recipe and its DDL test change in the same PR. Mongo, Firestore and the mock read an absent field as `None`. |
| 23 | `ASSUMED` | It ships as one phase, in one PR (§12). |
| 24 | `LOCKED` | A principal whose only second factor is a passkey at another RP cannot complete a `required` login at this one. The docs say so and name TOTP and recovery codes as the way in. forze does not refuse such a configuration at startup. Settled by the maintainer, 2026-12-03 (§10.1). |
| 25 | `LOCKED` | One passkey usable at several names (Related Origin Requests) stays rejected for this RFC: each passkey works only at the RP it was registered under. Settled by the maintainer, 2026-12-03 (§5.10, §10.2). |

## 12. Phasing

**P1, one PR.** It covers:

- the config and its refusals;
- the credential field and the Postgres recipe;
- the ceremony's RP and the verification checks;
- per-RP handles, counts, lists and decoys;
- the `origin` keyword on the four port methods, with the mock accepting it;
- the kit DTOs and the FastAPI header fill;
- the software authenticator's RP-id rule;
- the tests in §6 and the docs in §7.

Nothing is demand-gated inside this design. Related Origin Requests and RPs resolved at runtime
stay out (§8), and each would be its own RFC.
