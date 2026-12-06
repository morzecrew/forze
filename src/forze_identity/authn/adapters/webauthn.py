"""Passkey ceremonies and assertions over fido2's parsers, in an order forze owns.

fido2 is imported here alone, behind the ``webauthn`` extra. Only its parsers are used, never
its ``Fido2Server``: each check is written out below, in the order W3C WebAuthn §7.1 and §7.2
give, so the tests pin forze's order rather than a library's.
"""

import hashlib
import hmac
import json
import struct
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Final, cast, final
from uuid import UUID

import attrs
from cryptography.exceptions import InvalidSignature

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    PrincipalEligibilityPort,
    VerifiedAssertion,
    WebAuthnAssertionCredentials,
    WebAuthnCeremony,
    WebAuthnCeremonyPort,
    WebAuthnCredentialInfo,
    WebAuthnRegistrationCredentials,
    WebAuthnVerifierPort,
    credential_digest,
)
from forze.application.contracts.document import DocumentQueryPort
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import secure_random_bytes, utcnow, uuid4
from forze_identity._secure_spec import forbid_cache_and_history

from .._logger import logger
from ..domain.constants import ISSUER_FORZE_WEBAUTHN
from ..domain.models.account import ReadPasswordAccount
from ..domain.models.factors import ChallengeKind, ReadAuthnChallenge
from ..domain.models.webauthn import (
    CreateWebAuthnCredentialCmd,
    ReadWebAuthnCredential,
    UpdateWebAuthnCredentialCmd,
)
from ..services.constants import MIN_SECRET_BYTES
from ..services.revocation_states import remember_admitted_session
from ..services.webauthn import (
    MAX_CREDENTIAL_ID_BYTES,
    MAX_PUBLIC_KEY_BYTES,
    WebAuthnConfig,
    WebAuthnRelyingParty,
    b64url,
    b64url_decode,
    hinted_credential_ids,
    user_handle,
)
from ._utils import (
    find_password_account_by_login,
    find_password_account_by_principal_id,
    lost_write_race,
)
from .challenge_store import AuthnChallengeStore
from .webauthn_credentials import (
    WebAuthnCommands,
    check_label,
    credential_info,
    find_credential,
    principal_credentials,
)

try:
    from fido2 import cbor
    from fido2.cose import CoseKey
    from fido2.webauthn import AttestationObject, AuthenticatorData

except ImportError as error:  # pragma: no cover - exercised only where the extra is absent
    raise exc.configuration(
        "Passkeys need fido2: install the webauthn extra, forze[webauthn].",
        code="webauthn_extra_missing",
    ) from error

# ----------------------- #

_PARSE_ERRORS: Final = (
    ValueError,
    TypeError,
    KeyError,
    IndexError,
    AttributeError,
    RecursionError,
    struct.error,
)
"""What a parser of untrusted bytes may raise; each is the uniform refusal."""

_TRANSPORTS: Final = frozenset({"usb", "nfc", "ble", "smart-card", "hybrid", "internal"})
_RANDOM_BYTES: Final = 32
"""Length of a challenge."""


def check_algorithms(algorithms: tuple[int, ...]) -> None:
    """Refuse a COSE algorithm the verifier cannot check a signature with.

    :raises CoreException: ``configuration`` (``webauthn_config_invalid``).
    """

    unknown = [alg for alg in algorithms if alg not in CoseKey.supported_algorithms()]

    if unknown:
        raise exc.configuration(
            f"WebAuthnConfig.algorithms names {unknown}, which the verifier cannot check",
            code="webauthn_config_invalid",
        )


# ....................... #


class _Refused(Exception):
    """A failed check, named for the log; it leaves the adapter as one uniform error."""

    def __init__(self, step: str) -> None:
        super().__init__(step)
        self.step = step


def _invalid() -> CoreException:
    return exc.authentication("Invalid credentials", code="invalid_credentials")


def _registration_failed() -> CoreException:
    return exc.validation("Passkey registration failed", code="webauthn_registration_failed")


def _presented_digest(credential: Mapping[str, Any]) -> str:
    raw = credential.get("rawId")

    return credential_digest(raw if isinstance(raw, str) else "")


def _check_public_key(cose: Mapping[int, Any]) -> None:
    """Build the key as a login will, so a key no signature could ever be checked with is
    refused before it is stored: an empty signature then fails only after the key is built."""

    try:
        CoseKey.parse(cose).verify(b"", b"")

    except InvalidSignature:
        return

    except (NotImplementedError, *_PARSE_ERRORS):
        pass

    raise _Refused("public_key")


def _same(presented: object, stored: str) -> bool:
    """Whether two base64url values hold the same bytes, compared in constant time."""

    try:
        return hmac.compare_digest(b64url_decode(presented), b64url_decode(stored))  # type: ignore[arg-type]

    except ValueError:
        return False


@attrs.define(slots=True, kw_only=True, frozen=True)
class _Response:
    """The browser's response, its binary parts decoded."""

    raw_id: str
    parts: dict[str, bytes]
    fields: Mapping[str, Any]


def _response(credential: Mapping[str, Any], *names: str) -> _Response:
    """Refuse a response of any other shape: a type other than ``public-key``, an ``id`` that is
    not its ``rawId``, a value that is not canonical base64url, an id over 1023 bytes."""

    raw_id = credential.get("rawId")
    fields = credential.get("response")

    if (
        credential.get("type") != "public-key"
        or not isinstance(raw_id, str)
        or credential.get("id") != raw_id
        or not isinstance(fields, Mapping)
    ):
        raise _Refused("response")

    try:
        if len(b64url_decode(raw_id)) > MAX_CREDENTIAL_ID_BYTES:
            raise _Refused("response")

        parts = {name: b64url_decode(fields[name]) for name in names}

    except (KeyError, ValueError):
        raise _Refused("response") from None

    return _Response(raw_id=raw_id, parts=parts, fields=fields)  # type: ignore[arg-type]


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnAdapter(WebAuthnVerifierPort, WebAuthnCeremonyPort):
    """Passkey ceremonies and the assertion verifier.

    Every ceremony is a challenge row, consumed before its response is checked, so it gets one
    try. It records the relying party it began for, which every check reads, never the request.
    An assertion is then checked in this order, every failure the same ``invalid_credentials``:
    the relying party still served, client data type, challenge (constant time), an origin of
    that relying party, exactly, its ``rpIdHash``, the UP and UV flags, the credential, stored at
    that relying party, the signature, and last the counter, so a regression is reported only for
    an authentic assertion. A registration takes the same first steps with ``webauthn.create``,
    then the attestation, which must be ``none``, the key's algorithm, the principal's passkey
    count at the relying party and the id's uniqueness, every failure the same
    ``webauthn_registration_failed``. Logs name the failed step and a digest of the credential
    id, never the raw value.
    """

    config: WebAuthnConfig
    """The relying party's configuration."""

    challenges: AuthnChallengeStore
    """Where the ceremonies live."""

    qry: DocumentQueryPort[ReadWebAuthnCredential]
    """Passkey query port."""

    cmd: WebAuthnCommands
    """Passkey command port."""

    pa_qry: DocumentQueryPort[ReadPasswordAccount] | None = None
    """Password accounts: the only map from a login to a principal, for hinted logins; also
    the user name shown at registration. Required with ``login_hints``."""

    events: AuthnEventEmitter | None = None
    """Emits ``FACTOR_ENROLLED`` and ``WEBAUTHN_SIGN_COUNT_REGRESSION``; ``None`` disables
    emission."""

    eligibility: PrincipalEligibilityPort | None = None
    """Read before a passkey is stored, which it refuses for an inactive principal. Inside a
    transaction on Postgres it locks the principal's row until the passkey commits, so two
    registrations of one principal count one after the other, and a deactivation, which takes
    that row before it closes the principal's passkeys, either closes the new one or refuses it.
    That holds at read committed, the Postgres default: above it the count reads the snapshot
    taken before the lock's wait, and misses a passkey committed during it. Outside a
    transaction, and where a locking read excludes nothing (Mongo, the mock), the count and the
    insert are separate writes and both races remain. ``None`` skips the read."""

    handle_key: bytes | None = attrs.field(default=None, repr=False)
    """Keys new user handles and a hinted login's decoy ids; ``None`` keys them with the
    challenge pepper's active secret."""

    # ....................... #

    @property
    def _handle_key(self) -> bytes:
        if self.handle_key is not None:
            return self.handle_key

        return self.challenges.token_svc.pepper.active.secret

    def __attrs_post_init__(self) -> None:
        forbid_cache_and_history(self.qry.spec, self.cmd.spec, label="Passkey")
        check_algorithms(self.config.algorithms)

        if self.handle_key is not None and (
            type(self.handle_key) is not bytes or len(self.handle_key) < MIN_SECRET_BYTES
        ):
            raise exc.configuration(
                f"WebAuthnAdapter.handle_key must be bytes of at least {MIN_SECRET_BYTES}"
            )

        if self.config.login_hints and self.pa_qry is None:
            raise exc.configuration(
                "Passkey login hints resolve a login through the password accounts: wire the "
                "password account document, or turn WebAuthnConfig.login_hints off.",
                code="webauthn_login_hints_unresolvable",
            )

    # ....................... #
    # Ceremonies

    async def begin_registration(
        self,
        identity: AuthnIdentity,
        *,
        label: str | None = None,
        binding: str | None = None,
        origin: str | None = None,
    ) -> WebAuthnCeremony:
        """Start registering a passkey at the relying party *origin* picks
        (:meth:`WebAuthnConfig.relying_party`). A ceremony begun with *binding*, as an enrolment
        ticket's registration, is stored only by :meth:`finish_registration` given the same
        binding; one begun without is stored only by a call given none."""

        check_label(label)
        rp = self.config.relying_party(origin)
        principal_id = identity.principal_id
        rows = self._at(rp.rp_id, await principal_credentials(self.qry, principal_id))
        active = [row for row in rows if row.is_active]

        if len(active) >= self.config.max_credentials:
            logger.info("webauthn.registration_refused", step="max_credentials")
            raise _registration_failed()

        # The first passkey's handle at the relying party, revoked or not, so a new passkey
        # replaces one left on the authenticator instead of naming a second account, whatever
        # the handle key has become; for a principal without one, a handle keyed from both ids.
        handle = (
            rows[0].user_handle if rows else user_handle(self._handle_key, rp.rp_id, principal_id)
        )
        challenge = b64url(secure_random_bytes(_RANDOM_BYTES))
        account = (
            await find_password_account_by_principal_id(self.pa_qry, principal_id)
            if self.pa_qry is not None
            else None
        )
        name = account.username if account is not None else str(principal_id)
        token, _ = await self.challenges.issue(
            "webauthn_registration",
            principal_id=principal_id,
            ttl=self.config.challenge_ttl,
            payload={
                "challenge": challenge,
                "user_handle": handle,
                "label": label,
                "binding": binding,
                "rp_id": rp.rp_id,
            },
        )

        return WebAuthnCeremony(
            ceremony_id=token,
            options={
                "rp": {"id": rp.rp_id, "name": rp.rp_name or self.config.rp_name},
                "user": {"id": handle, "name": name, "displayName": name},
                "challenge": challenge,
                "pubKeyCredParams": [
                    {"type": "public-key", "alg": alg} for alg in self.config.algorithms
                ],
                "timeout": self._timeout_ms,
                "excludeCredentials": [
                    {"type": "public-key", "id": row.credential_id, "transports": row.transports}
                    for row in active
                ],
                "authenticatorSelection": {
                    "residentKey": self.config.resident_key,
                    "requireResidentKey": self.config.resident_key == "required",
                    "userVerification": self.config.user_verification,
                },
                "attestation": "none",
            },
        )

    # ....................... #

    def _at(self, rp_id: str, rows: list[ReadWebAuthnCredential]) -> list[ReadWebAuthnCredential]:
        """The passkeys of *rows* registered at relying party *rp_id*; one stored without a
        relying party is the primary's."""

        return [row for row in rows if (row.rp_id or self.config.rp_id) == rp_id]

    async def begin_login(
        self, login_hint: str | None, *, origin: str | None = None
    ) -> WebAuthnCeremony:
        if login_hint is not None and not self.config.login_hints:
            raise exc.validation(
                "Passkey login hints are disabled", code="webauthn_login_hint_disabled"
            )

        rp = self.config.relying_party(origin)
        challenge = b64url(secure_random_bytes(_RANDOM_BYTES))
        payload: dict[str, Any] = {"challenge": challenge, "rp_id": rp.rp_id}
        principal_id: UUID | None = None
        allowed: list[str] = []

        if login_hint is not None:
            principal_id, allowed = await self._hinted(login_hint, rp)
            # Only an id the options listed may answer (W3C WebAuthn §7.2); a decoy matches none.
            payload["allowed"] = allowed

        token, _ = await self.challenges.issue(
            "webauthn_login",
            principal_id=principal_id,
            ttl=self.config.challenge_ttl,
            payload=payload,
        )

        return WebAuthnCeremony(
            ceremony_id=token,
            options={
                "challenge": challenge,
                "timeout": self._timeout_ms,
                "rpId": rp.rp_id,
                "userVerification": self.config.user_verification,
                # No transports: a real id would carry some, and a decoy none.
                "allowCredentials": [{"type": "public-key", "id": cid} for cid in allowed],
            },
        )

    async def _hinted(self, login: str, rp: WebAuthnRelyingParty) -> tuple[UUID | None, list[str]]:
        """The principal *login* names, if any, and its ids at *rp* padded with decoys of
        *rp*'s own."""

        account = (
            await find_password_account_by_login(self.pa_qry, login)
            if self.pa_qry is not None
            else None
        )
        principal_id = account.principal_id if account is not None else None
        # An unknown login reads too, so its answer costs the same work.
        rows = await principal_credentials(self.qry, principal_id or uuid4(), active=True)
        allowed = hinted_credential_ids(
            self._handle_key,
            login,
            [row.credential_id for row in self._at(rp.rp_id, rows)],
            count=self.config.max_credentials,
            lengths=self.config.decoy_id_lengths,
            rp_id=None if rp.rp_id == self.config.rp_id else rp.rp_id,
        )

        return principal_id, allowed

    async def enrolled(self, principal_id: UUID) -> bool:
        """Whether *principal_id* holds an active passkey, at any relying party."""

        page = await self.qry.find_many(
            filters={"$values": {"principal_id": principal_id, "is_active": True}},
            pagination={"limit": 1},
        )

        return bool(page.hits)

    async def begin_assertion(
        self,
        principal_id: UUID,
        *,
        binding: str,
        origin: str | None = None,
    ) -> WebAuthnCeremony:
        """Start a passkey check of a principal known already: a login's second factor or a
        re-check, bound to *binding* so that neither answers the other. The options list the
        principal's active passkeys at the relying party *origin* picks, and only they may
        answer.

        :raises CoreException: ``precondition`` (``factor_unavailable``) when the principal
            holds none there; ``validation`` as :meth:`WebAuthnConfig.relying_party`.
        """

        rp = self.config.relying_party(origin)
        rows = self._at(rp.rp_id, await principal_credentials(self.qry, principal_id, active=True))

        if not rows:
            raise exc.precondition(
                "This factor is not available for this login", code="factor_unavailable"
            )

        challenge = b64url(secure_random_bytes(_RANDOM_BYTES))
        token, _ = await self.challenges.issue(
            "webauthn_assertion",
            principal_id=principal_id,
            ttl=self.config.challenge_ttl,
            payload={
                "challenge": challenge,
                "allowed": [row.credential_id for row in rows],
                "binding": binding,
                "rp_id": rp.rp_id,
            },
        )

        return WebAuthnCeremony(
            ceremony_id=token,
            options={
                "challenge": challenge,
                "timeout": self._timeout_ms,
                "rpId": rp.rp_id,
                "userVerification": self.config.user_verification,
                "allowCredentials": [
                    {"type": "public-key", "id": row.credential_id, "transports": row.transports}
                    for row in rows
                ],
            },
        )

    @property
    def _timeout_ms(self) -> int:
        return int(self.config.timeout.total_seconds() * 1000)

    # ....................... #

    async def _consume(
        self,
        kind: ChallengeKind,
        ceremony_id: str,
        principal_id: UUID | None = None,
    ) -> ReadAuthnChallenge:
        """Step 1: consume the live ceremony *ceremony_id* names, before anything is checked."""

        row = await self.challenges.find_live(kind, ceremony_id)

        if row is None or (principal_id is not None and row.principal_id != principal_id):
            raise _Refused("ceremony")

        consumed = await self.challenges.consume(row)

        if consumed is None:
            raise _Refused("ceremony")

        return consumed

    def _ceremony_rp(self, row: ReadAuthnChallenge) -> WebAuthnRelyingParty:
        """The relying party the ceremony began for, the primary for one begun before ceremonies
        recorded it; refused when the configuration no longer serves it."""

        rp = self.config.by_id(row.payload.get("rp_id") or self.config.rp_id)

        if rp is None:
            raise _Refused("relying_party")

        return rp

    def _check_client_data(
        self,
        data_json: bytes,
        *,
        kind: str,
        row: ReadAuthnChallenge,
        rp: WebAuthnRelyingParty,
    ) -> None:
        """Steps 2 to 4: the client data's type, its challenge, and an origin of the ceremony's
        relying party, never of another one."""

        try:
            data = json.loads(data_json)

        except _PARSE_ERRORS:
            raise _Refused("client_data") from None

        if not isinstance(data, dict):
            raise _Refused("client_data")

        members = cast(dict[str, Any], data)

        if members.get("type") != kind:
            raise _Refused("type")

        challenge = members.get("challenge")

        # The issued spelling, not its bytes: a padded spelling decodes alike. The issued one is
        # ASCII, so anything else (a lone surrogate, say) is refused before it is encoded.
        if (
            not isinstance(challenge, str)
            or not challenge.isascii()
            or not hmac.compare_digest(challenge.encode(), str(row.payload["challenge"]).encode())
        ):
            raise _Refused("challenge")

        origin = members.get("origin")

        # Exact equality: no prefix, suffix or case folding. A cross-origin frame is refused,
        # and so is a top origin, which only a cross-origin frame has.
        if (
            not isinstance(origin, str)
            or origin not in rp.origins
            or members.get("crossOrigin", False) is not False
            or "topOrigin" in members
        ):
            raise _Refused("origin")

    def _check_authenticator_data(self, auth: AuthenticatorData, rp: WebAuthnRelyingParty) -> None:
        """Steps 5 and 6: the ceremony's RP id hash, and the UP and UV flags."""

        rp_id_hash = hashlib.sha256(rp.rp_id.encode("ascii")).digest()

        if not hmac.compare_digest(auth.rp_id_hash, rp_id_hash):
            raise _Refused("rp_id_hash")

        if not auth.is_user_present():
            raise _Refused("user_present")

        if self.config.user_verification == "required" and not auth.is_user_verified():
            raise _Refused("user_verified")

        # A key cannot be backed up without being eligible for it (W3C WebAuthn §7.2).
        if auth.is_backed_up() and not auth.is_backup_eligible():
            raise _Refused("backup_state")

    # ....................... #
    # Registration

    async def finish_registration(
        self,
        identity: AuthnIdentity,
        credentials: WebAuthnRegistrationCredentials,
        *,
        binding: str | None = None,
        before_store: Callable[[], Awaitable[None]] | None = None,
    ) -> WebAuthnCredentialInfo:
        """Check the response to a registration ceremony and store its passkey.

        :param binding: What the ceremony was begun for (:meth:`begin_registration`).
        :param before_store: Runs once every check passed, right before the insert; what it
            raises stores nothing.
        :raises CoreException: ``validation`` (``webauthn_registration_failed``) for every
            failed check; ``authentication`` for an inactive principal (:attr:`eligibility`).
        """

        try:
            row = await self._consume(
                "webauthn_registration", credentials.ceremony_id, identity.principal_id
            )

            # Consumed first: a registration begun for another flow gets no second try here.
            if row.payload.get("binding") != binding:
                raise _Refused("binding")

            create = self._attest(row, credentials, identity.principal_id)
            created = await self._store(create, before_store)

        except _Refused as refused:
            logger.info(
                "webauthn.registration_refused",
                step=refused.step,
                credential=_presented_digest(credentials.credential),
            )
            raise _registration_failed() from None

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.FACTOR_ENROLLED,
                principal_id=identity.principal_id,
                details={
                    "factor": "webauthn",
                    "credential": credential_digest(created.credential_id),
                },
            )

        return credential_info(created, self.config.rp_id)

    def _attest(
        self,
        row: ReadAuthnChallenge,
        credentials: WebAuthnRegistrationCredentials,
        principal_id: UUID,
    ) -> CreateWebAuthnCredentialCmd:
        """The checks a registration makes before the store is read."""

        rp = self._ceremony_rp(row)
        response = _response(credentials.credential, "clientDataJSON", "attestationObject")
        self._check_client_data(
            response.parts["clientDataJSON"], kind="webauthn.create", row=row, rp=rp
        )

        try:
            decoded = cbor.decode(response.parts["attestationObject"])

            # fido2 hands authData to a bytes constructor, which reads an integer as a size.
            if not isinstance(decoded, dict) or not isinstance(decoded.get("authData"), bytes):
                raise _Refused("attestation_object")

            attestation = AttestationObject(response.parts["attestationObject"])

        except _PARSE_ERRORS:
            raise _Refused("attestation_object") from None

        auth = attestation.auth_data
        self._check_authenticator_data(auth, rp)

        if attestation.fmt != "none" or attestation.att_stmt != {}:
            raise _Refused("attestation")

        data = auth.credential_data

        if data is None or b64url(data.credential_id) != response.raw_id:
            raise _Refused("credential_data")

        alg = data.public_key.get(3)

        if type(alg) is not int or alg not in self.config.algorithms:
            raise _Refused("algorithm")

        public_key = cbor.encode(data.public_key)

        if len(public_key) > MAX_PUBLIC_KEY_BYTES:
            raise _Refused("public_key")

        _check_public_key(data.public_key)

        transports = response.fields.get("transports")

        return CreateWebAuthnCredentialCmd(
            principal_id=principal_id,
            credential_id=response.raw_id,
            public_key=b64url(public_key),
            alg=alg,
            transports=sorted(
                {t for t in transports if isinstance(t, str) and t in _TRANSPORTS}
                if isinstance(transports, list)
                else ()
            ),
            aaguid=str(data.aaguid),
            backup_eligible=auth.is_backup_eligible(),
            backup_state=auth.is_backed_up(),
            uv_at_registration=auth.is_user_verified(),
            user_handle=row.payload["user_handle"],
            sign_count=auth.counter,
            label=row.payload.get("label"),
            rp_id=rp.rp_id,
        )

    async def _store(
        self,
        create: CreateWebAuthnCredentialCmd,
        before_store: Callable[[], Awaitable[None]] | None = None,
    ) -> ReadWebAuthnCredential:
        """The principal's eligibility, under its row's lock (:attr:`eligibility`), its passkey
        count and user handle at the relying party, the id's uniqueness across every principal,
        *before_store*, and the insert, whose unique index decides a race the read could not
        see."""

        if self.eligibility is not None:
            await self.eligibility.require_authentication_allowed(
                create.principal_id,
                for_update=True,
            )

        rows = self._at(
            create.rp_id or self.config.rp_id,
            await principal_credentials(self.qry, create.principal_id),
        )

        if sum(row.is_active for row in rows) >= self.config.max_credentials:
            raise _Refused("max_credentials")

        # A handle the principal already has at the relying party, revoked passkeys included: a
        # ceremony begun before another passkey was stored under a different key would name a
        # second account on the authenticator. Any stored handle passes, not only the first, so
        # rows a lock-free race left with two handles still take the one a new ceremony reuses.
        if rows and all(row.user_handle != create.user_handle for row in rows):
            raise _Refused("user_handle")

        if await find_credential(self.qry, create.credential_id) is not None:
            raise _Refused("duplicate")

        if before_store is not None:
            await before_store()

        try:
            return await self.cmd.create(create)

        except CoreException as error:
            if error.kind is ExceptionKind.CONFLICT:
                raise _Refused("duplicate") from None

            raise

    # ....................... #
    # Assertion

    async def verify_webauthn(self, credentials: WebAuthnAssertionCredentials) -> VerifiedAssertion:
        try:
            row = await self._consume("webauthn_login", credentials.ceremony_id)
            verified = await self._verify_assertion(row, credentials)

        except _Refused as refused:
            logger.info(
                "webauthn.assertion_refused",
                step=refused.step,
                credential=_presented_digest(credentials.credential),
            )
            raise _invalid() from None

        # The request now authenticates with a passkey, not with any token verified before.
        remember_admitted_session(None)

        return verified

    async def verify_assertion(
        self,
        principal_id: UUID,
        credentials: WebAuthnAssertionCredentials,
        *,
        binding: str,
    ) -> VerifiedAssertion:
        """Check an assertion answering a ceremony :meth:`begin_assertion` started for
        *principal_id* and *binding*, in the order of :meth:`verify_webauthn`.

        The caller decides what the check completes, so the request's admitted session is left
        as it is.

        :raises CoreException: ``authentication`` (``invalid_credentials``) for every failure.
        """

        try:
            row = await self._consume("webauthn_assertion", credentials.ceremony_id, principal_id)

            # Consumed first: a ceremony begun for another check gets no second try here.
            if row.payload.get("binding") != binding:
                raise _Refused("binding")

            return await self._verify_assertion(row, credentials)

        except _Refused as refused:
            logger.info(
                "webauthn.assertion_refused",
                step=refused.step,
                credential=_presented_digest(credentials.credential),
            )
            raise _invalid() from None

    async def _verify_assertion(
        self,
        row: ReadAuthnChallenge,
        credentials: WebAuthnAssertionCredentials,
    ) -> VerifiedAssertion:
        rp = self._ceremony_rp(row)
        response = _response(
            credentials.credential, "clientDataJSON", "authenticatorData", "signature"
        )
        self._check_client_data(
            response.parts["clientDataJSON"], kind="webauthn.get", row=row, rp=rp
        )

        try:
            auth = AuthenticatorData(response.parts["authenticatorData"])

        except _PARSE_ERRORS:
            raise _Refused("authenticator_data") from None

        self._check_authenticator_data(auth, rp)
        stored = await self._credential(row, response, auth, rp)
        self._check_signature(stored, response)
        await self._check_counter(stored, auth.counter)
        await self._record_use(stored, auth)

        amr = {"swk" if stored.backup_eligible else "hwk"}

        if auth.is_user_verified():
            amr.add("mfa")

        return VerifiedAssertion(
            issuer=ISSUER_FORZE_WEBAUTHN,
            subject=str(stored.principal_id),
            context=AuthnContext(amr=frozenset(amr), auth_time=utcnow()),
        )

    async def _credential(
        self,
        row: ReadAuthnChallenge,
        response: _Response,
        auth: AuthenticatorData,
        rp: WebAuthnRelyingParty,
    ) -> ReadWebAuthnCredential:
        """Step 7: an active passkey, of the ceremony's principal when it has one, registered at
        the ceremony's relying party, whose user handle matches: required for a usernameless
        login, checked when present otherwise."""

        stored = await find_credential(self.qry, response.raw_id)

        allowed = row.payload.get("allowed")

        if (
            stored is None
            or not stored.is_active
            or (row.principal_id is not None and stored.principal_id != row.principal_id)
            or (allowed is not None and stored.credential_id not in allowed)
        ):
            raise _Refused("credential")

        # A passkey stored without a relying party is the primary's.
        if (stored.rp_id or self.config.rp_id) != rp.rp_id:
            raise _Refused("relying_party")

        handle = response.fields.get("userHandle")

        if handle in (None, ""):
            if row.principal_id is None:
                raise _Refused("user_handle")

        elif not _same(handle, stored.user_handle):
            raise _Refused("user_handle")

        # Backup eligibility is fixed for a key's life (W3C WebAuthn §7.2).
        if auth.is_backup_eligible() != stored.backup_eligible:
            raise _Refused("backup_eligible")

        return stored

    @staticmethod
    def _check_signature(stored: ReadWebAuthnCredential, response: _Response) -> None:
        """Step 8: the signature over ``authenticatorData || SHA-256(clientDataJSON)``, with the
        stored key and algorithm."""

        signed = (
            response.parts["authenticatorData"]
            + hashlib.sha256(response.parts["clientDataJSON"]).digest()
        )

        try:
            key = CoseKey.parse(cbor.decode(b64url_decode(stored.public_key)))  # type: ignore[arg-type]

            if stored.alg != key.ALGORITHM:
                raise _Refused("signature")

            key.verify(signed, response.parts["signature"])

        except (InvalidSignature, NotImplementedError, *_PARSE_ERRORS):
            raise _Refused("signature") from None

    async def _check_counter(self, stored: ReadWebAuthnCredential, received: int) -> None:
        """Step 9: when either count is non-zero, the received one must be greater (W3C WebAuthn
        §7.2). Run after the signature, so the event names only an authentic assertion."""

        if (stored.sign_count or received) and received <= stored.sign_count:
            if self.events is not None:
                await self.events.emit(
                    AuthnEventKind.WEBAUTHN_SIGN_COUNT_REGRESSION,
                    principal_id=stored.principal_id,
                    details={
                        "credential": credential_digest(stored.credential_id),
                        "stored": str(stored.sign_count),
                        "received": str(received),
                    },
                )

            raise _Refused("sign_count")

    async def _record_use(self, stored: ReadWebAuthnCredential, auth: AuthenticatorData) -> None:
        """Step 10: write the counter, the backup state and the time by a revision-checked
        update, re-reading once when a concurrent login of the same passkey moved the row."""

        dto = UpdateWebAuthnCredentialCmd(
            sign_count=auth.counter,
            backup_state=auth.is_backed_up(),
            last_used_at=utcnow(),
        )

        try:
            await self.cmd.update(stored.id, stored.rev, dto, return_new=False, merge=False)
            return

        except CoreException as error:
            if not lost_write_race(error):
                raise

        fresh = await find_credential(self.qry, stored.credential_id)

        if fresh is None or not fresh.is_active:
            raise _Refused("credential")

        # Never write a count below the one the other login wrote, nor an older use time.
        await self._check_counter(fresh, auth.counter)

        used = dto.last_used_at

        if used is not None and fresh.last_used_at is not None and fresh.last_used_at > used:
            dto = dto.model_copy(update={"last_used_at": fresh.last_used_at})

        try:
            await self.cmd.update(fresh.id, fresh.rev, dto, return_new=False, merge=False)

        except CoreException as error:
            if lost_write_race(error):
                raise _Refused("concurrent_use") from None

            raise
