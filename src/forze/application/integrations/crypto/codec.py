"""Field-level encrypting ``ModelCodec`` decorator.

Wraps any :class:`~forze.base.serialization.model_codec.ModelCodec` and transparently
encrypts a configured set of fields on the **persistence** path while leaving the
rest plaintext so the backend can still index, route, and query them. This is the
canonical shape for at-rest field encryption in a document/SQL store.

The codec is synchronous (the ``ModelCodec`` protocol is), so it cannot call the
async key backend inline. It relies on an async pre-pass priming the keyring:

- :meth:`prepare_encrypt` (``warm``) before a synchronous encode, and
- :meth:`prepare_decrypt` (``ensure_unwrapped``) before a synchronous decode.

A gateway runs these in its async read/write methods around the sync codec call;
a same-process read-after-write needs no decrypt pre-pass (the cache is already
seeded). Encryption applies only to ``encode_persistence_mapping`` /
``decode_mapping`` (the DB path) — event/JSON serialization passes through, since
whole-message protection is the outbox/transport concern, not this one.

Encrypted field values are stored as base64 strings of a self-describing
envelope, so the columns must accept text (a JSON/JSONB field does); a value that
is not an envelope is passed through untouched, tolerating legacy plaintext.
"""

import base64
import binascii
import inspect
import string
from collections.abc import Callable, Iterable, Iterator, Sequence
from typing import (
    Any,
    Literal,
    Protocol,
    TypeGuard,
    cast,
    final,
    runtime_checkable,
)

import attrs
import orjson

from forze.application.contracts.crypto import (
    TOLERATE,
    DeterministicFieldCipherPort,
    FieldCipherPort,
    PlaintextGate,
)
from forze.application.contracts.document import DocumentCodecs
from forze.application.contracts.querying import (
    QueryAnd,
    QueryCompare,
    QueryElem,
    QueryExpr,
    QueryField,
    QueryNot,
    QueryOr,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.base.crypto import (
    ENVELOPE_B64_PREFIX,
    EncryptedEnvelope,
    ParsedEnvelope,
    is_envelope,
    pack_envelope,
    parse_envelope,
)
from forze.base.crypto import (
    suite as suite_descriptor,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import JsonDict
from forze.base.serialization.model_codec import ModelCodec, ModelDumpExcludeOptions
from forze.domain.constants import ID_FIELD

from .census import EnvelopeCensus, current_census

# ----------------------- #

_MISSING = object()
_UNSET = object()

DEFAULT_FIELD_LABEL = "forze.field"
"""AAD namespace of a field ciphertext that no document spec name binds (search, analytics,
graph and procedure data sealed by its own plane)."""

_AEAD_AUTH_FAILED_CODE = "core.crypto.aead_auth_failed"
"""Code raised by the AEAD when a tag check fails (see ``forze.base.crypto.ciphers``).
The decrypt path treats *only* this as a signal to retry with the legacy (pre-record-id)
AAD during a binding migration — any other failure (e.g. ``cipher_not_warm``) propagates."""


_SIV_MIN_CIPHERTEXT = 17
"""Shortest searchable ciphertext: AES-SIV's 16-byte synthetic IV plus one byte of JSON."""

_HEX_DIGITS = frozenset(string.hexdigits)


def _looks_like_siv_ciphertext(value: str, decoded: bytes) -> bool:
    """Whether a valid-base64 searchable value has the shape of its ciphertext.

    Searchable ciphertext decodes to at least :data:`_SIV_MIN_CIPHERTEXT` bytes, and its
    base64 is practically never hex digits alone. A shorter value, or a hex identifier (a
    digest, an object id), is therefore legacy plaintext, while a value of the ciphertext's
    shape that fails to authenticate is a failure to surface, not plaintext.
    """

    return len(decoded) >= _SIV_MIN_CIPHERTEXT and not _HEX_DIGITS.issuperset(value)


def _plaintext_searchable(value: Any) -> bool:
    """Whether a searchable slot's *value* is one its decode takes as legacy plaintext.

    Not a string, not base64, or base64 without the ciphertext's shape. Judged without
    decrypting: a value of the ciphertext's shape either opens or fails its read.
    """

    if not isinstance(value, str):
        return True

    try:
        decoded = base64.b64decode(value, validate=True)

    except (binascii.Error, ValueError):
        return True

    return not _looks_like_siv_ciphertext(value, decoded)


def _maybe_envelope(value: str) -> bytes | None:
    """Return the envelope bytes if *value* is base64 of a Forze envelope, else ``None``."""

    # A base64 envelope always starts with this fixed prefix, so a value lacking it
    # cannot be one — reject it without paying for a base64 decode (the common case
    # on legacy-plaintext rows during a migration).
    if not value.startswith(ENVELOPE_B64_PREFIX):
        return None

    try:
        # ``base64.b64decode(value, validate=True)`` without its Python wrapper: the same
        # strict decode, and a non-ASCII str raises ValueError there too.
        blob = binascii.a2b_base64(value, strict_mode=True)

    except (binascii.Error, ValueError):
        return None

    return blob if is_envelope(blob) else None


def _parse_envelope(value: Any) -> ParsedEnvelope | None:
    """Parse a stored field value as a Forze envelope, or ``None`` when it is not one.

    :raises CoreException: ``validation`` when the value is an envelope (magic present)
        but malformed — the error :func:`~forze.base.crypto.parse_envelope` raises.
    """

    if not isinstance(value, str) or (blob := _maybe_envelope(value)) is None:
        return None

    return parse_envelope(blob)


def _v1_alg_for(suite_id: str) -> str:
    primitive = suite_descriptor(suite_id).primitive
    return {"aes-256-gcm": "AES-256-GCM", "chacha20-poly1305": "ChaCha20-Poly1305"}[primitive]


def envelope_blob(envelope: ParsedEnvelope) -> bytes:
    """The original packed bytes of a parsed envelope (v2 prefix + payload, or v1 repack)."""

    if envelope.associated_prefix:
        return envelope.associated_prefix + envelope.ciphertext

    return pack_envelope(
        EncryptedEnvelope(
            alg=_v1_alg_for(envelope.suite),
            key_id=envelope.key_id,
            key_version=envelope.key_version,
            nonce=envelope.nonce,
            wrapped_dek=envelope.wrapped_dek,
            ciphertext=envelope.ciphertext,
        )
    )


# ....................... #


@runtime_checkable
class _SupportsFieldDecryptSnapshot(Protocol):
    """A field cipher that can snapshot resolved data keys for thread-safe offloaded decrypt."""

    def freeze_decryptor(self, envelopes: Iterable[ParsedEnvelope]) -> FieldCipherPort: ...


class SupportsScopedDecrypt(Protocol):
    """A field cipher whose sync open, and snapshot where it has one, take the call's scope.

    The keyring implements it: its decrypt cache is keyed by scope, so a sync open finds
    a data key only when it names the scope the pre-pass ran under. Discovered with
    :func:`takes_decrypt_scope`, since a runtime protocol check cannot see a keyword.
    """

    def decrypt_envelope_sync(
        self,
        envelope: ParsedEnvelope,
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> bytes: ...

    def freeze_decryptor(
        self,
        envelopes: Iterable[ParsedEnvelope],
        *,
        tenant: TenantIdentity | None = None,
    ) -> FieldCipherPort: ...


def takes_decrypt_scope(cipher: object) -> TypeGuard[SupportsScopedDecrypt]:
    """Whether *cipher* is a :class:`SupportsScopedDecrypt`: its sync open takes ``tenant=``.

    A cipher without it is called as before, and what ``None`` means there stays its own
    contract.
    """

    return _takes_tenant(getattr(cipher, "decrypt_envelope_sync", None))


def _takes_tenant(method: object) -> bool:
    """Whether *method* accepts ``tenant=`` by keyword (a positional-only one does not)."""

    try:
        parameter = inspect.signature(method).parameters.get("tenant")  # type: ignore[arg-type]

    except (TypeError, ValueError):
        return False

    return parameter is not None and parameter.kind in _BY_KEYWORD


_BY_KEYWORD = frozenset({inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY})


@runtime_checkable
class _SupportsEnvelopeDecrypt(Protocol):
    """A field cipher that opens an envelope the codec already parsed (no second parse)."""

    def decrypt_envelope_sync(self, envelope: ParsedEnvelope, *, aad: bytes = b"") -> bytes: ...


@runtime_checkable
class _SupportsSyncPrepass(Protocol):
    """A field cipher that can run the decrypt pre-pass synchronously.

    The keyring implements it; whether the sync path is actually *available* depends on
    the wired KMS (``sync_fill_available`` — ``True`` only for a computation-only key
    backend, i.e. the mock wiring). Decided once at codec construction so the per-row
    decode pays nothing on a real backend.
    """

    def sync_fill_available(self) -> bool: ...

    def ensure_unwrapped_sync(
        self,
        envelopes: Iterable[ParsedEnvelope],
        *,
        tenant: TenantIdentity | None = None,
    ) -> None: ...


@runtime_checkable
class _SupportsDetDecryptSnapshot(Protocol):
    """A deterministic cipher that can snapshot resolved keys for offloaded decrypt."""

    def freeze_decryptor(
        self, tenant: TenantIdentity | None, fields: Iterable[str]
    ) -> DeterministicFieldCipherPort: ...


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class EncryptingModelCodec[T](ModelCodec[T, Any]):
    """A ``ModelCodec`` that encrypts selected fields on the persistence path."""

    inner: ModelCodec[T, Any]
    """The wrapped codec doing the real (de)serialization."""

    cipher: FieldCipherPort
    """Keyring providing the sync fast path and async pre-pass."""

    fields: frozenset[str]
    """Randomized-encrypted field names (not queryable, no equality leak)."""

    tenant_provider: Callable[[], TenantIdentity | None]
    """Returns the active tenant (typically ``ctx.inv_ctx.get_tenant``)."""

    searchable_fields: frozenset[str] = frozenset()
    """Deterministically-encrypted field names: equality-queryable (the filter is
    rewritten to match the ciphertext) at the cost of leaking equality within a
    tenant. Disjoint from :attr:`fields`."""

    deterministic: DeterministicFieldCipherPort | None = None
    """Cipher for :attr:`searchable_fields`; required when that set is non-empty."""

    label: str = DEFAULT_FIELD_LABEL
    """Associated-data namespace, so ciphertext cannot move between aggregates."""

    record_id_field: str | None = None
    """When set (e.g. ``"id"``), the record's value at this field is bound into the
    AAD of every randomized :attr:`fields` ciphertext, so a ciphertext cannot be
    transplanted to a different record (same tenant, same field). Off by default.
    Never applied to :attr:`searchable_fields` — deterministic ciphertext must stay
    record-independent for equality queries to match across rows."""

    reject_plaintext: bool = False
    """Once a field-encryption migration is complete, refuse plaintext on read.

    The decrypt path tolerates a non-envelope value in an encrypted slot so a
    zero-downtime rollout can encrypt in place while legacy rows are still plaintext.
    That tolerance is also a fail-open hole once the backfill is done: an attacker with
    write access could replace a ciphertext with chosen plaintext and have it accepted,
    forfeiting AEAD integrity. Set this ``True`` after backfill to flip the switch:

    - a value present in a :attr:`fields` / :attr:`searchable_fields` slot that is not a
      valid Forze ciphertext raises ``core.crypto.plaintext_rejected`` instead of passing
      through, and
    - record-id binding (:attr:`record_id_field`) stops falling back to the legacy
      id-less AAD, so a pre-binding (id-less) ciphertext is no longer accepted.

    Default ``False`` preserves the migration-tolerant behavior."""

    accept: PlaintextGate = TOLERATE
    """The ``fields:<spec>`` gate: under the deployment's ``reject`` it makes this codec as
    strict as :attr:`reject_plaintext` does, and under ``tolerate`` it counts each tolerated
    value. The stricter of the two wins: a gate that tolerates never loosens
    :attr:`reject_plaintext`."""

    _strict: bool = attrs.field(
        init=False,
        repr=False,
        default=attrs.Factory(
            lambda self: self.reject_plaintext or self.accept.rejects, takes_self=True
        ),
    )
    """Whether a value that is not ciphertext is refused, and the id-less fallback is off."""

    _counts: bool = attrs.field(
        init=False,
        repr=False,
        default=attrs.Factory(lambda self: self.accept.source is not None, takes_self=True),
    )
    """Whether :attr:`accept` names a source, so a tolerated value is counted; the inert
    :data:`TOLERATE` costs a tolerated read nothing."""

    _sync_prepass: bool = attrs.field(
        init=False,
        repr=False,
        default=attrs.Factory(
            lambda self: (
                isinstance(self.cipher, _SupportsSyncPrepass) and self.cipher.sync_fill_available()
            ),
            takes_self=True,
        ),
    )
    """Whether decodes run the decrypt pre-pass synchronously through the cipher.

    ``True`` only when the cipher's key backend is computation-only (the mock wiring),
    where no gateway ever awaits :meth:`prepare_decrypt`; a real backend decides this
    to ``False`` once, at construction, so its per-row decode pays nothing."""

    _opens_envelopes: bool = attrs.field(
        init=False,
        repr=False,
        default=attrs.Factory(
            lambda self: isinstance(self.cipher, _SupportsEnvelopeDecrypt),
            takes_self=True,
        ),
    )
    """Whether the cipher takes the envelope a decode already parsed (decided once)."""

    _scoped_decrypt: bool = attrs.field(
        init=False,
        repr=False,
        default=attrs.Factory(lambda self: takes_decrypt_scope(self.cipher), takes_self=True),
    )
    """Whether the cipher's sync open and snapshot take the tenant as their scope (decided
    once), so the open names the same tenant as the pre-pass and the AAD."""

    # ....................... #

    @property
    def model_type(self) -> type[T]:  # pyright: ignore[reportIncompatibleMethodOverride]
        return self.inner.model_type

    # ....................... #
    # async pre-pass (called by the gateway around the sync codec)

    async def prepare_encrypt(self) -> None:
        """Warm the active data key so a subsequent sync encode does not block."""

        if self.fields:
            await self.cipher.warm(self.tenant_provider())

    async def prepare_decrypt(self, mappings: Sequence[JsonDict]) -> None:
        """Unwrap the data keys named by *mappings*' encrypted fields for sync decode."""

        if not self.fields and not self.searchable_fields:
            return

        by_row = [
            [
                envelope
                for field in self.fields
                if (envelope := _parse_envelope(mapping.get(field))) is not None
            ]
            for mapping in mappings
        ]
        envelopes = [envelope for row in by_row for envelope in row]

        # A sync pre-pass codec counts each row as it decodes it (_sync_fill_for) instead.
        if not self._sync_prepass and (census := current_census()) is not None:
            census.reader(self.label, self.cipher)

            # Per row, so a plaintext value is kept with the id of the row holding it.
            for mapping, row in zip(mappings, by_row, strict=True):
                census.fields(
                    self.label,
                    row,
                    (mapping.get(field) for field in self.fields),
                    item=mapping.get(ID_FIELD),
                )

            self._count_searchable(census, mappings)

        if envelopes:
            # Pass the tenant so the keyring authorizes each envelope's key id against
            # the tenant's own key before unwrapping (confused-deputy guard).
            await self.cipher.ensure_unwrapped(envelopes, tenant=self.tenant_provider())

    # ....................... #
    # field crypto helpers

    def _aad(
        self,
        field: str,
        tenant: TenantIdentity | None,
        *,
        record_id: str | None = None,
    ) -> bytes:
        tenant_id = None if tenant is None else tenant.tenant_id
        base = f"{self.label}|field={field}|tenant={tenant_id}"

        if record_id is not None:
            base += f"|id={record_id}"

        return base.encode("utf-8")

    def _resolve_record_id(self, mapping: JsonDict, record_id: Any) -> str | None:
        """The record id to bind into AAD, or ``None`` when binding is off.

        Prefers an explicit *record_id* (the patch path threads the target pk, since
        a partial update DTO has none) and falls back to the value in *mapping* (the
        full-document and read paths carry it). Raises when binding is on but no id is
        available — e.g. a filter-based bulk update of an id-bound encrypted field,
        which cannot supply a per-record id.
        """

        if self.record_id_field is None:
            return None

        rid = record_id if record_id is not None else mapping.get(self.record_id_field)

        if rid is None:
            raise exc.precondition(
                f"Encrypted field bound to record id cannot be written without one "
                f"({self.record_id_field!r} absent). A filter-based bulk update of an "
                "id-bound encrypted field is unsupported — update records individually.",
                code="core.crypto.record_id_required",
            )

        return str(rid)

    def _require_det(self) -> DeterministicFieldCipherPort:
        if self.deterministic is None:
            raise exc.internal(
                "Searchable fields require a deterministic cipher; none is wired.",
                code="core.crypto.deterministic_missing",
            )

        return self.deterministic

    def _det_encode(
        self,
        tenant: TenantIdentity | None,
        field: str,
        value: Any,
    ) -> str:
        """Deterministic ciphertext (base64) for a value — stable across calls."""

        blob = self._require_det().encrypt(
            tenant=tenant,
            field=field,
            plaintext=orjson.dumps(value),
        )
        return base64.b64encode(blob).decode("ascii")

    def _encrypt_fields(self, mapping: JsonDict, *, record_id: Any = None) -> JsonDict:
        if not self.fields and not self.searchable_fields:
            return mapping

        tenant = self.tenant_provider()
        out = dict(mapping)

        # Resolve the bound id lazily — only when a field is actually encrypted — so a
        # bulk update touching no encrypted field never trips the no-id guard.
        bound_id: Any = _UNSET

        for field in self.fields:
            value = out.get(field, _MISSING)

            if value is _MISSING or value is None:
                continue

            if bound_id is _UNSET:
                bound_id = self._resolve_record_id(mapping, record_id)

            blob = self.cipher.encrypt_sync(
                orjson.dumps(value),
                tenant=tenant,
                aad=self._aad(field, tenant, record_id=bound_id),
            )
            out[field] = base64.b64encode(blob).decode("ascii")

        for field in self.searchable_fields:
            value = out.get(field, _MISSING)

            if value is _MISSING or value is None:
                continue

            out[field] = self._det_encode(tenant, field, value)

        return out

    def encrypt_mapping(self, mapping: JsonDict, *, record_id: Any = None) -> JsonDict:
        """Encrypt the encrypted/searchable fields in a raw property map.

        Public entry for adapters that seal a field-mapping directly rather than a model — e.g.
        graph node/edge properties built from a create/update DTO (distinct from the read
        model). Requires the active data key to be warmed (:meth:`prepare_encrypt`). *record_id*
        binds the row id into the AAD when ``record_id_field`` is set. A no-op when no fields are
        marked for encryption.
        """

        return self._encrypt_fields(mapping, record_id=record_id)

    def decrypt_mapping(self, mapping: JsonDict) -> JsonDict:
        """Decrypt the encrypted/searchable fields in a raw stored row.

        Public entry for the read gateway's projection path: a projection decodes
        with a *different* (plaintext) codec, so the gateway pre-decrypts the raw
        row with this before that decode. Requires the data keys to be warmed
        (the gateway runs :meth:`prepare_decrypt` first). A no-op on rows whose
        marked fields are already plaintext (migration tolerance).
        """

        return self._decrypt_fields(mapping)

    def freeze_for_decrypt(self, rows: Sequence[JsonDict]) -> "EncryptingModelCodec[T] | None":
        """Return a thread-safe copy of this codec for offloaded batch decrypt, or ``None``.

        Resolves every data key and deterministic key these *rows* need on the event loop
        (after :meth:`prepare_decrypt` warmed them) into thread-local snapshots, then swaps in
        decrypt-only frozen ciphers — so the copy's decode/decrypt touch no shared,
        LRU-mutating cipher cache and can run under ``run_cpu_map``. Returns ``None`` when a
        wired cipher cannot snapshot, or when its open takes a scope its snapshot does not
        (the caller then decrypts inline). The copy is decrypt-only; use it for reads, never
        writes.
        """

        if not isinstance(self.cipher, _SupportsFieldDecryptSnapshot):
            return None

        # Only the inline decode's sync pre-pass counts values for a bound census.
        if self._sync_prepass and current_census() is not None:
            return None

        envelopes = [
            envelope
            for mapping in rows
            for field in self.fields
            if (envelope := _parse_envelope(mapping.get(field))) is not None
        ]

        if self._scoped_decrypt:
            # A snapshot that cannot take the scope its open takes: decode inline instead.
            if not _takes_tenant(self.cipher.freeze_decryptor):
                return None

            # The pre-pass just authorized these envelopes under this tenant; the snapshot
            # reads only data keys cached under the same scope.
            frozen_cipher = cast("SupportsScopedDecrypt", self.cipher).freeze_decryptor(
                envelopes, tenant=self.tenant_provider()
            )

        else:
            frozen_cipher = self.cipher.freeze_decryptor(envelopes)

        frozen_det = self.deterministic

        if self.deterministic is not None and self.searchable_fields:
            if not isinstance(self.deterministic, _SupportsDetDecryptSnapshot):
                return None

            frozen_det = self.deterministic.freeze_decryptor(
                self.tenant_provider(), self.searchable_fields
            )

        return attrs.evolve(self, cipher=frozen_cipher, deterministic=frozen_det)

    def _refusal(self, field: str) -> CoreException:
        """Count a refusal and return the error for a non-ciphertext value in an encrypted slot.

        Raised only when :attr:`_strict` (post-migration, or under the deployment's ``reject``):
        a marked field holding a non-ciphertext value is a fail-open plaintext leak, not a
        legacy row to tolerate. Otherwise the caller passes the value, counting it when
        :attr:`_counts`.
        """

        self.accept.refuse()

        return exc.validation(
            f"Encrypted field {field!r} holds a non-ciphertext value while plaintext is "
            "refused (reject_plaintext, or the deployment's reject). Refusing to accept "
            "plaintext in an encrypted field.",
            code="core.crypto.plaintext_rejected",
        )

    def _sync_fill_for(self, mapping: JsonDict) -> dict[str, ParsedEnvelope]:
        """Run the decrypt pre-pass synchronously for *mapping*'s envelopes.

        The synchronous twin of :meth:`prepare_decrypt`, taken only when the cipher
        advertises a computation-only key backend: the same per-envelope tenant
        (key-ownership) authorization runs, so the policy holds on a backend that
        never awaits the async pre-pass. Returns the parsed envelopes by field, so the
        decode opens them without parsing again.
        """

        envelopes = {
            field: envelope
            for field in self.fields
            if (envelope := _parse_envelope(mapping.get(field))) is not None
        }

        if (census := current_census()) is not None:
            census.reader(self.label, self.cipher)
            census.fields(
                self.label,
                list(envelopes.values()),
                (mapping.get(f) for f in self.fields),
                item=mapping.get(ID_FIELD),
            )
            self._count_searchable(census, (mapping,))

        if envelopes:
            cast("_SupportsSyncPrepass", self.cipher).ensure_unwrapped_sync(
                envelopes.values(), tenant=self.tenant_provider()
            )

        return envelopes

    def _count_searchable(self, census: EnvelopeCensus, mappings: Iterable[JsonDict]) -> None:
        """Count *mappings*' searchable values held in plaintext; their ciphertext names no
        suite or key, so it is not counted. The deterministic cipher reports as a reader: a test
        double's makes the census synthetic, whatever key backend the randomized fields use."""

        if self.searchable_fields and self.deterministic is not None:
            census.reader(self.label, self.deterministic)

        for mapping in mappings:
            plaintext = [
                value
                for field in self.searchable_fields
                if (value := mapping.get(field)) is not None and _plaintext_searchable(value)
            ]
            census.fields(self.label, (), plaintext, item=mapping.get(ID_FIELD))

    def _decrypt_fields(self, mapping: JsonDict) -> JsonDict:
        if not self.fields and not self.searchable_fields:
            return mapping

        # Each stored envelope is parsed once: the sync pre-pass hands its parse to the open.
        parsed = self._sync_fill_for(mapping) if self._sync_prepass else None

        out: JsonDict | None = None
        tenant: Any = _UNSET

        for field in self.fields:
            value = mapping.get(field)

            if value is None:
                continue

            envelope = _parse_envelope(value) if parsed is None else parsed.get(field)

            if envelope is None:
                # A marked field holding a non-envelope value: legacy plaintext to
                # tolerate during a rollout, or a fail-open leak to reject post-migration.
                if self._strict:
                    raise self._refusal(field)
                if self._counts:
                    self.accept.admit()
                continue

            if tenant is _UNSET:
                tenant = self.tenant_provider()

            if out is None:
                out = dict(mapping)

            out[field] = orjson.loads(self._decrypt_field(field, tenant, mapping, envelope))

        if self.searchable_fields:
            det = self._require_det()

            for field in self.searchable_fields:
                value = mapping.get(field)

                if value is None:
                    continue

                if not isinstance(value, str):
                    if self._strict:
                        raise self._refusal(field)
                    if self._counts:
                        self.accept.admit()
                    continue

                try:
                    ciphertext = base64.b64decode(value, validate=True)

                except (binascii.Error, ValueError) as error:
                    if self._strict:
                        raise self._refusal(field) from error
                    if self._counts:
                        self.accept.admit()
                    continue  # legacy plaintext

                if tenant is _UNSET:
                    tenant = self.tenant_provider()

                try:
                    raw = det.decrypt(
                        tenant=tenant,
                        field=field,
                        ciphertext=ciphertext,
                    )

                except CoreException as error:
                    if _looks_like_siv_ciphertext(value, ciphertext):
                        # Ciphertext under another key, tenant or field, or altered: surfaced as
                        # itself in either mode, never counted or refused as plaintext.
                        raise

                    # Valid base64 without the ciphertext's shape: plaintext, refused when
                    # strict and otherwise a legacy row.
                    if self._strict:
                        raise self._refusal(field) from error
                    if self._counts:
                        self.accept.admit()
                    continue

                if out is None:
                    out = dict(mapping)

                out[field] = orjson.loads(raw)

        return out if out is not None else mapping

    def _open(
        self,
        envelope: ParsedEnvelope,
        aad: bytes,
        tenant: TenantIdentity | None,
    ) -> bytes:
        if self._scoped_decrypt:
            return cast("SupportsScopedDecrypt", self.cipher).decrypt_envelope_sync(
                envelope, aad=aad, tenant=tenant
            )

        if self._opens_envelopes:
            return cast("_SupportsEnvelopeDecrypt", self.cipher).decrypt_envelope_sync(
                envelope, aad=aad
            )

        # A cipher that only takes bytes gets the envelope re-packed (byte-identical).
        return self.cipher.decrypt_sync(envelope_blob(envelope), aad=aad)

    def _decrypt_field(
        self,
        field: str,
        tenant: TenantIdentity | None,
        mapping: JsonDict,
        envelope: ParsedEnvelope,
    ) -> bytes:
        """Decrypt one randomized-field envelope, tolerating a binding migration.

        With record-id binding on, try the id-bound AAD first; on an AEAD auth
        failure (only) retry with the legacy AAD, so ciphertext written before
        binding was enabled still reads. A transplanted id-bound ciphertext fails
        both AADs and stays rejected; any non-auth failure propagates unchanged.

        When the codec is strict (:attr:`reject_plaintext`, or a gate that rejects), the
        legacy id-less fallback is disabled: a value must authenticate under the id-bound AAD,
        so a pre-binding ciphertext is no longer accepted and the id is mandatory. The fallback
        is never tried there, so its failure is the id-bound one.
        """

        if self.record_id_field is None:
            return self._open(envelope, self._aad(field, tenant), tenant)

        rid = mapping.get(self.record_id_field)

        if rid is not None:
            try:
                return self._open(envelope, self._aad(field, tenant, record_id=str(rid)), tenant)

            except CoreException as error:
                if error.code != _AEAD_AUTH_FAILED_CODE or self._strict:
                    # Strict mode: no legacy downgrade — the value must authenticate
                    # under the id-bound AAD or stay rejected.
                    raise
                # Pre-binding ciphertext: retry the legacy id-less AAD. A transplanted
                # id-bound value fails this too and stays rejected (aead_auth_failed).
                return self._open(envelope, self._aad(field, tenant), tenant)

        # Binding is configured but the record id is absent from this row. Under strict
        # mode the id is mandatory (no id-less fallback); otherwise a legacy (pre-binding)
        # value still reads id-less. Either way, surface the missing id as a clear
        # misconfiguration rather than an opaque tamper error (e.g. a projection that
        # selected the encrypted field but not its id column).
        if self._strict:
            raise self._record_id_required(field)

        try:
            return self._open(envelope, self._aad(field, tenant), tenant)

        except CoreException as error:
            if error.code != _AEAD_AUTH_FAILED_CODE:
                raise
            raise self._record_id_required(field) from error

    def _record_id_required(self, field: str) -> CoreException:
        return exc.precondition(
            f"Cannot decrypt id-bound field {field!r}: its record id field "
            f"({self.record_id_field!r}) is absent from the row — include it in the "
            "projection (or the value predates record-id binding).",
            code="core.crypto.record_id_required",
        )

    # ....................... #
    # query rewrite (deterministic searchable fields)

    def rewrite_filter(self, expr: QueryExpr) -> QueryExpr:
        """Rewrite equality predicates on searchable fields to match the ciphertext.

        Called by the gateway's filter compilation. Recurses through and/or/not and
        replaces the literal in an ``$eq``/``$neq``/``$in``/``$nin`` predicate on a
        searchable field with its deterministic ciphertext; rejects any other
        operator on a searchable field (deterministic encryption supports equality
        only).

        A predicate on a randomized :attr:`fields` member is rejected outright:
        its stored ciphertext is non-deterministic, so comparing it against any
        literal would silently match nothing. The walk therefore runs whenever
        *either* field set is non-empty.
        """

        if not self.searchable_fields and not self.fields:
            return expr

        return self._rewrite_node(expr, self.tenant_provider())

    def _rewrite_node(self, node: QueryExpr, tenant: TenantIdentity | None) -> QueryExpr:
        match node:
            case QueryAnd(items):
                return QueryAnd(tuple(self._rewrite_node(i, tenant) for i in items))

            case QueryOr(items):
                return QueryOr(tuple(self._rewrite_node(i, tenant) for i in items))

            case QueryNot(item):
                return QueryNot(self._rewrite_node(item, tenant))

            case QueryField(name, op, value) if name in self.searchable_fields:
                return self._rewrite_field(name, op, value, tenant)

            case QueryField(name, _op, _value) if name in self.fields:
                raise self._reject_randomized(name)

            case QueryCompare(left, _op, right) if (
                left in self.searchable_fields or right in self.searchable_fields
            ):
                raise exc.precondition(
                    "Field-to-field comparison is not supported on an encrypted "
                    f"searchable field ({left!r} vs {right!r}); only equality against "
                    "a literal.",
                    code="core.crypto.searchable_op_unsupported",
                )

            case QueryCompare(left, _op, right) if left in self.fields or right in self.fields:
                raise self._reject_randomized(left if left in self.fields else right)

            case QueryElem(path, quantifier, inner):
                if path in self.searchable_fields:
                    raise exc.precondition(
                        f"Array-element quantifiers are not supported on encrypted "
                        f"searchable field {path!r}.",
                        code="core.crypto.searchable_op_unsupported",
                    )

                if path in self.fields:
                    raise self._reject_randomized(path)

                # Recurse the element predicate to catch (and reject) any searchable
                # field referenced inside it.
                return QueryElem(path, quantifier, self._rewrite_node(inner, tenant))

            case _:
                return node

    @staticmethod
    def _reject_randomized(name: str) -> CoreException:
        """Build the error for a filter that references a randomized-encrypted field.

        Randomized ciphertext is non-deterministic, so any predicate against it
        would silently match nothing. Fail closed instead — the read-path twin of
        the ``searchable_op_unsupported`` guard above.
        """

        return exc.precondition(
            f"Cannot filter on randomized-encrypted field {name!r}: its stored "
            "ciphertext is non-deterministic, so the predicate would never match. "
            "Mark the field searchable (deterministic) to query it by equality, or "
            "filter on a plaintext field.",
            code="core.crypto.encrypted_field_not_filterable",
        )

    def _det_search(self, tenant: TenantIdentity | None, field: str, value: Any) -> tuple[str, ...]:
        """Base64 ciphertext(s) a stored value could match — both keys during rotation."""

        return tuple(
            base64.b64encode(blob).decode("ascii")
            for blob in self._require_det().search_variants(
                tenant=tenant, field=field, plaintext=orjson.dumps(value)
            )
        )

    def _rewrite_field(
        self,
        name: str,
        op: Any,
        value: Any,
        tenant: TenantIdentity | None,
    ) -> QueryField:
        if op in ("$eq", "$neq"):
            variants = self._det_search(tenant, name, value)

            # Steady state → one ciphertext, keep the equality op. During a rotation
            # overlap a value may sit under either key, so widen to membership so the
            # predicate matches both: $eq → $in, $neq → $nin.
            if len(variants) == 1:
                return QueryField(name, op, variants[0])

            return QueryField(name, "$in" if op == "$eq" else "$nin", variants)

        if op in ("$in", "$nin"):
            return QueryField(
                name,
                op,
                tuple(ct for v in value for ct in self._det_search(tenant, name, v)),
            )

        raise exc.precondition(
            f"Operator {op!r} is not supported on encrypted searchable field "
            f"{name!r}; only equality ($eq/$neq) and membership ($in/$nin).",
            code="core.crypto.searchable_op_unsupported",
        )

    # ....................... #
    # persistence path — encrypts / decrypts

    def encode_persistence_mapping(
        self,
        obj: T,
        *,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> JsonDict:
        if exclude is None:
            exclude = {}
        return self._encrypt_fields(
            self.inner.encode_persistence_mapping(obj, mode=mode, exclude=exclude)
        )

    def encode_persistence_mapping_many(
        self,
        objs: Sequence[T],
        *,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> list[JsonDict]:
        if exclude is None:
            exclude = {}
        return [
            self._encrypt_fields(m)
            for m in self.inner.encode_persistence_mapping_many(objs, mode=mode, exclude=exclude)
        ]

    def encode_persistence_patch(
        self,
        obj: T,
        *,
        record_id: Any = None,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> JsonDict:
        """Encode an update DTO, binding *record_id* into encrypted-field AAD.

        The patch-path analog of :meth:`encode_persistence_mapping`: a partial update
        DTO carries no record id, so the gateway threads the target ``pk`` here. With
        record-id binding off (the default) this is equivalent to
        ``encode_persistence_mapping`` — *record_id* is ignored. The write gateways
        discover this method by duck typing, so plain codecs need not define it.
        """

        if exclude is None:
            exclude = {}
        return self._encrypt_fields(
            self.inner.encode_persistence_mapping(obj, mode=mode, exclude=exclude),
            record_id=record_id,
        )

    def encode_plain_patch(
        self,
        obj: T,
        *,
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> JsonDict:
        """Encode an update DTO without sealing, for a domain update to merge.

        A write gateway merges the patch into the stored (opened) document and seals what it
        then writes (:meth:`encrypt_mapping`); merging sealed fields would put ciphertext into
        typed fields. Duck-typed by the gateways, like :meth:`encode_persistence_patch`.
        """

        return self.inner.encode_persistence_mapping(obj, mode="python", exclude=exclude or {})

    def decode_mapping(
        self,
        data: JsonDict,
        *,
        forbid_extra: bool = False,
        trust_source: bool = False,
    ) -> T:
        return self.inner.decode_mapping(
            self._decrypt_fields(data),
            forbid_extra=forbid_extra,
            trust_source=trust_source,
        )

    def decode_mapping_many(
        self,
        data: Sequence[JsonDict],
        *,
        forbid_extra: bool = False,
        trust_source: bool = False,
    ) -> list[T]:
        return self.inner.decode_mapping_many(
            [self._decrypt_fields(d) for d in data],
            forbid_extra=forbid_extra,
            trust_source=trust_source,
        )

    def decode_mapping_many_batched(
        self,
        data: Sequence[JsonDict],
        *,
        batch_size: int = 2000,
        forbid_extra: bool = False,
        trust_source: bool = False,
    ) -> Iterator[list[T]]:
        # Decrypt one batch at a time so peak memory stays at ~``batch_size`` decrypted
        # rows — decrypting all of ``data`` upfront would defeat the caller's batching.
        for start in range(0, len(data), batch_size):
            chunk = data[start : start + batch_size]
            yield self.inner.decode_mapping_many(
                [self._decrypt_fields(d) for d in chunk],
                forbid_extra=forbid_extra,
                trust_source=trust_source,
            )

    # ....................... #
    # passthrough — no field crypto (events / JSON / transforms / introspection)

    def encode_mapping(
        self,
        obj: T,
        *,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> JsonDict:
        if exclude is None:
            exclude = {}
        return self.inner.encode_mapping(obj, mode=mode, exclude=exclude)

    def encode_mapping_many(
        self,
        objs: Sequence[T],
        *,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> list[JsonDict]:
        if exclude is None:
            exclude = {}
        return self.inner.encode_mapping_many(objs, mode=mode, exclude=exclude)

    def encode_mapping_many_batched(
        self,
        objs: Sequence[T],
        *,
        batch_size: int = 2000,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> Iterator[list[JsonDict]]:
        if exclude is None:
            exclude = {}
        return self.inner.encode_mapping_many_batched(
            objs, batch_size=batch_size, mode=mode, exclude=exclude
        )

    def transform(
        self,
        source: Any,
        *,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> T:
        if exclude is None:
            exclude = {"unset": True}
        return self.inner.transform(source, mode=mode, exclude=exclude)

    def transform_many(
        self,
        sources: Sequence[Any],
        *,
        mode: Literal["json", "python"] = "python",
        exclude: ModelDumpExcludeOptions | None = None,
        update: Sequence[JsonDict] | None = None,
    ) -> list[T]:
        if exclude is None:
            exclude = {"unset": True}
        return self.inner.transform_many(sources, mode=mode, exclude=exclude, update=update)

    @property
    def materialized(self) -> frozenset[str]:
        return self.inner.materialized

    def stored_field_names(self, *, include_computed: bool = True) -> frozenset[str]:
        return self.inner.stored_field_names(include_computed=include_computed)

    def persisted_field_names(self) -> frozenset[str]:
        return self.inner.persisted_field_names()

    def encode_json_bytes(
        self,
        obj: T,
        *,
        exclude: ModelDumpExcludeOptions | None = None,
    ) -> bytes:
        if exclude is None:
            exclude = {}
        return self.inner.encode_json_bytes(obj, exclude=exclude)

    def decode_json_bytes(
        self,
        raw: bytes | str,
        *,
        forbid_extra: bool = False,
        encoding: str = "utf-8",
    ) -> T:
        return self.inner.decode_json_bytes(raw, forbid_extra=forbid_extra, encoding=encoding)


# ....................... #


def encrypting_document_codecs(
    codecs: DocumentCodecs[Any, Any, Any, Any],
    *,
    fields: frozenset[str],
    cipher: FieldCipherPort,
    tenant_provider: Callable[[], TenantIdentity | None],
    label: str,
    searchable_fields: frozenset[str] = frozenset(),
    deterministic: DeterministicFieldCipherPort | None = None,
    record_id_field: str | None = None,
    reject_plaintext: bool = False,
    accept: PlaintextGate = TOLERATE,
) -> DocumentCodecs[Any, Any, Any, Any]:
    """Wrap a document codec bundle so fields are encrypted on the persistence path.

    *fields* are randomized-encrypted; *searchable_fields* are deterministically
    encrypted (equality-queryable). The ``read`` (decrypt-on-read), ``domain``
    (encrypt-on-write) and ``update`` (encrypt-on-patch) codecs are wrapped. The
    ``create`` codec is left untouched — it only transforms create commands into
    domain models, which is then encrypted via ``domain``. ``history`` is left
    plaintext (encrypted-field history is not supported).

    *record_id_field* (e.g. ``"id"``) opts the randomized *fields* into record-id AAD
    binding (transplant resistance); ``None`` keeps the legacy unbound AAD.

    *reject_plaintext* (post-migration) makes the read path refuse a non-ciphertext
    value in an encrypted field and disables the legacy id-less AAD fallback — closing
    the fail-open plaintext tolerance once every row is encrypted. Default ``False``.
    *accept* is the ``fields:<spec>`` gate (see :attr:`EncryptingModelCodec.accept`).
    """

    def _wrap(inner: ModelCodec[Any, Any]) -> EncryptingModelCodec[Any]:
        return EncryptingModelCodec(
            inner=inner,
            cipher=cipher,
            fields=fields,
            tenant_provider=tenant_provider,
            searchable_fields=searchable_fields,
            deterministic=deterministic,
            label=label,
            record_id_field=record_id_field,
            reject_plaintext=reject_plaintext,
            accept=accept,
        )

    return DocumentCodecs(
        read=_wrap(codecs.read),
        domain=_wrap(codecs.domain) if codecs.domain is not None else None,
        create=codecs.create,
        update=_wrap(codecs.update) if codecs.update is not None else None,
        history=codecs.history,
    )
