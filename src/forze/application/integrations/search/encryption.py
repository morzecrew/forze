"""Shared field-encryption resolution for search adapters.

Every search backend — external index (Meilisearch) or in-place over an encrypted
document table (Postgres FTS/vector, Mongo text/vector) — uses this to wrap a
:class:`SearchSpec`'s read codec with an :class:`EncryptingModelCodec`, so encrypted
fields are decrypted out of search results (and, for an external index, sealed on upsert).

The wrapped codec binds the spec's ``sealed_by`` document name (the default field-encryption
label when unset) and the policy's record-id binding into the AAD, so an in-place search that
names the document reproduces the document write's configuration and decrypts the document's
own ciphertext. The spec's ``encryption`` policy must therefore be the same as the underlying
``DocumentSpec.encryption`` — :func:`assert_search_encryption_parity` is that rule, enforced.
An external index seals its own ciphertext, so it refuses ``sealed_by``
(:func:`refuse_index_sealed_by`).
"""

from collections.abc import Callable, Mapping
from enum import StrEnum
from typing import Any, Protocol, cast

import attrs

from forze.application.contracts.crypto import (
    TOLERATE,
    DeterministicFieldCipherPort,
    FieldCipherPort,
    FieldEncryption,
    KeyringPort,
    PlaintextGate,
)
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.search import SEARCH_ENCRYPTION_WIRING_CODE, SearchSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.integrations.crypto import (
    DEFAULT_FIELD_LABEL,
    EncryptingModelCodec,
    decrypt_rows,
)
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict
from forze.base.serialization import ModelCodec
from forze.domain.constants import ID_FIELD

# ----------------------- #

_WIRING_CODE = SEARCH_ENCRYPTION_WIRING_CODE

_NO_ENCRYPTION = FieldEncryption()
"""The canonical "nothing is sealed" policy.

``None`` and an empty :class:`FieldEncryption` are the same declaration — both seal zero
fields — so they must compare equal. Normalizing here keeps the parity check on *policy*
rather than on how the author happened to spell its absence.
"""


def search_spec_encrypts(spec: object) -> bool:
    """Whether a search/hub spec declares non-empty field encryption.

    Drives snapshot sealing: a route that decrypts confidential fields into its result models
    must seal those models in the snapshot store too (else the at-rest re-exposure the document
    sealing prevents reappears in the snapshot). Federated routes seal when **any** member does.
    """

    encryption = getattr(spec, "encryption", None)
    return encryption is not None and not encryption.is_empty


def reject_encrypted_sort_fields(
    sorts: Mapping[str, Any] | None,
    *,
    encryption: FieldEncryption | None,
    spec_name: str | StrEnum,
) -> None:
    """Refuse a sort key that names an encrypted or searchable field.

    A field-encrypted column has no usable order at rest: a ``encrypted`` (randomized)
    ciphertext is unordered, and a ``searchable`` (deterministic) ciphertext supports
    equality only — never range/sort. Sorting on either is therefore meaningless, and worse,
    keyset cursors carry the last row's *raw* sort value (the ciphertext, base64'd JSON, not
    sealed) in the cursor token — exposing confidential field values to anyone inspecting the
    token. Reject such sorts fail-closed at the query seam so the leak and the latent
    no-op-sort bug both close.
    """

    if not sorts or encryption is None:
        return

    if forbidden := encryption.forbidden_sort_fields(sorts):
        raise exc.precondition(
            f"Sorting on field-encrypted field(s) {forbidden} is not allowed for "
            f"{spec_name!r}: encrypted (randomized) and searchable (deterministic) "
            "fields have no order at rest and cannot be used as sort keys.",
            code="core.search.encrypted_sort_field",
        )


def resolve_snapshot_cipher(*, encrypted: bool, keyring: KeyringPort | None) -> KeyringPort | None:
    """Cipher for sealing snapshot records, fail-closed when one is required but unwired.

    A route that field-encrypts must not silently snapshot plaintext, so an encrypted route
    without a wired keyring raises rather than degrading to ``cipher=None``. Returns ``None``
    (plaintext snapshot) only when the route does not encrypt.
    """

    if not encrypted:
        return None

    if keyring is None:
        raise exc.configuration(
            "A search route's result snapshot requires field encryption but no keyring is "
            "wired. Register a CryptoDepsModule or clear the route's encryption.",
            code="core.search.snapshot_encryption_wiring",
        )

    return keyring


def refuse_index_sealed_by(spec: SearchSpec[Any], *, backend: str) -> None:
    """Refuse ``sealed_by`` on a search index that seals its own ciphertext.

    An external index (Meilisearch, or the mock's index write path) is fed the decrypted read
    model and re-seals it under the search label; binding a document's name instead would
    re-label every write and leave the index's existing ciphertext unreadable.
    """

    if spec.sealed_by is not None:
        raise exc.configuration(
            f"{backend} search {spec.name!r} sets sealed_by={spec.sealed_by!r}, but this "
            "index seals its own fields; sealed_by is for in-place search over a document's "
            "table. Leave it unset.",
            code=_WIRING_CODE,
        )


class _EncryptableReadSpec(Protocol):
    """A search spec that can declare field encryption (``SearchSpec``/``HubSearchSpec``)."""

    @property
    def name(self) -> str | StrEnum: ...
    @property
    def encryption(self) -> FieldEncryption | None: ...
    @property
    def sealed_by(self) -> str | None: ...
    @property
    def resolved_read_codec(self) -> ModelCodec[Any, Any]: ...


def resolve_search_read_codec_spec[S: _EncryptableReadSpec](
    spec: S,
    *,
    keyring: FieldCipherPort | None,
    deterministic: DeterministicFieldCipherPort | None,
    tenant_provider: Callable[[], TenantIdentity | None],
    accept: PlaintextGate = TOLERATE,
) -> S:
    """Return *spec* with its read codec wrapped for field encryption, or unchanged.

    Fail-closed: declaring encrypted/searchable fields without the matching cipher wired
    raises rather than silently returning ciphertext.
    """

    encryption = spec.encryption
    if encryption is None or encryption.is_empty:
        return spec

    if keyring is None:
        raise exc.configuration(
            f"SearchSpec {spec.name!r} declares encrypted/searchable fields but no keyring "
            "is wired. Register a CryptoDepsModule or clear the encrypted fields.",
            code=_WIRING_CODE,
        )

    if encryption.searchable and deterministic is None:
        raise exc.configuration(
            f"SearchSpec {spec.name!r} declares searchable fields but no deterministic "
            "cipher is wired (CryptoDepsModule(deterministic_root=...)).",
            code=_WIRING_CODE,
        )

    wrapped = EncryptingModelCodec(
        inner=spec.resolved_read_codec,
        cipher=keyring,
        fields=encryption.encrypted,
        searchable_fields=encryption.searchable,
        deterministic=deterministic,
        tenant_provider=tenant_provider,
        label=spec.sealed_by or DEFAULT_FIELD_LABEL,
        record_id_field=ID_FIELD if encryption.binds_record_id else None,
        reject_plaintext=encryption.reject_plaintext,
        accept=accept,
    )

    # ``spec`` is always a concrete attrs spec (SearchSpec / HubSearchSpec) at runtime;
    # the Protocol bound just can't express "is an attrs class" to evolve's signature.
    return cast(S, attrs.evolve(cast(Any, spec), read_codec=wrapped))


async def decrypt_search_rows(
    codec: ModelCodec[Any, Any], rows: list[JsonDict]
) -> tuple[list[JsonDict], ModelCodec[Any, Any]]:
    """Decrypt sealed fields in raw search rows **once**, before any decode.

    Every search read path (offset, cursor, ...) calls this right after fetching rows, so
    the spec model, a custom ``return_type``, and raw field projections all receive
    plaintext. A thin search-named alias over the shared :func:`decrypt_rows` primitive.
    """

    return await decrypt_rows(codec, rows)


def _policy(encryption: FieldEncryption | None) -> FieldEncryption:
    return _NO_ENCRYPTION if encryption is None else encryption


def _sealed(encryption: FieldEncryption) -> frozenset[str]:
    return encryption.encrypted | encryption.searchable


def assert_search_encryption_parity(
    *,
    document: DocumentSpec[Any, Any, Any, Any],
    search: SearchSpec[Any],
) -> None:
    """Fail closed unless *search* declares the **same** field-encryption policy as *document*.

    A search index over a document aggregate is fed the aggregate's own read model — the
    decrypted, in-memory one. The index's codec is what re-seals it, and it seals exactly
    what ``SearchSpec.encryption`` names. So a field the document seals but the search spec
    omits is written to the external index (Meilisearch) **in clear**: the document's own
    sealing is intact and the leak is entirely in the drift between the two declarations. For
    in-place search (Postgres / Mongo over the encrypted table) the same drift breaks
    decryption instead — the AAD no longer reproduces the document write's.

    The two specs are two projections of one policy, so parity is the rule. Every seam that
    holds both specs must therefore assert it — the ``AggregateKit`` declaration, the two
    index-sync bindings, and the rebuild sweep — because a seam that holds both is the only
    place the rule *can* be checked at all, and a new one that forgot to would re-open the
    leak on its own. Declaring no encryption is parity too, however it is spelled: ``None``
    and an empty ``FieldEncryption()`` seal the same zero fields, so a plain unencrypted
    aggregate passes.

    A ``sealed_by`` on *search* must name *document*: an in-place search over this document's
    table that binds another name would refuse every sealed row.
    """

    if search.sealed_by is not None and search.sealed_by != str(document.name):
        raise exc.configuration(
            f"Search spec {search.name!r} is sealed_by {search.sealed_by!r} but searches "
            f"document spec {document.name!r}, whose ciphertext is bound to its own name. "
            f"Set sealed_by={str(document.name)!r}, or leave it unset for an external index.",
            code="search_encryption_parity_mismatch",
        )

    document_policy = _policy(document.encryption)
    search_policy = _policy(search.encryption)

    if document_policy == search_policy:
        return

    doc_sealed = _sealed(document_policy)
    search_sealed = _sealed(search_policy)

    # The two field sets can drift in either direction, and the two drifts are different
    # failures: the document's extras leak, the search spec's extras cannot be produced. Only
    # when neither set has extras is the disagreement down to the policy flags.
    leaked = doc_sealed - search_sealed
    unbacked = search_sealed - doc_sealed
    reasons: list[str] = []

    if leaked:
        reasons.append(
            f"fields sealed on the document but not on the search spec: {sorted(leaked)} — "
            f"they would be written to the index in clear"
        )

    if unbacked:
        reasons.append(
            f"fields sealed on the search spec but not on the document: {sorted(unbacked)} — "
            f"the document stores them in plaintext, so sealing them only on the index cannot "
            f"be reproduced from the read model"
        )

    if not reasons:
        reasons.append(
            f"the field sets agree ({sorted(doc_sealed)}) but the policies differ "
            f"(binds_record_id / reject_plaintext / encrypted-vs-searchable split)"
        )

    detail = "; ".join(reasons)

    raise exc.configuration(
        f"Search spec {search.name!r} and document spec {document.name!r} declare different "
        f"field encryption, but the index is fed the document's decrypted read model: "
        f"{detail}. Point both specs at the same FieldEncryption policy object.",
        code="search_encryption_parity_mismatch",
    )
