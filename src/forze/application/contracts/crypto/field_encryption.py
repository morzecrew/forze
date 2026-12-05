"""Field-encryption policy: which record fields are sealed at rest, and how."""

from collections.abc import Iterable
from typing import Any, final

import attrs

from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

# ----------------------- #


def _field_set(value: str | Iterable[str]) -> frozenset[str]:
    """Coerce field names to a frozenset, treating a bare ``str`` as one field name.

    ``frozenset("email")`` would silently iterate the characters (``{'e','m',...}``), leaving
    the intended field unencrypted; a single field name passed as a plain string is the common
    mistake, so it is wrapped into a one-element set instead.
    """

    if isinstance(value, str):
        return frozenset({value})

    return frozenset(value)


# ....................... #


def validate_sealed_by(_instance: Any, attribute: Any, value: str | None) -> None:
    """attrs validator for a reader spec's ``sealed_by``: unset, or a document spec name.

    The same rule as a query field name: a blank or whitespace-only string names nothing.
    """

    if value is not None and (not isinstance(value, str) or not value.strip()):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise exc.configuration(
            f"{attribute.name} must be a non-empty document spec name, got {value!r}."
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class FieldEncryption:
    """Which fields of a record are sealed at rest, and how — one declaration shared by
    every spec (document, search, hub, ...) that reads or writes the same data.

    Encryption is a *persistence* concern, not a domain one: the field names live here, on
    an application-layer policy object, never on the domain or read model. A ``DocumentSpec``
    and the ``SearchSpec`` over the same table point at the *same* policy, so their
    encrypted / searchable sets and record-id binding cannot drift out of sync.
    """

    encrypted: frozenset[str] = attrs.field(factory=frozenset, converter=_field_set)
    """Stored field names to encrypt at rest with **randomized** field-level encryption.

    Confidential: decrypted on full-model reads and on typed (``select_*``) / raw
    (``project_*``) projections that select them, but *not* filterable or sortable. Requires
    a ``KeyringDepKey`` in the deps (e.g. via ``CryptoDepsModule``)."""

    searchable: frozenset[str] = attrs.field(factory=frozenset, converter=_field_set)
    """Stored field names to encrypt **deterministically** so equality queries still work.

    Same plaintext → same ciphertext, so ``$eq``/``$neq``/``$in``/``$nin`` filters are
    transparently rewritten to match the value at rest — no separate blind-index column. The
    trade: deterministic encryption leaks equality/frequency within a tenant, and only
    equality (not range/sort/like) is supported. Disjoint from :attr:`encrypted`. Requires a
    ``DeterministicCipherDepKey`` in the deps."""

    binds_record_id: bool = False
    """Bind the record's ``id`` into the AAD of every :attr:`encrypted` ciphertext.

    Defaults to ``False`` (the AAD already binds field name + tenant). When ``True``, a
    ciphertext additionally cannot be transplanted to a *different record of the same tenant
    and field*. Applies only to randomized :attr:`encrypted` fields (never to
    :attr:`searchable`, whose ciphertext must stay record-independent for equality queries).
    Consequence: a filter-based bulk ``update_matching`` of a bound field is refused (no
    per-record id), and ciphertext written before enabling this still decrypts only without
    the binding."""

    reject_plaintext: bool = False
    """Once a field-encryption migration is complete, refuse plaintext on read.

    Defaults to ``False``: the read path tolerates a non-ciphertext value in a sealed
    slot so a zero-downtime rollout can encrypt in place while legacy rows are still
    plaintext. A searchable value with the shape of its ciphertext (base64 of at least
    17 bytes, not hex digits alone) that fails to authenticate raises even then, so a
    ciphertext under another key, tenant or field never reads as the field's value. The
    tolerance is also a fail-open hole once the backfill is done — an
    attacker with write access could replace a ciphertext with chosen plaintext and have
    it accepted. Set ``True`` after backfill to flip the switch on every plane that
    shares this policy (document, search, analytics, graph):

    - a value in an :attr:`encrypted` or :attr:`searchable` slot that is not a valid
      Forze ciphertext raises ``core.crypto.plaintext_rejected`` instead of passing
      through (including a searchable value that fails authentication), and
    - record-id binding (:attr:`binds_record_id`) stops falling back to the legacy
      id-less AAD, so a pre-binding ciphertext is no longer accepted."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "binds_record_id", "reject_plaintext")

        if overlap := self.encrypted & self.searchable:
            raise exc.configuration(
                f"FieldEncryption declares fields {sorted(overlap)} as both encrypted "
                "(randomized) and searchable (deterministic); the sets must be disjoint.",
            )

    # ....................... #

    @property
    def is_empty(self) -> bool:
        """No fields are sealed — nothing to encrypt or decrypt."""

        return not (self.encrypted or self.searchable)

    # ....................... #

    @property
    def sealed(self) -> frozenset[str]:
        """Every field whose stored value is ciphertext — both halves of the policy.

        The set a backend hands to the query seam so sealed fields are refused as sort keys
        (see :meth:`forbidden_sort_fields` for the why). Both halves, because a *randomized*
        value has no order at all and a *deterministic* one preserves equality but not order.
        """

        return self.encrypted | self.searchable

    # ....................... #

    def validate_fields_exist(self, stored_fields: frozenset[str], *, spec_name: object) -> None:
        """Reject a sealed field name absent from *stored_fields* (a typo footgun).

        A misspelt encrypted/searchable field silently encrypts nothing — the intended column
        stays plaintext at rest — so unknown names are rejected at spec construction against the
        model's stored field names.
        """

        if unknown := sorted((self.encrypted | self.searchable) - stored_fields):
            raise exc.configuration(
                f"FieldEncryption for {spec_name!r} names field(s) {unknown} that are not "
                f"stored fields of the read model {sorted(stored_fields)}. Check for typos."
            )

    # ....................... #

    def sealed_fields_in(self, fields: Iterable[str]) -> list[str]:
        """Of *fields*, the sealed ones — whose stored value is ciphertext.

        Sealing applies to whole top-level columns, so a *nested* path is sealed when its
        **root** segment is: ``contract.ssn`` is sealed when ``contract`` is encrypted (the
        value still lives inside the sealed ciphertext). Shared by every "this field role
        cannot be ciphertext" guard (sort keys, indexed content fields).
        """

        sealed = self.encrypted | self.searchable
        return sorted({field for field in fields if field.split(".", 1)[0] in sealed})

    # ....................... #

    def forbidden_sort_fields(self, fields: Iterable[str]) -> list[str]:
        """Of *fields*, the sealed ones — which have no order at rest and can't be sort keys.

        A randomized :attr:`encrypted` ciphertext is unordered and a deterministic
        :attr:`searchable` one supports equality only; sorting on either is meaningless and a
        keyset cursor would leak its raw value in the token. Root-aware for nested paths
        (see :meth:`sealed_fields_in`).
        """

        return self.sealed_fields_in(fields)
