"""Shared field-encryption resolution for warehouse analytics adapters.

Every analytics backend (Postgres, ClickHouse, BigQuery, DuckDB, mock) uses this to wrap an
:class:`AnalyticsSpec`'s read & ingest codecs with an :class:`EncryptingModelCodec`, so
encrypted columns are sealed on ingest and decrypted out of every read path.

Encrypted analytics columns are **confidential, not analyzable**: randomized ciphertext has
no numeric/linguistic structure, so it cannot be aggregated, grouped, or range-filtered — only
stored and returned. Encrypt columns you carry but never query (e.g. PII alongside the
dimensions/measures). ``binds_record_id`` binds each row's ``id`` like the document port, so
it is accepted only with ``sealed_by`` (rows the plane ingests have no stable id).
"""

from collections.abc import Callable
from typing import Any, Literal

import attrs
from pydantic import BaseModel

from forze.application.contracts.analytics import ANALYTICS_ENCRYPTION_WIRING_CODE, AnalyticsSpec
from forze.application.contracts.crypto import (
    TOLERATE,
    DeterministicFieldCipherPort,
    FieldCipherPort,
    PlaintextGate,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.integrations.crypto import (
    DEFAULT_FIELD_LABEL,
    EncryptingModelCodec,
)
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict
from forze.base.serialization import ModelCodec, enum_values
from forze.domain.constants import ID_FIELD

# ----------------------- #

_WIRING_CODE = ANALYTICS_ENCRYPTION_WIRING_CODE


def resolve_analytics_codecs_spec(
    spec: AnalyticsSpec[Any, Any],
    *,
    keyring: FieldCipherPort | None,
    deterministic: DeterministicFieldCipherPort | None,
    tenant_provider: Callable[[], TenantIdentity | None],
    accept: PlaintextGate = TOLERATE,
) -> AnalyticsSpec[Any, Any]:
    """Return *spec* with its read & ingest codecs wrapped for field encryption, or unchanged.

    Fail-closed: declaring encrypted/searchable fields without the matching cipher wired
    raises rather than silently persisting / returning plaintext.
    """

    encryption = spec.encryption
    if encryption is None or encryption.is_empty:
        return spec

    if keyring is None:
        raise exc.configuration(
            f"AnalyticsSpec {spec.name!r} declares encrypted/searchable fields but no keyring "
            "is wired. Register a CryptoDepsModule or clear the encrypted fields.",
            code=_WIRING_CODE,
        )

    if encryption.searchable and deterministic is None:
        raise exc.configuration(
            f"AnalyticsSpec {spec.name!r} declares searchable fields but no deterministic "
            "cipher is wired (CryptoDepsModule(deterministic_root=...)).",
            code=_WIRING_CODE,
        )

    def _wrap(inner: ModelCodec[Any, Any]) -> EncryptingModelCodec[Any]:
        return EncryptingModelCodec(
            inner=inner,
            cipher=keyring,
            fields=encryption.encrypted,
            searchable_fields=encryption.searchable,
            deterministic=deterministic,
            tenant_provider=tenant_provider,
            # A spec with sealed_by has no ingest (refused at construction), so only reads
            # of a document's table ever take the document's label.
            label=spec.sealed_by or DEFAULT_FIELD_LABEL,
            # Only with sealed_by (validate_analytics_spec): the document row's id, bound as the
            # document port binds it. Id-bound ciphertext in a row without it is refused.
            record_id_field=ID_FIELD if encryption.binds_record_id else None,
            reject_plaintext=encryption.reject_plaintext,
            accept=accept,
        )

    read_codec = _wrap(spec.resolved_read_codec)
    ingest_codec = _wrap(ic) if (ic := spec.resolved_ingest_codec) is not None else None

    return attrs.evolve(spec, read_codec=read_codec, ingest_codec=ingest_codec)


# ....................... #


async def encode_ingest_payloads(
    ingest_codec: ModelCodec[Any, Any],
    rows: list[Any],
    *,
    mode: Literal["json", "python"] = "python",
) -> list[JsonDict]:
    """Encode ingest *rows* to property maps, sealing encrypted columns when the codec encrypts.

    Shared by every backend's ``append`` path: when *ingest_codec* is an encrypting codec it is
    warmed once and rows go through ``encode_persistence_mapping`` (which seals the fields); a
    plain codec keeps the existing ``encode_mapping`` behaviour unchanged. Rows must be
    instances of the ingest model (or any ``BaseModel``, re-decoded through the codec).

    **The caller picks *mode*, because the right answer is a property of the transport, not of
    the rows.** An ingest row is not JSON — it is a row of typed warehouse columns, and how a
    ``UUID`` or a ``datetime`` should be spelled depends entirely on what carries it there:

    - ``"python"`` (the default) keeps them as Python objects, which is what a driver that binds
      values natively wants — Postgres (psycopg) and ClickHouse (clickhouse-connect) both map
      them straight onto a ``UUID`` / ``DateTime64`` / ``Decimal`` column, and handing those
      drivers strings instead would be a lossy round-trip through the column's own parser. An
      ``Enum`` member is the exception: it becomes its value, as in a document row.
    - ``"json"`` is for a backend whose transport **is** JSON. BigQuery's streaming insert is an
      HTTP ``insertAll`` — the client hands the row map to a JSON serializer, which cannot encode
      a ``UUID``, a ``datetime`` or a ``Decimal`` at all, so those rows raised ``TypeError``
      before the request was ever sent. BigQuery accepts RFC-3339 strings for ``TIMESTAMP`` and
      decimal strings for ``NUMERIC``, so the JSON encode is exactly what that wire wants.

    A single default for both would be wrong for one of them, which is why this is a parameter
    and not a decision made here.
    """

    # ``prepare_encrypt`` is the encrypting-codec discriminator (only ``EncryptingModelCodec``
    # defines it). ``encode_persistence_mapping`` is *not* — it is a base ``ModelCodec`` method
    # present on every codec, so it cannot tell encrypting from plain; gating on it would route
    # plain ingest through the persistence path too. The two are always co-present on the
    # encrypting codec, so the ``encrypts`` branch below safely calls the latter.
    prepare_encrypt = getattr(ingest_codec, "prepare_encrypt", None)
    encrypts = prepare_encrypt is not None
    if prepare_encrypt is not None:
        await prepare_encrypt()

    # Another model's row is fresh input, not stored data: it is normalized without the field
    # decryption (and its plaintext gate) that the encrypting codec's decode applies.
    normalize: ModelCodec[Any, Any] = (
        ingest_codec.inner if isinstance(ingest_codec, EncryptingModelCodec) else ingest_codec
    )
    out: list[JsonDict] = []
    for row in rows:
        if isinstance(row, ingest_codec.model_type):
            model = row
        elif isinstance(row, BaseModel):
            model = normalize.decode_mapping(row.model_dump())
        else:
            raise exc.internal("Analytics ingest rows must be Pydantic model instances.")

        encoded = (
            ingest_codec.encode_persistence_mapping(model, mode=mode)
            if encrypts
            else ingest_codec.encode_mapping(model, mode=mode)
        )

        # No driver binds an ``Enum`` member as its value: psycopg writes a plain one's name and
        # clickhouse-connect refuses it. A document row holds the value, so the ingest row does.
        out.append(enum_values(encoded) if mode == "python" else encoded)

    return out
