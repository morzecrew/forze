"""SQLite dependency module and lifecycle step."""

from collections.abc import Collection, Iterable
from typing import Any, Final, final

import attrs

from forze.application.contracts.counter import CounterAdminDepKey, CounterDepKey, CounterSpec
from forze.application.contracts.crypto import (
    PLAINTEXT_REJECTED_CODE,
    BytesCipherPort,
    KeyManagementDepKey,
    KeyRef,
    KeyringDepKey,
    LockableKeyManagementPort,
    SuiteId,
    plaintext_gate,
)
from forze.application.contracts.deps import DepKey, Deps, DepsModule, merge_deps, routed_constant
from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentQueryDepKey,
    DocumentSpec,
)
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.series import (
    SeriesAdminDepKey,
    SeriesCommandDepKey,
    SeriesQueryDepKey,
    SeriesSpec,
)
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution import ExecutionContext
from forze.application.execution.domain import domain_dispatcher_provider
from forze.application.execution.lifecycle.builtin import ClientShutdownHook
from forze.application.execution.series import series_engine
from forze.application.integrations.crypto import (
    UnreadableItem,
    VerifyReport,
    observe_envelopes,
)
from forze.application.integrations.crypto.census import classify
from forze.application.integrations.document import DocumentCache
from forze.application.integrations.document.cache import shared_fill_registry
from forze.application.integrations.series import SeriesEngine, unopenable
from forze.base.exceptions import CoreException, exc

from ...adapters.counters import SqliteCounter, SqliteCountersFile, _check_counter_payload
from ...adapters.documents import (
    SqliteDocumentAdapter,
    SqliteDocumentsFile,
    SqliteReadGateway,
    SqliteWriteGateway,
)
from ...adapters.series import SqliteSeriesFile
from ...adapters.txmanager import SqliteTxManager
from ...kernel.client import SqliteClient, safe_file_stem
from ...kernel.payload import decode_payload
from ...kernel.sealed import (
    ROW_UNREADABLE_CODE,
    STORE_UNOPENABLE_CODE,
    TOKEN_KEY_SIZE,
    ResealReport,
    ref_id,
)

# ----------------------- #

SqliteClientDepKey = DepKey[SqliteClient]("sqlite_client")
"""Key the :class:`SqliteClient` is registered under."""

SQLITE_CLIENT_CAPABILITY: Final = "sqlite.client"
"""Capability :func:`sqlite_lifecycle_step` provides: a step requiring it starts after that step
and stops before the client closes."""

# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableSqliteSeries:
    """Builds a series' ports over its file under the client's directory."""

    client: SqliteClient

    # ....................... #

    def __call__(self, context: ExecutionContext, spec: SeriesSpec) -> SeriesEngine:
        client = self.client
        rows = client.store(
            str(spec.name),
            SqliteSeriesFile,
            lambda path: SqliteSeriesFile(client=client, path=path),
        )

        return series_engine(context, spec, rows)


# ....................... #


def _keys(
    context: ExecutionContext, what: str
) -> tuple[BytesCipherPort, LockableKeyManagementPort | None]:
    """The keyring every row is sealed by, and the key manager whose locks re-arm the probe.

    :raises CoreException: ``configuration`` (``core.crypto.payload_cipher_missing``) when no
        keyring is wired: the store has no unsealed mode.
    """

    deps = context.deps

    if not deps.exists(KeyringDepKey):
        raise exc.configuration(
            f"{what} seals every row, but no keyring is wired. Register a CryptoDepsModule.",
            code="core.crypto.payload_cipher_missing",
        )

    kms = deps.provide(KeyManagementDepKey) if deps.exists(KeyManagementDepKey) else None

    return deps.provide(KeyringDepKey), kms if isinstance(kms, LockableKeyManagementPort) else None


# ....................... #


def documents_file(client: SqliteClient, store: str) -> SqliteDocumentsFile:
    """The store's documents file, ``<store>.db``, kept by the client."""

    return client.store(
        store, SqliteDocumentsFile, lambda path: SqliteDocumentsFile(client=client, path=path)
    )


# ....................... #


def counters_file(client: SqliteClient, store: str) -> SqliteCountersFile:
    """The store's counters file, ``<store>.counters.db``, kept by the client."""

    return client.store(
        f"{store}.counters",
        SqliteCountersFile,
        lambda path: SqliteCountersFile(client=client, path=path),
    )


# ....................... #


async def reseal_sqlite_store(context: ExecutionContext, *, store: str = "state") -> ResealReport:
    """Re-seal a store's live documents and counters files under the keyring's current key.

    Resolves the cipher and lockable key manager like the store's ports do, takes the
    documents file ``<store>.db`` and counters file ``<store>.counters.db`` through the
    client's kept stores (sharing its connections and locks), and returns their combined
    report. A missing file is left missing.

    :param context: The execution context holding the SQLite client and keyring.
    :param store: The store's file stem.
    :returns: The combined :class:`ResealReport` of both files.
    :raises CoreException: ``configuration`` (``core.crypto.payload_cipher_missing``) when no
        keyring is wired; the keyring's ``core.crypto.locked`` while keys are locked; a
        key-id or infrastructure error; ``unavailable``
        (``sqlite_store_unopenable``) for a file that does not open.
    """

    cipher, lockable = _keys(context, f"SQLite store {store!r}")
    client = context.deps.provide(SqliteClientDepKey)
    documents = documents_file(client, store)
    counters = counters_file(client, store)
    documents_report = await documents.reseal(cipher, lockable)
    counters_report = await counters.reseal(cipher, lockable)

    return ResealReport(
        resealed=documents_report.resealed + counters_report.resealed,
        unreadable=documents_report.unreadable + counters_report.unreadable,
    )


# ....................... #


def _row_unopenable(error: BaseException) -> bool:
    """Whether a row's decrypt failure says the row itself does not open."""

    return unopenable(error) or getattr(error, "code", None) == "core.crypto.key_id_unauthorized"


async def verify_sqlite_store(
    context: ExecutionContext,
    *,
    store: str = "state",
    suites: Collection[SuiteId],
    key: KeyRef,
) -> VerifyReport:
    """Read-only census of a store's documents, counters and token keys against a target.

    Writes nothing: a missing file is skipped and existing files are opened only in read-only
    transactions. Each token key, document row and counter row is classified into the envelope
    census and decrypted, so a row under the old key shows as ``off_target`` and a damaged or
    undecodable row is listed by its ref hex and error code.

    :param context: The execution context holding the SQLite client and keyring.
    :param store: The store's file stem.
    :param suites: The suites every envelope must name.
    :param key: The key every envelope must name; a ``None`` version accepts any version.
    """

    cipher, _ = _keys(context, f"SQLite store {store!r}")
    client = context.deps.provide(SqliteClientDepKey)
    documents = documents_file(client, store)
    counters = counters_file(client, store)
    read = 0
    unreadable: list[UnreadableItem] = []
    plaintext: list[UnreadableItem] = []

    with observe_envelopes() as census:
        for file, kind in ((documents, "documents"), (counters, "counters")):
            if not file.path.exists():
                continue

            async with file.transaction(read_only=True):
                sealed = await file.sealed_key()

                if sealed is None:
                    continue

                token_surface = f"{file.stem}:token_key"
                census.reader(token_surface, cipher)
                key_obs = classify(token_surface, sealed)
                census.count(token_surface, key_obs)
                read += 1
                token_key: bytes | None = None

                if key_obs == "plaintext":
                    plaintext.append(UnreadableItem(id=token_surface, code=PLAINTEXT_REJECTED_CODE))
                else:
                    try:
                        opened = await cipher.decrypt(
                            sealed, tenant=None, aad=file.aad("token_key")
                        )

                    except CoreException as error:
                        if not _row_unopenable(error):
                            raise
                        unreadable.append(
                            UnreadableItem(
                                id=token_surface,
                                code=getattr(error, "code", ROW_UNREADABLE_CODE),
                            )
                        )
                    else:
                        if len(opened) != TOKEN_KEY_SIZE:
                            unreadable.append(
                                UnreadableItem(id=token_surface, code=STORE_UNOPENABLE_CODE)
                            )
                        else:
                            token_key = opened

                if kind == "documents":
                    rows = await file.fetch(
                        lambda conn: conn.execute(
                            "SELECT spec, ref, blob FROM documents ORDER BY spec, ref"
                        ).fetchall()
                    )

                    for spec, ref, blob in rows:
                        surface = spec if isinstance(spec, str) else repr(spec)
                        ref_text = ref.hex() if isinstance(ref, bytes) else repr(ref)
                        census.reader(surface, cipher)
                        read += 1

                        if (
                            not isinstance(spec, str)
                            or not isinstance(ref, bytes)
                            or not isinstance(blob, bytes)
                        ):
                            unreadable.append(UnreadableItem(id=ref_text, code=ROW_UNREADABLE_CODE))
                            continue

                        observation = classify(surface, blob)
                        census.count(surface, observation)

                        if observation == "plaintext":
                            plaintext.append(
                                UnreadableItem(id=ref_text, code=PLAINTEXT_REJECTED_CODE)
                            )
                            continue

                        if token_key is None:
                            unreadable.append(UnreadableItem(id=ref_text, code=ROW_UNREADABLE_CODE))
                            continue

                        try:
                            record_id = ref_id(token_key, spec, ref)

                        except Exception as error:
                            if (
                                not isinstance(error, ValueError)
                                and type(error).__name__ != "InvalidTag"
                            ):
                                raise
                            unreadable.append(UnreadableItem(id=ref_text, code=ROW_UNREADABLE_CODE))
                            continue

                        try:
                            payload = await cipher.decrypt(
                                blob,
                                tenant=None,
                                aad=file.aad("doc", spec, str(record_id)),
                            )

                        except CoreException as error:
                            if not _row_unopenable(error):
                                raise
                            unreadable.append(
                                UnreadableItem(
                                    id=ref_text,
                                    code=getattr(error, "code", ROW_UNREADABLE_CODE),
                                )
                            )
                            continue

                        try:
                            decode_payload(payload)

                        except ValueError:
                            unreadable.append(UnreadableItem(id=ref_text, code=ROW_UNREADABLE_CODE))
                else:
                    rows = await file.fetch(
                        lambda conn: conn.execute(
                            "SELECT spec, ref, blob FROM counters ORDER BY spec, ref"
                        ).fetchall()
                    )

                    for spec, ref, blob in rows:
                        surface = (
                            f"counters:{spec}" if isinstance(spec, str) else f"counters:{spec!r}"
                        )
                        ref_text = ref.hex() if isinstance(ref, bytes) else repr(ref)
                        census.reader(surface, cipher)
                        read += 1

                        if (
                            not isinstance(spec, str)
                            or not isinstance(ref, bytes)
                            or not isinstance(blob, bytes)
                        ):
                            unreadable.append(UnreadableItem(id=ref_text, code=ROW_UNREADABLE_CODE))
                            continue

                        observation = classify(surface, blob)
                        census.count(surface, observation)

                        if observation == "plaintext":
                            plaintext.append(
                                UnreadableItem(id=ref_text, code=PLAINTEXT_REJECTED_CODE)
                            )
                            continue

                        try:
                            payload = await cipher.decrypt(
                                blob,
                                tenant=None,
                                aad=file.aad("counter", spec, ref.hex()),
                            )

                        except CoreException as error:
                            if not _row_unopenable(error):
                                raise
                            unreadable.append(
                                UnreadableItem(
                                    id=ref_text,
                                    code=getattr(error, "code", ROW_UNREADABLE_CODE),
                                )
                            )
                            continue

                        try:
                            _check_counter_payload(payload)

                        except ValueError:
                            unreadable.append(UnreadableItem(id=ref_text, code=ROW_UNREADABLE_CODE))

    return VerifyReport(
        suites=frozenset(suites),
        key=key,
        read=read,
        unreadable_items=tuple(unreadable),
        envelopes=census.envelopes,
        plaintext=census.plaintext.total(),
        plaintext_items=tuple(plaintext),
        hooked=bool(census.surfaces),
        synthetic=census.synthetic,
    )


@final
@attrs.define(slots=True, kw_only=True)
class SqliteStoreAdmin:
    """App-supplied admin for a :class:`~forze_kits.aggregates.crypto_migration.SqliteSurface`."""

    store: str = "state"

    async def reseal(self, context: ExecutionContext) -> ResealReport:
        """Re-seal the store's documents and counters files under the keyring's current key."""

        return await reseal_sqlite_store(context, store=self.store)

    async def verify(
        self,
        context: ExecutionContext,
        *,
        suites: Collection[SuiteId],
        key: KeyRef,
    ) -> VerifyReport:
        """Verify the store's documents, counters and token keys under *suites* and *key*."""

        return await verify_sqlite_store(context, store=self.store, suites=suites, key=key)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableSqliteDocument:
    """Builds a spec's document ports over the store's documents file.

    Refused when the port is built: a spec with history or field encryption (the row is
    sealed whole already), and a context with no keyring. A spec declaring a storage guarantee
    is refused when it resolves, since this store keeps none.
    """

    client: SqliteClient
    store: str = "state"

    # ....................... #

    def __call__(
        self, context: ExecutionContext, spec: DocumentSpec[Any, Any, Any, Any]
    ) -> SqliteDocumentAdapter[Any, Any, Any, Any]:
        name = str(spec.name)

        if spec.history_enabled:
            raise exc.configuration(
                f"Document {name!r} keeps history; the SQLite document store has none.",
                code="sqlite_document_history_unsupported",
            )

        if spec.encryption is not None and not spec.encryption.is_empty:
            raise exc.configuration(
                f"Document {name!r} encrypts fields; the SQLite document store seals each row "
                "whole, so declare no field encryption on it.",
                code="sqlite_document_field_encryption_unsupported",
            )

        cipher, lockable = _keys(context, f"Document {name!r}")
        file = documents_file(self.client, self.store)
        codecs = spec.resolved_codecs
        shared: dict[str, Any] = {
            "client": file,
            "spec_name": name,
            "cipher": cipher,
            "lockable": lockable,
            "filter_limits": spec.filter_limits,
        }
        read: SqliteReadGateway[Any] = SqliteReadGateway(
            model_type=spec.read,
            codec=codecs.read,
            lenient_read_fields=spec.resolved_lenient_read_fields,
            **shared,
        )
        write: SqliteWriteGateway[Any, Any, Any] | None = None

        if spec.write is not None:
            if codecs.domain is None or codecs.create is None:
                raise exc.internal("Document write codecs require a domain and a create codec")

            write = SqliteWriteGateway(
                model_type=spec.write["domain"],
                codec=codecs.domain,
                lenient_read_fields=spec.write_omit_fields,
                create_codec=codecs.create,
                update_codec=codecs.update,
                update_cmd_type=spec.write.get("update_cmd"),
                write_omit_fields=spec.write_omit_fields,
                unique_indexes=tuple(index for index in spec.required_indexes if index.unique),
                **shared,
            )

        cache = context.cache(spec.cache) if spec.cache is not None else None
        # Rows are deployment-wide, so cached bodies are keyed and sealed with no tenant; they
        # are sealed by the keyring, as the rows are, so a cache never holds a document in clear.
        document_cache = DocumentCache[Any](
            read_model_type=read.model_type,
            document_name=spec.name,
            fill_registry=shared_fill_registry(context.background_owners, name),
            cache=cache,
            after_commit=context.tx_ctx.run_or_defer if cache is not None else None,
            cache_spec=spec.cache,
            tenant_key=lambda: None,
            read_codec=read.read_codec,
            cipher=cipher,
            accept=plaintext_gate(context.deps, f"cache:{spec.name}"),
            cipher_tenant=lambda: None,
        )

        if cache is not None:
            context.background_owners.register(document_cache)

        return SqliteDocumentAdapter(
            spec=spec,
            read_gw=read,
            write_gw=write,
            document_cache=document_cache,
            dispatcher_provider=domain_dispatcher_provider(context),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableSqliteTx:
    """Builds the transaction manager of the store's documents file."""

    client: SqliteClient
    store: str = "state"

    # ....................... #

    def __call__(self, context: ExecutionContext) -> SqliteTxManager:
        cipher, lockable = _keys(context, f"SQLite store {self.store!r}")

        return SqliteTxManager(
            file=documents_file(self.client, self.store), cipher=cipher, lockable=lockable
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableSqliteCounter:
    """Builds a spec's counter and counter admin ports over ``<store>.counters.db``."""

    client: SqliteClient
    store: str = "state"

    # ....................... #

    def __call__(self, context: ExecutionContext, spec: CounterSpec) -> SqliteCounter:
        cipher, lockable = _keys(context, f"Counter {str(spec.name)!r}")
        file = counters_file(self.client, self.store)

        return SqliteCounter(file=file, spec_name=str(spec.name), cipher=cipher, lockable=lockable)


# ....................... #


def _names(value: str | Iterable[str]) -> frozenset[str]:
    """Route names, taking a single string as one name rather than as its characters."""

    return frozenset({value}) if isinstance(value, str) else frozenset(value)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SqliteDepsModule(DepsModule):
    """Registers the SQLite client, the series it stores, one file per series, and a store of
    documents and transactions in ``<store>.db`` with its counters in ``<store>.counters.db``.

    A store is the app's own: one process writes it. Its files are created ``0600`` under the
    client's directory, and every document row is sealed by the keyring.
    """

    client: SqliteClient
    """The client; close it with :func:`sqlite_lifecycle_step`."""

    series: frozenset[str] = attrs.field(default=frozenset(), converter=_names)
    """Names of the series routes stored here; each must be a safe file name, and no two may
    differ only in case. A single string is one name."""

    store: str = "state"
    """The store's file stem: documents in ``<store>.db``. A safe file name."""

    documents: frozenset[str] = attrs.field(default=frozenset(), converter=_names)
    """Document routes served by ``<store>.db``. A single string is one name."""

    counters: frozenset[str] = attrs.field(default=frozenset(), converter=_names)
    """Counter routes served by ``<store>.counters.db``. A single string is one name."""

    tx: frozenset[str] = attrs.field(default=frozenset(), converter=_names)
    """Transaction routes whose manager is ``<store>.db``'s. A single string is one name."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        folded: set[str] = set()

        for name in sorted(self.series):
            if safe_file_stem(name).casefold() in folded:
                raise exc.configuration(
                    f"SQLite series names differ only in case: {name!r}",
                    code="sqlite_store_name_case_clash",
                )

            folded.add(name.casefold())

        # A series named like a store file would be that file, kept as another kind.
        files = {self.store.casefold(), f"{self.store}.counters".casefold()}
        clash = files & {name.casefold() for name in self.series}

        if clash:
            raise exc.configuration(
                f"SQLite series {sorted(clash)[0]!r} is named like one of the store's files",
                code="sqlite_store_kind_clash",
            )

        safe_file_stem(self.store)
        # The counters file's name is longer, so a store name near the limit fails there first.
        safe_file_stem(f"{self.store}.counters")

    # ....................... #

    def __call__(self) -> Deps:
        series = ConfigurableSqliteSeries(client=self.client)
        documents = ConfigurableSqliteDocument(client=self.client, store=self.store)
        counters = ConfigurableSqliteCounter(client=self.client, store=self.store)
        tx = ConfigurableSqliteTx(client=self.client, store=self.store)
        series_bindings: list[tuple[DepKey[Any], Any]] = [
            (SeriesCommandDepKey, series),
            (SeriesQueryDepKey, series),
            (SeriesAdminDepKey, series),
        ]
        document_bindings: list[tuple[DepKey[Any], Any]] = [
            (DocumentQueryDepKey, documents),
            (DocumentCommandDepKey, documents),
        ]

        return merge_deps(
            Deps.plain({SqliteClientDepKey: self.client}),
            routed_constant(self.series, bindings=series_bindings),
            routed_constant(self.documents, bindings=document_bindings),
            routed_constant(
                self.counters, bindings=[(CounterDepKey, counters), (CounterAdminDepKey, counters)]
            ),
            routed_constant(self.tx, bindings=[(TransactionManagerDepKey, tx)]),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SqliteShutdownHook(ClientShutdownHook):
    """Closes the SQLite client's connections and worker thread."""

    dep_key: DepKey[Any] = attrs.field(default=SqliteClientDepKey, init=False)


# ....................... #


def sqlite_lifecycle_step(name: str = "sqlite_lifecycle") -> LifecycleStep:
    """A lifecycle step that closes the SQLite client on shutdown; files open on first use.

    It provides :data:`SQLITE_CLIENT_CAPABILITY`, which
    :func:`~forze_sqlite.execution.sqlite_counter_purge_lifecycle_step` requires.
    """

    return LifecycleStep(
        id=name, shutdown=SqliteShutdownHook(), provides=(SQLITE_CLIENT_CAPABILITY,)
    )
