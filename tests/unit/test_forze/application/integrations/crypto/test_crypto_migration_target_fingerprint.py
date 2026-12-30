"""#1242: full target-config fingerprint on resume and explicit verify scope."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from enum import Enum
from types import MappingProxyType, SimpleNamespace
from typing import Any

import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.resilience import BackoffStrategy, RetryStrategy
from forze.application.execution import CryptoDepsModule
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.testing import context_from_deps
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    CryptoMigrationRecordCreate,
    CryptoMigrationStartRequestDTO,
    DocumentSurface,
    MigrationRecordStore,
    crypto_migration_record_spec,
)
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    DurableKitsDepsModule,
    DurableScheduler,
)
from forze_mock import MockDepsModule, MockKeyManagement, MockState
from tests.support.crypto_migration_conformance import (
    WHOLE,
    PersonCreate,
    mock_documents,
    to_update,
)

NEW = KeyRef(key_id="new")
OLD = KeyRef(key_id="old")
RECORD_SPEC = crypto_migration_record_spec()


def _crypto(current: KeyRef, previous: KeyRef | None = None) -> Any:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(current, previous_key_ref=previous),
    )()


def _ctx(state: MockState, durable: Any = None) -> Any:
    deps = [MockDepsModule(state=state)()]
    if durable is not None:
        deps.append(durable)
    return context_from_deps(*deps)


def _driver(surfaces: list[Any]) -> CryptoMigrationDriver:
    return CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
        max_concurrency=2,
        retry=RetryStrategy(
            max_attempts=2,
            backoff=BackoffStrategy(
                base=timedelta(milliseconds=1),
                max=timedelta(milliseconds=2),
                jitter="none",
            ),
            retry_on=frozenset({ExceptionKind.THROTTLED}),
        ),
    )


def _durable_stack() -> tuple[DurableFunctionRegistry, DurableFunctionRunner, Any]:
    registry = DurableFunctionRegistry()
    runner = DurableFunctionRunner(registry=registry)
    scheduler = DurableScheduler()
    return registry, runner, DurableKitsDepsModule(runner=runner, scheduler=scheduler)()


def _store(ctx: Any) -> MigrationRecordStore:
    return MigrationRecordStore(
        query=ctx.document.query(RECORD_SPEC),
        command=ctx.document.command(RECORD_SPEC),
    )


async def _seed_old(state: MockState, count: int = 2) -> None:
    old_people = mock_documents(state, crypto=_crypto(OLD))
    for n in range(count):
        await old_people.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))


class _FailsUpdate:
    def __init__(self, inner: Any) -> None:
        self.inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def update(self, *a: Any, **kw: Any) -> Any:
        raise exc.infrastructure("boom")


# ....................... #


async def test_poc_a_migration_resume_refuses_changed_surface_config() -> None:
    """#1242: resume must refuse a target surface config change, not only suite/key."""

    state = MockState()
    await _seed_old(state)
    new_people = mock_documents(state, crypto=_crypto(NEW, OLD))
    registry, _runner, durable_deps = _durable_stack()
    ctx = _ctx(state, durable_deps)
    first = _driver(
        [
            DocumentSurface(
                name="people",
                query=new_people,
                command=_FailsUpdate(new_people),
                to_update=to_update,
                chunk_size=10,
            )
        ]
    )
    first.register(registry)
    started = await first.start(ctx, CryptoMigrationStartRequestDTO(migration_id="poc-a"))
    assert started.status == "failed"

    resume = _driver(
        [
            DocumentSurface(
                name="people",
                query=new_people,
                command=new_people,
                to_update=to_update,
                chunk_size=5,
            )
        ]
    )

    with pytest.raises(CoreException) as caught:
        await resume.execute(ctx, "poc-a")

    assert caught.value.code == "crypto_migration.resume_target_mismatch"


# #1242 target-config fingerprint


from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationVerifyRequestDTO,
    ExpirySurface,
    NoPathSurface,
    ObjectSurface,
    SeriesSurface,
)


def _base_surfaces() -> list[Any]:
    return [
        DocumentSurface(
            name="people",
            query=object(),
            command=object(),
            to_update=lambda doc: doc,
            filters={"a": 1},
            chunk_size=10,
            owner="deployment",
        ),
        ObjectSurface(name="files", query=object(), command=object(), prefix=None, page_size=100),
        SeriesSurface(name="series", admin=object(), chunk_size=500),
        ExpirySurface(
            name="expiry",
            owner="ops",
            retention=timedelta(days=1),
            last_value_at=datetime(2026, 1, 1, tzinfo=UTC),
            old_suite_used=True,
        ),
        NoPathSurface(name="backups", owner="ops", old_suite_used=True),
    ]


def _mutations() -> list[tuple[str, dict[str, Any]]]:
    return [
        ("suites", {"suites": frozenset({WHOLE, "fzev1/chacha20-poly1305"})}),
        ("key_id", {"key": KeyRef(key_id="other")}),
        ("key_version", {"key": KeyRef(key_id="new", version="v2")}),
        ("surface_added", {"surfaces": lambda s: [*s, NoPathSurface(name="extra", owner="ops")]}),
        ("surface_removed", {"surfaces": lambda s: s[:-1]}),
        ("surface_name", {"surfaces": lambda s: _replace_surface(s, 0, name="persons")}),
        ("surface_owner", {"surfaces": lambda s: _replace_surface(s, 0, owner="ops")}),
        ("doc_chunk_size", {"surfaces": lambda s: _replace_surface(s, 0, chunk_size=11)}),
        ("doc_filters", {"surfaces": lambda s: _replace_surface(s, 0, filters={"a": 2})}),
        ("obj_prefix", {"surfaces": lambda s: _replace_surface(s, 1, prefix="bucket/")}),
        ("obj_page_size", {"surfaces": lambda s: _replace_surface(s, 1, page_size=101)}),
        ("series_chunk_size", {"surfaces": lambda s: _replace_surface(s, 2, chunk_size=501)}),
        (
            "expiry_retention",
            {"surfaces": lambda s: _replace_surface(s, 3, retention=timedelta(days=2))},
        ),
        (
            "expiry_last_value_at",
            {
                "surfaces": lambda s: _replace_surface(
                    s, 3, last_value_at=datetime(2026, 2, 1, tzinfo=UTC)
                )
            },
        ),
        (
            "expiry_old_suite_used",
            {"surfaces": lambda s: _replace_surface(s, 3, old_suite_used=False)},
        ),
        ("nopath_owner", {"surfaces": lambda s: _replace_surface(s, 4, owner="sre")}),
        (
            "nopath_old_suite_used",
            {"surfaces": lambda s: _replace_surface(s, 4, old_suite_used=False)},
        ),
    ]


def _replace_surface(surfaces: list[Any], index: int, **changes: Any) -> list[Any]:
    import attrs

    updated = list(surfaces)
    updated[index] = attrs.evolve(updated[index], **changes)
    return updated


def _driver_from(
    *,
    surfaces: list[Any] | None = None,
    suites: frozenset[Any] | None = None,
    key: KeyRef | None = None,
) -> CryptoMigrationDriver:
    return CryptoMigrationDriver(
        surfaces=tuple(surfaces if surfaces is not None else _base_surfaces()),
        suites=suites if suites is not None else frozenset({WHOLE}),
        key=key if key is not None else NEW,
        record_spec=RECORD_SPEC,
        max_concurrency=1,
        retry=_driver([]).retry,
    )


class _PinColor(Enum):
    RED = "red"


WHEN = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
DOCUMENT_SURFACE_PIN = "sha256-c1:98345aa06245f8fa809ae8309704be14c4c8d028062e9ee882e7fc8e586b1b48"
OBJECT_SURFACE_PIN = "sha256-c1:246516430d4ed501cb21e8ed1fc9b0689e8c311986005b1e08ff67a3db9e2a51"
SERIES_SURFACE_PIN = "sha256-c1:eddf87942d96f5e5ea6e6a84bec9eec662ef5f2719291244932bc2ab3f4d8114"
EXPIRY_SURFACE_PIN = "sha256-c1:48bb8ffec1efe2cc4dba25249adab1e86594bcb53936f8769aba9e9b46c4e3ca"
NOPATH_SURFACE_PIN = "sha256-c1:3f1d35b975b10665e51c36e7035035b6fad782681bf9cc123fbb4ffa4ce0c75c"


def test_existing_non_sqlite_surface_fingerprints_stay_byte_identical() -> None:
    cases = [
        (
            DocumentSurface(
                name="docs",
                query=object(),
                filters={
                    "when": WHEN,
                    "delta": timedelta(seconds=7),
                    "color": _PinColor.RED,
                    "keys": {3, 1, 2},
                },
            ),
            DOCUMENT_SURFACE_PIN,
        ),
        (
            ObjectSurface(name="objects", query=object(), prefix="a/b", page_size=50),
            OBJECT_SURFACE_PIN,
        ),
        (SeriesSurface(name="series", admin=object(), chunk_size=25), SERIES_SURFACE_PIN),
        (
            ExpirySurface(
                name="expiry",
                owner="sre",
                retention=timedelta(days=30),
                last_value_at=WHEN,
                old_suite_used=False,
            ),
            EXPIRY_SURFACE_PIN,
        ),
        (
            NoPathSurface(name="nopath", owner="sre", old_suite_used=True),
            NOPATH_SURFACE_PIN,
        ),
    ]
    for surface, pin in cases:
        assert (
            _driver_from(surfaces=[surface], key=KeyRef(key_id="k2"))._target_fingerprint() == pin
        )


@pytest.mark.parametrize(
    ("label", "mutation"),
    _mutations(),
    ids=[label for label, _ in _mutations()],
)
async def test_a2_fingerprint_changes_and_resume_refuses_each_target_config_delta(
    label: str, mutation: dict[str, Any]
) -> None:
    base = _driver_from()
    base_fingerprint = base._target_fingerprint()
    kwargs: dict[str, Any] = {}
    for key, value in mutation.items():
        kwargs[key] = value(_base_surfaces()) if callable(value) else value
    mutated = _driver_from(**kwargs)
    assert mutated._target_fingerprint() != base_fingerprint, label

    state = MockState()
    await _seed_old(state, 1)
    ctx = _ctx(state)
    store = _store(ctx)
    await store.create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id="prop",
            status="failed",
            reason="rotation",
            target_suite=WHOLE,
            target_key_id=NEW.key_id,
            target_fingerprint=base_fingerprint,
            surfaces=[{"name": "people", "surface_class": "rewrite"}],
            updated_at=datetime.now(UTC),
        )
    )

    with pytest.raises(CoreException) as caught:
        await mutated.execute(ctx, "prop")

    assert caught.value.code == "crypto_migration.resume_target_mismatch"


async def test_a2_legacy_row_falls_back_to_two_fields_with_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import forze_kits.aggregates.crypto_migration.driver as driver_module

    warnings: list[tuple[str, dict[str, Any]]] = []
    fake_logger = SimpleNamespace(
        warning=lambda event, **kw: warnings.append((event, kw)),
        info=lambda *a, **k: None,
        debug=lambda *a, **k: None,
    )
    monkeypatch.setattr(driver_module, "logger", fake_logger)

    state = MockState()
    await _seed_old(state, 1)
    new_people = mock_documents(state, crypto=_crypto(NEW, OLD))
    ctx = _ctx(state)
    store = _store(ctx)
    await store.create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id="legacy",
            status="failed",
            reason="rotation",
            target_suite=WHOLE,
            target_key_id=NEW.key_id,
            surfaces=[{"name": "people", "surface_class": "rewrite"}],
            updated_at=datetime.now(UTC),
        )
    )
    resume = _driver(
        [
            DocumentSurface(
                name="people",
                query=new_people,
                command=new_people,
                to_update=to_update,
                chunk_size=5,
            )
        ]
    )

    await resume.execute(ctx, "legacy")

    row = await store.find_migration("legacy")
    assert row is not None and row.status == "completed"
    assert row.target_fingerprint is None
    assert any("no target fingerprint" in event for event, _ in warnings)


async def test_a2_legacy_row_still_refuses_suite_or_key_change() -> None:
    state = MockState()
    await _seed_old(state, 1)
    new_people = mock_documents(state, crypto=_crypto(NEW, OLD))
    ctx = _ctx(state)
    store = _store(ctx)
    await store.create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id="legacy-bad",
            status="failed",
            reason="rotation",
            target_suite=WHOLE,
            target_key_id=OLD.key_id,
            surfaces=[{"name": "people", "surface_class": "rewrite"}],
            updated_at=datetime.now(UTC),
        )
    )
    driver = _driver(
        [
            DocumentSurface(
                name="people",
                query=new_people,
                command=new_people,
                to_update=to_update,
            )
        ]
    )
    with pytest.raises(CoreException) as caught:
        await driver.execute(ctx, "legacy-bad")
    assert caught.value.code == "crypto_migration.resume_target_mismatch"


# #1242 mapping canonicalization


def test_a2_mapping_proxy_and_nested_mappings_canonicalize_by_content() -> None:
    def driver_with(filters: Any) -> CryptoMigrationDriver:
        surface = DocumentSurface(
            name="people",
            query=object(),
            command=object(),
            to_update=lambda doc: doc,
            filters=filters,
        )
        return _driver_from(surfaces=[surface])

    forward = MappingProxyType(
        {
            "$values": MappingProxyType({"tenant": "a", "enabled": True}),
            "nested": {"z": 1, "a": MappingProxyType({"y": 2, "x": 3})},
        }
    )
    reversed_order = MappingProxyType(
        {
            "nested": {"a": MappingProxyType({"x": 3, "y": 2}), "z": 1},
            "$values": MappingProxyType({"enabled": True, "tenant": "a"}),
        }
    )
    plain = {
        "$values": {"tenant": "a", "enabled": True},
        "nested": {"z": 1, "a": {"y": 2, "x": 3}},
    }

    assert (
        driver_with(forward)._target_fingerprint()
        == driver_with(reversed_order)._target_fingerprint()
    )
    assert driver_with(forward)._target_fingerprint() == driver_with(plain)._target_fingerprint()


def test_a2_canonical_handles_all_supported_value_shapes() -> None:
    import attrs

    from forze_kits.aggregates.crypto_migration.driver import _canonical

    @attrs.define
    class Sample:
        x: int = 1

    class Payload(BaseModel):
        a: int = 1

    class Color(Enum):
        RED = "red"

    assert _canonical(None) is None
    assert _canonical(True) is True
    assert _canonical(datetime(2026, 1, 1, tzinfo=UTC)) == "2026-01-01T00:00:00+00:00"
    assert _canonical(timedelta(seconds=5)) == 5.0
    assert _canonical(Color.RED) == "red"
    assert _canonical(MappingProxyType({"b": 2, "a": 1})) == {"a": 1, "b": 2}
    assert _canonical([1, {"b": 2}]) == [1, {"b": 2}]
    assert _canonical((1, {"b": 2})) == [1, {"b": 2}]
    assert _canonical({2, 1}) == [1, 2]
    assert _canonical(frozenset({2, 1})) == [1, 2]
    assert _canonical(Sample()) == {"x": 1}
    assert _canonical(Payload()) == {"a": 1}
    fallback = _canonical(SimpleNamespace(value=1))
    assert fallback.startswith("types.SimpleNamespace:namespace(value=1)")


# ....................... #
# #1242 verify verdict scope


async def test_a3_verify_verdict_carries_selected_scope_only() -> None:
    state = MockState()
    await _seed_old(state, 1)
    new_people = mock_documents(state, crypto=_crypto(NEW, OLD))
    ctx = _ctx(state)
    driver = _driver(
        [
            DocumentSurface(
                name="people",
                query=new_people,
                command=new_people,
                to_update=to_update,
                chunk_size=10,
            ),
            NoPathSurface(name="backups", owner="ops"),
        ]
    )

    verdict = await driver.verify(ctx, CryptoMigrationVerifyRequestDTO(surfaces=["people"]))

    assert verdict.scope == "selected"
    assert [surface.name for surface in verdict.surfaces] == ["people"]


# ....................... #
