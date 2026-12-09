"""``forze crypto inventory``: what a composition reports, and nothing it must not.

Compositions live in ``tests.support.crypto_inventory``; a test that needs one of its own puts it
in that module's ``target`` (and ``specs_target``) slot for one run.
"""

from __future__ import annotations

import base64
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("typer")

from pydantic import BaseModel
from typer.testing import CliRunner, Result

from forze.application.contracts.crypto import (
    COMPATIBLE,
    CryptoEvidence,
    CryptoEvidenceDepKey,
    CryptoPolicy,
    CryptoPolicyDepKey,
    CryptoPurpose,
    CryptoRequirement,
    DataKey,
    KeyRef,
    LegacyPlaintext,
    PlaintextAcceptance,
    StaticKeyDirectory,
    SuiteId,
)
from forze.application.contracts.deps import DepKey, Deps
from forze.application.contracts.document import DocumentQueryDepKey
from forze.application.contracts.graph import (
    GraphEdgeDirectionality,
    GraphEdgeEndpoint,
    GraphEdgeSpec,
    GraphModuleSpec,
    GraphNodeSpec,
)
from forze.application.contracts.inventory import SpecRegistry
from forze.application.contracts.search import SearchQueryDepKey, SearchResultSnapshotDepKey
from forze.application.contracts.transport import (
    TlsFloor,
    TransportEvidence,
    TransportLeg,
    TransportPolicy,
)
from forze.application.execution import (
    CryptoDepsModule,
    DepsRegistry,
    FrozenDepsRegistry,
    WiringFinding,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.crypto import ENVELOPE_B64_PREFIX
from forze_cli.app import app
from forze_kms.local import LocalKeyManagement
from forze_mock import MockKeyManagement
from tests.support import crypto_inventory as support

pytestmark = pytest.mark.unit

runner = CliRunner()

_SUPPORT = "tests.support.crypto_inventory"

# ----------------------- #


def _run(deps: str = "from_modules", *extra: str) -> Result:
    return runner.invoke(app, ["crypto", "inventory", "--deps", f"{_SUPPORT}:{deps}", *extra])


def _inventory(deps: str = "from_modules", *extra: str) -> dict[str, Any]:
    result = _run(deps, "--json", *extra)

    assert result.exit_code == 0, result.output

    return json.loads(result.stdout)


def _of(
    monkeypatch: pytest.MonkeyPatch,
    registry: Any,
    *extra: str,
    specs: Any = None,
) -> dict[str, Any]:
    monkeypatch.setattr(support, "target", registry)
    monkeypatch.setattr(support, "specs_target", specs)

    if specs is not None:
        extra = (*extra, "--specs", f"{_SUPPORT}:specs_target")

    return _inventory("target", *extra)


def _records(document: dict[str, Any], surface: str) -> list[dict[str, Any]]:
    return [r for r in document["records"] if r["surface"] == surface]


def _one(document: dict[str, Any], surface: str, purpose: str) -> dict[str, Any]:
    (record,) = [r for r in _records(document, surface) if r["purpose"] == purpose]

    return record


def _sealed(document: dict[str, Any], surface: str, purpose: str) -> dict[str, Any]:
    """The record of *surface*'s sealed field set under *purpose*, beside its whole-payload one."""

    (record,) = [r for r in _records(document, surface) if r["purpose"] == purpose and r["fields"]]

    return record


class _SilentBackend:
    """A key backend of the application's own, which reports nothing about itself."""

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        raise AssertionError("not called")

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        raise AssertionError("not called")


class _Reporter:
    """A provider of the application's own that reports crypto evidence and nothing else."""

    def __init__(self, *records: CryptoEvidence) -> None:
        self.records = records

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return self.records


def _reporting(*records: CryptoEvidence, policy: CryptoPolicy | None = None) -> DepsRegistry:
    deps: dict[DepKey[Any], Any] = {DepKey[_Reporter]("app.reporter"): _Reporter(*records)}

    if policy is not None:
        deps[CryptoPolicyDepKey] = policy

    return DepsRegistry.from_deps(Deps.plain(deps))


def _keyring(**fields: Any) -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=fields.pop("kms", None) or LocalKeyManagement(keys={"k": b"M" * 32}),
        directory=StaticKeyDirectory(KeyRef(key_id="k")),
        **fields,
    )


# ....................... #


def test_a_composition_lists_each_component_and_sealed_surface() -> None:
    document = _inventory("from_modules", "--specs", f"{_SUPPORT}:specs")

    assert document["format"] == "forze.crypto.inventory/v1"
    assert document["policy"] == {"name": "compatible/1", "mode": "report"}
    assert [
        (r["surface"], r["purpose"], r["suite"], r["evidence"]) for r in document["records"]
    ] == [
        ("authn.api_key", "bearer_secret", "unknown", "configured"),
        ("authn.api_key", "mac", "unknown", "configured"),
        ("counter:visits", "aead_storage", "unknown", "unknown"),
        ("crypto.deterministic", "deterministic", "fzsiv1/aes-256-siv", "configured"),
        ("crypto.keyring/fzec1", "aead_storage", "fzec1/aes-256-gcm", "configured"),
        ("crypto.keyring/fzev1", "aead_storage", "fzev1/aes-256-gcm", "configured"),
        ("crypto.kms.local", "key_wrap", "kms/local-v2", "configured"),
        # Whether a backend seals the whole row is its configuration: SQLite does by default.
        ("document:notes", "aead_storage", "unknown", "unknown"),
        ("document:notes", "aead_storage", "fzev1/aes-256-gcm", "configured"),
        ("document:notes", "deterministic", "fzsiv1/aes-256-siv", "configured"),
        # How every encrypting decoder treats a value that is not ciphertext.
        ("plaintext:*", "aead_storage", "fzev1/aes-256-gcm", "configured"),
        ("search:notes_search", "aead_storage", "fzev1/aes-256-gcm", "configured"),
        ("search:notes_search", "deterministic", "fzsiv1/aes-256-siv", "configured"),
        ("storage:attachments", "aead_storage", "unknown", "unknown"),
    ]

    encrypted = _sealed(document, "document:notes", "aead_storage")
    searchable = _one(document, "document:notes", "deterministic")

    assert (encrypted["fields"], encrypted["record_bound"]) == (["secret"], True)
    assert (searchable["fields"], searchable["record_bound"]) == (["email"], False)
    assert searchable["leakage"] == ["equality", "length"]
    assert encrypted["provider_namespace"] == "AesGcmAead"
    assert _one(document, "crypto.kms.local", "key_wrap")["provider_namespace"] == "forze_kms.local"
    assert encrypted["findings"] == [
        {"requirement": "aead_storage", "status": "pass", "reason": "satisfied"}
    ]
    # A component record carries no field set.
    assert _one(document, "crypto.kms.local", "key_wrap")["fields"] is None
    # No evidence counts key versions, so no record states a count.
    assert {r["key_count"] for r in document["records"]} == {"unknown"}
    assert document["findings"] == []
    assert document["exceptions"] == []
    assert document["posture_findings"] == []


def test_identity_evidence_appears_through_the_core_protocol() -> None:
    # forze_cli may not import forze_identity; the authn module's records still appear,
    # read from the frozen registry through the core evidence protocol.
    document = _inventory("from_modules")

    assert [r["purpose"] for r in _records(document, "authn.api_key")] == ["bearer_secret", "mac"]


@pytest.mark.parametrize("wired", ["from_deps", "frozen"])
def test_modules_and_built_deps_print_the_same_inventory(wired: str) -> None:
    specs = ("--specs", f"{_SUPPORT}:specs")

    assert _inventory(wired, *specs) == _inventory("from_modules", *specs)


def test_a_backend_reported_twice_is_listed_once() -> None:
    frozen = support.from_modules.freeze()

    assert frozen.crypto_assessment is not None

    reported = [r for r in frozen.crypto_assessment.evidence if r.component == "crypto.kms.local"]

    # The backend and the keyring holding it both report the backend.
    assert len(reported) == 2
    assert len(_records(_inventory("from_modules"), "crypto.kms.local")) == 1


def test_records_are_ordered_and_stable() -> None:
    first, second = _run("from_modules", "--json"), _run("from_modules", "--json")

    assert first.stdout == second.stdout

    records = json.loads(first.stdout)["records"]

    assert [(r["surface"], r["purpose"]) for r in records] == sorted(
        (r["surface"], r["purpose"]) for r in records
    )


def test_records_tied_on_surface_and_purpose_print_in_one_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # One component and purpose reported by two implementations, registered in either order.
    a, b = (
        CryptoEvidence(component="app.x", purpose=CryptoPurpose.MAC, implementation=name)
        for name in ("impl-a", "impl-b")
    )
    printed = [_of(monkeypatch, _reporting(*order)) for order in ((a, b), (b, a))]

    assert printed[0] == printed[1]
    assert [r["provider_namespace"] for r in printed[0]["records"]] == ["impl-a", "impl-b"]


# ....................... #


def test_a_surface_nothing_reports_reads_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    # A keyring with no deterministic root: the searchable set has nothing to report through.
    registry = DepsRegistry.from_modules(_keyring(), support.backend)
    document = _of(monkeypatch, registry, specs=support.specs)
    searchable = _one(document, "document:notes", "deterministic")

    unobserved = ("suite", "provider_namespace", "evidence", "leakage", "synthetic", "limitations")

    # Nothing observed it, so nothing says whether a test double did or what limits it.
    assert {k: searchable[k] for k in unobserved} == {
        "suite": "unknown",
        "provider_namespace": "unknown",
        "evidence": "unknown",
        "leakage": "unknown",
        "synthetic": None,
        "limitations": None,
    }
    whole = _one(document, "counter:visits", "aead_storage")

    assert {k: whole[k] for k in unobserved} == {k: searchable[k] for k in unobserved}
    assert (searchable["fields"], searchable["findings"]) == (["email"], [])
    # The encrypted set still reports through the keyring.
    assert _sealed(document, "document:notes", "aead_storage")["suite"] == "fzev1/aes-256-gcm"


def _wired(wiring: str, *modules: Any) -> DepsRegistry:
    if wiring == "modules":
        return DepsRegistry.from_modules(*modules)

    if wiring == "deps":
        return DepsRegistry.from_deps(*(module() for module in modules))

    first, *rest = modules

    return DepsRegistry.from_modules(first).with_deps(*(module() for module in rest))


@pytest.mark.parametrize("wiring", ["modules", "deps", "mixed"])
@pytest.mark.parametrize(
    ("backend", "served"),
    [
        (None, False),
        (support.backend, True),
        # Registered for other names, so nothing serves these specs.
        (support._Backend(document="orders", search="orders_search"), False),
        # One provider for every name, as a mock backend registers.
        (
            lambda: Deps.plain({DocumentQueryDepKey: object(), SearchQueryDepKey: object()}),
            True,
        ),
        # A result-snapshot store sits on the search plane but serves no search's fields.
        (lambda: Deps.plain({SearchResultSnapshotDepKey: object()}), False),
    ],
    ids=["no-backend", "backend", "other-routes", "plain-backend", "snapshot-only"],
)
def test_a_sealed_set_takes_the_sealer_s_evidence_only_where_its_spec_is_served(
    monkeypatch: pytest.MonkeyPatch, wiring: str, backend: Any, served: bool
) -> None:
    modules = (support.crypto,) if backend is None else (support.crypto, backend)
    document = _of(monkeypatch, _wired(wiring, *modules), specs=support.specs)

    for surface in ("document:notes", "search:notes_search"):
        encrypted = _sealed(document, surface, "aead_storage")
        searchable = _sealed(document, surface, "deterministic")

        assert [encrypted["suite"], searchable["suite"]] == (
            ["fzev1/aes-256-gcm", "fzsiv1/aes-256-siv"] if served else ["unknown", "unknown"]
        )
        assert bool(encrypted["findings"]) is served
        assert (encrypted["fields"], searchable["fields"]) == (["secret"], ["email"])

    # The sealers themselves report either way.
    assert _one(document, "crypto.keyring/fzev1", "aead_storage")["suite"] == "fzev1/aes-256-gcm"


def test_a_presence_record_reads_unobservable(monkeypatch: pytest.MonkeyPatch) -> None:
    document = _of(
        monkeypatch,
        DepsRegistry.from_modules(_keyring(kms=_SilentBackend(), required_crypto=COMPATIBLE)),
    )
    backend = _one(document, "crypto.kms._SilentBackend", "key_wrap")

    assert backend["limitations"] == ["unobservable"]
    assert backend["provider_namespace"] == "_SilentBackend"
    assert backend["suite"] == "unknown"
    assert backend["findings"] == [
        {"requirement": "key_wrap", "status": "unknown", "reason": "custody_unknown"}
    ]


def test_a_test_double_is_flagged_without_a_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    document = _of(monkeypatch, DepsRegistry.from_modules(_keyring(kms=MockKeyManagement())))
    backend = _one(document, "crypto.kms.mock", "key_wrap")

    assert document["policy"] is None
    assert (backend["synthetic"], backend["findings"]) == (True, [])
    assert {"target": "crypto:synthetic:crypto.kms.mock", "exemptable": True} in document[
        "posture_findings"
    ]
    assert _one(document, "crypto.keyring/fzev1", "aead_storage")["synthetic"] is False


def test_findings_land_on_the_record_of_their_purpose(monkeypatch: pytest.MonkeyPatch) -> None:
    mac = CryptoRequirement(id="mac", purpose=CryptoPurpose.MAC)
    policy = CryptoPolicy(name="app/1", mode="report", requirements=(mac,))
    registry = DepsRegistry.from_modules(support.authn).with_deps(
        Deps.plain({CryptoPolicyDepKey: policy})
    )
    document = _of(monkeypatch, registry)

    # authn.api_key reports both purposes; the mac finding goes on the mac record only.
    assert _one(document, "authn.api_key", "mac")["findings"] == [
        {"requirement": "mac", "status": "pass", "reason": "satisfied"}
    ]
    assert _one(document, "authn.api_key", "bearer_secret")["findings"] == []


def test_a_requirement_nothing_matched_is_listed_at_the_top(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    signature = CryptoRequirement(id="tokens", purpose=CryptoPurpose.SIGNATURE)
    policy = CryptoPolicy(name="app/1", mode="report", requirements=(signature,))
    document = _of(monkeypatch, _reporting(policy=policy))

    assert document["findings"] == [
        {"requirement": "tokens", "status": "unknown", "reason": "no_reporter"}
    ]


class _HttpConfig:
    """A provider of the application's own whose config raises a posture finding of its own."""

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        return (
            WiringFinding(source="app_http", target="http:planted-route", rule="must be https"),
        )


def test_only_crypto_posture_findings_are_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    registry = DepsRegistry.from_modules(_keyring(kms=MockKeyManagement())).with_deps(
        Deps.plain({DepKey[_HttpConfig]("app.http"): _HttpConfig()})
    )
    frozen = registry.freeze()

    assert {f.source for f in frozen.posture_findings} == {"crypto", "app_http"}

    document = _of(monkeypatch, registry)

    assert document["posture_findings"] == [
        {"target": "crypto:synthetic:crypto.kms.mock", "exemptable": True}
    ]
    assert "planted-route" not in json.dumps(document)


def test_legacy_allowances_and_crypto_posture_findings_are_listed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    until = datetime(2027, 3, 1, 12, tzinfo=UTC)
    storage = CryptoRequirement(
        id="storage",
        purpose=CryptoPurpose.AEAD_STORAGE,
        permitted_suites=frozenset({SuiteId("fzev1/aes-256-gcm")}),
        legacy_suites=frozenset({SuiteId("fzev1/chacha20-poly1305")}),
        legacy_allowed_until=until,
        owner="planted-owner-free-text",
    )
    signature = CryptoRequirement(id="tokens", purpose=CryptoPurpose.SIGNATURE)
    policy = CryptoPolicy(name="app/1", requirements=(storage, signature))
    registry = DepsRegistry.from_modules(_keyring()).with_deps(
        Deps.plain({CryptoPolicyDepKey: policy})
    )
    document = _of(monkeypatch, registry)

    assert document["exceptions"] == [
        {"kind": "legacy_suites", "target": "storage", "expires_at": "2027-03-01T12:00:00Z"}
    ]
    assert {"target": "crypto:tokens", "exemptable": True} in document["posture_findings"]
    assert "planted-owner-free-text" not in json.dumps(document)


@pytest.mark.parametrize("default", ["tolerate", "reject"])
def test_the_plaintext_default_is_listed_beside_its_allowances(
    monkeypatch: pytest.MonkeyPatch, default: str
) -> None:
    allowance = LegacyPlaintext(
        source="outbox:orders",
        until=datetime(2099, 1, 1, tzinfo=UTC),
        owner="planted-owner",
        reason="planted-reason",
    )
    declared = PlaintextAcceptance(default=default, allow=(allowance,))  # type: ignore[arg-type]
    document = _of(monkeypatch, DepsRegistry.from_modules(_keyring(plaintext=declared)))

    # Every source runs under the default, except one an allowance names.
    assert document["plaintext"] == {"default": default}
    assert document["exceptions"] == [
        {
            "kind": "legacy_plaintext",
            "target": "outbox:orders",
            "expires_at": "2099-01-01T00:00:00Z",
        }
    ]
    assert "planted-owner" not in json.dumps(document)


def test_a_lapsed_allowance_is_listed_as_a_posture_finding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lapsed = LegacyPlaintext(
        source="outbox:orders",
        until=datetime(2020, 1, 1, tzinfo=UTC),
        owner="planted-owner",
        reason="planted-reason",
    )
    declared = PlaintextAcceptance(default="reject", allow=(lapsed,))
    document = _of(monkeypatch, DepsRegistry.from_deps(_keyring(plaintext=declared)()))

    assert document["exceptions"] == []
    assert {"target": "crypto:plaintext:outbox:orders", "exemptable": False} in document[
        "posture_findings"
    ]


def test_without_a_declaration_the_plaintext_default_is_null(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    document = _of(monkeypatch, _reporting())

    assert document["plaintext"] is None


# ....................... #


def test_a_frozen_registry_built_by_hand_is_a_configuration_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(support, "target", FrozenDepsRegistry())
    result = _run("target", "--json")

    assert result.exit_code == 78
    assert "carries no crypto assessment" in result.output


@pytest.mark.parametrize(
    ("ref", "message"),
    [
        ("tests.support.no_such_module:deps", "Cannot load --deps"),
        (f"{_SUPPORT}:SEALED", "is not a DepsRegistry or a FrozenDepsRegistry"),
    ],
)
def test_a_reference_that_names_no_registry_is_a_configuration_error(
    ref: str, message: str
) -> None:
    result = runner.invoke(app, ["crypto", "inventory", "--deps", ref, "--json"])

    assert result.exit_code == 78
    assert message in result.output


def test_a_registry_that_does_not_freeze_is_a_configuration_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        support, "target", DepsRegistry.from_deps(Deps.plain({CryptoPolicyDepKey: "nope"}))
    )
    result = _run("target", "--json")

    assert result.exit_code == 78
    assert "Cannot freeze --deps" in result.output


def test_without_json_it_is_a_usage_error() -> None:
    result = _run("from_modules")

    assert result.exit_code == 2
    assert "Pass --json" in result.output


def test_a_graph_reports_each_sealed_kind(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Read(BaseModel):
        id: str
        diagnosis: str | None = None

    graph = GraphModuleSpec(
        name="clinic",
        nodes=(
            GraphNodeSpec(
                name="Patient",
                read=_Read,
                encryption=support.FieldEncryption(encrypted=frozenset({"diagnosis"})),
            ),
        ),
        edges=(
            GraphEdgeSpec(
                name="TREATED",
                read=_Read,
                identity="endpoints",
                endpoints=(GraphEdgeEndpoint(from_kind="Patient", to_kind="Patient"),),
                directionality=GraphEdgeDirectionality.DIRECTED,
            ),
        ),
    )
    document = _of(
        monkeypatch, DepsRegistry.from_modules(_keyring()), specs=SpecRegistry().register(graph)
    )

    assert [(r["surface"], r["fields"]) for r in document["records"] if r["fields"]] == [
        ("graph:clinic/node/Patient", ["diagnosis"])
    ]


def test_a_node_kind_and_an_edge_kind_of_one_name_are_two_surfaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Read(BaseModel):
        id: str
        note: str | None = None

    sealed = support.FieldEncryption(encrypted=frozenset({"note"}))
    graph = GraphModuleSpec(
        name="audit",
        nodes=(GraphNodeSpec(name="Event", read=_Read, encryption=sealed),),
        edges=(
            GraphEdgeSpec(
                name="Event",
                read=_Read,
                identity="endpoints",
                endpoints=(GraphEdgeEndpoint(from_kind="Event", to_kind="Event"),),
                directionality=GraphEdgeDirectionality.DIRECTED,
                encryption=sealed,
            ),
        ),
    )
    document = _of(
        monkeypatch, DepsRegistry.from_modules(_keyring()), specs=SpecRegistry().register(graph)
    )

    assert sorted(r["surface"] for r in document["records"] if r["fields"]) == [
        "graph:audit/edge/Event",
        "graph:audit/node/Event",
    ]


# ....................... #


def _forms(value: str | bytes) -> set[str]:
    raw = value.encode() if isinstance(value, str) else value
    forms = {
        base64.b64encode(raw).decode(),
        base64.urlsafe_b64encode(raw).decode(),
        base64.b64encode(raw).decode().rstrip("="),
        raw.hex(),
    }

    return forms | {raw.decode("latin-1")}


def test_no_planted_secret_reaches_the_output() -> None:
    result = _run("from_modules", "--json", "--specs", f"{_SUPPORT}:specs")

    assert result.exit_code == 0, result.output
    # A tenant id also has its hyphen-free form.
    planted = [*support.PLANTED, support.TENANT.hex]

    assert {
        str(value): sorted(form for form in _forms(value) if form in result.output)
        for value in planted
        if any(form in result.output for form in _forms(value))
    } == {}


@pytest.mark.parametrize("frozen_by", ["command", "factory"])
@pytest.mark.parametrize(
    "component",
    [support.SEALED, "app:FZEv1-raw", "app.__fz_enc__", f"orders/{ENVELOPE_B64_PREFIX}dgE"],
    ids=["base64", "raw", "payload-key", "embedded"],
)
def test_a_value_shaped_like_ciphertext_is_refused_unechoed(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    component: str,
    frozen_by: str,
) -> None:
    record = CryptoEvidence(
        component=component, purpose=CryptoPurpose.SIGNATURE, implementation="app"
    )
    # A policy the record does not meet, so the freeze has a finding naming the component.
    verified = CryptoRequirement(
        id="sig", purpose=CryptoPurpose.SIGNATURE, evidence_levels=frozenset({"verified"})
    )
    registry = _reporting(record, policy=CryptoPolicy(name="app/1", requirements=(verified,)))
    target = registry if frozen_by == "command" else registry.freeze
    monkeypatch.setattr(support, "target", target)

    registry_logger = logging.getLogger("forze.application")
    filters = list(registry_logger.filters)

    with caplog.at_level("DEBUG"):
        result = _run("target", "--json")

    assert result.exit_code == 78
    assert "inventory.records[0].surface looks like ciphertext" in result.output
    assert component not in result.output
    assert component not in caplog.text
    # The registry's logs are dropped for the call only.
    assert registry_logger.filters == filters


def test_migration_evidence_prints_counts_and_expiry_only(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fields an application's own reporter may fill with anything, a key id included.
    record = CryptoEvidence(
        component="app.migration",
        purpose=CryptoPurpose.AEAD_STORAGE,
        implementation="app",
        configured_suite=SuiteId("fzev1/aes-256-gcm"),
        observed_suites={
            SuiteId("fzev1/chacha20-poly1305"): 2,
            SuiteId("fzev1/aes-256-gcm"): 7,
        },
        expires_at=datetime(2027, 1, 2, 3, 4, 5, tzinfo=UTC),
        provider_version=support.KEY_ID,
        parameters={"key": support.KEY_ID},
    )
    document = _of(monkeypatch, _reporting(record))
    migration = _one(document, "app.migration", "aead_storage")

    assert migration["observed_suites"] == {
        "fzev1/aes-256-gcm": 7,
        "fzev1/chacha20-poly1305": 2,
    }
    assert migration["evidence_expires_at"] == "2027-01-02T03:04:05Z"
    assert support.KEY_ID not in json.dumps(document)


def test_a_ciphertext_shaped_key_is_named_by_position(monkeypatch: pytest.MonkeyPatch) -> None:
    record = CryptoEvidence(
        component="app.cipher",
        purpose=CryptoPurpose.AEAD_STORAGE,
        implementation="app",
        observed_suites={SuiteId(support.SEALED): 3},
    )
    monkeypatch.setattr(support, "target", _reporting(record))
    result = _run("target", "--json")

    assert result.exit_code == 78
    assert "inventory.records[0].observed_suites, key 1" in result.output
    assert support.SEALED not in result.output


# ....................... #


class TestRetention:
    def _write(self, tmp_path: Path, content: Any) -> str:
        path = tmp_path / "retention.json"
        path.write_text(content if isinstance(content, str) else json.dumps(content))
        return str(path)

    def test_it_is_merged_into_every_record_of_its_surface(self, tmp_path: Path) -> None:
        path = self._write(tmp_path, {"authn.api_key": "7y", "crypto.kms.local": "indefinite"})
        document = _inventory("from_modules", "--retention", path)

        assert [r["retention"] for r in _records(document, "authn.api_key")] == ["7y", "7y"]
        assert _one(document, "crypto.kms.local", "key_wrap")["retention"] == "indefinite"
        assert _one(document, "crypto.deterministic", "deterministic")["retention"] is None

    def test_an_unlisted_surface_is_named_by_position_only(self, tmp_path: Path) -> None:
        path = self._write(tmp_path, {"crypto.kms.local": "1y", support.KEY_ID: "1y"})
        result = _run("from_modules", "--json", "--retention", path)

        assert result.exit_code == 2
        assert "--retention entry 2 names no surface the inventory lists" in result.output
        assert support.KEY_ID not in result.output

    @pytest.mark.parametrize(
        "value",
        [support.KEY_ID, "7y\n", "0d", "10000y", "7", "7 y", 7, True, None, ["7y"]],
        ids=lambda v: repr(v),
    )
    def test_a_value_that_is_not_a_retention_is_refused_unechoed(
        self, tmp_path: Path, value: Any
    ) -> None:
        path = self._write(tmp_path, {"crypto.kms.local": value})
        result = _run("from_modules", "--json", "--retention", path)

        assert result.exit_code == 2
        assert "--retention entry 1 is not a duration" in result.output
        assert support.KEY_ID not in result.output

    @pytest.mark.parametrize("value", ["1d", "9999w", "18m", "7y", "indefinite"])
    def test_each_duration_form_is_accepted(self, tmp_path: Path, value: str) -> None:
        path = self._write(tmp_path, {"crypto.kms.local": value})

        assert (
            _one(_inventory("from_modules", "--retention", path), "crypto.kms.local", "key_wrap")[
                "retention"
            ]
            == value
        )

    @pytest.mark.parametrize(
        "content",
        [
            f'{{"crypto.kms.local": "{support.KEY_ID}"',
            f'["{support.KEY_ID}"]',
            None,
            # Nested deeper than the parser recurses.
            f'{{"{support.KEY_ID}": ' + "[" * 200_000,
        ],
        ids=["not-json", "not-an-object", "missing", "too-deep"],
    )
    def test_a_file_that_is_not_an_object_is_refused_unechoed(
        self, tmp_path: Path, content: str | None
    ) -> None:
        path = str(tmp_path / "absent.json") if content is None else self._write(tmp_path, content)
        result = _run("from_modules", "--json", "--retention", path)

        assert result.exit_code == 2
        assert "--retention" in result.output
        assert support.KEY_ID not in result.output

    def test_an_entry_for_a_ciphertext_shaped_surface_is_named_by_position(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        record = CryptoEvidence(
            component=support.SEALED, purpose=CryptoPurpose.SIGNATURE, implementation="app"
        )
        monkeypatch.setattr(support, "target", _reporting(record))
        path = self._write(tmp_path, {support.SEALED: "bogus"})
        result = _run("target", "--json", "--retention", path)

        assert result.exit_code == 2
        assert "--retention entry 1 is not a duration" in result.output
        assert support.SEALED not in result.output


# ....................... #


def test_a_live_ledger_exports_each_leg_s_key_exchange_without_its_tenants(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
    )
    policy = CryptoPolicy(name="app/1", mode="report", requirements=(kex,))
    ledger = InMemoryCryptoEvidenceLedger()
    leg = TransportLeg(
        target="forze_postgres:tenants",
        kind="database",
        host="db.internal.example",
        port=5432,
        channel="tcp",
        encrypted=True,
        verifies_chain=True,
        verifies_hostname=True,
        min_tls=TlsFloor.TLS1_2,
        stack="libpq",
        policy_context=False,
    )
    TransportEvidence(ledger=ledger, policy=policy).admitted(
        leg, TransportPolicy(), tenant=("pool", support.TENANT)
    )
    registry = DepsRegistry.from_deps(
        Deps.plain({CryptoPolicyDepKey: policy, CryptoEvidenceDepKey: ledger})
    )

    document = _of(monkeypatch, registry)
    record = _one(document, "forze_postgres:tenants", "transport")

    assert record["limitations"] == ["unobservable"]
    assert record["findings"] == [
        {"requirement": "transport.kex", "status": "unknown", "reason": "no_suite"}
    ]
    assert str(support.TENANT) not in json.dumps(document)
    assert "db.internal.example" not in json.dumps(document)
