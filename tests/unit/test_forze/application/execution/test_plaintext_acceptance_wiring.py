"""The plaintext declaration on ``CryptoDepsModule``: what it registers, the findings it reports
at startup, the evidence it reports at freeze, and the counters it exports."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    PLAINTEXT_PLANES,
    CryptoProperty,
    KeyRef,
    LegacyPlaintext,
    PlaintextAcceptance,
    PlaintextAcceptanceDepKey,
    StaticKeyDirectory,
    plaintext_reads,
)
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.application.contracts.storage import StorageSpec
from forze.application.execution import (
    POSTURE_REFUSED,
    CryptoDepsModule,
    Deps,
    DepsRegistry,
    Exempt,
    ProductionPosture,
    build_runtime,
)
from forze.application.execution import runtime as runtime_module
from forze.application.execution.crypto import module as crypto_module
from forze.application.execution.observability import (
    CRYPTO_LEGACY_READS_COUNTER,
    CRYPTO_PLAINTEXT_REJECTED_COUNTER,
    instrument_crypto,
)
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_kms.local import LocalKeyManagement

# ----------------------- #


class _FrameworkDocuments:
    """A deps module that names one framework spec and registers nothing."""

    def __call__(self) -> Deps:
        return Deps()

    def framework_specs(self) -> SpecRegistry:
        return SpecRegistry().register(StorageSpec(name="trail"), source=SpecSource.FRAMEWORK)


_LATER = utcnow() + timedelta(days=30)
_EARLIER = utcnow() - timedelta(days=1)


def _allow(source: str, until: datetime = _LATER) -> LegacyPlaintext:
    return LegacyPlaintext(source=source, until=until, owner="data team", reason="backfill")


def _module(plaintext: PlaintextAcceptance | None = None) -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=LocalKeyManagement(keys={"cmk": b"M" * 32}),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        **({} if plaintext is None else {"plaintext": plaintext}),
    )


class _Settings(BaseModel):
    env: str | None = None


def _posture(env: str = "prod", **kwargs: Any) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(env=env), environment="env", non_production={"dev"}, **kwargs
    )


# ....................... #


class TestTheDeclaration:
    @pytest.mark.parametrize(
        "fields",
        [
            {"source": "orders"},
            {"source": ":orders"},
            {"source": "outbox:"},
            {"source": " outbox:orders"},
            {"source": "outbox:orders "},
            {"until": datetime(2030, 1, 1)},
            {"owner": " "},
            {"reason": ""},
        ],
        ids=[
            "no-plane",
            "blank-plane",
            "blank-name",
            "padded-plane",
            "padded-name",
            "naive-until",
            "owner",
            "reason",
        ],
    )
    def test_an_allowance_that_cannot_stand_is_refused_at_construction(
        self, fields: dict[str, Any]
    ) -> None:
        declared = {"source": "outbox:orders", "until": _LATER, "owner": "a", "reason": "b"}

        with pytest.raises(CoreException) as refused:
            LegacyPlaintext(**{**declared, **fields})

        assert refused.value.code == "core.crypto.plaintext_declaration"

    def test_a_source_named_twice_is_refused(self) -> None:
        with pytest.raises(CoreException) as refused:
            PlaintextAcceptance(allow=(_allow("outbox:orders"), _allow("outbox:orders")))

        assert refused.value.code == "core.crypto.plaintext_declaration"

    def test_allow_takes_one_allowance_or_allowances_only(self) -> None:
        one = _allow("outbox:orders")

        assert PlaintextAcceptance(allow=one).allow == (one,)  # type: ignore[arg-type]

        with pytest.raises(CoreException) as refused:
            PlaintextAcceptance(allow=("outbox:orders",))  # type: ignore[arg-type]

        assert refused.value.code == "core.crypto.plaintext_declaration"

    def test_a_mode_other_than_tolerate_or_reject_is_refused(self) -> None:
        with pytest.raises(CoreException):
            PlaintextAcceptance(default="strict")  # type: ignore[arg-type]

    def test_the_default_tolerates(self) -> None:
        assert not PlaintextAcceptance().gate("outbox:orders").rejects

    def test_only_allowances_in_force_are_registered(self) -> None:
        declared = PlaintextAcceptance(
            default="reject",
            allow=(_allow("outbox:orders"), _allow("queue:jobs", until=_EARLIER)),
        )

        registered = _module(declared)().plain_deps[PlaintextAcceptanceDepKey]

        assert [a.source for a in registered.allow] == ["outbox:orders"]
        assert registered.gate("queue:jobs").rejects
        assert not registered.gate("outbox:orders").rejects


# ....................... #


class TestStartupFindings:
    def _findings(
        self, plaintext: PlaintextAcceptance, specs: SpecRegistry | None = None
    ) -> list[tuple[str, str, bool]]:
        frozen = None if specs is None else specs.freeze()
        registered = _module(plaintext)().plain_deps[PlaintextAcceptanceDepKey]
        found = registered.startup_expectations(frozen, MagicMock(), SpecRegistry().freeze())

        return [(f.target, f.rule, f.exemptable) for f in found]

    def test_a_sound_declaration_reports_nothing(self) -> None:
        declared = PlaintextAcceptance(
            default="reject",
            allow=(
                _allow("storage:avatars"),
                _allow("fields:monthly-report"),  # a procedure: its spec is not catalogued
                _allow("durable:run"),
                _allow("rotating_credential:store"),
                _allow("temporal:default/billing-"),
            ),
        )
        specs = SpecRegistry().register(StorageSpec(name="avatars"))

        assert self._findings(declared, specs) == []

    @pytest.mark.parametrize(
        "source",
        [
            "mail:orders",
            "durable:runs",
            "durable:inngest/send-invoice",
            "rotating_credential:grants",
            "storage:unknown",
        ],
    )
    def test_an_allowance_naming_no_encrypting_source_is_reported(self, source: str) -> None:
        specs = SpecRegistry().register(StorageSpec(name="avatars"))

        assert self._findings(PlaintextAcceptance(allow=(_allow(source),)), specs) == [
            (
                f"crypto:plaintext:{source}",
                "legacy plaintext allowance names no encrypting source",
                True,
            )
        ]

    def test_an_allowance_names_a_spec_whose_name_is_padded(self) -> None:
        # The gate covers such a spec's source, so the allowance names an encrypting source.
        specs = SpecRegistry().register(StorageSpec(name="avatars "))

        assert self._findings(PlaintextAcceptance(allow=(_allow("storage:avatars"),)), specs) == []

    def test_without_a_catalogue_a_spec_name_is_not_judged(self) -> None:
        assert self._findings(PlaintextAcceptance(allow=(_allow("storage:unknown"),))) == []

    def test_the_framework_specs_are_not_read_as_the_catalogue(self) -> None:
        # An allowance on an application document, beside a module naming a framework spec: read
        # as the inventory, the framework specs would report it as naming no encrypting source.
        declared = PlaintextAcceptance(default="reject", allow=(_allow("cache:orders"),))

        runtime = build_runtime((_module(declared), _FrameworkDocuments()), posture=_posture())

        assert runtime.deps.framework_specs.entries
        assert runtime.scope_deps.posture_findings == ()

    @pytest.mark.parametrize("source", ["series:ticks", "sqlite:notes"])
    def test_an_allowance_naming_a_reject_only_source_is_reported(self, source: str) -> None:
        assert self._findings(PlaintextAcceptance(allow=(_allow(source),))) == [
            (
                f"crypto:plaintext:{source}",
                "legacy plaintext allowance names a reject-only source",
                True,
            )
        ]

    def test_a_lapsed_allowance_is_reported_and_cannot_be_exempted(self) -> None:
        declared = PlaintextAcceptance(allow=(_allow("outbox:orders", until=_EARLIER),))

        assert self._findings(declared) == [
            ("crypto:plaintext:outbox:orders", "legacy plaintext allowance lapsed", False)
        ]

    def test_production_refuses_a_lapsed_allowance_even_when_exempted(self) -> None:
        declared = PlaintextAcceptance(allow=(_allow("outbox:orders", until=_EARLIER),))
        exempt = (Exempt(target="crypto:plaintext:outbox:orders", reason="later"),)

        with pytest.raises(CoreException) as refused:
            build_runtime(_module(declared), posture=_posture(exempt=exempt))

        assert refused.value.code == POSTURE_REFUSED
        assert (
            "crypto:plaintext:outbox:orders: legacy plaintext allowance lapsed"
            in refused.value.summary
        )

    def test_production_refuses_a_lapsed_allowance_passed_as_built_deps(self) -> None:
        # Built deps carry no module to the freeze: the registered declaration reports it.
        declared = PlaintextAcceptance(allow=(_allow("outbox:orders", until=_EARLIER),))

        with pytest.raises(CoreException) as refused:
            build_runtime(deps=_module(declared)(), posture=_posture())

        assert refused.value.code == POSTURE_REFUSED
        assert (
            refused.value.summary.count(
                "crypto:plaintext:outbox:orders: legacy plaintext allowance lapsed"
            )
            == 1
        )

    def test_production_refuses_an_allowance_that_lapsed_after_its_deps_were_built(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        deps = _module(PlaintextAcceptance(allow=(_allow("outbox:orders"),)))()
        monkeypatch.setattr(crypto_module, "utcnow", lambda: _LATER + timedelta(days=1))

        with pytest.raises(CoreException) as refused:
            build_runtime(deps=deps, posture=_posture())

        assert (
            refused.value.summary.count(
                "crypto:plaintext:outbox:orders: legacy plaintext allowance lapsed"
            )
            == 1
        )

    @pytest.mark.parametrize("built", [False, True], ids=["module", "built-deps"])
    @pytest.mark.parametrize(
        ("source", "rule"),
        [
            ("mail:orders", "names no encrypting source"),
            ("series:ticks", "names a reject-only source"),
        ],
    )
    def test_production_refuses_an_allowance_that_cannot_stand_however_wired(
        self, source: str, rule: str, built: bool
    ) -> None:
        module = _module(PlaintextAcceptance(allow=(_allow(source),)))

        with pytest.raises(CoreException) as refused:
            if built:
                build_runtime(deps=module(), posture=_posture())
            else:
                build_runtime(module, posture=_posture())

        assert refused.value.code == POSTURE_REFUSED
        assert (
            refused.value.summary.count(
                f"crypto:plaintext:{source}: legacy plaintext allowance {rule}"
            )
            == 1
        )

    def test_a_lapsed_allowance_is_refused_once_through_the_module(self) -> None:
        declared = PlaintextAcceptance(allow=(_allow("outbox:orders", until=_EARLIER),))

        with pytest.raises(CoreException) as refused:
            build_runtime(_module(declared), posture=_posture())

        assert refused.value.summary.count("legacy plaintext allowance lapsed") == 1

    def test_outside_production_a_lapsed_allowance_is_a_warning(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spy = MagicMock()
        monkeypatch.setattr(runtime_module, "logger", spy)
        declared = PlaintextAcceptance(allow=(_allow("outbox:orders", until=_EARLIER),))

        build_runtime(_module(declared), posture=_posture("dev"))

        logged = " ".join(str(arg) for c in spy.warning.call_args_list for arg in c.args)
        assert "crypto:plaintext:outbox:orders: legacy plaintext allowance lapsed" in logged
        # The finding names the source, never an owner, a reason or a value.
        assert "data team" not in logged
        assert "backfill" not in logged


# ....................... #


class TestEvidence:
    def _evidence(self, plaintext: PlaintextAcceptance | None = None) -> dict[str, Any]:
        assessment = DepsRegistry.from_modules(_module(plaintext)).freeze().crypto_assessment

        assert assessment is not None

        return {r.component: r for r in assessment.evidence if r.component.startswith("plaintext:")}

    def test_tolerate_reports_every_source_without_the_property(self) -> None:
        records = self._evidence()

        assert list(records) == ["plaintext:*"]
        assert records["plaintext:*"].observed_properties == frozenset()
        assert records["plaintext:*"].purpose == "aead_storage"
        assert records["plaintext:*"].configured_suite == "fzev1/aes-256-gcm"
        assert not records["plaintext:*"].limitations

    def test_reject_reports_plaintext_refused_and_each_allowance_without_it(self) -> None:
        records = self._evidence(
            PlaintextAcceptance(
                default="reject",
                allow=(_allow("outbox:orders"), _allow("queue:jobs", until=_EARLIER)),
            )
        )

        assert sorted(records) == ["plaintext:*", "plaintext:outbox:orders"]
        assert records["plaintext:*"].observed_properties == frozenset(
            {CryptoProperty.PLAINTEXT_REFUSED}
        )
        assert records["plaintext:outbox:orders"].observed_properties == frozenset()

    def test_the_module_and_its_built_deps_report_alike(self) -> None:
        declared = PlaintextAcceptance(default="reject", allow=(_allow("outbox:orders"),))
        from_module = DepsRegistry.from_modules(_module(declared)).freeze().crypto_assessment
        from_deps = DepsRegistry.from_deps(_module(declared)()).freeze().crypto_assessment

        assert from_module is not None and from_deps is not None
        assert {r.component for r in from_module.evidence} == {
            r.component for r in from_deps.evidence
        }


# ....................... #


def _points(reader: InMemoryMetricReader, name: str) -> dict[str, int]:
    data = reader.get_metrics_data()
    out: dict[str, int] = {}

    assert data is not None

    for rm in data.resource_metrics:
        for sm in rm.scope_metrics:
            for metric in sm.metrics:
                if metric.name == name:
                    for dp in metric.data.data_points:
                        assert set(dp.attributes) == {"forze.crypto.plane"}
                        out[str(dp.attributes["forze.crypto.plane"])] = int(dp.value)

    return out


class TestCounters:
    def test_each_plane_is_one_series_carrying_the_plane_alone(self) -> None:
        reader = InMemoryMetricReader()
        meter = MeterProvider(metric_readers=[reader]).get_meter("test")
        instrument_crypto({}, meter=meter)
        tolerated, refused = plaintext_reads()
        name = "acme-tenant-orders"

        PlaintextAcceptance().gate(f"outbox:{name}").admit()

        with pytest.raises(CoreException):
            PlaintextAcceptance(default="reject").gate(f"storage:{name}").admit()

        legacy = _points(reader, CRYPTO_LEGACY_READS_COUNTER)
        rejected = _points(reader, CRYPTO_PLAINTEXT_REJECTED_COUNTER)

        assert set(legacy) == set(rejected) == PLAINTEXT_PLANES
        assert legacy["outbox"] == tolerated.get("outbox", 0) + 1
        assert rejected["storage"] == refused.get("storage", 0) + 1
        # A source's own name never becomes a label.
        assert name not in set(legacy) | set(rejected)


def test_a_naive_until_names_the_field() -> None:
    with pytest.raises(CoreException) as refused:
        LegacyPlaintext(
            source="outbox:orders",
            until=datetime(2030, 1, 1, tzinfo=UTC).replace(tzinfo=None),
            owner="a",
            reason="b",
        )

    assert "until" in str(refused.value)
