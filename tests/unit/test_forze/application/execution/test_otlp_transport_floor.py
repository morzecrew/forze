"""OTLP exporter legs: where the bootstrap's exporters send, and the runtime judging them."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock

import pytest
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.metrics._internal import _ProxyMeterProvider
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SpanExportResult
from opentelemetry.util._once import Once
from pydantic import BaseModel

from forze.application.contracts.transport import (
    FLOOR_BELOW,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    LocalLeg,
    TlsFloor,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.application.execution import Exempt, ProductionPosture, build_runtime
from forze.application.execution import runtime as runtime_module
from forze.base.exceptions import CoreException
from forze.base.telemetry import OtlpEndpoint, bootstrap_telemetry, otlp_endpoints
from forze.base.telemetry import bootstrap as bootstrap_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENV = (
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_HEADERS",
    # A proxy in the environment makes a loopback leg remote.
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
)


def _reset_otel() -> None:
    import opentelemetry.metrics._internal as metrics_internal

    # Shut down what a test installed, so its exporters' worker threads end with it.
    for provider in (trace._TRACER_PROVIDER, metrics_internal._METER_PROVIDER):
        shutdown = getattr(provider, "shutdown", None)

        if shutdown is not None:
            shutdown()

    trace._TRACER_PROVIDER = None
    trace._TRACER_PROVIDER_SET_ONCE = Once()
    trace._PROXY_TRACER_PROVIDER = trace.ProxyTracerProvider()

    metrics_internal._METER_PROVIDER = None
    metrics_internal._METER_PROVIDER_SET_ONCE = Once()
    metrics_internal._PROXY_METER_PROVIDER = _ProxyMeterProvider()


@pytest.fixture(autouse=True)
def _isolated(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name in _ENV:
        monkeypatch.delenv(name, raising=False)

    monkeypatch.setattr(bootstrap_module, "_OTLP_EXPORTS", {})
    monkeypatch.setattr(guard_module, "_REPORTED", set())
    _reset_otel()

    yield

    _reset_otel()


class _Settings(BaseModel):
    env: str | None = None


def _posture(**kwargs: Any) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(env=None),
        environment="env",
        non_production=frozenset({"dev"}),
        **kwargs,
    )


def _legs(endpoints: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> list[TransportLeg]:
    recorded = {
        signal: OtlpEndpoint(url=url, certificate=None) for signal, url in endpoints.items()
    }
    monkeypatch.setattr(runtime_module, "otlp_endpoints", lambda: recorded)
    guard = MagicMock()
    runtime_module._admit_otlp_legs(guard)

    return [call.args[0] for call in guard.admit.call_args_list]


# ....................... #


class TestTheRecord:
    async def test_the_default_exporters_send_to_the_local_collector(self) -> None:
        handle = bootstrap_telemetry(service_name="orders-api", metric_export_interval=600.0)

        try:
            assert otlp_endpoints() == {
                "traces": OtlpEndpoint(url="http://localhost:4318", certificate=None),
                "metrics": OtlpEndpoint(url="http://localhost:4318", certificate=None),
            }

        finally:
            await handle.shutdown(timeout=1.0)

    def test_a_signal_s_own_variable_wins_over_the_shared_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otel-shared.example:4318")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://otel-traces.example")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", "/etc/otel/shared.pem")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", "")
        bootstrap_telemetry(service_name="orders-api", metrics=False)

        assert otlp_endpoints() == {
            "traces": OtlpEndpoint(url="https://otel-traces.example", certificate="")
        }

    @pytest.mark.parametrize("exporter", ["console", "none"])
    def test_no_otlp_exporter_records_nothing(self, exporter: Any) -> None:
        bootstrap_telemetry(service_name="orders-api", exporter=exporter, metrics=False)

        assert otlp_endpoints() == {}

    def test_a_provider_the_application_installed_is_not_forze_s(self) -> None:
        trace.set_tracer_provider(TracerProvider())
        bootstrap_telemetry(service_name="orders-api", metrics=False)

        assert otlp_endpoints() == {}

    def test_a_provider_no_longer_installed_drops_out(self) -> None:
        bootstrap_telemetry(service_name="orders-api", metrics=False)
        _reset_otel()

        assert otlp_endpoints() == {}


# ....................... #


class TestTheLeg:
    @pytest.mark.parametrize(
        ("endpoint", "facts", "rules"),
        [
            (
                "https://otel.example:4318",
                ("tcp", True, True, True, TlsFloor.TLS1_2, 4318, False),
                (),
            ),
            ("https://otel.example", ("tcp", True, True, True, TlsFloor.TLS1_2, 443, False), ()),
            (
                "http://otel.example:4318",
                ("tcp", False, None, None, None, 4318, False),
                (PLAINTEXT,),
            ),
            (
                "http://localhost:4318",
                ("loopback", False, None, None, None, 4318, False),
                (LOCAL_UNDECLARED,),
            ),
        ],
    )
    def test_the_facts_and_the_floor(
        self,
        endpoint: str,
        facts: tuple[Any, ...],
        rules: tuple[str, ...],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        (leg,) = _legs({"traces": endpoint}, monkeypatch)
        guard = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

        assert leg.target == "forze:OTLPSpanExporter"
        assert leg.kind == "telemetry"
        assert leg.stack == "python-ssl"
        assert leg.policy_context is False
        assert (
            leg.channel,
            leg.encrypted,
            leg.verifies_chain,
            leg.verifies_hostname,
            leg.min_tls,
            leg.port,
            leg.accepts_context,
        ) == facts
        assert guard.findings(leg) == rules

    def test_each_signal_is_its_own_target(self, monkeypatch: pytest.MonkeyPatch) -> None:
        legs = _legs(
            {"traces": "https://otel.example", "metrics": "https://otel.example"}, monkeypatch
        )

        assert [leg.target for leg in legs] == [
            "forze:OTLPSpanExporter",
            "forze:OTLPMetricExporter",
        ]

    def test_a_tls13_floor_is_one_the_exporter_cannot_take(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (leg,) = _legs({"traces": "https://otel.example"}, monkeypatch)
        policy = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)

        assert leg.policy_context is False
        assert TransportGuard(policy=policy).findings(leg) == (FLOOR_BELOW,)

    def test_an_environment_proxy_carries_it(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://egress.example:3128")
        (leg,) = _legs({"traces": "https://localhost:4318"}, monkeypatch)

        assert (leg.proxied, leg.channel) == (True, "tcp")

    def test_a_declared_local_collector_is_admitted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        (leg,) = _legs({"traces": "http://localhost:4318"}, monkeypatch)
        local = LocalLeg(
            target="forze:OTLPSpanExporter",
            channel="loopback",
            reachable_by="the pod's containers",
            attested_by="collector image digest pinned in the pod spec",
        )
        policy = TransportPolicy(enforce=True, local=(local,))

        assert TransportGuard(policy=policy, production=True).findings(leg) == ()


# ....................... #


class TestWhereItIsAdmitted:
    def test_an_enforcing_runtime_refuses_a_plaintext_collector(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-2207.example:4318")
        bootstrap_telemetry(service_name="orders-api", metrics=False)

        with pytest.raises(CoreException) as caught:
            build_runtime(posture=_posture(transport=TransportPolicy(enforce=True)))

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "forze:OTLPSpanExporter", "rules": [PLAINTEXT]}

    async def test_an_exporter_its_handle_shut_down_is_not_judged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The provider keeps OpenTelemetry's set-once slot, but its exporter sends no more.
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-2207.example:4318")
        handle = bootstrap_telemetry(service_name="orders-api", metric_export_interval=600.0)
        await handle.shutdown(timeout=1.0)

        assert otlp_endpoints() == {}
        build_runtime(posture=_posture(transport=TransportPolicy(enforce=True)))

    async def test_a_shutdown_whose_caller_was_cancelled_still_drops_the_record(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The teardown outlives a cancelled caller, so the record must follow the teardown.
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-2207.example:4318")
        handle = bootstrap_telemetry(service_name="orders-api", metric_export_interval=600.0)
        assert handle.tracer_provider is not None
        release = threading.Event()
        close = handle.tracer_provider.shutdown

        def slow() -> None:
            release.wait(5)
            close()

        monkeypatch.setattr(handle.tracer_provider, "shutdown", slow)
        caller = asyncio.ensure_future(handle.shutdown(timeout=1.0))
        await asyncio.sleep(0.05)
        caller.cancel()

        with pytest.raises(asyncio.CancelledError):
            await caller

        release.set()
        teardown = handle._gate.task  # pyright: ignore[reportPrivateUsage]
        assert teardown is not None
        await asyncio.shield(teardown)
        await asyncio.sleep(0)

        assert otlp_endpoints() == {}

    async def test_an_exporter_whose_shutdown_failed_stays_judged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A provider whose shutdown raised may still be sending, so it stays on record.
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-2207.example:4318")
        handle = bootstrap_telemetry(service_name="orders-api", metric_export_interval=600.0)
        assert handle.meter_provider is not None
        close = handle.meter_provider.shutdown

        def failing(**_: object) -> None:
            raise RuntimeError("the metric reader did not stop")

        monkeypatch.setattr(handle.meter_provider, "shutdown", failing)

        try:
            await handle.shutdown(timeout=1.0)

            assert set(otlp_endpoints()) == {"metrics"}

        finally:
            monkeypatch.undo()
            close()

    def test_an_exemption_admits_it(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-2207.example:4318")
        bootstrap_telemetry(service_name="orders-api", metrics=False)

        build_runtime(
            posture=_posture(
                transport=TransportPolicy(enforce=True),
                exempt=(Exempt(target="forze:OTLPSpanExporter", reason="collector mesh"),),
            )
        )

    def test_without_a_posture_it_is_reported(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-2207.example:4318")
        logger = MagicMock()
        monkeypatch.setattr(guard_module, "logger", logger)
        bootstrap_telemetry(service_name="orders-api", metrics=False)

        build_runtime()

        logger.warning.assert_called_once()
        assert logger.warning.call_args.kwargs["target"] == "forze:OTLPSpanExporter"
        assert logger.warning.call_args.kwargs["rule"] == PLAINTEXT

    @pytest.mark.parametrize(
        "variable", ["OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", "OTEL_EXPORTER_OTLP_CERTIFICATE"]
    )
    def test_an_empty_certificate_variable_leaves_verification_undetermined(
        self, monkeypatch: pytest.MonkeyPatch, variable: str
    ) -> None:
        # An exporter that hands it to requests as `verify` verifies nothing.
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otel-2207.example:4318")
        monkeypatch.setenv(variable, "")
        bootstrap_telemetry(service_name="orders-api", metrics=False)

        with pytest.raises(CoreException) as caught:
            build_runtime(posture=_posture(transport=TransportPolicy(enforce=True)))

        assert caught.value.details == {
            "target": "forze:OTLPSpanExporter",
            "rules": [UNDETERMINED],
        }

    def test_a_certificate_file_keeps_it_verified(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otel-2207.example:4318")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", "/etc/otel/ca.pem")
        bootstrap_telemetry(service_name="orders-api", metrics=False)

        build_runtime(posture=_posture(transport=TransportPolicy(enforce=True)))

    def test_without_an_otlp_exporter_nothing_is_judged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bootstrap_telemetry(service_name="orders-api", exporter="none", metrics=False)

        build_runtime(posture=_posture(transport=TransportPolicy(enforce=True)))


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


class TestRealPeers:
    """The leg's facts hold for the exporter the bootstrap builds: it reads the same variables."""

    def _export(self, endpoint: str, monkeypatch: pytest.MonkeyPatch, ca_file: str) -> Any:
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", f"{endpoint}/v1/traces")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", ca_file)
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-canary=otlp-5c1d")
        span = TracerProvider().get_tracer("t").start_span("s")
        span.end()
        exporter = OTLPSpanExporter(timeout=2)

        try:
            return exporter.export([span])  # type: ignore[list-item]

        finally:
            exporter.shutdown()

    def test_the_configured_certificate_verifies_a_good_peer(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            result = self._export(peer.url, monkeypatch, pki.ca_file)

        assert result is SpanExportResult.SUCCESS
        assert b"x-canary: otlp-5c1d" in bytes(peer.received).lower()

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    def test_a_bad_certificate_fails_before_any_byte(
        self, pki: Pki, mode: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            result = self._export(peer.url, monkeypatch, pki.ca_file)

        assert result is SpanExportResult.FAILURE
        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    def test_a_tls12_peer_is_one_the_guard_refuses_under_a_tls13_floor(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode="tls12", pki=pki) as peer:
            result = self._export(peer.url, monkeypatch, pki.ca_file)

        # The exporter negotiates TLS 1.2 with it: no option raises its floor.
        assert result is SpanExportResult.SUCCESS
        (leg,) = _legs({"traces": peer.url}, monkeypatch)
        policy = TransportPolicy(enforce=True, ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        assert TransportGuard(policy=policy, production=True).findings(leg) == (FLOOR_BELOW,)
