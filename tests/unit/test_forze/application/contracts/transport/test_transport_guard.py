"""The transport policy, the leg, and the guard's matrix."""

from __future__ import annotations

import ssl
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    LOCAL_MISMATCH,
    LOCAL_UNDECLARED,
    NOT_JUDGED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    LocalLeg,
    TlsFloor,
    TransportGuard,
    TransportGuardDepKey,
    TransportLeg,
    TransportPolicy,
    channel_of,
    is_loopback_host,
    transport_guard_of,
)
from forze.application.contracts.transport import guard as guard_module
from forze.base.exceptions import CoreException, ExceptionKind
from tests.support.tls_peer import make_pki

# ----------------------- #

HOST = "db-7f3a.internal.example"


def _target() -> str:
    # Findings are logged once per target per process, so every test takes its own.
    return f"test_pkg:{uuid4().hex[:8]}"


def _leg(**overrides: Any) -> TransportLeg:
    facts: dict[str, Any] = {
        "target": _target(),
        "kind": "database",
        "host": HOST,
        "channel": "tcp",
        "encrypted": True,
        "verifies_chain": True,
        "verifies_hostname": True,
        "min_tls": TlsFloor.TLS1_2,
        "stack": "python-ssl",
        "policy_context": False,
    }

    return TransportLeg(**(facts | overrides))


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    # The application logger is structlog-backed and writes past caplog, so it is patched.
    logger = MagicMock()
    monkeypatch.setattr(guard_module, "logger", logger)

    return logger


# ....................... #


class TestDeclarations:
    @pytest.mark.parametrize("field", ["target", "reachable_by", "attested_by"])
    def test_a_local_leg_with_a_blank_statement_is_refused(self, field: str) -> None:
        values = {
            "target": "forze_redis:cache",
            "channel": "unix",
            "reachable_by": "the pod's containers",
            "attested_by": "image digest pinned in the pod spec",
        }

        with pytest.raises(CoreException) as caught:
            LocalLeg(**(values | {field: "  "}))  # type: ignore[arg-type]

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    def test_a_local_leg_on_tcp_cannot_be_declared(self) -> None:
        with pytest.raises(CoreException):
            LocalLeg(target="t:x", channel="tcp", reachable_by="a", attested_by="b")  # type: ignore[arg-type]

    def test_a_policy_declaring_a_target_twice_is_refused(self) -> None:
        leg = LocalLeg(target="t:x", channel="unix", reachable_by="a", attested_by="b")

        with pytest.raises(CoreException):
            TransportPolicy(local=(leg, leg))

    @pytest.mark.parametrize(
        "build",
        [
            lambda: TransportPolicy(enforce="true"),  # type: ignore[arg-type]
            lambda: TransportPolicy(ca_file=" "),
            lambda: TransportPolicy(local=("t:x",)),  # type: ignore[arg-type]
            lambda: TransportPolicy(min_tls="1.1"),  # type: ignore[arg-type]
            lambda: _leg(channel="udp"),
            lambda: _leg(encrypted="yes"),
            lambda: _leg(min_tls="1.2"),
            lambda: _leg(target=""),
            lambda: TransportGuard(policy=None),  # type: ignore[arg-type]
            lambda: TransportGuard(production=1),  # type: ignore[arg-type]
        ],
        ids=[
            "enforce-text",
            "blank-ca",
            "local-text",
            "floor-1.1",
            "channel",
            "encrypted-text",
            "min-tls-text",
            "blank-target",
            "guard-policy",
            "guard-production",
        ],
    )
    def test_a_malformed_declaration_is_refused(self, build: Any) -> None:
        with pytest.raises((CoreException, ValueError)):
            build()

    def test_the_floor_takes_its_text(self) -> None:
        assert TransportPolicy(min_tls="1.3").min_tls is TlsFloor.TLS1_3  # type: ignore[arg-type]

    @pytest.mark.parametrize("floor", [TlsFloor.TLS1_0, TlsFloor.TLS1_1])
    def test_a_policy_cannot_ask_for_a_legacy_floor(self, floor: TlsFloor) -> None:
        with pytest.raises(CoreException, match="1.2 or 1.3"):
            TransportPolicy(min_tls=floor)

    @pytest.mark.parametrize(
        ("policy", "asks"),
        [
            (TransportPolicy(), False),
            (TransportPolicy(min_tls=TlsFloor.TLS1_3), True),
            (TransportPolicy(ca_file="/etc/ca.pem"), True),
        ],
        ids=["default", "tls13", "ca-file"],
    )
    def test_a_policy_asks_for_a_context_only_for_a_ca_or_tls13(
        self, policy: TransportPolicy, asks: bool
    ) -> None:
        assert policy.asks_for_context is asks


class TestTheClientContext:
    def test_it_verifies_and_keeps_the_default_floor(self) -> None:
        context = TransportPolicy().client_context()

        assert context.verify_mode is ssl.CERT_REQUIRED
        assert context.check_hostname is True
        assert context.minimum_version >= ssl.TLSVersion.TLSv1_2

    def test_a_tls13_floor_raises_the_minimum(self) -> None:
        context = TransportPolicy(min_tls=TlsFloor.TLS1_3).client_context()

        assert context.minimum_version is ssl.TLSVersion.TLSv1_3

    def test_each_call_builds_a_new_context(self) -> None:
        policy = TransportPolicy()

        assert policy.client_context() is not policy.client_context()

    def test_the_policy_ca_replaces_the_driver_s(self, tmp_path: Path) -> None:
        pki = make_pki(tmp_path)
        (tmp_path / "other").mkdir()
        other = make_pki(tmp_path / "other")
        driver_ca = Path(other.ca_file)
        driver_ca.write_bytes(driver_ca.read_bytes() + Path(pki.ca_file).read_bytes())

        context = TransportPolicy(ca_file=pki.ca_file).client_context(
            driver_default=lambda: ssl.create_default_context(cafile=other.ca_file)
        )

        # The driver's bundle holds two CAs; only the policy's one is loaded.
        assert len(context.get_ca_certs()) == 1

    @pytest.mark.parametrize(
        ("name", "text"),
        [("missing.pem", None), ("ca.pem", "not-a-certificate-77"), ("ca\0.pem", None)],
        ids=["missing", "not-pem", "nul-in-path"],
    )
    def test_a_ca_file_that_does_not_load_is_a_configuration_error(
        self, tmp_path: Path, name: str, text: str | None
    ) -> None:
        if text is not None:
            (tmp_path / name).write_text(text)

        with pytest.raises(CoreException) as caught:
            TransportPolicy(ca_file=str(tmp_path / name)).client_context()

        assert caught.value.kind is ExceptionKind.CONFIGURATION
        assert str(tmp_path) not in caught.value.summary
        assert "not-a-certificate-77" not in str(caught.value.details)

    def test_without_a_policy_ca_the_driver_s_is_used(self, tmp_path: Path) -> None:
        pki = make_pki(tmp_path)

        context = TransportPolicy().client_context(
            driver_default=lambda: ssl.create_default_context(cafile=pki.ca_file)
        )

        assert len(context.get_ca_certs()) == 1

    def test_the_driver_s_default_is_tightened_never_loosened(self) -> None:
        def loose() -> ssl.SSLContext:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
            context.minimum_version = ssl.TLSVersion.TLSv1

            return context

        context = TransportPolicy().client_context(driver_default=loose)

        assert context.verify_mode is ssl.CERT_REQUIRED
        assert context.check_hostname is True
        assert context.minimum_version is ssl.TLSVersion.TLSv1_2


class TestLocality:
    @pytest.mark.parametrize(
        ("host", "channel"),
        [
            ("localhost", "loopback"),
            ("127.0.0.2", "loopback"),
            ("::1", "loopback"),
            ("/var/run/postgresql", "unix"),
            ("db.localhost", "tcp"),
            ("10.0.0.1", "tcp"),
        ],
    )
    def test_locality_comes_from_the_host_string(self, host: str, channel: str) -> None:
        assert channel_of(host) == channel

    def test_forze_http_keeps_exporting_the_same_predicate(self) -> None:
        from forze_http.kernel.client.cleartext import is_loopback_host as http_predicate

        assert http_predicate is is_loopback_host


# ....................... #


class TestFindings:
    @pytest.mark.parametrize(
        ("overrides", "expected"),
        [
            ({}, ()),
            (
                {"encrypted": False, "verifies_chain": None, "verifies_hostname": None, "min_tls": None},
                (PLAINTEXT,),
            ),
            ({"verifies_chain": False}, (CHAIN_OFF,)),
            ({"verifies_hostname": False}, (HOSTNAME_OFF,)),
            ({"verifies_chain": False, "verifies_hostname": False}, (CHAIN_OFF, HOSTNAME_OFF)),
            ({"min_tls": None}, (UNDETERMINED,)),
            ({"encrypted": None}, (UNDETERMINED,)),
            ({"verifies_chain": None}, (UNDETERMINED,)),
            ({"verifies_hostname": None}, (UNDETERMINED,)),
        ],
        ids=[
            "verified",
            "plaintext-alone",
            "chain-off",
            "hostname-off",
            "both-off",
            "floor-unknown",
            "encryption-unknown",
            "chain-unknown",
            "hostname-unknown",
        ],
    )
    def test_each_rule_on_a_tcp_leg(self, overrides: dict[str, Any], expected: tuple[str, ...]) -> None:
        assert TransportGuard().findings(_leg(**overrides)) == expected

    def test_a_floor_below_the_policy_s(self) -> None:
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))

        assert guard.findings(_leg()) == (FLOOR_BELOW,)
        assert guard.findings(_leg(min_tls=TlsFloor.TLS1_3)) == ()

    @pytest.mark.parametrize("floor", [TlsFloor.TLS1_0, TlsFloor.TLS1_1])
    def test_a_legacy_floor_a_leg_allows_is_below_the_default(self, floor: TlsFloor) -> None:
        assert TransportGuard().findings(_leg(min_tls=floor)) == (FLOOR_BELOW,)

    def test_an_unknown_floor_never_reads_as_below(self) -> None:
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))

        assert guard.findings(_leg(min_tls=None)) == (UNDETERMINED,)

    @pytest.mark.parametrize("channel", ["loopback", "unix"])
    def test_a_local_plaintext_leg_is_silent_outside_production(self, channel: str) -> None:
        leg = _leg(channel=channel, encrypted=False, verifies_chain=None, verifies_hostname=None, min_tls=None)

        assert TransportGuard().findings(leg) == ()

    @pytest.mark.parametrize("channel", ["loopback", "unix"])
    def test_a_local_plaintext_leg_needs_a_declaration_in_production(self, channel: str) -> None:
        leg = _leg(channel=channel, encrypted=False, verifies_chain=None, verifies_hostname=None, min_tls=None)
        declared = LocalLeg(target=leg.target, channel=channel, reachable_by="a", attested_by="b")  # type: ignore[arg-type]

        assert TransportGuard(production=True).findings(leg) == (LOCAL_UNDECLARED,)
        assert (
            TransportGuard(production=True, policy=TransportPolicy(local=(declared,))).findings(leg)
            == ()
        )

    def test_a_local_leg_of_unknown_encryption_needs_a_declaration_too(self) -> None:
        leg = _leg(channel="loopback", encrypted=None)

        assert TransportGuard(production=True).findings(leg) == (LOCAL_UNDECLARED,)

    @pytest.mark.parametrize(
        "unknown", ["verifies_chain", "verifies_hostname", "min_tls"], ids=["chain", "hostname", "floor"]
    )
    @pytest.mark.parametrize("production", [False, True], ids=["development", "production"])
    def test_a_local_tls_leg_with_an_unknown_fact_is_undetermined(self, unknown: str, production: bool) -> None:
        leg = _leg(channel="loopback", **{unknown: None})

        assert TransportGuard(production=production).findings(leg) == (UNDETERMINED,)

    def test_a_declared_local_leg_on_a_tcp_host_does_not_match(self) -> None:
        leg = _leg(encrypted=False, verifies_chain=None, verifies_hostname=None, min_tls=None)
        declared = LocalLeg(target=leg.target, channel="loopback", reachable_by="a", attested_by="b")
        guard = TransportGuard(production=True, policy=TransportPolicy(local=(declared,)))

        assert guard.findings(leg) == (PLAINTEXT, LOCAL_MISMATCH)

    def test_a_unix_declaration_does_not_admit_a_loopback_leg(self) -> None:
        leg = _leg(channel="loopback", encrypted=False, verifies_chain=None, verifies_hostname=None, min_tls=None)
        declared = LocalLeg(target=leg.target, channel="unix", reachable_by="a", attested_by="b")
        guard = TransportGuard(production=True, policy=TransportPolicy(local=(declared,)))

        assert guard.findings(leg) == (LOCAL_MISMATCH,)


# ....................... #

_BREAKING = {
    PLAINTEXT: {"encrypted": False, "verifies_chain": None, "verifies_hostname": None, "min_tls": None},
    CHAIN_OFF: {"verifies_chain": False},
    HOSTNAME_OFF: {"verifies_hostname": False},
    UNDETERMINED: {"min_tls": None},
}


class TestTheDecision:
    @pytest.mark.parametrize("rule", sorted(_BREAKING))
    @pytest.mark.parametrize("enforce", [False, True], ids=["report", "enforce"])
    @pytest.mark.parametrize("production", [False, True], ids=["non-production", "production"])
    @pytest.mark.parametrize("exempt", [False, True], ids=["not-exempt", "exempt"])
    def test_only_enforce_in_production_without_an_exemption_refuses(
        self, spy: MagicMock, rule: str, enforce: bool, production: bool, exempt: bool
    ) -> None:
        leg = _leg(**_BREAKING[rule])
        guard = TransportGuard(
            policy=TransportPolicy(enforce=enforce),
            production=production,
            exempt=frozenset({leg.target}) if exempt else frozenset(),
        )

        if enforce and production and not exempt:
            with pytest.raises(CoreException) as caught:
                guard.admit(leg)

            assert caught.value.code == TRANSPORT_REFUSED
            assert caught.value.details == {"target": leg.target, "rules": [rule]}
            spy.warning.assert_not_called()

        else:
            guard.admit(leg)
            guard.admit(leg)

            spy.warning.assert_called_once()
            assert spy.warning.call_args.args == ("transport.leg.below_floor",)
            assert spy.warning.call_args.kwargs["target"] == leg.target
            assert spy.warning.call_args.kwargs["rule"] == rule

    def test_a_verified_leg_logs_nothing(self, spy: MagicMock) -> None:
        TransportGuard(policy=TransportPolicy(enforce=True), production=True).admit(_leg())

        spy.warning.assert_not_called()

    def test_each_rule_of_a_target_is_logged_once(self, spy: MagicMock) -> None:
        leg = _leg(verifies_chain=False, verifies_hostname=False)

        TransportGuard().admit(leg)
        TransportGuard().admit(leg)

        assert [call.kwargs["rule"] for call in spy.warning.call_args_list] == [CHAIN_OFF, HOSTNAME_OFF]

    def test_a_leg_not_judged_is_reported_then_refused(self, spy: MagicMock) -> None:
        target = _target()

        TransportGuard().admit_unjudged(target)
        assert spy.warning.call_args.kwargs["rule"] == NOT_JUDGED

        with pytest.raises(CoreException) as caught:
            TransportGuard(policy=TransportPolicy(enforce=True), production=True).admit_unjudged(target)

        assert caught.value.details == {"target": target, "rules": [NOT_JUDGED]}

        TransportGuard(
            policy=TransportPolicy(enforce=True), production=True, exempt=frozenset({target})
        ).admit_unjudged(target)

    def test_report_logs_each_rule_once_and_never_refuses(self, spy: MagicMock) -> None:
        target = _target()
        guard = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

        guard.report(target, (PLAINTEXT, CHAIN_OFF))
        guard.report(target, (PLAINTEXT,))

        assert [call.kwargs["rule"] for call in spy.warning.call_args_list] == [PLAINTEXT, CHAIN_OFF]
        assert spy.warning.call_args.kwargs["target"] == target

    def test_no_value_reaches_the_refusal_or_the_log(self, spy: MagicMock) -> None:
        leg = _leg(verifies_chain=False)

        with pytest.raises(CoreException) as caught:
            TransportGuard(policy=TransportPolicy(enforce=True), production=True).admit(leg)

        TransportGuard().admit(leg)

        for text in (str(caught.value), caught.value.summary, repr(caught.value.details), repr(spy.mock_calls)):
            assert HOST not in text


class TestTheDepKey:
    def test_a_bound_guard_is_returned(self) -> None:
        bound = TransportGuard(production=True)
        deps = MagicMock()
        deps.exists.return_value = True
        deps.provide.return_value = bound

        assert transport_guard_of(deps) is bound
        deps.provide.assert_called_once_with(TransportGuardDepKey)

    def test_without_one_the_default_reports(self) -> None:
        deps = MagicMock()
        deps.exists.return_value = False

        guard = transport_guard_of(deps)

        assert guard.policy.enforce is False
        assert guard.production is False
