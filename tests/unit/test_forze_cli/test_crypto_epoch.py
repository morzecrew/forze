"""``forze crypto epoch show|init|raise|grant`` against the sample in
:mod:`tests.support.floor_cli_app`, by import string.

Each command starts the app's runtime, whose startup reads the floor as any process does, and
writes one JSON document to stdout; the value to declare goes to stderr.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from forze_cli.app import app
from tests.support import floor_cli_app as sample
from tests.support import ops_cli_app as ops

# ----------------------- #

runner = CliRunner()

_MODULE = "tests.support.floor_cli_app"
_GCM = "fzev1/aes-256-gcm"


@pytest.fixture(autouse=True)
def _reset() -> None:
    sample.reset()


def _epoch(*args: str, app_name: str = "FLOOR", key: str | None = ops.API_KEY) -> Result:
    return runner.invoke(
        app,
        ["crypto", "epoch", *args, "--app", f"{_MODULE}:{app_name}"],
        env={"FORZE_API_KEY": key, "FORZE_OPS_APP": None},
    )


def _doc(result: Result, code: int = 0) -> Any:
    assert result.exit_code == code, (result.stdout, result.stderr)

    return json.loads(result.stdout)


def _refused(result: Result, code: int, error: str) -> None:
    assert result.exit_code == code, (result.stdout, result.stderr)
    assert f"({error})" in result.stderr
    assert result.stdout == ""


# ....................... #


class TestShowAndInit:
    def test_show_before_init_reports_an_uninitialized_floor(self) -> None:
        shown = _doc(_epoch("show"))

        assert shown["status"] == "uninitialized"
        assert (shown["floor"], shown["persisted"], shown["policy_epoch"]) == (0, None, 3)

    def test_init_writes_the_declared_floor_and_names_the_operator(self) -> None:
        sample.SETTINGS["declared"] = 2

        # Declared above 0 with no record: the startup step refuses before init can run.
        _refused(_epoch("init", "--reason", "first"), 78, "core.crypto.floor_record_missing")

        sample.SETTINGS["declared"] = 0
        written = _doc(_epoch("init", "--reason", "first"))

        assert (written["epoch"], written["raised_by"]) == (0, str(ops.OPERATOR))
        _refused(_epoch("init", "--reason", "again"), 4, "core.crypto.floor_record_exists")

    def test_a_composition_reading_no_floor_is_a_configuration_error(self) -> None:
        result = runner.invoke(
            app,
            ["crypto", "epoch", "show", "--app", "tests.support.ops_cli_app:API"],
            env={"FORZE_API_KEY": ops.API_KEY, "FORZE_OPS_APP": None},
        )

        _refused(result, 78, "cli_no_security_floor")

    def test_what_the_app_prints_at_startup_goes_to_stderr(self) -> None:
        result = _epoch("show", app_name="CHATTY")

        assert _doc(result)["status"] == "uninitialized"
        assert "printed at startup" in result.stderr

    def test_a_runtime_that_is_not_serverless_is_refused(self) -> None:
        result = _epoch("show", app_name="NOT_SERVERLESS")

        assert result.exit_code == 78
        assert "SERVERLESS" in result.stderr


@pytest.mark.parametrize(("platform", "selector"), [("win32", True), ("linux", False)])
def test_a_command_runs_on_a_loop_psycopg_accepts(
    monkeypatch: pytest.MonkeyPatch, platform: str, selector: bool
) -> None:
    # A Postgres-backed floor is read at startup, and psycopg refuses Windows' proactor loop.
    import asyncio
    import sys

    seen: dict[str, object] = {}

    def run(coroutine: Any, **kwargs: object) -> dict[str, Any]:
        coroutine.close()
        seen.update(kwargs)
        return {}

    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(asyncio, "run", run)

    assert _doc(_epoch("show")) == {}
    assert (seen.get("loop_factory") is asyncio.SelectorEventLoop) is selector


class TestRaise:
    def test_a_raise_prints_the_record_and_the_value_to_declare(self) -> None:
        _doc(_epoch("init", "--reason", "first"))

        result = _epoch("raise", "--to", "3", "--reason", "policy 3 shipped")
        raised = _doc(result)

        assert (raised["epoch"], raised["declare"]) == (3, 3)
        assert "CryptoDepsModule(security_floor=3)" in result.stderr
        assert sample.AUDITED[-1].action == "crypto.security_floor.raise"

    @pytest.mark.parametrize(
        ("args", "code", "error"),
        [
            (("--to", "0"), 4, "core.crypto.floor_regression"),
            (("--to", "4"), 4, "core.crypto.floor_ahead_of_policy"),
            ((), 4, "core.crypto.floor_input_invalid"),
            (("--withdraw", "issue:fzev1/rot13"), 4, "core.crypto.floor_input_invalid"),
        ],
        ids=["regression", "ahead-of-policy", "nothing", "uncatalogued"],
    )
    def test_a_raise_that_raises_nothing_is_refused(
        self, args: tuple[str, ...], code: int, error: str
    ) -> None:
        _doc(_epoch("init", "--reason", "first"))

        _refused(_epoch("raise", *args, "--reason", "again"), code, error)

    def test_a_withdrawal_alone_keeps_the_epoch(self) -> None:
        _doc(_epoch("init", "--reason", "first"))
        _doc(_epoch("raise", "--to", "3", "--reason", "policy 3"))

        written = _doc(_epoch("raise", "--withdraw", f"issue:{_GCM}", "--reason", "weak"))

        assert (written["epoch"], written["withdrawn"]) == (3, {"issue": [_GCM]})
        assert _doc(_epoch("show"))["withdrawn"] == {"issue": [_GCM]}

    def test_the_raise_with_no_record_is_refused(self) -> None:
        _refused(
            _epoch("raise", "--to", "3", "--reason", "x"), 78, "core.crypto.floor_record_missing"
        )


class TestGrant:
    def _raised(self) -> None:
        _doc(_epoch("init", "--reason", "first"))
        _doc(_epoch("raise", "--to", "3", "--reason", "policy 3"))

    def test_a_grant_admits_the_old_binary_and_is_audited_first(self) -> None:
        self._raised()
        sample.SETTINGS["epoch"] = 2
        _refused(_epoch("show"), 78, "core.crypto.policy_below_floor")
        sample.SETTINGS["epoch"] = 3

        result = _epoch("grant", "--admit-epoch", "2", "--expires", "24h", "--reason", "restore")
        granted = _doc(result)

        assert [g["admit_epoch"] for g in granted["grants"]] == [2]
        # Declaring the floor would refuse the epoch the grant admits before it is read.
        assert "declare" not in granted
        assert "security_floor=" not in result.stderr
        assert sample.AUDITED[-1].action == "crypto.security_floor.grant"
        assert sample.AUDITED[-1].actor_id == ops.OPERATOR

        sample.SETTINGS["epoch"] = 2
        assert _doc(_epoch("show"))["policy_epoch"] == 2

    @pytest.mark.parametrize(
        ("app_name", "audit", "expires"),
        [("FLOOR_STATIC", True, "1h"), ("FLOOR", False, "1h"), ("FLOOR", True, "73h")],
        ids=["unverified", "no-audit-sink", "over-the-ceiling"],
    )
    def test_a_grant_is_refused(self, app_name: str, audit: bool, expires: str) -> None:
        self._raised()
        sample.SETTINGS["audit"] = audit

        result = _epoch(
            "grant",
            "--admit-epoch",
            "2",
            "--expires",
            expires,
            "--reason",
            "restore",
            app_name=app_name,
        )

        _refused(result, 5, "core.crypto.floor_grant_refused")

    # The last is past the digits int() converts from a string.
    @pytest.mark.parametrize("expires", ["soon", "1y", "99999999999d", "9" * 5000 + "h"])
    def test_a_malformed_expiry_is_a_usage_error(self, expires: str) -> None:
        result = _epoch("grant", "--admit-epoch", "2", "--expires", expires, "--reason", "x")

        assert result.exit_code == 2, result.stderr

    def test_without_an_api_key_it_is_an_authentication_error(self) -> None:
        self._raised()

        result = _epoch("grant", "--admit-epoch", "2", "--expires", "1h", "--reason", "x", key="")

        _refused(result, 5, "cli_api_key_missing")
