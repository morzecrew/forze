"""Unit tests for :class:`~forze_bigquery.kernel.client.BigQueryClient`."""

import asyncio
import os
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import pytest
from pydantic import BaseModel

from forze.application.contracts.secrets import SecretRef
from forze.application.execution import ProductionPosture, build_runtime
from forze.base.exceptions import CoreException
from forze.base.primitives.owned_temp_path import OwnedTempPath
from forze_bigquery import BigQueryDepsModule
from forze_bigquery.kernel.client import RoutedBigQueryClient
from forze_bigquery.kernel.client.client import BigQueryClient, BigQueryConfig
from forze_dst.runtime import run_simulation

# ----------------------- #

_SA_JSON = '{"type":"service_account","project_id":"p"}'


@pytest.mark.asyncio
async def test_close_unlinks_owned_service_file() -> None:
    credential_path = OwnedTempPath.materialize_text(_SA_JSON, prefix="forze-bq-test-")
    client = BigQueryClient()

    mock_session = MagicMock()
    mock_session.close = AsyncMock()

    with patch(
        "forze_bigquery.kernel.client.client.ClientSession",
        return_value=mock_session,
    ):
        await client.initialize(
            "test-project",
            service_file=credential_path.path,
            service_file_owned=credential_path.owned,
        )
        await client.close()

    assert credential_path.path is not None
    assert not Path(credential_path.path).exists()


# ....................... #
# Emulator host


async def _initialized(env: dict[str, str], client: BigQueryClient | None = None) -> BigQueryClient:
    client = client or BigQueryClient()

    with patch.dict(os.environ, env):
        await client.initialize("test-project")

    return client


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "emulator_host",
    ["http://localhost:9050", "http://127.0.0.2:9050", "http://[::1]:9050", "localhost:9050"],
)
async def test_a_loopback_emulator_host_is_reached_without_credentials(
    emulator_host: str,
) -> None:
    client = await _initialized({"BIGQUERY_EMULATOR_HOST": emulator_host})

    try:
        assert client.job()._api_is_dev is True
        assert client.table("d", "t")._api_is_dev is True
        assert client.job()._api_root == emulator_host

    finally:
        await client.close()


@pytest.mark.asyncio
async def test_a_remote_https_emulator_host_keeps_credentials() -> None:
    client = await _initialized({"BIGQUERY_EMULATOR_HOST": "https://bq.internal.example/"})

    try:
        for api in (client.job(), client.table("d", "t")):
            assert api._api_is_dev is False
            assert api._api_root == "https://bq.internal.example"

    finally:
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("emulator_host", ["http://bq-emulator:9050", "bq-emulator:9050"])
async def test_a_remote_plaintext_emulator_host_needs_the_named_opt_in(
    emulator_host: str,
) -> None:
    client = BigQueryClient()

    with patch.dict(os.environ, {"BIGQUERY_EMULATOR_HOST": emulator_host}):
        with pytest.raises(CoreException) as caught:
            await client.initialize("test-project")

    assert caught.value.code == "bigquery_emulator_cleartext"
    assert "allow_insecure_emulator" in str(caught.value)

    # Nothing was opened, so a corrected retry starts clean.
    with pytest.raises(CoreException):
        client.job()


@pytest.mark.asyncio
async def test_a_remote_emulator_host_named_by_the_opt_in_is_an_emulator_and_warns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spy = MagicMock()
    monkeypatch.setattr("forze_bigquery.kernel.client.client.logger", spy)

    client = await _initialized(
        {"BIGQUERY_EMULATOR_HOST": "http://bq-emulator:9050"},
        BigQueryClient(allow_insecure_emulator=True),
    )

    try:
        assert client.job()._api_is_dev is True
        spy.warning.assert_called_once()
        assert spy.warning.call_args.args == ("bigquery.insecure_emulator",)

    finally:
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "emulator_host",
    ["http://user:s3cret@bq-emulator:9050", "http://bq-emulator:9050/p?token=s3cret#s3cret"],
    ids=["userinfo", "path-query-fragment"],
)
async def test_an_emulator_host_secret_reaches_neither_the_warning_nor_the_error(
    monkeypatch: pytest.MonkeyPatch, emulator_host: str
) -> None:
    host = {"BIGQUERY_EMULATOR_HOST": emulator_host}
    spy = MagicMock()
    monkeypatch.setattr("forze_bigquery.kernel.client.client.logger", spy)
    client = await _initialized(host, BigQueryClient(allow_insecure_emulator=True))
    await client.close()

    assert spy.warning.call_args.kwargs["api_root"] == "http://bq-emulator:9050"

    with patch.dict(os.environ, host):
        with pytest.raises(CoreException) as caught:
            await BigQueryClient().initialize("test-project")

    assert "s3cret" not in str(caught.value)
    assert caught.value.details == {"api_root": "http://bq-emulator:9050"}


@pytest.mark.asyncio
@pytest.mark.parametrize("emulator_host", ["http://user:s3cret@host\uff1a80", "http://user:s3cret@[::1"])
async def test_an_emulator_host_that_does_not_parse_is_refused_without_echoing_it(
    emulator_host: str,
) -> None:
    with patch.dict(os.environ, {"BIGQUERY_EMULATOR_HOST": emulator_host}):
        with pytest.raises(CoreException) as caught:
            await BigQueryClient(allow_insecure_emulator=True).initialize("test-project")

    assert caught.value.code == "bigquery_emulator_invalid_url"
    assert "s3cret" not in str(caught.value)
    assert caught.value.__cause__ is None


@pytest.mark.asyncio
async def test_an_emulator_host_set_after_startup_does_not_change_the_service() -> None:
    client = await _initialized({"BIGQUERY_EMULATOR_HOST": ""})

    try:
        with patch.dict(os.environ, {"BIGQUERY_EMULATOR_HOST": "bq-emulator:9050"}):
            job = client.job()

        assert job._api_is_dev is False
        assert job._api_root == "https://www.googleapis.com/bigquery/v2"
        assert client.api_root is None

    finally:
        await client.close()


class _PostureSettings(BaseModel):
    env: str | None = None


def _posture(env: str | None = None) -> ProductionPosture:
    return ProductionPosture(
        settings=_PostureSettings(env=env),
        environment="env",
        non_production=frozenset({"dev"}),
        rules=(),
    )


def _routed(*, allow_insecure_emulator: bool) -> RoutedBigQueryClient:
    return RoutedBigQueryClient(
        secrets=MagicMock(),
        secret_ref_for_tenant=lambda tid: SecretRef(path=f"tenants/{tid}/bigquery"),
        tenant_provider=lambda: None,
        allow_insecure_emulator=allow_insecure_emulator,
    )


@pytest.mark.parametrize("routed", [False, True], ids=["static", "routed"])
def test_a_production_posture_refuses_the_emulator_opt_in(routed: bool) -> None:
    client = (
        _routed(allow_insecure_emulator=True)
        if routed
        else BigQueryClient(allow_insecure_emulator=True)
    )

    with pytest.raises(CoreException) as caught:
        build_runtime(BigQueryDepsModule(client=client), posture=_posture())

    assert "bigquery_client: " in caught.value.summary


@pytest.mark.parametrize(("allow", "env"), [(True, "dev"), (False, None)], ids=["non-production", "no-opt-in"])
def test_a_production_posture_boots_otherwise(allow: bool, env: str | None) -> None:
    client = BigQueryClient(allow_insecure_emulator=allow)

    build_runtime(BigQueryDepsModule(client=client), posture=_posture(env))


@pytest.mark.asyncio
async def test_a_routed_tenant_client_carries_the_emulator_opt_in() -> None:
    routed = _routed(allow_insecure_emulator=True)
    creds = MagicMock(project_id="p", service_file=None, service_account_json=None)

    with patch("forze_bigquery.kernel.client.routed_client.BigQueryClient") as ctor:
        ctor.return_value.initialize = AsyncMock()
        await routed.initialize_client(UUID(int=1), creds)

    ctor.assert_called_once_with(allow_insecure_emulator=True)


@pytest.mark.asyncio
async def test_poll_job_done_returns_on_done_status() -> None:
    # Exercises the poll-attempt clamp and the happy-path completion.
    client = BigQueryClient()
    fake_job = MagicMock()
    fake_job.get_job = AsyncMock(return_value={"status": {"state": "DONE"}})

    with patch.object(BigQueryClient, "job", return_value=fake_job):
        poll = client._BigQueryClient__poll_job_done
        await poll("job-1", deadline=asyncio.get_running_loop().time() + 60)

    fake_job.get_job.assert_awaited_once()


def test_polling_stops_at_the_deadline_however_slow_each_poll_is() -> None:
    # Each poll is an RPC that takes 0.4 s. Counting polls (1 s / 50 ms = 20) would wait
    # about 9 s; the deadline stops it at 1 s. Virtual time, so a loaded runner cannot stretch it.
    async def scenario() -> float:
        client = BigQueryClient()
        fake_job = MagicMock()

        async def _slow_rpc(**_kwargs: object) -> dict[str, object]:
            await asyncio.sleep(0.4)
            return {"status": {"state": "RUNNING"}}

        fake_job.get_job = _slow_rpc
        config = BigQueryConfig(poll_interval=timedelta(milliseconds=50))
        loop = asyncio.get_running_loop()
        started = loop.time()

        with (
            patch.object(BigQueryClient, "job", return_value=fake_job),
            patch.object(BigQueryClient, "_BigQueryClient__require_config", return_value=config),
            pytest.raises(CoreException, match="polling timed out"),
        ):
            await client._BigQueryClient__poll_job_done("job-1", deadline=started + 1.0)  # type: ignore[attr-defined]

        return loop.time() - started

    assert run_simulation(scenario) == pytest.approx(1.0)


def test_the_results_fetch_counts_against_the_query_timeout() -> None:
    # The query and the polling finish at once; the results call then hangs. The whole wait is
    # one clock, so the 1 s route ends at 1 s, not 1 s after the results call starts. Virtual
    # time, so a loaded runner cannot stretch it.
    async def scenario() -> float:
        client = BigQueryClient()
        fake_job = MagicMock()
        fake_job.query = AsyncMock(
            return_value={"jobComplete": False, "jobReference": {"jobId": "j"}}
        )
        fake_job.get_job = AsyncMock(return_value={"status": {"state": "DONE"}})

        async def _hanging_results(**_kwargs: object) -> dict[str, object]:
            await asyncio.sleep(5)
            return {}

        fake_job.get_query_results = _hanging_results
        loop = asyncio.get_running_loop()
        started = loop.time()

        with (
            patch.object(BigQueryClient, "job", return_value=fake_job),
            patch.object(
                BigQueryClient, "_BigQueryClient__require_config", return_value=BigQueryConfig()
            ),
            pytest.raises(CoreException, match="timed out"),
        ):
            await client.run_query("SELECT 1", timeout=timedelta(seconds=1))

        return loop.time() - started

    assert run_simulation(scenario) == pytest.approx(1.0)


def _job_client(fake_job: MagicMock) -> tuple[BigQueryClient, Any]:
    client = BigQueryClient()
    patches = (
        patch.object(BigQueryClient, "job", return_value=fake_job),
        patch.object(
            BigQueryClient, "_BigQueryClient__require_config", return_value=BigQueryConfig()
        ),
    )
    return client, patches


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "message"),
    [
        ({"status": {"state": "DONE", "errors": [{"reason": "x"}]}}, "job failed"),
        ({"status": {"state": "FAILED"}}, "ended with state"),
    ],
)
async def test_a_job_that_ends_badly_is_refused(status: dict[str, Any], message: str) -> None:
    fake_job = MagicMock()
    fake_job.query = AsyncMock(return_value={"jobComplete": False, "jobReference": {"jobId": "j"}})
    fake_job.get_job = AsyncMock(return_value=status)
    client, (job_patch, config_patch) = _job_client(fake_job)

    with job_patch, config_patch, pytest.raises(CoreException, match=message):
        await client.run_query("SELECT 1", timeout=timedelta(seconds=5))


@pytest.mark.asyncio
async def test_an_incomplete_query_without_a_job_id_is_refused() -> None:
    fake_job = MagicMock()
    fake_job.query = AsyncMock(return_value={"jobComplete": False, "jobReference": {}})
    client, (job_patch, config_patch) = _job_client(fake_job)

    with job_patch, config_patch, pytest.raises(CoreException, match="did not return a job id"):
        await client.run_query("SELECT 1", timeout=timedelta(seconds=5))


@pytest.mark.asyncio
async def test_a_polled_job_returns_its_results() -> None:
    fake_job = MagicMock()
    fake_job.query = AsyncMock(return_value={"jobComplete": False, "jobReference": {"jobId": "j"}})
    fake_job.get_job = AsyncMock(return_value={"status": {"state": "DONE"}})
    fake_job.get_query_results = AsyncMock(
        return_value={
            "schema": {"fields": [{"name": "n", "type": "INTEGER", "mode": "NULLABLE"}]},
            "rows": [{"f": [{"v": "7"}]}],
            "totalRows": "1",
        }
    )
    client, (job_patch, config_patch) = _job_client(fake_job)

    with job_patch, config_patch:
        result = await client.run_query("SELECT 7 AS n", timeout=timedelta(seconds=5))

    assert result.rows == [{"n": 7}]


def test_bigquery_client_emulator_opt_in_cannot_change_after_construction() -> None:
    import attrs

    from forze_bigquery.kernel.client.client import BigQueryClient

    client = BigQueryClient()

    with pytest.raises(attrs.exceptions.FrozenAttributeError):
        client.allow_insecure_emulator = True
