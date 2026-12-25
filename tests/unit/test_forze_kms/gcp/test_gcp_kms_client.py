"""The GCP KMS kernel client (mocked google-cloud-kms).

The emulator suite covers the crypto happy paths; these pin what it cannot: the real-GCP
(secure transport) branch, the un-initialized guards, the partial-initialization cleanup,
and version destruction — which the emulator does not implement.
"""

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("google.cloud.kms")

from google.api_core.exceptions import AlreadyExists, FailedPrecondition, NotFound
from pydantic import BaseModel

from forze.application.execution import Exempt, ProductionPosture, build_runtime
from forze.base.exceptions import CoreException, ExceptionKind
from forze_kms.gcp import GcpKmsClient, GcpKmsConfig, GcpKmsDepsModule

# ----------------------- #

_KEY = "projects/p/locations/global/keyRings/r/cryptoKeys/k"
_RING = "projects/p/locations/global/keyRings/r"


def _gcp() -> MagicMock:
    inner = MagicMock()
    inner.encrypt = AsyncMock(return_value=SimpleNamespace(ciphertext=b"ct"))
    inner.decrypt = AsyncMock(return_value=SimpleNamespace(plaintext=b"pt"))
    inner.create_crypto_key = AsyncMock(return_value=SimpleNamespace(name=_KEY))

    return inner


def _client_with(inner: MagicMock, *, timeout: float | None = None) -> GcpKmsClient:
    client = GcpKmsClient()
    client._GcpKmsClient__client = inner  # type: ignore[attr-defined]
    client._GcpKmsClient__request_timeout = timeout  # type: ignore[attr-defined]

    return client


async def _aiter(items: list[Any]) -> Any:
    """The async-pageable list_crypto_key_versions returns."""

    class _Pager:
        def __aiter__(self) -> Any:
            async def _gen() -> Any:
                for item in items:
                    yield item

            return _gen()

    return _Pager()


# ....................... #


class TestConfig:
    def test_a_non_positive_timeout_fails_closed(self) -> None:
        with pytest.raises(CoreException):
            GcpKmsConfig(request_timeout=0)


# ....................... #


class TestLifecycle:
    async def test_operations_before_initialize_fail_closed(self) -> None:
        with pytest.raises(CoreException):
            await GcpKmsClient().encrypt(_KEY, b"x")

    async def test_close_before_initialize_is_a_no_op(self) -> None:
        await GcpKmsClient().close()

    async def test_health_reports_ok_once_initialized(self) -> None:
        assert await _client_with(_gcp()).health() == ("ok", True)

    async def test_health_reports_a_failure_without_raising(self) -> None:
        message, ok = await GcpKmsClient().health()

        assert ok is False
        assert message

    async def test_real_gcp_uses_the_default_secure_transport(self) -> None:
        """No endpoint → application-default credentials, no insecure channel."""

        client = GcpKmsClient()
        built: dict[str, Any] = {}

        def _factory(**kwargs: Any) -> MagicMock:
            built.update(kwargs)

            return _gcp()

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "forze_kms.gcp.kernel.client.client.KeyManagementServiceAsyncClient",
                _factory,
            )
            await client.initialize(config=GcpKmsConfig(request_timeout=3))

        assert built == {"credentials": None}

        async with client.client() as c:
            assert c is not None

    async def test_a_failed_client_build_closes_the_emulator_channel(self) -> None:
        """Nothing is published until every piece is built, so a retry cannot orphan it."""

        channel = MagicMock()
        channel.close = AsyncMock()
        client = GcpKmsClient()

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "forze_kms.gcp.kernel.client.client.grpc.aio.insecure_channel",
                lambda *_a, **_kw: channel,
            )
            # Stub the transport too: whether google's real one accepts a mock channel is
            # its business, not what this test is about — and letting it decide makes the
            # failure that reaches `initialize` depend on the installed grpc.
            mp.setattr(
                "forze_kms.gcp.kernel.client.client.KeyManagementServiceGrpcAsyncIOTransport",
                MagicMock(),
            )
            mp.setattr(
                "forze_kms.gcp.kernel.client.client.KeyManagementServiceAsyncClient",
                MagicMock(side_effect=RuntimeError("boom")),
            )

            with pytest.raises(RuntimeError, match="boom"):
                await client.initialize(endpoint="localhost:1")

        channel.close.assert_awaited_once()

        # ...and no half-built state was left behind.
        with pytest.raises(CoreException):
            await client.encrypt(_KEY, b"x")

    async def test_close_tears_down_an_owned_emulator_channel(self) -> None:
        channel = MagicMock()
        channel.close = AsyncMock()
        client = GcpKmsClient()

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "forze_kms.gcp.kernel.client.client.grpc.aio.insecure_channel",
                lambda *_a, **_kw: channel,
            )
            mp.setattr(
                "forze_kms.gcp.kernel.client.client.KeyManagementServiceGrpcAsyncIOTransport",
                MagicMock(),
            )
            mp.setattr(
                "forze_kms.gcp.kernel.client.client.KeyManagementServiceAsyncClient",
                MagicMock(return_value=_gcp()),
            )
            await client.initialize(endpoint="localhost:1")

        await client.close()

        channel.close.assert_awaited_once()


# ....................... #


class TestEndpoint:
    """Which transport an ``endpoint`` gets: plaintext only for a local or named emulator."""

    @staticmethod
    def _wire(mp: pytest.MonkeyPatch) -> tuple[MagicMock, dict[str, Any]]:
        insecure = MagicMock(return_value=MagicMock())
        built: dict[str, Any] = {}

        def _factory(**kwargs: Any) -> MagicMock:
            built.update(kwargs)

            return _gcp()

        mp.setattr("forze_kms.gcp.kernel.client.client.grpc.aio.insecure_channel", insecure)
        mp.setattr(
            "forze_kms.gcp.kernel.client.client.KeyManagementServiceGrpcAsyncIOTransport",
            MagicMock(),
        )
        mp.setattr(
            "forze_kms.gcp.kernel.client.client.KeyManagementServiceAsyncClient",
            _factory,
        )

        return insecure, built

    async def test_a_remote_endpoint_keeps_tls_and_credentials(self) -> None:
        credentials = MagicMock()
        client = GcpKmsClient()

        with pytest.MonkeyPatch.context() as mp:
            insecure, built = self._wire(mp)
            await client.initialize(endpoint="kms.internal.example:443", credentials=credentials)

        insecure.assert_not_called()
        assert built["credentials"] is credentials
        assert built["client_options"].api_endpoint == "kms.internal.example:443"

    @pytest.mark.parametrize(
        "endpoint",
        ["localhost:9010", "127.0.0.1:9010", "127.0.0.2:9010", "[::1]:9010", "unix:///tmp/kms"],
    )
    async def test_a_local_endpoint_opens_the_plaintext_emulator_channel(
        self, endpoint: str
    ) -> None:
        client = GcpKmsClient()

        with pytest.MonkeyPatch.context() as mp:
            insecure, built = self._wire(mp)
            await client.initialize(endpoint=endpoint)

        insecure.assert_called_once()
        assert insecure.call_args.args == (endpoint,)
        assert "credentials" not in built

    async def test_a_remote_emulator_is_plaintext_only_when_named_and_warns(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spy = MagicMock()
        monkeypatch.setattr("forze_kms.gcp.kernel.client.client.logger", spy)
        client = GcpKmsClient(allow_insecure_emulator=True)

        insecure, built = self._wire(monkeypatch)
        await client.initialize(endpoint="kms-emulator:9010")

        insecure.assert_called_once()
        assert insecure.call_args.args == ("kms-emulator:9010",)
        assert "credentials" not in built
        spy.warning.assert_called_once()
        assert spy.warning.call_args.args == ("gcp_kms.insecure_emulator",)

    async def test_the_opt_in_changes_nothing_without_an_endpoint(self) -> None:
        client = GcpKmsClient(allow_insecure_emulator=True)

        with pytest.MonkeyPatch.context() as mp:
            insecure, built = self._wire(mp)
            await client.initialize()

        insecure.assert_not_called()
        assert built == {"credentials": None}


class _PostureSettings(BaseModel):
    env: str | None = None


def _posture(env: str | None = None, *exempt: Exempt) -> ProductionPosture:
    return ProductionPosture(
        settings=_PostureSettings(env=env),
        environment="env",
        non_production=frozenset({"dev"}),
        rules=(),
        exempt=exempt,
    )


class TestPosture:
    """The emulator opt-in is a finding a production posture refuses unless it is exempted."""

    def test_a_production_posture_refuses_the_emulator_opt_in(self) -> None:
        module = GcpKmsDepsModule(client=GcpKmsClient(allow_insecure_emulator=True))

        with pytest.raises(CoreException) as caught:
            build_runtime(module, posture=_posture())

        assert "gcp_kms_client: " in caught.value.summary

    @pytest.mark.parametrize(
        ("allow", "env", "exempt"),
        [
            (True, "dev", ()),
            (False, None, ()),
            (True, None, (Exempt(target="gcp_kms_client", reason="staging emulator"),)),
        ],
        ids=["non-production", "no-opt-in", "exempted"],
    )
    def test_it_boots_otherwise(self, allow: bool, env: str | None, exempt: tuple[Exempt, ...]) -> None:
        module = GcpKmsDepsModule(client=GcpKmsClient(allow_insecure_emulator=allow))

        build_runtime(module, posture=_posture(env, *exempt))


# ....................... #


class TestCryptoOperations:
    async def test_encrypt_wraps_under_the_named_key(self) -> None:
        inner = _gcp()

        assert await _client_with(inner).encrypt(_KEY, b"dek") == b"ct"
        inner.encrypt.assert_awaited_once_with(name=_KEY, plaintext=b"dek")

    async def test_decrypt_unwraps_under_the_named_key(self) -> None:
        inner = _gcp()

        assert await _client_with(inner).decrypt(_KEY, b"ct") == b"pt"
        inner.decrypt.assert_awaited_once_with(name=_KEY, ciphertext=b"ct")

    async def test_the_configured_timeout_reaches_every_call(self) -> None:
        inner = _gcp()

        await _client_with(inner, timeout=4.0).encrypt(_KEY, b"dek")

        assert inner.encrypt.await_args.kwargs["timeout"] == 4.0


# ....................... #


class TestKeyAdministration:
    async def test_ensure_crypto_key_creates_it(self) -> None:
        inner = _gcp()

        name = await _client_with(inner).ensure_crypto_key(_RING, "k")

        assert name == _KEY
        assert inner.create_crypto_key.await_args.kwargs["crypto_key_id"] == "k"

    async def test_an_existing_key_is_a_no_op(self) -> None:
        """Idempotent provisioning: AlreadyExists resolves to the key's own name."""

        inner = _gcp()
        inner.create_crypto_key = AsyncMock(side_effect=AlreadyExists("exists"))

        assert await _client_with(inner).ensure_crypto_key(_RING, "k") == _KEY

    async def test_destroy_versions_destroys_only_the_approved_set_without_relisting(
        self,
    ) -> None:
        """GCP cannot delete a CryptoKey; teardown destroys the approved version names
        captured at approval and never re-lists, so a rotated successor is untouched."""

        approved = (
            f"{_KEY}/cryptoKeyVersions/1",
            f"{_KEY}/cryptoKeyVersions/2",
        )
        inner = _gcp()
        inner.list_crypto_key_versions = AsyncMock(side_effect=AssertionError("re-listed"))
        inner.destroy_crypto_key_version = AsyncMock(
            side_effect=[None, FailedPrecondition("crypto_key_version.state is DESTROYED")]
        )

        count = await _client_with(inner).destroy_crypto_key_versions(_KEY, approved)

        assert count == 1
        destroyed_names = [
            call.kwargs["name"]
            for call in inner.destroy_crypto_key_version.await_args_list
        ]
        assert destroyed_names == list(approved)
        inner.list_crypto_key_versions.assert_not_awaited()

    async def test_destroy_versions_destroys_an_approved_disabled_version(self) -> None:
        """An approved DISABLED version is destroyed, not filtered out by state.

        The approved set captured at retirement is authoritative; the client makes no
        state check of its own. Version 2 was DISABLED when the set was approved.
        """

        approved = (
            f"{_KEY}/cryptoKeyVersions/1",
            f"{_KEY}/cryptoKeyVersions/2",
        )
        inner = _gcp()
        inner.destroy_crypto_key_version = AsyncMock()

        count = await _client_with(inner).destroy_crypto_key_versions(_KEY, approved)

        assert count == 2
        destroyed_names = [
            call.kwargs["name"] for call in inner.destroy_crypto_key_version.await_args_list
        ]
        assert destroyed_names == list(approved)

    async def test_destroy_versions_reraises_other_preconditions(self) -> None:
        inner = _gcp()
        inner.destroy_crypto_key_version = AsyncMock(
            side_effect=FailedPrecondition("external key manager unavailable")
        )

        with pytest.raises(CoreException) as caught:
            await _client_with(inner).destroy_crypto_key_versions(
                _KEY, (f"{_KEY}/cryptoKeyVersions/1",)
            )

        assert caught.value.kind is ExceptionKind.INFRASTRUCTURE

    async def test_a_foreign_key_version_is_rejected_before_any_rpc(self) -> None:
        other_key = "projects/p/locations/global/keyRings/r/cryptoKeys/other"
        approved = (
            f"{_KEY}/cryptoKeyVersions/1",
            f"{other_key}/cryptoKeyVersions/1",
        )
        inner = _gcp()
        inner.destroy_crypto_key_version = AsyncMock()

        with pytest.raises(CoreException) as caught:
            await _client_with(inner).destroy_crypto_key_versions(_KEY, approved)

        assert caught.value.kind is ExceptionKind.VALIDATION
        inner.destroy_crypto_key_version.assert_not_awaited()

    @pytest.mark.parametrize(
        "version_names",
        [
            (f"{_KEY}/1",),
            (f"{_KEY}/cryptoKeyVersions/",),
            (f"{_KEY}/cryptoKeyVersions/1/extra",),
            (f"{_KEY}/cryptoKeyVersions/../other",),
            (f"{_KEY}/cryptoKeyVersions/abc",),
            (f"{_KEY}2/cryptoKeyVersions/1",),
            (f"{_KEY}/cryptoKeyVersions/\u0661",),
            (f"{_KEY}/cryptoKeyVersions/1\u00b2",),
            (f"{_KEY}/cryptoKeyVersions/\u0661\u0662",),
        ],
    )
    async def test_malformed_version_names_are_rejected_before_any_rpc(
        self, version_names: tuple[str, ...]
    ) -> None:
        inner = _gcp()
        inner.destroy_crypto_key_version = AsyncMock()

        with pytest.raises(CoreException) as caught:
            await _client_with(inner).destroy_crypto_key_versions(_KEY, version_names)

        assert caught.value.kind is ExceptionKind.VALIDATION
        inner.destroy_crypto_key_version.assert_not_awaited()

    async def test_a_trailing_slash_on_the_key_name_is_normalized(self) -> None:
        approved = (f"{_KEY}/cryptoKeyVersions/1",)
        inner = _gcp()
        inner.destroy_crypto_key_version = AsyncMock()

        count = await _client_with(inner).destroy_crypto_key_versions(f"{_KEY}/", approved)

        assert count == 1
        inner.destroy_crypto_key_version.assert_awaited_once()


def test_gcp_kms_client_emulator_opt_in_cannot_change_after_construction() -> None:
    import attrs

    from forze_kms.gcp.kernel.client.client import GcpKmsClient

    client = GcpKmsClient()

    with pytest.raises(attrs.exceptions.FrozenAttributeError):
        client.allow_insecure_emulator = True


# ....................... #
# Provider key-instance identity


async def test_list_crypto_key_versions_returns_sorted_names_and_creation_times() -> None:
    from datetime import UTC, datetime

    aware = datetime(2025, 1, 2, tzinfo=UTC)
    naive = datetime(2025, 1, 1)
    converted = datetime(2025, 1, 3, tzinfo=UTC)
    inner = _gcp()
    inner.list_crypto_key_versions = AsyncMock(
        return_value=await _aiter(
            [
                SimpleNamespace(name=f"{_KEY}/cryptoKeyVersions/2", create_time=aware),
                SimpleNamespace(
                    name=f"{_KEY}/cryptoKeyVersions/1",
                    create_time=naive,
                ),
                SimpleNamespace(
                    name=f"{_KEY}/cryptoKeyVersions/3",
                    create_time=SimpleNamespace(ToDatetime=lambda tzinfo=None: converted),
                ),
            ]
        )
    )

    versions = await _client_with(inner).list_crypto_key_versions(_KEY)

    assert versions == (
        (f"{_KEY}/cryptoKeyVersions/1", datetime(2025, 1, 1, tzinfo=UTC)),
        (f"{_KEY}/cryptoKeyVersions/2", aware),
        (f"{_KEY}/cryptoKeyVersions/3", converted),
    )


async def test_list_crypto_key_versions_absent_key_is_empty() -> None:
    inner = _gcp()
    inner.list_crypto_key_versions = AsyncMock(side_effect=NotFound("gone"))

    assert await _client_with(inner).list_crypto_key_versions(_KEY) == ()


async def test_list_crypto_key_versions_without_usable_create_time_is_internal() -> None:
    inner = _gcp()
    inner.list_crypto_key_versions = AsyncMock(
        return_value=await _aiter(
            [SimpleNamespace(name=f"{_KEY}/cryptoKeyVersions/1", create_time=None)]
        )
    )

    with pytest.raises(CoreException) as caught:
        await _client_with(inner).list_crypto_key_versions(_KEY)
    assert caught.value.kind is ExceptionKind.INTERNAL
