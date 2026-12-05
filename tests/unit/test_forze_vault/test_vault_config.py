"""Unit tests for :class:`forze_vault.kernel.client.VaultConfig` (no Vault I/O)."""

from unittest.mock import MagicMock

import pytest
from pydantic import BaseModel

from forze.application.execution import ProductionPosture, build_runtime
from forze.base.exceptions import CoreException, ExceptionKind

pytest.importorskip("hvac")

from forze_vault.execution import VaultDepsModule
from forze_vault.kernel.client import VaultClient, VaultConfig, value_objects

# ----------------------- #


class TestUrl:
    """The same address rule as :class:`~forze_vault.settings.VaultSettings`, held by the
    config every client is built from."""

    @pytest.mark.parametrize(
        ("url", "message"),
        [
            ("http://vault.internal:8200", "must be https"),
            ("http://10.0.0.5:8200", "must be https"),
            ("", "must start with https"),
            ("vault.internal", "must start with https"),
            ("ftp://127.0.0.1:8200", "must start with https"),
            ("https://", "must name a host"),
            ("https://v:99999", "invalid port"),
        ],
    )
    def test_refuses_an_address_that_is_not_https_or_loopback(self, url: str, message: str) -> None:
        with pytest.raises(CoreException, match=message) as caught:
            VaultConfig(url=url, token="t")

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    # ....................... #

    @pytest.mark.parametrize(
        "url",
        [
            "https://vault.internal:8200",
            "http://127.0.0.1:8200",
            "http://localhost:8200",
            "http://[::1]:8200",
        ],
    )
    def test_accepts_https_and_plaintext_to_loopback(self, url: str) -> None:
        assert VaultConfig(url=url, token="t").url == url


# ....................... #


class TestVerify:
    """Unverified TLS to a remote Vault is allowed, and never silent."""

    @staticmethod
    def _warnings(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
        # The kernel logger is structlog-backed and writes past caplog, so it is patched.
        spy = MagicMock()
        monkeypatch.setattr(value_objects, "logger", spy)

        return spy

    def test_unverified_tls_to_a_remote_host_warns(self, monkeypatch: pytest.MonkeyPatch) -> None:
        spy = self._warnings(monkeypatch)

        config = VaultConfig(url="https://vault.internal", token="hvs.secret", verify=False)

        assert config.skips_tls_verification is True
        spy.warning.assert_called_once()
        assert spy.warning.call_args.args == ("vault.client.unverified_tls",)
        assert "hvs.secret" not in str(spy.warning.call_args)

    # ....................... #

    @pytest.mark.parametrize(
        ("url", "verify"),
        [
            ("https://vault.internal", True),
            ("https://vault.internal", "/etc/ssl/private-ca.pem"),
            ("https://127.0.0.1:8200", False),
            ("http://127.0.0.1:8200", False),
        ],
    )
    def test_verified_or_loopback_is_quiet(
        self, url: str, verify: bool | str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spy = self._warnings(monkeypatch)

        config = VaultConfig(url=url, token="t", verify=verify)

        assert config.skips_tls_verification is False
        spy.warning.assert_not_called()

    # ....................... #

    @pytest.mark.parametrize("verify", ["", "   "])
    def test_refuses_a_blank_ca_bundle_path(self, verify: str) -> None:
        """A path, when given, must name a CA bundle."""

        with pytest.raises(CoreException, match="CA bundle") as caught:
            VaultConfig(url="https://vault.internal", token="t", verify=verify)

        assert caught.value.kind is ExceptionKind.CONFIGURATION


# ....................... #


class _Settings(BaseModel):
    env: str | None = None


class TestPosture:
    """The client reports the same condition to a production posture, which refuses it."""

    @staticmethod
    def _module(url: str = "https://vault.internal", *, verify: bool = False) -> VaultDepsModule:
        return VaultDepsModule(
            client=VaultClient(config=VaultConfig(url=url, token="t", verify=verify))
        )

    @staticmethod
    def _posture(env: str | None = None) -> ProductionPosture:
        return ProductionPosture(
            settings=_Settings(env=env),
            environment="env",
            non_production=frozenset({"dev"}),
            rules=(),
        )

    def test_a_production_posture_refuses_unverified_tls(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(self._module(), posture=self._posture())

        assert "vault_client: skips TLS certificate verification" in caught.value.summary

    # ....................... #

    @pytest.mark.parametrize(
        ("url", "verify", "env"),
        [
            ("https://vault.internal", False, "dev"),
            ("https://vault.internal", True, None),
            ("https://127.0.0.1:8200", False, None),
        ],
        ids=["non-production", "verified", "loopback"],
    )
    def test_it_boots_otherwise(self, url: str, verify: bool, env: str | None) -> None:
        build_runtime(self._module(url, verify=verify), posture=self._posture(env))


def test_vault_client_config_cannot_be_replaced_after_construction() -> None:
    import attrs

    from forze_vault.kernel.client import VaultClient

    client = VaultClient(config=VaultConfig(url="https://vault.example.com", token="t"))

    with pytest.raises(attrs.exceptions.FrozenAttributeError):
        client.config = VaultConfig(url="https://vault.example.com", token="t", verify=False)
