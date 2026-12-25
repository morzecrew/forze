"""HashiCorp Vault KV v2 client backed by ``hvac``."""

from forze_vault._compat import require_vault

require_vault()

# ....................... #

import asyncio
import base64
import contextlib
from datetime import UTC, datetime
from typing import Any, cast, final
from urllib.parse import urlsplit

import attrs
import hvac
import requests
from hvac.exceptions import InvalidPath, ParamValidationError, VaultError
from jwt.utils import base64url_decode
from requests import PreparedRequest, Response
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.application.execution import WiringFinding
from forze.base.exceptions import exc
from forze.base.primitives import GuardedLifecycle, JsonDict
from forze_vault.kernel import transport
from forze_vault.kernel._logger import logger

from ..._net import is_loopback
from .port import VaultClientPort
from .value_objects import VaultConfig, VaultTransitKeyMetadata

# ----------------------- #

RENEW_FAILURE_RETRY_SECONDS = 30.0
"""Backoff before retrying a failed token renewal."""

MIN_RENEW_DELAY_SECONDS = 1.0
"""Lower bound for the derived renewal cadence."""

# ----------------------- #


# ....................... #


class _RedirectGuardingSession(requests.Session):
    """A session that follows a redirect from an ``https`` address only to another
    ``https`` address, and to a plain ``http`` address only on a loopback host."""

    def rebuild_auth(self, prepared_request: PreparedRequest, response: Response) -> None:
        """Refuse a redirect the Vault address rules refuse, then defer to ``requests``.

        A redirect from ``https`` must stay on ``https``. One from ``http`` may go to
        ``https`` on any host, or to ``http`` on a loopback host. ``requests`` calls this
        for every redirect it follows, before sending it.

        :param prepared_request: The request about to be sent to the redirect target.
        :param response: The redirect response.
        :raises CoreException: ``infrastructure``, for a redirect from ``https`` to any
            other scheme, or to a non-``https`` address off this host.
        """

        target = urlsplit(prepared_request.url or "")

        if target.scheme != "https":
            if urlsplit(response.url).scheme == "https":
                raise exc.infrastructure(
                    "Vault redirected an https request to a non-https address; not following it",
                )

            # The rule `VaultConfig` holds for the configured address.
            if not is_loopback(target.hostname):
                raise exc.infrastructure(
                    "Vault redirected a request to a non-https address off this host; "
                    "not following it",
                )

        super().rebuild_auth(prepared_request, response)


# ....................... #


def build_session(url: str, *, retry: Retry) -> requests.Session:
    """The HTTP session a Vault client talks through.

    :param url: The configured Vault address, read only to decide whether it is loopback.
    :param retry: Retry policy mounted on both schemes.
    :returns: A session that retries, follows a redirect from ``https`` only to ``https``
        and to plain ``http`` only on loopback, and ignores the proxy environment on
        loopback.
    """

    session = _RedirectGuardingSession()
    session.mount("http://", HTTPAdapter(max_retries=retry))
    session.mount("https://", HTTPAdapter(max_retries=retry))

    # `requests` has no built-in localhost bypass, so a `HTTP_PROXY` with no matching
    # `NO_PROXY` sends even a loopback request — and the `X-Vault-Token` on it — to the
    # proxy. That is off this machine, which is exactly what the plaintext-on-loopback
    # exception in `VaultSettings` assumes never happens; `trust_env` is what makes the
    # assumption true. A remote Vault keeps normal proxy behaviour, which a deployment
    # behind a corporate proxy needs.
    if is_loopback(urlsplit(url).hostname):
        session.trust_env = False

    return session


@final
@attrs.define(slots=True)
class VaultClient(VaultClientPort):
    """Async-friendly Vault KV v2 reader using a blocking ``hvac`` client in a thread pool."""

    config: VaultConfig = attrs.field(on_setattr=attrs.setters.frozen)
    """Fixed once built: :meth:`posture_findings` is read before startup and has to stay
    true of the config the client connects with."""

    _client: Any = attrs.field(default=None, init=False, repr=False)
    _lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    _leg: TransportLeg | None = attrs.field(default=None, init=False, repr=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    _guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False, repr=False)
    """The guard holding the open client's admitted leg."""
    _verify: bool | str = attrs.field(default=True, init=False, repr=False)
    """``config.verify``, with the policy's CA file where it is left ``True``."""
    _renew_task: asyncio.Task[None] | None = attrs.field(default=None, init=False, repr=False)

    # ....................... #

    async def initialize(
        self,
        *,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_vault:VaultClient",
    ) -> None:
        """Build the client and check its token, once; later calls do nothing.

        :param transport_guard: The guard the leg is admitted with before anything connects;
            ``None`` reports and never refuses. On an open client it judges the
            leg the client opened, and the call raises where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg.
        """

        opened = False

        async def setup() -> None:
            nonlocal opened
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            self._verify = transport.verify_for(self.config.url, self.config.verify, guard.policy)
            leg = transport.leg(
                self.config.url,
                self._verify,
                policy=guard.policy,
                target=transport_target,
            )
            try:
                guard.admit(leg, owner=id(self))
                self._leg, self._guard = leg, guard
                opened = True
                self._client = await asyncio.to_thread(self._create_client)

                if self.config.renew_token:
                    await self._start_token_renewal()

            except BaseException:
                self._client = None
                guard.forget(id(self))
                raise

            logger.trace("Vault client connected")

        await self._lifecycle.initialize(
            setup,
            ready=lambda: self._client is not None,
        )

        # Opened by an earlier call: a guard this one brings judges the open leg too.
        if not opened and transport_guard is not None and self._leg is not None:
            leg = attrs.evolve(self._leg, target=transport_target)
            previous = self._guard

            with previous.changing(transport_guard):
                transport_guard.check(leg)

                if transport_guard is not previous:
                    previous.forget(id(self))

                transport_guard.admit(leg, owner=id(self))
            self._guard = transport_guard

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """A config that skips TLS verification to a remote Vault, which a production
        posture refuses unless an ``Exempt`` names ``vault_client``.

        The same condition :class:`VaultConfig` warns about when built. Reported by the
        client because the deps module registers it, so wiring passed as built ``Deps`` is
        covered too.
        """

        if not self.config.skips_tls_verification:
            return ()

        return (
            WiringFinding(
                source="forze_vault",
                target="vault_client",
                rule="skips TLS certificate verification",
            ),
        )

    # ....................... #

    async def close(self) -> None:
        async def teardown() -> None:
            # Stop the token-renewal background task before dropping the
            # client so renewal never races a torn-down client.
            task, self._renew_task = self._renew_task, None

            try:
                if task is not None:
                    task.cancel()

                    with contextlib.suppress(asyncio.CancelledError):
                        await asyncio.shield(task)

            finally:
                self._client = None
                self._guard.forget(id(self))
                logger.trace("Vault client closed")

        await self._lifecycle.close(teardown)

    # ....................... #
    # Token renewal

    async def _start_token_renewal(self) -> None:
        lookup = await asyncio.to_thread(self._client.auth.token.lookup_self)
        data = cast(JsonDict, lookup.get("data") or {})

        if not data.get("renewable", False):
            logger.warning(
                "Vault token is not renewable, skipping background renewal",
            )
            return

        ttl = float(data.get("ttl") or 0)
        self._renew_task = asyncio.create_task(
            self._renew_loop(ttl),
            name="vault-token-renewal",
        )

    # ....................... #

    def _renew_delay(self, ttl_seconds: float) -> float:
        if self.config.renew_interval is not None:
            return self.config.renew_interval.total_seconds()

        return max(ttl_seconds / 2.0, MIN_RENEW_DELAY_SECONDS)

    # ....................... #

    async def _renew_loop(self, ttl_seconds: float) -> None:
        """Renew the token lease on a cadence; never crashes the app.

        Renewal extends a renewable token's lease — it cannot resurrect an
        expired or ``max_ttl``-capped token; those require a restart or an
        externally re-issued token.
        """

        delay = self._renew_delay(ttl_seconds)

        while True:
            await asyncio.sleep(delay)

            client = self._client

            if client is None:  # pragma: no cover - close() cancels first
                return

            try:
                response = await asyncio.to_thread(client.auth.token.renew_self)

            except asyncio.CancelledError:
                raise

            except Exception as e:
                logger.warning(
                    "Vault token renewal failed, retrying in "
                    f"{RENEW_FAILURE_RETRY_SECONDS:.0f}s: {e}",
                )
                delay = RENEW_FAILURE_RETRY_SECONDS
                continue

            auth = cast(JsonDict, response.get("auth") or {})
            new_ttl = float(auth.get("lease_duration") or 0)

            if new_ttl > 0:
                delay = self._renew_delay(new_ttl)

            logger.trace(f"Vault token renewed, next renewal in {delay:.0f}s")

    # ....................... #

    def _create_client(self) -> Any:
        retry = Retry(
            total=self.config.retry_total,
            backoff_factor=self.config.retry_backoff_factor,
            status_forcelist=(412, 500, 502, 503, 504),
            raise_on_status=False,
        )
        session = build_session(self.config.url, retry=retry)
        # hvac takes `verify` from a session it is given over its own argument.
        session.verify = self._verify

        client = hvac.Client(
            url=self.config.url,
            token=self.config.token.get_secret_value(),
            namespace=self.config.namespace,
            verify=self._verify,
            session=session,
            timeout=int(self.config.timeout.total_seconds()),
        )

        if not client.is_authenticated():
            raise exc.infrastructure("Vault client is not authenticated")

        return client

    # ....................... #

    def _require_client(self) -> Any:
        if self._client is None:
            raise exc.infrastructure("Vault client is not initialized")

        return self._client

    # ....................... #

    def _read_kv_data_sync(self, path: str) -> JsonDict:
        client = self._require_client()

        try:
            response = client.secrets.kv.v2.read_secret_version(
                path=path,
                mount_point=self.config.mount_point,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No secret for {path!r}",
                details={"ref": path},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault read failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault read failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        data = response.get("data", {}).get("data")

        if not isinstance(data, dict):
            raise exc.infrastructure(
                f"Vault secret at {path!r} has unexpected payload shape",
            )

        return data  # type: ignore[return-value]

    # ....................... #

    async def read_kv_data(self, path: str) -> JsonDict:
        return await asyncio.to_thread(self._read_kv_data_sync, path)

    # ....................... #

    def _read_kv_data_versioned_sync(self, path: str) -> tuple[JsonDict, int]:
        client = self._require_client()

        try:
            response = client.secrets.kv.v2.read_secret_version(
                path=path,
                mount_point=self.config.mount_point,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No secret for {path!r}",
                details={"ref": path},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault read failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault read failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        envelope = response.get("data", {})
        data = envelope.get("data")
        version = envelope.get("metadata", {}).get("version")

        if not isinstance(data, dict) or not isinstance(version, int):
            raise exc.infrastructure(
                f"Vault secret at {path!r} has unexpected payload shape",
            )

        return data, version  # type: ignore[return-value]

    # ....................... #

    async def read_kv_data_versioned(self, path: str) -> tuple[JsonDict, int]:
        """Read secret data and its KV v2 version from one response (no TOCTOU)."""

        return await asyncio.to_thread(self._read_kv_data_versioned_sync, path)

    # ....................... #

    def _read_kv_metadata_sync(self, path: str) -> JsonDict:
        client = self._require_client()

        try:
            response = client.secrets.kv.v2.read_secret_metadata(
                path=path,
                mount_point=self.config.mount_point,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No secret for {path!r}",
                details={"ref": path},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault metadata read failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault metadata read failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        metadata = response.get("data")

        if not isinstance(metadata, dict):
            raise exc.infrastructure(
                f"Vault metadata at {path!r} has unexpected payload shape",
            )

        return metadata  # type: ignore[return-value]

    # ....................... #

    async def read_kv_metadata(self, path: str) -> JsonDict:
        """Read KV v2 metadata (``current_version``, timestamps) without the payload."""

        return await asyncio.to_thread(self._read_kv_metadata_sync, path)

    # ....................... #

    def _write_kv_data_sync(self, path: str, data: JsonDict, cas: int | None) -> int:
        client = self._require_client()

        try:
            if cas is not None:
                response = client.secrets.kv.v2.create_or_update_secret(
                    path=path,
                    secret=data,
                    cas=cas,
                    mount_point=self.config.mount_point,
                )

            else:
                response = client.secrets.kv.v2.create_or_update_secret(
                    path=path,
                    secret=data,
                    mount_point=self.config.mount_point,
                )

        except VaultError as e:
            if cas is not None and "check-and-set" in str(e):
                raise exc.concurrency(
                    f"Secret at {path!r} changed since it was last observed.",
                    code="secret_version_conflict",
                    details={"ref": path},
                ) from e

            raise exc.infrastructure(
                f"Vault write failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault write failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        version = response.get("data", {}).get("version")

        if not isinstance(version, int):
            raise exc.infrastructure(
                f"Vault write for {path!r} has unexpected payload shape",
            )

        return version

    # ....................... #

    async def write_kv_data(self, path: str, data: JsonDict, *, cas: int | None = None) -> int:
        """Write *data* as the new current version at *path*, returning the version.

        With *cas* set, the write is KV v2 check-and-set (see the port docstring)."""

        return await asyncio.to_thread(self._write_kv_data_sync, path, data, cas)

    # ....................... #

    def _kv_exists_sync(self, path: str) -> bool:
        client = self._require_client()

        try:
            client.secrets.kv.v2.read_secret_metadata(
                path=path,
                mount_point=self.config.mount_point,
            )

            return True

        except InvalidPath:
            return False

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault exists check failed for {path!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault exists check failed for {path!r}.",
                details={"error": str(e)},
            ) from e

    # ....................... #

    async def kv_exists(self, path: str) -> bool:
        """Check secret existence via the KV v2 metadata endpoint.

        Uses metadata so the secret material is never read into memory.
        """

        return await asyncio.to_thread(self._kv_exists_sync, path)

    # ....................... #

    def _transit_generate_data_key_sync(self, key_name: str) -> tuple[bytes, str]:
        client = self._require_client()

        try:
            response = client.secrets.transit.generate_data_key(
                name=key_name,
                key_type="plaintext",
                mount_point=self.config.transit_mount,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No Transit key {key_name!r}",
                details={"key": key_name},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit generate-data-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit generate-data-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        data = response.get("data", {})
        plaintext_b64 = data.get("plaintext")
        ciphertext = data.get("ciphertext")

        if not isinstance(plaintext_b64, str) or not isinstance(ciphertext, str):
            raise exc.infrastructure(
                f"Vault transit data key for {key_name!r} has unexpected payload shape",
            )

        return base64.b64decode(plaintext_b64), ciphertext

    # ....................... #

    async def transit_generate_data_key(self, key_name: str) -> tuple[bytes, str]:
        return await asyncio.to_thread(self._transit_generate_data_key_sync, key_name)

    # ....................... #

    def _transit_decrypt_sync(self, key_name: str, ciphertext: str) -> bytes:
        client = self._require_client()

        try:
            response = client.secrets.transit.decrypt_data(
                name=key_name,
                ciphertext=ciphertext,
                mount_point=self.config.transit_mount,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No Transit key {key_name!r}",
                details={"key": key_name},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit decrypt failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit decrypt failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        plaintext_b64 = response.get("data", {}).get("plaintext")

        if not isinstance(plaintext_b64, str):
            raise exc.infrastructure(
                f"Vault transit decrypt for {key_name!r} has unexpected payload shape",
            )

        return base64.b64decode(plaintext_b64)

    # ....................... #

    async def transit_decrypt(self, key_name: str, ciphertext: str) -> bytes:
        return await asyncio.to_thread(self._transit_decrypt_sync, key_name, ciphertext)

    # ....................... #

    def _transit_sign_sync(
        self,
        key_name: str,
        data: bytes,
        *,
        signature_algorithm: str | None,
        marshaling_algorithm: str | None,
        hash_algorithm: str | None,
        key_version: int | None,
    ) -> bytes:
        client = self._require_client()

        # ECDSA keys take ``marshaling_algorithm`` (``jws`` → raw r||s for JWS) and
        # ignore ``signature_algorithm`` (RSA-only); an ed25519 key hashes as its own
        # algorithm says, so it takes neither that nor a hash. Pass only the relevant ones.
        params: dict[str, Any] = {
            "name": key_name,
            "hash_input": base64.b64encode(data).decode("ascii"),
            "mount_point": self.config.transit_mount,
        }

        if hash_algorithm is not None:
            params["hash_algorithm"] = hash_algorithm

        if marshaling_algorithm is not None:
            params["marshaling_algorithm"] = marshaling_algorithm

        if signature_algorithm is not None:
            params["signature_algorithm"] = signature_algorithm

        if key_version is not None:
            params["key_version"] = key_version

        try:
            response = client.secrets.transit.sign_data(**params)

        except InvalidPath as e:
            raise exc.not_found(
                f"No Transit key {key_name!r}",
                details={"key": key_name},
            ) from e

        # hvac checks the parameters before any request, so no retry can clear this.
        except ParamValidationError as e:
            raise exc.configuration(
                f"Vault transit sign parameters refused for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit sign failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit sign failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        signature = response.get("data", {}).get("signature")

        if not isinstance(signature, str):
            raise exc.infrastructure(
                f"Vault transit sign for {key_name!r} has unexpected payload shape",
            )

        # Vault returns ``vault:vN:<encoded signature>``. ``jws`` marshaling (ECDSA)
        # base64url-encodes the raw r||s the JWS spec wants; everything else (RSA
        # pkcs1v15) is standard base64. Either way return the raw JWS signature bytes.
        encoded = signature.rsplit(":", 1)[-1]

        if marshaling_algorithm == "jws":
            return bytes(base64url_decode(encoded))

        return base64.b64decode(encoded)

    # ....................... #

    async def transit_sign(
        self,
        key_name: str,
        data: bytes,
        *,
        signature_algorithm: str | None = "pkcs1v15",
        marshaling_algorithm: str | None = None,
        hash_algorithm: str | None = "sha2-256",
        key_version: int | None = None,
    ) -> bytes:
        """Sign *data* with a Transit signing key, returning the raw JWS signature.

        Defaults to RSA ``pkcs1v15`` (RS256) over SHA-256. For an ECDSA (``ecdsa-p256``)
        key pass ``signature_algorithm=None, marshaling_algorithm="jws"`` so Vault returns
        the raw ``r||s`` an ES256 JWS expects. For an ``ed25519`` key (EdDSA) pass
        ``signature_algorithm=None, hash_algorithm=None``: Vault signs the input itself.
        *key_version* signs with that version of the key instead of the latest.
        """

        return await asyncio.to_thread(
            self._transit_sign_sync,
            key_name,
            data,
            signature_algorithm=signature_algorithm,
            marshaling_algorithm=marshaling_algorithm,
            hash_algorithm=hash_algorithm,
            key_version=key_version,
        )

    # ....................... #

    def _transit_public_key_sync(self, key_name: str, key_version: int | None) -> tuple[str, int]:
        client = self._require_client()

        try:
            response = client.secrets.transit.read_key(
                name=key_name,
                mount_point=self.config.transit_mount,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No Transit key {key_name!r}",
                details={"key": key_name},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit read-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit read-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        return _transit_public_key_entry(response.get("data", {}), key_name, key_version)

    # ....................... #

    async def transit_public_key(self, key_name: str) -> str:
        """Return the public key of a Transit signing key's latest version, as Vault holds
        it: PEM for an RSA or ECDSA key, the base64 raw key for an ``ed25519`` one."""

        return (await self.transit_public_key_versioned(key_name))[0]

    # ....................... #

    async def transit_public_key_versioned(
        self,
        key_name: str,
        *,
        key_version: int | None = None,
    ) -> tuple[str, int]:
        """Return a Transit signing key's public key and the version it belongs to.

        :param key_name: Transit key name.
        :param key_version: Version to read; the latest when omitted.
        :returns: ``(public_key, version)``, the key as Vault holds it (PEM for an RSA or
            ECDSA key, the base64 raw key for an ``ed25519`` one).
        :raises CoreException: ``not_found`` when the key, or the requested version of
            it, does not exist.
        """

        return await asyncio.to_thread(self._transit_public_key_sync, key_name, key_version)

    # ....................... #

    def _transit_rewrap_sync(self, key_name: str, ciphertext: str) -> str:
        client = self._require_client()

        try:
            response = client.secrets.transit.rewrap_data(
                name=key_name,
                ciphertext=ciphertext,
                mount_point=self.config.transit_mount,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No Transit key {key_name!r}",
                details={"key": key_name},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit rewrap failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit rewrap failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        rewrapped = response.get("data", {}).get("ciphertext")

        if not isinstance(rewrapped, str):
            raise exc.infrastructure(
                f"Vault transit rewrap for {key_name!r} has unexpected payload shape",
            )

        return rewrapped

    # ....................... #

    async def transit_rewrap(self, key_name: str, ciphertext: str) -> str:
        """Re-wrap a ``vault:vN:...`` ciphertext under the key's latest version.

        Re-encrypts the wrapper without exposing plaintext — the underlying data
        key is unchanged, only the key-version that protects it advances. Lets a
        deployment roll a Transit key forward and lazily upgrade stored wrapped
        data keys without a decrypt/re-encrypt cycle.
        """

        return await asyncio.to_thread(self._transit_rewrap_sync, key_name, ciphertext)

    # ....................... #

    def _transit_create_key_sync(self, key_name: str, key_type: str) -> None:
        client = self._require_client()

        try:
            # Idempotent in Vault: creating an existing key is a no-op (the type is
            # not changed), so this is safe to retry on a re-provision.
            client.secrets.transit.create_key(
                name=key_name,
                key_type=key_type,
                mount_point=self.config.transit_mount,
            )

        # hvac checks the key type before any request, so no retry can clear this.
        except ParamValidationError as e:
            raise exc.configuration(
                f"Vault transit key type {key_type!r} is not one hvac creates.",
                details={"error": str(e)},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit create-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit create-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

    # ....................... #

    async def transit_create_key(self, key_name: str, *, key_type: str) -> None:
        """Create a Transit key (idempotent — creating an existing key is a no-op).

        *key_type* is a Vault Transit key type — e.g. ``aes256-gcm96`` for data-key
        generation (envelope encryption), ``rsa-2048`` / ``ecdsa-p256`` for signing.
        """

        return await asyncio.to_thread(self._transit_create_key_sync, key_name, key_type)

    # ....................... #

    def _transit_delete_key_sync(self, key_name: str) -> None:
        client = self._require_client()

        try:
            # Probe first: an absent key makes ``read_key`` raise ``InvalidPath``, so a
            # repeated deprovision is a clean no-op (Vault answers a missing-key config
            # update with a generic error, not ``InvalidPath``).
            client.secrets.transit.read_key(
                name=key_name,
                mount_point=self.config.transit_mount,
            )

            # Deletion is refused unless the key opts in, so enable it first.
            client.secrets.transit.update_key_configuration(
                name=key_name,
                deletion_allowed=True,
                mount_point=self.config.transit_mount,
            )
            client.secrets.transit.delete_key(
                name=key_name,
                mount_point=self.config.transit_mount,
            )

        except InvalidPath:
            return None  # already absent — deprovision is safe to repeat

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit delete-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit delete-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

    # ....................... #

    async def transit_delete_key(self, key_name: str) -> None:
        """Delete a Transit key (enabling deletion first); a no-op if already absent.

        Destructive — every value wrapped/signed under the key becomes unrecoverable.
        """

        return await asyncio.to_thread(self._transit_delete_key_sync, key_name)

    # ....................... #

    @staticmethod
    def _transit_timestamp(value: Any, *, key_name: str, field: str) -> datetime:
        if isinstance(value, datetime):
            return value if value.tzinfo is not None else value.replace(tzinfo=UTC)

        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(float(value), UTC)

        if isinstance(value, str):
            try:
                return datetime.fromtimestamp(float(value), UTC)
            except ValueError:
                pass
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                pass
            else:
                return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)

        raise exc.infrastructure(
            f"Vault transit key {key_name!r} metadata has no usable {field}",
        )

    # ....................... #

    def _transit_read_key_metadata_sync(self, key_name: str) -> VaultTransitKeyMetadata | None:
        client = self._require_client()

        try:
            response = client.secrets.transit.read_key(
                name=key_name,
                mount_point=self.config.transit_mount,
            )

        except InvalidPath:
            return None

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault transit read-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault transit read-key failed for {key_name!r}.",
                details={"error": str(e)},
            ) from e

        data = response.get("data") if isinstance(response, dict) else None

        if not isinstance(data, dict):
            raise exc.infrastructure(
                f"Vault transit read-key for {key_name!r} has unexpected payload shape",
            )

        raw_versions = data.get("keys")
        versions: list[tuple[int, datetime]] = []

        if isinstance(raw_versions, dict):
            for raw_version, raw_created in raw_versions.items():
                try:
                    version = int(raw_version)
                except (TypeError, ValueError):
                    continue
                raw_timestamp = (
                    raw_created.get("creation_time")
                    if isinstance(raw_created, dict)
                    else raw_created
                )
                versions.append(
                    (
                        version,
                        self._transit_timestamp(
                            raw_timestamp,
                            key_name=key_name,
                            field=f"keys[{raw_version!r}]",
                        ),
                    )
                )

        versions.sort(key=lambda item: item[0])
        if not versions:
            raise exc.infrastructure(
                f"Vault transit key {key_name!r} metadata has no usable key versions",
            )

        created = min(created for _, created in versions)
        return VaultTransitKeyMetadata(creation_time=created, versions=tuple(versions))

    # ....................... #

    async def transit_read_key_metadata(self, key_name: str) -> VaultTransitKeyMetadata | None:
        """Read a Transit key's creation time and per-version creation times.

        Returns ``None`` when the key is absent.
        """

        return await asyncio.to_thread(self._transit_read_key_metadata_sync, key_name)

    # ....................... #

    def _db_generate_credentials_sync(self, role: str) -> JsonDict:
        client = self._require_client()

        try:
            response = client.secrets.database.generate_credentials(
                name=role,
                mount_point=self.config.database_mount,
            )

        except InvalidPath as e:
            raise exc.not_found(
                f"No database role {role!r}",
                details={"role": role},
            ) from e

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault database credential mint failed for {role!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault database credential mint failed for {role!r}.",
                details={"error": str(e)},
            ) from e

        data = response.get("data", {})

        if not isinstance(data, dict):
            raise exc.infrastructure(
                f"Vault database credentials for {role!r} have unexpected payload shape",
            )

        return cast(JsonDict, response)

    # ....................... #

    async def db_generate_credentials(self, role: str) -> JsonDict:
        """Mint dynamic database credentials for *role* (``lease_id``, ``lease_duration``,
        ``renewable``, ``data`` with ``username``/``password``)."""

        return await asyncio.to_thread(self._db_generate_credentials_sync, role)

    # ....................... #

    def _renew_lease_sync(self, lease_id: str, increment_seconds: int) -> int:
        client = self._require_client()

        try:
            response = client.sys.renew_lease(
                lease_id=lease_id,
                increment=increment_seconds,
            )

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault lease renewal failed for {lease_id!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault lease renewal failed for {lease_id!r}.",
                details={"error": str(e)},
            ) from e

        duration = response.get("lease_duration")

        if not isinstance(duration, int):
            raise exc.infrastructure(
                f"Vault lease renewal for {lease_id!r} has unexpected payload shape",
            )

        return duration

    # ....................... #

    async def renew_lease(self, lease_id: str, increment_seconds: int) -> int:
        """Renew a lease, returning the granted TTL in seconds (may be less than asked)."""

        return await asyncio.to_thread(self._renew_lease_sync, lease_id, increment_seconds)

    # ....................... #

    def _revoke_lease_sync(self, lease_id: str) -> None:
        client = self._require_client()

        try:
            client.sys.revoke_lease(lease_id=lease_id)

        except VaultError as e:
            raise exc.infrastructure(
                f"Vault lease revoke failed for {lease_id!r}.",
                details={"error": str(e)},
            ) from e

        except Exception as e:
            raise exc.infrastructure(
                f"Vault lease revoke failed for {lease_id!r}.",
                details={"error": str(e)},
            ) from e

    # ....................... #

    async def revoke_lease(self, lease_id: str) -> None:
        """Revoke a lease, dropping the principal it minted (hard-edged)."""

        return await asyncio.to_thread(self._revoke_lease_sync, lease_id)

    # ....................... #

    def _health_sync(self) -> tuple[str, bool]:
        client = self._require_client()
        status = client.sys.read_health_status(method="GET")

        if not isinstance(status, dict):  # requests.Response fallback
            ok = bool(getattr(status, "ok", False))
            return ("ok" if ok else f"status {status.status_code}", ok)

        status = cast(JsonDict, status)

        if status.get("sealed", False):
            return "sealed", False

        if not status.get("initialized", True):
            return "not initialized", False

        return "ok", True

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """Report Vault health as ``(message, ok)``; never raises."""

        try:
            return await asyncio.to_thread(self._health_sync)

        except Exception as e:
            return str(e), False


# ....................... #


def _transit_public_key_entry(
    data: Any,
    key_name: str,
    key_version: int | None,
) -> tuple[str, int]:
    """Pick a version's public key out of a Transit ``read_key`` response's ``data``.

    :param data: The response's ``data`` mapping.
    :param key_name: Transit key name, for errors.
    :param key_version: Version to pick; the latest when ``None``.
    :returns: ``(public_key, version)``.
    :raises CoreException: ``not_found`` for a requested version the key does not have,
        ``infrastructure`` when the response carries no readable public key.
    """

    keys = data.get("keys", {})
    version = data.get("latest_version") if key_version is None else key_version

    entry = (  # pyright: ignore[reportUnknownVariableType]
        keys.get(str(version))  # pyright: ignore[reportUnknownMemberType]
        if isinstance(keys, dict)
        else None
    )

    if key_version is not None and entry is None:
        raise exc.not_found(
            f"No version {key_version} of Transit key {key_name!r}",
            details={"key": key_name, "version": key_version},
        )

    public_key = (  # pyright: ignore[reportUnknownVariableType]
        entry.get("public_key")  # pyright: ignore[reportUnknownMemberType]
        if isinstance(entry, dict)
        else None
    )

    if not isinstance(public_key, str) or not isinstance(version, int):
        raise exc.infrastructure(
            f"Vault transit key {key_name!r} has no readable public key",
        )

    return public_key, version
