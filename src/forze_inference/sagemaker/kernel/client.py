"""Async SageMaker runtime client with inference error taxonomy."""

import asyncio
import json
from typing import Any, cast, final

from forze_inference.sagemaker._compat import require_inference_sagemaker

require_inference_sagemaker()

# ....................... #

import aioboto3
import attrs
from aiobotocore.httpsession import AIOHTTPSession
from botocore.config import Config as AioConfig
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import SecretStr

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.base.exceptions import exc
from forze.base.logging import get_logger
from forze.base.primitives import GuardedLifecycle

from . import transport
from .http_session import PinnedSessionAioConfig, http_session_cls
from .port import SageMakerRuntimeClientPort

# ----------------------- #

logger = get_logger("forze_inference.sagemaker")

_SINGLE_ATTEMPT_CONFIG = AioConfig(retries={"total_max_attempts": 1, "mode": "standard"})
"""Botocore retries pinned OFF (one attempt total) unless the caller opts in.

``total_max_attempts``, not ``max_attempts``: in the client config the latter means
*retry* attempts, which botocore normalizes to ``total_max_attempts = value + 1`` — so
``max_attempts=1`` would still permit one silent retry.

``invoke_endpoint`` is metered and non-idempotent: a generative endpoint that completes
the work and then fails on the response write would be silently re-invoked — charged and
side-effected 2–3× — by botocore's default retry mode, while the framework's own
resilience plane observes exactly one call. Retrying is the application's decision, made
where it is visible and bounded: a resilience policy, or an explicit ``config`` whose
``retries`` the client honors untouched."""

_THROTTLED_CODES = frozenset(
    {"ThrottlingException", "TooManyRequestsException", "ThrottledException"}
)
_ROUTE_CODES = frozenset({"ValidationError", "ValidationException"})


def _translate_client_error(error: ClientError) -> Exception:
    """Map a SageMaker runtime error to the inference error taxonomy.

    The upstream message is withheld everywhere — not embedded in the raised error (a
    summary renders verbatim to the API caller for every kind below 500) and **not
    logged either**: a ``ModelError`` message carries whatever the model container
    wrote — the offending feature values, a traceback — and the log scrubber
    recognizes credential-shaped patterns, not arbitrary PII, on the plane declared
    PII-dense by construction. The log records the AWS error code, the message's
    size, and the container's ``LogStreamArn`` — a *pointer* to where the content
    already lives, instead of a copy of it.
    """

    response = error.response or {}
    code = str(response.get("Error", {}).get("Code", ""))
    message = str(response.get("Error", {}).get("Message", ""))

    logger.warning(
        "SageMaker endpoint error %s (%d-char message withheld from logs; container logs: %s)",
        code or "<no code>",
        len(message),
        response.get("LogStreamArn") or "<no log stream>",
    )

    if code in _THROTTLED_CODES:
        return exc.throttled(
            "SageMaker endpoint throttled the request.",
            code="inference_throttled",
        )

    if code == "ModelError":
        # A ModelError wraps whatever the container returned, classified by the
        # container's own status: a 4xx is a payload the model rejects (caller-shaped),
        # while a 5xx — or no status at all — is the container *failing*, which as a
        # caller error would be a permanent 422 with no alert and no retry.
        original_status = response.get("OriginalStatusCode")

        if isinstance(original_status, int) and 400 <= original_status < 500:
            return exc.validation(
                f"SageMaker model rejected the payload ({original_status}).",
                code="inference_output_mismatch",
            )

        return exc.infrastructure(
            "SageMaker model container failed.",
            code="inference_endpoint_unavailable",
        )

    if code in _ROUTE_CODES:
        return exc.configuration(
            "SageMaker endpoint not found or invalid.",
            code="inference_route_mismatch",
        )

    return exc.infrastructure(
        f"SageMaker endpoint failed ({code}).",
        code="inference_endpoint_unavailable",
    )


# ....................... #


@final
@attrs.define(slots=True)
class SageMakerRuntimeClient(SageMakerRuntimeClientPort):
    """Thin wrapper around the aioboto3 ``sagemaker-runtime`` client."""

    __client_cm: Any = attrs.field(default=None, init=False)
    __client: Any = attrs.field(default=None, init=False)
    __lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""

    # ....................... #

    async def initialize(
        self,
        *,
        region_name: str | None = None,
        endpoint_url: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: SecretStr | None = None,
        config: AioConfig | None = None,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_inference:SageMakerRuntimeClient",
    ) -> None:
        """Open the runtime client, once; later calls open nothing. The leg is admitted before
        anything connects.

        :param config: Optional botocore configuration. Whatever is passed, botocore
            retries stay pinned to a single attempt unless the config sets ``retries``
            explicitly (see ``_SINGLE_ATTEMPT_CONFIG`` — ``invoke_endpoint`` is metered
            and non-idempotent, so silent transport-level retries are opt-in only). The
            client connects through :func:`http_session_cls` unless the config is an
            ``aiobotocore`` ``AioConfig`` naming its own ``http_session_cls``.
        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the leg the client opened, and the call raises
            where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg.
        """

        opened = False

        async def setup() -> None:
            nonlocal opened
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            leg = transport.leg(endpoint_url, region_name, target=transport_target, config=config)

            try:
                guard.admit(leg, owner=id(self))
                self.__leg, self.__guard = leg, guard
                opened = True
                session = aioboto3.Session()

                # The caller's own session class, else the verifying one; merges keep it.
                session_cls = getattr(config, "http_session_cls", AIOHTTPSession)

                if session_cls is AIOHTTPSession:
                    session_cls = http_session_cls()

                effective_config = PinnedSessionAioConfig(
                    http_session_cls=session_cls,
                    connector_args=getattr(config, "connector_args", None),
                )

                if config is not None:
                    effective_config = effective_config.merge(config)

                # botocore sets Config attributes dynamically, so read via getattr.
                if getattr(effective_config, "retries", None) is None:
                    # A caller config without explicit retries keeps the no-retry pin
                    # (merge only fills the retries slot; every set option is preserved).
                    effective_config = effective_config.merge(_SINGLE_ATTEMPT_CONFIG)

                client_kwargs: dict[str, Any] = {"config": effective_config}

                if region_name is not None:
                    client_kwargs["region_name"] = region_name

                if endpoint_url is not None:
                    client_kwargs["endpoint_url"] = endpoint_url

                if access_key_id is not None:
                    client_kwargs["aws_access_key_id"] = access_key_id

                if secret_access_key is not None:
                    client_kwargs["aws_secret_access_key"] = secret_access_key.get_secret_value()

                # aioboto3 ships no sagemaker-runtime stubs; the client is honestly untyped.
                cm = cast(Any, session).client("sagemaker-runtime", **client_kwargs)
                self.__client = await cm.__aenter__()
                self.__client_cm = cm

            except BaseException:
                guard.forget(id(self))
                raise

        await self.__lifecycle.initialize(
            setup,
            ready=lambda: self.__client is not None,
        )

        # Opened by an earlier call: a guard this one brings judges the open leg too.
        if not opened and transport_guard is not None and self.__leg is not None:
            leg = attrs.evolve(self.__leg, target=transport_target)
            previous = self.__guard

            with previous.changing(transport_guard):
                transport_guard.check(leg)

                if transport_guard is not previous:
                    previous.forget(id(self))

                transport_guard.admit(leg, owner=id(self))
            self.__guard = transport_guard

    # ....................... #

    def _require_client(self) -> Any:
        if self.__client is None:
            raise exc.internal("SageMakerRuntimeClient is not initialized")

        return self.__client

    # ....................... #

    async def invoke_endpoint(
        self,
        endpoint_name: str,
        *,
        body: bytes,
        content_type: str = "application/json",
        accept: str = "application/json",
        target_variant: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        client = self._require_client()

        request: dict[str, Any] = {
            "EndpointName": endpoint_name,
            "Body": body,
            "ContentType": content_type,
            "Accept": accept,
        }

        if target_variant is not None:
            request["TargetVariant"] = target_variant

        try:
            if timeout is not None:
                async with asyncio.timeout(timeout):
                    response = await client.invoke_endpoint(**request)
            else:
                response = await client.invoke_endpoint(**request)

        except TimeoutError as e:
            raise exc.timeout(
                "SageMaker endpoint call exceeded its budget.",
                code="inference_timeout",
            ) from e

        except ClientError as e:
            raise _translate_client_error(e) from e

        except BotoCoreError as e:
            raise exc.infrastructure(
                "SageMaker request failed before a response.",
                code="inference_endpoint_unavailable",
                details={"error": str(e)},
            ) from e

        raw = await response["Body"].read()

        try:
            payload: Any = json.loads(raw)

        except ValueError as e:
            raise exc.validation(
                "SageMaker endpoint returned a non-JSON body.",
                code="inference_output_mismatch",
            ) from e

        if not isinstance(payload, dict):
            raise exc.validation(
                "SageMaker endpoint returned a non-object JSON body.",
                code="inference_output_mismatch",
            )

        return cast(dict[str, Any], payload)

    # ....................... #

    async def aclose(self) -> None:
        if self.__client_cm is not None:
            try:
                await self.__client_cm.__aexit__(None, None, None)

            finally:
                self.__client_cm = None
                self.__client = None
                self.__guard.forget(id(self))

    async def close(self) -> None:
        await self.__lifecycle.close(self.aclose)
