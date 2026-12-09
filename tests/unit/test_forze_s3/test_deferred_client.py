"""Unit tests for :class:`~forze_s3.kernel.client.DeferredS3Client` (no network)."""

import asyncio
import contextvars
import inspect
from collections.abc import AsyncIterator, Coroutine, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from pydantic import SecretStr

import forze_s3.kernel.client.deferred_client as deferred_module
from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.storage import CREDENTIALS_UNAVAILABLE_CODE, PresignedUrl
from forze.application.contracts.tenancy import TenantIdentity, require_tenant_id
from forze.application.contracts.transport import PLAINTEXT, TransportGuard, TransportPolicy
from forze.application.execution import Deps, ExecutionContext, InvocationMetadata
from forze.application.integrations.storage.client import presign_expiry_seconds
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import utcnow
from forze.base.primitives.time_source import FrozenTimeSource, bind_time_source
from forze.testing import context_from_deps
from forze_s3.kernel.client import DeferredS3Client, S3Client, S3ClientCredentials
from forze_s3.kernel.client import client as s3_client_module

# ----------------------- #

_NOW = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
_A = S3ClientCredentials(access_key_id="AKIA-A", secret_access_key="secret-a")
_B = S3ClientCredentials(access_key_id="AKIA-B", secret_access_key="secret-b")


class _FakeInner:
    """Stands in for the inner ``S3Client`` a deferred client builds per credential set."""

    built: ClassVar[list["_FakeInner"]] = []
    init_gate: ClassVar[asyncio.Event | None] = None

    def __init__(self) -> None:
        self.init_args: dict[str, Any] = {}
        self.closed = False
        self.calls = 0
        self.fail_with: BaseException | None = None
        self.close_with: BaseException | None = None
        self.close_gate: asyncio.Event | None = None
        self.gate: asyncio.Event | None = None
        self.built.append(self)

    async def initialize(self, endpoint: str, access_key_id: str, secret: SecretStr, **kw: Any):
        self.init_args = {"endpoint": endpoint, "key": access_key_id, "secret": secret, **kw}

        if self.init_gate is not None:
            await self.init_gate.wait()

    async def close(self) -> None:
        if self.close_gate is not None:
            await self.close_gate.wait()

        if self.close_with is not None:
            raise self.close_with

        self.closed = True

    @asynccontextmanager
    async def client(self) -> AsyncIterator["_FakeInner"]:
        yield self

    async def list_objects(self, bucket: str, prefix: str | None = None, **_: Any) -> Any:
        if self.closed:
            raise AssertionError("a closed inner client was used")

        self.calls += 1

        if self.gate is not None:
            await self.gate.wait()

            if self.closed:
                raise AssertionError("the inner client was closed during a call")

        if self.fail_with is not None:
            raise self.fail_with

        return [], 0

    async def list_buckets(self) -> dict[str, Any]:
        if self.fail_with is not None:
            raise self.fail_with

        return {"Buckets": []}

    async def _presign(self, *_: Any, expires_in: timedelta, **__: Any) -> PresignedUrl:
        seconds = presign_expiry_seconds(expires_in)  # as S3Client: whole seconds, rounded up
        expires_at = utcnow() + timedelta(seconds=seconds)
        return PresignedUrl(url="https://signed", method="GET", expires_at=expires_at)

    presign_download_url = presign_upload_url = presign_multipart_part = _presign


class _Provider:
    """Recording credentials provider; returns its results in order, then the last forever."""

    def __init__(self, *results: S3ClientCredentials | BaseException | None) -> None:
        self.results = list(results)
        self.calls = 0
        self.seen: list[tuple[Any, Any]] = []
        self.gate: asyncio.Event | None = None

    async def __call__(self, ctx: ExecutionContext) -> S3ClientCredentials | None:
        self.calls += 1
        self.seen.append((ctx.inv_ctx.get_tenant(), ctx.inv_ctx.get_authn()))

        if self.gate is not None:
            await self.gate.wait()

        result = self.results.pop(0) if len(self.results) > 1 else self.results[0]

        if isinstance(result, BaseException):
            raise result

        return result


@pytest.fixture(autouse=True)
def fake_inner(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[_FakeInner]]:
    _FakeInner.built = []
    _FakeInner.init_gate = None
    monkeypatch.setattr(deferred_module, "S3Client", _FakeInner)
    yield _FakeInner.built


@pytest.fixture
def ctx() -> Iterator[ExecutionContext]:
    context = context_from_deps(Deps())
    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

    with context.inv_ctx.bind(
        metadata=metadata,
        authn=AuthnIdentity(principal_id=uuid4()),
        tenant=TenantIdentity(tenant_id=uuid4()),
    ):
        yield context


def _client(provider: _Provider, **kw: Any) -> DeferredS3Client:
    return DeferredS3Client(endpoint="http://store.example", credentials=provider, **kw)


def _elsewhere[T](call: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    """Run *call* as another request would: in a task that inherits no open scope."""

    return asyncio.create_task(call, context=contextvars.Context())


def _rejection(code: str) -> CoreException:
    """What the S3 client raises for a store answer: the mapped error over botocore's."""

    error = exc.infrastructure(f"S3 client error ({code}).")
    error.__cause__ = ClientError({"Error": {"Code": code}}, "ListObjectsV2")
    return error


# ....................... #


class TestRefusal:
    async def test_no_credentials_refuse_with_the_storage_code(self, ctx: ExecutionContext):
        client = _client(_Provider(None))

        with pytest.raises(CoreException) as info:
            await client.bound(ctx).list_objects("b")

        assert info.value.kind is ExceptionKind.UNAVAILABLE
        assert info.value.code == CREDENTIALS_UNAVAILABLE_CODE

    async def test_a_locked_provider_reaches_the_caller_unchanged(self, ctx: ExecutionContext):
        locked = exc.unavailable("Encryption keys are locked", code="core.crypto.locked")
        client = _client(_Provider(locked))

        with pytest.raises(CoreException) as info:
            await client.bound(ctx).list_objects("b")

        assert info.value is locked

    async def test_the_inner_client_always_gets_an_explicit_pair(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        token = S3ClientCredentials(access_key_id="ASIA", secret_access_key="s", session_token="t")
        await _client(_Provider(token)).bound(ctx).list_objects("b")

        args = fake_inner[0].init_args
        assert args["endpoint"] == "http://store.example"
        assert args["key"] == "ASIA"
        assert args["secret"] == SecretStr("s")
        assert args["session_token"] == SecretStr("t")

    async def test_own_port_methods_refuse_outside_a_bound_scope(self):
        provider = _Provider(_A)

        with pytest.raises(CoreException, match="execution context"):
            await _client(provider).list_objects("b")

        assert provider.calls == 0


class TestResolution:
    async def test_ten_concurrent_first_calls_run_the_provider_once(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A)
        provider.gate = asyncio.Event()
        port = _client(provider).bound(ctx)

        calls = [asyncio.create_task(port.list_objects("b")) for _ in range(10)]
        await asyncio.sleep(0)
        provider.gate.set()
        await asyncio.gather(*calls)

        assert provider.calls == 1
        assert len(fake_inner) == 1
        assert fake_inner[0].calls == 10

    async def test_a_raising_provider_caches_nothing(self, ctx: ExecutionContext):
        provider = _Provider(RuntimeError("store down"), _A)
        provider.gate = asyncio.Event()
        port = _client(provider).bound(ctx)

        calls = [asyncio.create_task(port.list_objects("b")) for _ in range(3)]
        await asyncio.sleep(0)
        provider.gate.set()
        outcomes = await asyncio.gather(*calls, return_exceptions=True)

        assert provider.calls == 1
        assert all(isinstance(o, RuntimeError) for o in outcomes)

        provider.gate = None
        await port.list_objects("b")
        assert provider.calls == 2

    async def test_the_provider_runs_with_no_tenant_and_no_principal(self, ctx: ExecutionContext):
        refusals: list[CoreException] = []

        async def provider(inner_ctx: ExecutionContext) -> S3ClientCredentials:
            assert inner_ctx.inv_ctx.get_authn() is None

            try:
                require_tenant_id(inner_ctx.inv_ctx.get_tenant, message="tenant needed")

            except CoreException as error:
                refusals.append(error)

            return _A

        await (
            DeferredS3Client(endpoint="http://e", credentials=provider).bound(ctx).list_objects("b")
        )

        assert [r.code for r in refusals] == ["tenant_required"]
        assert ctx.inv_ctx.get_tenant() is not None  # the caller's identity is back

    async def test_startup_and_health_call_no_provider(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A)
        client = _client(provider)

        await client.startup()
        assert await client.health() == ("deferred", True)
        assert await client.bound(ctx).health() == ("deferred", True)
        assert provider.calls == 0
        assert fake_inner == []

        await client.bound(ctx).list_objects("b")
        assert await client.health() == ("ok", True)
        assert provider.calls == 1


class TestStaleness:
    async def test_invalidate_resolves_once_and_an_equal_set_builds_nothing(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A)
        client = _client(provider)
        port = client.bound(ctx)

        await port.list_objects("b")
        client.invalidate()
        await port.list_objects("b")
        await port.list_objects("b")

        assert provider.calls == 2
        assert len(fake_inner) == 1
        assert fake_inner[0].closed is False

    async def test_a_new_set_builds_a_new_client_and_closes_the_old(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A, _B)
        client = _client(provider)
        port = client.bound(ctx)

        await port.list_objects("b")
        client.invalidate()
        await port.list_objects("b")

        assert [i.init_args["key"] for i in fake_inner] == ["AKIA-A", "AKIA-B"]
        assert fake_inner[0].closed is True
        assert fake_inner[1].calls == 1

    async def test_expiry_inside_the_margin_resolves_once(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        soon = S3ClientCredentials(
            access_key_id="ASIA", secret_access_key="s", expires_at=_NOW + timedelta(minutes=1)
        )
        later = S3ClientCredentials(
            access_key_id="ASIA", secret_access_key="s", expires_at=_NOW + timedelta(hours=1)
        )
        provider = _Provider(soon, later)
        port = _client(provider).bound(ctx)

        with bind_time_source(FrozenTimeSource(instant=_NOW)):
            await port.list_objects("b")
            await port.list_objects("b")
            await port.list_objects("b")

        assert provider.calls == 2
        assert len(fake_inner) == 1

    @pytest.mark.parametrize("past", [timedelta(0), timedelta(seconds=1)])
    async def test_a_set_handed_over_expired_refuses_and_touches_no_store(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner], past: timedelta
    ):
        expired = S3ClientCredentials(
            access_key_id="ASIA", secret_access_key="s", expires_at=_NOW - past
        )
        provider = _Provider(expired, _A)
        port = _client(provider).bound(ctx)

        with bind_time_source(FrozenTimeSource(instant=_NOW)):
            with pytest.raises(CoreException) as info:
                await port.list_objects("b")

            assert info.value.code == CREDENTIALS_UNAVAILABLE_CODE
            assert fake_inner[0].calls == 0

            await port.list_objects("b")  # the dead set is stale: the next call resolves

        assert provider.calls == 2

    async def test_a_cached_set_is_not_leased_at_its_expiry_with_no_margin(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        first = S3ClientCredentials(
            access_key_id="ASIA-1", secret_access_key="s", expires_at=_NOW + timedelta(hours=1)
        )
        second = S3ClientCredentials(
            access_key_id="ASIA-2", secret_access_key="s", expires_at=_NOW + timedelta(hours=2)
        )
        provider = _Provider(first, second)
        port = _client(provider, refresh_margin=timedelta(0)).bound(ctx)
        clock = FrozenTimeSource(instant=_NOW)

        with bind_time_source(clock):
            await port.list_objects("b")
            clock.instant = _NOW + timedelta(hours=1)
            await port.list_objects("b")

        assert provider.calls == 2
        assert [i.calls for i in fake_inner] == [1, 1]

    async def test_a_nested_call_in_a_scope_past_its_sets_expiry_refuses(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        expiring = S3ClientCredentials(
            access_key_id="ASIA-1", secret_access_key="s", expires_at=_NOW + timedelta(hours=1)
        )
        provider = _Provider(expiring)
        port = _client(provider, refresh_margin=timedelta(0)).bound(ctx)
        clock = FrozenTimeSource(instant=_NOW)

        with bind_time_source(clock):
            async with port.client():
                await port.list_objects("b")
                clock.instant = _NOW + timedelta(hours=1)

                with pytest.raises(CoreException) as info:
                    await port.list_objects("b")

        assert info.value.code == CREDENTIALS_UNAVAILABLE_CODE
        assert (provider.calls, fake_inner[0].calls) == (1, 1)

    async def test_a_rejection_during_a_refresh_is_not_cleared_by_the_same_set(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A, _A, _B)
        port = _client(provider, refresh_after=timedelta(minutes=10)).bound(ctx)
        clock = FrozenTimeSource(instant=_NOW)

        with bind_time_source(clock):
            async with port.client():  # leases the first set before it is due a refresh
                clock.instant = _NOW + timedelta(minutes=10)
                provider.gate = asyncio.Event()
                refresh = _elsewhere(port.list_objects("b"))

                while provider.calls < 2:
                    await asyncio.sleep(0)

                # The store rejects the set while the refresh is reading the provider, which
                # then hands the same set back.
                fake_inner[0].fail_with = _rejection("InvalidAccessKeyId")

                with pytest.raises(CoreException):
                    await port.list_objects("b")

                provider.gate.set()
                await refresh

        assert provider.calls == 3
        assert [i.calls for i in fake_inner] == [1, 1]

    async def test_a_rejection_resolves_once_without_retrying_the_call(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A, _B)
        port = _client(provider).bound(ctx)

        await port.list_objects("b")
        fake_inner[0].fail_with = _rejection("InvalidAccessKeyId")

        with pytest.raises(CoreException):
            await port.list_objects("b")

        assert fake_inner[0].calls == 2  # the failing call ran once
        assert provider.calls == 1

        await port.list_objects("b")
        await port.list_objects("b")

        assert provider.calls == 2
        assert fake_inner[1].calls == 2

    async def test_a_refused_head_counts_as_a_rejection(self, ctx: ExecutionContext):
        # A HEAD response has no body, so a refusal arrives as the bare status. Every write
        # starts with a HEAD of the bucket.
        provider = _Provider(_A, _B)
        port = _client(provider).bound(ctx)

        await port.list_objects("b")
        _FakeInner.built[0].fail_with = _rejection("403")

        with pytest.raises(CoreException):
            await port.list_objects("b")

        await port.list_objects("b")
        assert provider.calls == 2

    async def test_an_unrelated_error_keeps_the_credentials(self, ctx: ExecutionContext):
        provider = _Provider(_A)
        port = _client(provider).bound(ctx)

        await port.list_objects("b")
        _FakeInner.built[0].fail_with = _rejection("NoSuchBucket")

        with pytest.raises(CoreException):
            await port.list_objects("b")

        assert provider.calls == 1

    async def test_refresh_after_resolves_once_per_period(self, ctx: ExecutionContext):
        provider = _Provider(_A)
        port = _client(provider, refresh_after=timedelta(minutes=10)).bound(ctx)
        clock = FrozenTimeSource(instant=_NOW)

        with bind_time_source(clock):
            await port.list_objects("b")
            clock.instant += timedelta(minutes=9)
            await port.list_objects("b")
            clock.instant += timedelta(minutes=2)
            await port.list_objects("b")
            await port.list_objects("b")

        assert provider.calls == 2

    async def test_stale_credentials_are_never_used_once_the_provider_has_none(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A, None)
        client = _client(provider)
        port = client.bound(ctx)

        await port.list_objects("b")
        client.invalidate()

        with pytest.raises(CoreException) as info:
            await port.list_objects("b")

        assert info.value.code == CREDENTIALS_UNAVAILABLE_CODE
        assert fake_inner[0].calls == 1
        assert fake_inner[0].closed is True

    @pytest.mark.parametrize("staleness", ["expired", "invalidated"])
    async def test_health_reports_deferred_once_the_set_is_stale(
        self, ctx: ExecutionContext, staleness: str
    ):
        # A probe with dead credentials would hold traffic, and with it the call that resolves.
        expiring = S3ClientCredentials(
            access_key_id="ASIA", secret_access_key="s", expires_at=_NOW + timedelta(hours=1)
        )
        provider = _Provider(expiring)
        client = _client(provider)
        clock = FrozenTimeSource(instant=_NOW)

        with bind_time_source(clock):
            await client.bound(ctx).list_objects("b")
            assert await client.health() == ("ok", True)

            if staleness == "expired":
                clock.instant += timedelta(hours=2)

            else:
                client.invalidate()

            assert await client.health() == ("deferred", True)
            assert await client.bound(ctx).health() == ("deferred", True)

        assert provider.calls == 1

    async def test_a_probe_the_store_rejects_marks_the_set_stale(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        # A revoked key that never expires: without traffic, only the probe meets the store.
        provider = _Provider(_A, _B)
        client = _client(provider)

        await client.bound(ctx).list_objects("b")
        fake_inner[0].fail_with = ClientError({"Error": {"Code": "InvalidAccessKeyId"}}, "ListBuckets")

        assert await client.health() == ("deferred", True)
        assert provider.calls == 1  # the probe calls no provider

        await client.bound(ctx).list_objects("b")
        assert provider.calls == 2
        assert await client.health() == ("ok", True)

    @pytest.mark.parametrize(
        "failure",
        [
            ClientError({"Error": {"Code": "AccessDenied"}}, "ListBuckets"),
            ConnectionError("store unreachable"),
        ],
    )
    async def test_a_probe_failing_otherwise_keeps_the_set(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner], failure: Exception
    ):
        provider = _Provider(_A)
        client = _client(provider)

        await client.bound(ctx).list_objects("b")
        fake_inner[0].fail_with = failure
        reason, ready = await client.health()

        assert ready is False
        assert reason == str(failure)

        fake_inner[0].fail_with = None
        await client.bound(ctx).list_objects("b")
        assert provider.calls == 1

    async def test_invalidate_while_resolving_resolves_again(self, ctx: ExecutionContext):
        provider = _Provider(_A)
        provider.gate = asyncio.Event()
        client = _client(provider)
        port = client.bound(ctx)

        first = asyncio.create_task(port.list_objects("b"))
        await asyncio.sleep(0)
        client.invalidate()
        provider.gate.set()
        await first
        await port.list_objects("b")

        assert provider.calls == 2

    @pytest.mark.parametrize("during", ["provider", "initialize"])
    async def test_a_call_waiting_on_a_resolution_invalidated_meanwhile_runs_on_the_next_set(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner], during: str
    ):
        provider = _Provider(_A, _B)
        client = _client(provider)
        port = client.bound(ctx)

        if during == "provider":
            provider.gate = asyncio.Event()

        else:
            _FakeInner.init_gate = asyncio.Event()

        async def _waiting() -> None:
            while provider.calls == 0 if during == "provider" else not fake_inner:
                await asyncio.sleep(0)

        first = asyncio.create_task(port.list_objects("b"))
        await asyncio.wait_for(_waiting(), timeout=1)
        client.invalidate()

        if provider.gate is not None:
            provider.gate.set()

        if _FakeInner.init_gate is not None:
            _FakeInner.init_gate.set()

        await first

        assert provider.calls == 2
        assert [inner.calls for inner in fake_inner] == [0, 1]  # nothing ran on the first set

    async def test_invalidate_while_the_client_initializes_resolves_again(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A)
        client = _client(provider)
        port = client.bound(ctx)
        _FakeInner.init_gate = asyncio.Event()

        async def _initializing() -> None:
            while not fake_inner:
                await asyncio.sleep(0)

        first = asyncio.create_task(port.list_objects("b"))
        await asyncio.wait_for(_initializing(), timeout=1)
        client.invalidate()
        _FakeInner.init_gate.set()
        await first
        await port.list_objects("b")

        assert provider.calls == 2


class TestRotationScopes:
    async def test_a_scope_on_the_old_set_outlives_a_rotation(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A, _B)
        client = _client(provider)
        port = client.bound(ctx)

        async with port.client():
            await port.list_objects("b")
            client.invalidate()

            # A call started after the rotation from another request (a context that does not
            # inherit the scope) does not wait for the scope.
            await asyncio.wait_for(_elsewhere(port.list_objects("b")), timeout=1)

            old, new = fake_inner
            assert new.calls == 1
            assert old.closed is False

            await port.list_objects("b")  # the scope keeps its own client
            await asyncio.create_task(port.list_objects("b"))  # so does a task it starts
            assert old.calls == 3

        assert old.closed is True
        assert new.closed is False

    async def test_a_task_the_scope_started_keeps_the_old_client_until_its_call_ends(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        client = _client(_Provider(_A, _B))
        port = client.bound(ctx)

        async with port.client():
            await port.list_objects("b")
            old = fake_inner[0]
            old.gate = asyncio.Event()
            task = asyncio.create_task(port.list_objects("b"))

            async def _entered() -> None:
                while old.calls < 2:
                    await asyncio.sleep(0)

            await asyncio.wait_for(_entered(), timeout=1)
            client.invalidate()
            await _elsewhere(port.list_objects("b"))

        assert old.closed is False  # the task's call, still running, holds it

        old.gate.set()
        await task

        assert old.closed is True

    async def test_a_scope_a_task_opens_inside_another_keeps_its_client_after_the_parent(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        client = _client(_Provider(_A, _B))
        port = client.bound(ctx)
        entered, parent_exited = asyncio.Event(), asyncio.Event()

        async def child() -> None:
            async with port.client():
                entered.set()
                await parent_exited.wait()
                await port.list_objects("b")  # one operation, one set of credentials

        async with port.client():
            task = asyncio.create_task(child())
            await asyncio.wait_for(entered.wait(), timeout=1)
            client.invalidate()
            await _elsewhere(port.list_objects("b"))

        parent_exited.set()
        await task

        old, new = fake_inner
        assert (old.calls, new.calls) == (1, 1)
        assert old.closed is True

    async def test_close_closes_live_and_draining_clients(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        client = _client(_Provider(_A, _B))
        port = client.bound(ctx)

        async with port.client():
            client.invalidate()
            await _elsewhere(port.list_objects("b"))
            await client.close()

            assert all(i.closed for i in fake_inner)

        assert len(fake_inner) == 2

    @pytest.mark.parametrize("failure", [RuntimeError("close failed"), asyncio.CancelledError()])
    async def test_close_closes_every_client_when_one_close_fails(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner], failure: BaseException
    ):
        client = _client(_Provider(_A, _B))
        port = client.bound(ctx)

        async with port.client():
            client.invalidate()
            await _elsewhere(port.list_objects("b"))
            old, new = fake_inner
            old.close_with = failure

            with pytest.raises(type(failure)) as info:
                await client.close()

        assert info.value is failure
        assert new.closed is True

    async def test_calls_after_close_refuse_and_build_nothing(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A)
        client = _client(provider)
        port = client.bound(ctx)

        await port.list_objects("b")
        await client.close()

        with pytest.raises(CoreException) as info:
            await port.list_objects("b")

        assert info.value.kind is ExceptionKind.INTERNAL  # as a closed S3Client refuses
        assert provider.calls == 1
        assert len(fake_inner) == 1

    async def test_a_resolution_finishing_after_close_closes_its_client(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A)
        provider.gate = asyncio.Event()
        client = _client(provider)

        call = asyncio.create_task(client.bound(ctx).list_objects("b"))
        await asyncio.sleep(0)
        assert provider.calls == 1

        await client.close()
        provider.gate.set()

        with pytest.raises(CoreException) as info:
            await call

        assert info.value.kind is ExceptionKind.INTERNAL
        assert [(i.closed, i.calls) for i in fake_inner] == [(True, 0)]

    async def test_a_caller_whose_set_close_retired_calls_no_provider(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        provider = _Provider(_A)
        client = _client(provider)
        port = client.bound(ctx)
        _FakeInner.init_gate = asyncio.Event()

        leader = asyncio.create_task(port.list_objects("b"))
        follower = asyncio.create_task(port.list_objects("b"))  # waits on the leader's result

        while not fake_inner:
            await asyncio.sleep(0)

        _FakeInner.init_gate.set()
        # Scheduled now, the close runs once the leader has installed the set and before the
        # follower wakes up holding it, retired.
        closing = asyncio.create_task(client.close())
        await leader
        await closing

        with pytest.raises(CoreException) as info:
            await follower

        assert info.value.kind is ExceptionKind.INTERNAL
        assert provider.calls == 1
        assert len(fake_inner) == 1

    async def test_a_caller_waking_while_close_drains_takes_no_lease(
        self, ctx: ExecutionContext, fake_inner: list[_FakeInner]
    ):
        client = _client(_Provider(_A, _B))
        port = client.bound(ctx)

        async with port.client():  # keeps the first set draining once it is replaced
            client.invalidate()
            _FakeInner.init_gate = asyncio.Event()
            leader = _elsewhere(port.list_objects("b"))
            follower = _elsewhere(port.list_objects("b"))  # waits on the leader's result

            while len(fake_inner) < 2:
                await asyncio.sleep(0)

            draining, live = fake_inner
            draining.close_gate = asyncio.Event()
            _FakeInner.init_gate.set()
            # Scheduled now, the close starts once the leader has installed the new set, and
            # waits on the draining client while the follower wakes up holding the live one.
            closing = asyncio.create_task(client.close())
            await leader

            while not follower.done():
                await asyncio.sleep(0)

            draining.close_gate.set()
            await closing

            with pytest.raises(CoreException) as info:
                await follower

        assert info.value.kind is ExceptionKind.INTERNAL
        assert live.calls == 1  # the leader's call, leased before the close began
        assert live.closed is True


_PRESIGNS: dict[str, dict[str, Any]] = {
    "presign_download_url": {},
    "presign_upload_url": {},
    "presign_multipart_part": {"upload_id": "u", "part_number": 1},
}


class TestPresign:
    @pytest.mark.parametrize("method", sorted(_PRESIGNS))
    async def test_a_url_ends_no_later_than_its_credentials(
        self, ctx: ExecutionContext, method: str
    ):
        expiring = S3ClientCredentials(
            access_key_id="ASIA", secret_access_key="s", expires_at=_NOW + timedelta(minutes=6)
        )
        sign = getattr(_client(_Provider(expiring)).bound(ctx), method)

        with bind_time_source(FrozenTimeSource(instant=_NOW)):
            long = await sign("b", "k", expires_in=timedelta(hours=1), **_PRESIGNS[method])
            short = await sign("b", "k", expires_in=timedelta(minutes=2), **_PRESIGNS[method])

        assert long.expires_at == _NOW + timedelta(minutes=6)
        assert short.expires_at == _NOW + timedelta(minutes=2)

    async def test_a_url_ends_on_a_whole_second_before_its_credentials(
        self, ctx: ExecutionContext
    ):
        # A URL lives whole seconds; rounding the time left up would outlive the set.
        expiring = S3ClientCredentials(
            access_key_id="ASIA",
            secret_access_key="s",
            expires_at=_NOW + timedelta(seconds=5, milliseconds=500),
        )
        port = _client(_Provider(expiring)).bound(ctx)

        with bind_time_source(FrozenTimeSource(instant=_NOW)):
            url = await port.presign_download_url("b", "k", expires_in=timedelta(hours=1))

        assert url.expires_at == _NOW + timedelta(seconds=5)

    async def test_less_than_a_second_left_refuses_to_sign(self, ctx: ExecutionContext):
        expiring = S3ClientCredentials(
            access_key_id="ASIA",
            secret_access_key="s",
            expires_at=_NOW + timedelta(milliseconds=500),
        )
        port = _client(_Provider(expiring)).bound(ctx)

        with bind_time_source(FrozenTimeSource(instant=_NOW)):
            with pytest.raises(CoreException) as info:
                await port.presign_download_url("b", "k", expires_in=timedelta(hours=1))

        assert info.value.code == CREDENTIALS_UNAVAILABLE_CODE

    async def test_credentials_without_expiry_keep_the_window(self, ctx: ExecutionContext):
        port = _client(_Provider(_A)).bound(ctx)

        with bind_time_source(FrozenTimeSource(instant=_NOW)):
            url = await port.presign_download_url("b", "k", expires_in=timedelta(days=7))

        assert url.expires_at == _NOW + timedelta(days=7)

    async def test_an_out_of_range_window_is_still_refused(self, ctx: ExecutionContext):
        expiring = S3ClientCredentials(
            access_key_id="ASIA", secret_access_key="s", expires_at=_NOW + timedelta(hours=1)
        )
        port = _client(_Provider(expiring)).bound(ctx)

        with bind_time_source(FrozenTimeSource(instant=_NOW)):
            with pytest.raises(CoreException) as info:
                await port.presign_download_url("b", "k", expires_in=timedelta(days=8))

        assert info.value.kind is ExceptionKind.VALIDATION

    async def test_a_scope_that_outlived_its_set_refuses_to_sign(self, ctx: ExecutionContext):
        expiring = S3ClientCredentials(
            access_key_id="ASIA", secret_access_key="s", expires_at=_NOW + timedelta(minutes=6)
        )
        port = _client(_Provider(expiring)).bound(ctx)
        clock = FrozenTimeSource(instant=_NOW)

        with bind_time_source(clock):
            async with port.client():
                clock.instant += timedelta(minutes=7)

                with pytest.raises(CoreException) as info:
                    await port.presign_download_url("b", "k", expires_in=timedelta(hours=1))

        assert info.value.code == CREDENTIALS_UNAVAILABLE_CODE


class TestCredentials:
    def test_secrets_stay_out_of_repr(self) -> None:
        creds = S3ClientCredentials(
            access_key_id="AKIA-hidden", secret_access_key="s-hidden", session_token="t-hidden"
        )

        assert "hidden" not in repr(creds)

    def test_a_naive_expiry_is_refused(self) -> None:
        with pytest.raises(CoreException, match="timezone-aware"):
            S3ClientCredentials(
                access_key_id="a", secret_access_key="s", expires_at=datetime(2026, 12, 3)
            )

    @pytest.mark.parametrize("kw", [{"access_key_id": ""}, {"secret_access_key": ""}])
    def test_an_empty_key_is_refused(self, kw: dict[str, str]) -> None:
        with pytest.raises(CoreException, match="non-empty"):
            S3ClientCredentials(**{"access_key_id": "a", "secret_access_key": "s", **kw})

    @pytest.mark.parametrize(
        "kw",
        [
            {"endpoint": " "},
            {"refresh_margin": timedelta(seconds=-1)},
            {"refresh_after": timedelta(0)},
        ],
    )
    def test_bad_client_settings_are_refused(self, kw: dict[str, Any]) -> None:
        with pytest.raises(CoreException):
            DeferredS3Client(**{"endpoint": "http://e", "credentials": _Provider(_A), **kw})


# ----------------------- #


class _Recorder(_FakeInner):
    """A fake inner client that records every port call it has no method of its own for."""

    def __init__(self) -> None:
        super().__init__()
        self.recorded: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def __getattr__(self, name: str) -> Any:
        async def call(*args: Any, **kwargs: Any) -> str:
            self.recorded.append((name, args, kwargs))
            return name

        return call


_FORWARDED = sorted(
    name
    for name, member in vars(deferred_module._ForwardingS3Client).items()
    if inspect.iscoroutinefunction(member)
    and not name.startswith("_")
    # Each has its own tests: the fake answers them, and presigning cuts the window.
    and name not in {"list_objects", "presign_download_url", "presign_upload_url", "presign_multipart_part"}
)


@pytest.mark.parametrize("name", _FORWARDED)
async def test_each_port_method_reaches_the_leased_client_with_its_arguments(
    name: str, ctx: ExecutionContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(deferred_module, "S3Client", _Recorder)
    method = getattr(_client(_Provider(_A)).bound(ctx), name)
    signature = inspect.signature(method)
    # A distinct value per parameter, so a swapped or dropped argument shows.
    given = {param: f"{name}:{param}" for param in signature.parameters}
    positional = [
        given[p.name]
        for p in signature.parameters.values()
        if p.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    ]
    keywords = {
        p.name: given[p.name]
        for p in signature.parameters.values()
        if p.kind is inspect.Parameter.KEYWORD_ONLY
    }

    returned = await method(*positional, **keywords)

    # A method that returns something returns the inner client's answer.
    assert returned == (None if signature.return_annotation in (None, "None") else name)

    ((inner,),) = [_FakeInner.built]
    ((called, args, kwargs),) = inner.recorded  # type: ignore[attr-defined]
    assert called == name
    assert signature.bind(*args, **kwargs).arguments == given


# ....................... #


class TestTransport:
    async def test_each_rebuild_is_judged_by_the_scope_s_guard(
        self, ctx: ExecutionContext, monkeypatch: pytest.MonkeyPatch
    ):
        enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
        session = MagicMock()
        monkeypatch.setattr(deferred_module, "S3Client", S3Client)
        monkeypatch.setattr(deferred_module, "transport_guard_of", lambda deps: enforcing)
        monkeypatch.setattr(s3_client_module.aioboto3, "Session", session)

        with pytest.raises(CoreException) as info:
            await _client(_Provider(_A)).bound(ctx).list_objects("b")

        assert info.value.details == {"target": "forze_s3:DeferredS3Client", "rules": [PLAINTEXT]}
        session.assert_not_called()
