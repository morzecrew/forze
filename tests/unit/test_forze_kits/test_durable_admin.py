"""The durable run admin registry and handlers, over the mock run store."""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from forze.application.contracts.authz import AuthzSpec
from forze.application.contracts.durable.function import DurableRunControlCapabilities
from forze.application.contracts.execution import BeforeStep
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.hooks.authn import AuthnRequired
from forze.application.hooks.authz import AuthzBeforeAuthorize
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import StrKeyNamespace
from forze_kits.aggregates.durable_admin import (
    CancelDurableRun,
    DurableAdminKernelOp,
    DurableRequeueFailedRequestDTO,
    DurableRequeueQuarantinedRequestDTO,
    DurableRunListRequestDTO,
    DurableRunRefDTO,
    GetDurableRun,
    ListDurableRuns,
    RequeueFailedRuns,
    RequeueQuarantinedRuns,
    build_durable_admin_registry,
)
from forze_mock.adapters.durable.run_store import MockDurableRunStore
from forze_mock.state import MockState

pytestmark = pytest.mark.unit

# ----------------------- #

_NS = StrKeyNamespace(prefix="ops")
_TENANT = TenantIdentity(tenant_id=uuid4())


def _guards() -> tuple[BeforeStep, ...]:
    return (
        AuthnRequired().to_step(),
        AuthzBeforeAuthorize(spec=AuthzSpec(name="api"), action="durable:admin").to_step(),
    )


def _bound() -> TenantIdentity | None:
    return _TENANT


def _unbound() -> TenantIdentity | None:
    return None


def _store() -> MockDurableRunStore:
    return MockDurableRunStore(state=MockState(), tenant_provider=_bound)


# ....................... #


class TestRegistry:
    def test_every_operation_is_guarded_by_the_authorization_it_was_given(self) -> None:
        catalog = build_durable_admin_registry(_NS, guards=_guards()).freeze().catalog()

        for op in DurableAdminKernelOp:
            assert catalog[_NS.key(op)].required_permissions == ("durable:admin",)

    @pytest.mark.parametrize(
        "guards",
        [pytest.param((), id="none"), pytest.param((AuthnRequired().to_step(),), id="authn-only")],
    )
    def test_guards_declaring_no_authorization_refuse_the_build(self, guards: Any) -> None:
        with pytest.raises(CoreException) as refused:
            build_durable_admin_registry(_NS, guards=guards)

        assert refused.value.code == "durable_admin_guards_unauthorized"

    def test_trusted_guards_build_without_declaring(self) -> None:
        registry = build_durable_admin_registry(
            _NS, guards=(AuthnRequired().to_step(),), trust_guards=True
        )

        assert _NS.key(DurableAdminKernelOp.CANCEL_RUN) in registry.freeze().catalog()


# ....................... #


class TestHandlers:
    async def test_a_listing_leaves_payloads_out_unless_included(self) -> None:
        store = _store()
        await store.enqueue("charge", input_json={"card": "4242"})
        request = DurableRunListRequestDTO()

        redacted = await ListDurableRuns(admin=store, tenant=_bound)(request)
        included = await ListDurableRuns(admin=store, tenant=_bound, payloads="included")(request)

        assert [(run.name, run.input) for run in redacted.runs] == [("charge", None)]
        assert [(run.name, run.input) for run in included.runs] == [("charge", {"card": "4242"})]
        assert "idempotency_key" not in redacted.runs[0].model_dump()

    async def test_a_run_is_inspected_by_id_and_an_unknown_one_is_not_found(self) -> None:
        store = _store()
        run = await store.enqueue("charge", input_json={"card": "4242"})
        get = GetDurableRun(admin=store, tenant=_bound)

        assert (await get(DurableRunRefDTO(id=run.run_id))).input is None

        with pytest.raises(CoreException) as missing:
            await get(DurableRunRefDTO(id=str(uuid4())))

        assert missing.value.code == "durable_run_not_found"

    async def test_a_cancel_is_requested_and_an_unsupported_one_is_a_precondition(self) -> None:
        store = _store()
        run = await store.enqueue("charge", input_json=None)

        result = await CancelDurableRun(admin=store, tenant=_bound)(DurableRunRefDTO(id=run.run_id))
        assert result.requested is True

        class NoCancel:
            def __getattr__(self, name: str) -> Any:
                return getattr(store, name)

            def control_capabilities(self) -> DurableRunControlCapabilities:
                return DurableRunControlCapabilities(supports_cancel=False)

        with pytest.raises(CoreException) as refused:
            await CancelDurableRun(admin=NoCancel(), tenant=_bound)(  # type: ignore[arg-type]
                DurableRunRefDTO(id=run.run_id)
            )

        assert (refused.value.kind, refused.value.code) == (
            ExceptionKind.PRECONDITION,
            "durable_cancel_unsupported",
        )

    async def test_failed_runs_are_requeued_by_name(self) -> None:
        store = _store()
        run = await store.enqueue("charge", input_json=None)
        held = await store.begin(run.run_id, lease_for=timedelta(minutes=5))
        assert held is not None
        await store.fail(run.run_id, error="declined", fence=held.attempts)

        result = await RequeueFailedRuns(admin=store, tenant=_bound)(
            DurableRequeueFailedRequestDTO(name="charge")
        )

        assert result.requeued == 1

    def test_a_failed_requeue_naming_nothing_is_refused(self) -> None:
        with pytest.raises(ValidationError):
            DurableRequeueFailedRequestDTO()

    async def test_quarantined_runs_are_requeued(self) -> None:
        result = await RequeueQuarantinedRuns(admin=_store(), tenant=_bound)(
            DurableRequeueQuarantinedRequestDTO()
        )

        assert result.requeued == 0

    @pytest.mark.parametrize(
        ("handler", "args"),
        [
            pytest.param(ListDurableRuns, DurableRunListRequestDTO(), id="list"),
            pytest.param(GetDurableRun, DurableRunRefDTO(id="r"), id="get"),
            pytest.param(CancelDurableRun, DurableRunRefDTO(id="r"), id="cancel"),
            pytest.param(
                RequeueFailedRuns, DurableRequeueFailedRequestDTO(name="charge"), id="requeue-failed"
            ),
            pytest.param(
                RequeueQuarantinedRuns, DurableRequeueQuarantinedRequestDTO(), id="requeue-quarantined"
            ),
        ],
    )
    async def test_no_tenant_bound_is_refused_before_the_port(self, handler: Any, args: Any) -> None:
        # With none bound, the port acts on every tenant's runs: a misrouted request must not
        # become a cross-tenant console.
        class Untouchable:
            def __getattr__(self, name: str) -> Any:
                raise AssertionError(f"the port was reached: {name}")

        with pytest.raises(CoreException) as refused:
            await handler(admin=Untouchable(), tenant=_unbound)(args)

        assert refused.value.code == "tenant_required"

    async def test_a_single_tenant_deployment_lists_with_no_tenant_bound(self) -> None:
        store = MockDurableRunStore(state=MockState())
        await store.enqueue("charge", input_json=None)

        page = await ListDurableRuns(admin=store, tenant=_unbound, tenant_required=False)(
            DurableRunListRequestDTO()
        )

        assert [run.name for run in page.runs] == ["charge"]
