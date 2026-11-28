"""Tests for :mod:`forze.application.execution.operations.registry.registries` mutations."""

import pytest

from forze.application.execution.operations.descriptors import OperationDescriptor
from forze.application.execution.operations.planning import OperationPlan
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import exc
from forze.base.primitives import StrKeyNamespace, str_key_selector


class TestOperationRegistryMutations:
    def test_set_handler_conflict_without_override(self) -> None:
        reg = OperationRegistry(handlers={"op": lambda _ctx: None})

        with pytest.raises(exc, match="already set"):
            reg.set_handler("op", lambda _ctx: None)

    def test_set_handler_with_namespace(self) -> None:
        ns = StrKeyNamespace(prefix="docs")
        reg = OperationRegistry().set_handler(
            "get",
            lambda _ctx: None,
            namespace=ns,
        )

        assert ns.key("get") in reg._handlers

    def test_set_handlers_batch_with_namespace(self) -> None:
        ns = StrKeyNamespace(prefix="docs")
        reg = OperationRegistry().set_handlers(
            {"a": lambda _ctx: None, "b": lambda _ctx: None},
            namespace=ns,
        )

        assert ns.key("a") in reg._handlers
        assert ns.key("b") in reg._handlers

    def test_bind_requires_operations(self) -> None:
        with pytest.raises(exc, match="No operations"):
            OperationRegistry().bind()

    def test_bind_with_namespace(self) -> None:
        ns = StrKeyNamespace(prefix="docs")
        binder = OperationRegistry(handlers={ns.key("op"): lambda _ctx: None}).bind(
            "op",
            namespace=ns,
        )
        assert binder is not None

    def test_commit_patch_merges_existing_selector(self) -> None:
        reg = OperationRegistry().commit_patch("op", OperationPlan())
        merged = reg.commit_patch("op", OperationPlan())

        assert len(merged._patches) == 1

    def test_extend_plan_with_namespace(self) -> None:
        ns = StrKeyNamespace(prefix="docs")
        plan = OperationPlan()
        reg = OperationRegistry().extend_plan("get", plan, namespace=ns)

        assert ns.key("get") in reg.get_plans()

    def test_extend_plans_with_namespace(self) -> None:
        ns = StrKeyNamespace(prefix="docs")
        reg = OperationRegistry().extend_plans(
            {"get": OperationPlan()},
            namespace=ns,
        )

        assert ns.key("get") in reg.get_plans()


class TestOperationRegistryWithout:
    def test_drops_handler_plan_and_descriptor(self) -> None:
        ns = StrKeyNamespace(prefix="docs")
        reg = (
            OperationRegistry()
            .set_handlers({"get": lambda _ctx: None, "kill": lambda _ctx: None}, namespace=ns)
            .set_descriptors(
                {
                    "get": OperationDescriptor(title="Get"),
                    "kill": OperationDescriptor(title="Kill"),
                },
                namespace=ns,
            )
            .extend_plan("kill", OperationPlan(), namespace=ns)
            .commit_patch(str_key_selector.all_keys(), OperationPlan())
        )

        left = reg.without("kill", namespace=ns)

        assert left.operation_keys() == {ns.key("get")}
        assert ns.key("kill") not in left.get_plans()
        assert set(left.get_descriptors()) == {ns.key("get")}
        assert left.get_patches() == reg.get_patches()
        assert ns.key("kill") in reg.operation_keys()

    def test_a_patch_left_matching_nothing_still_freezes(self) -> None:
        reg = (
            OperationRegistry()
            .set_handlers({"get": lambda _ctx: None, "kill": lambda _ctx: None})
            .set_descriptors(
                {"get": OperationDescriptor(title="Get"), "kill": OperationDescriptor(title="Kill")}
            )
            .commit_patch(str_key_selector.exact("kill"), OperationPlan())
        )

        left = reg.without("kill")

        assert left.get_patches() == ()
        assert set(left.freeze().handlers) == {"get"}

    def test_a_patch_for_operations_a_later_merge_adds_stays(self) -> None:
        reg = (
            OperationRegistry()
            .set_handlers({"get": lambda _ctx: None, "kill": lambda _ctx: None})
            .commit_patch(str_key_selector.prefix("search."), OperationPlan())
        )

        assert reg.without("kill").get_patches() == reg.get_patches()

    def test_unknown_operation_is_refused(self) -> None:
        reg = OperationRegistry(handlers={"op": lambda _ctx: None})

        with pytest.raises(exc, match="missing"):
            reg.without("op", "missing")

    def test_requires_operations(self) -> None:
        with pytest.raises(exc, match="No operations"):
            OperationRegistry().without()
