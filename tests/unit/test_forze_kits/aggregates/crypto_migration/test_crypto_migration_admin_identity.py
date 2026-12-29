"""A12: SQLite admin target identity is a pure function of declared state."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum
from ipaddress import IPv4Address
from pathlib import Path
from types import MappingProxyType
from typing import Any
from uuid import UUID

import attrs
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, ConfigDict
from pydantic_core import Url

from forze.application.contracts.crypto import KeyRef
from forze.base.exceptions import CoreException
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    SqliteSurface,
    crypto_migration_record_spec,
)
from forze_kits.aggregates.crypto_migration.driver import _surface_config
from tests.support.crypto_migration_conformance import WHOLE

# ----------------------- #

RECORD_SPEC = crypto_migration_record_spec()
NEW = KeyRef(key_id="k2")
UNRENDERABLE = "crypto_migration.admin_identity_unrenderable"


class _Color(Enum):
    RED = "red"


@attrs.define(slots=True)
class _AttrsSlotted:
    shape: str
    payload: Any


@attrs.define(slots=False)
class _AttrsPlain:
    shape: str
    payload: Any


class _PlainDict:
    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload


class _OwnSlots:
    __slots__ = ("payload", "shape", "unset_slot")

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload


class _BaseSlots:
    __slots__ = ("shape",)


class _InheritedSlots(_BaseSlots):
    __slots__ = ("payload", "unset_slot")

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload


class _DictSubclass(dict):
    pass


class _MappingBacked(Mapping):
    __slots__ = ("_data", "label", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.label = "mapping"
        self._data = {"payload": payload}

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Any:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


class _PydanticAdmin(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    shape: str
    payload: Any


@attrs.define(slots=True)
class _CallableAdmin:
    shape: str
    payload: Any

    def __call__(self) -> str:
        return self.shape


@attrs.define(slots=True)
class _NestedAttrsA:
    value: Any


@attrs.define(slots=True)
class _NestedAttrsB:
    value: Any


@attrs.define(slots=True)
class _HolderWithNestedAttrs:
    shape: str
    payload: Any


@attrs.define(slots=True)
class _HookedPropertyAdmin:
    shape: str
    payload: Any

    @property
    def crypto_migration_target_identity(self) -> Any:
        return {"shape": self.shape, "payload": self.payload}


@attrs.define(slots=True)
class _HookedMethodAdmin:
    shape: str
    payload: Any

    def crypto_migration_target_identity(self) -> Any:
        return ["hook", self.shape, self.payload]


class _BareCallable:
    def __call__(self) -> int:
        return 1


class _RuntimeWithoutHook:
    __slots__ = ("lock", "payload", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.lock = threading.Lock()
        self.shape = shape
        self.payload = payload


class _RuntimeWithHook:
    __slots__ = ("lock", "payload", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.lock = threading.Lock()
        self.shape = shape
        self.payload = payload

    @property
    def crypto_migration_target_identity(self) -> Any:
        return {"shape": self.shape, "payload": self.payload}


def _bare_function() -> int:
    return 1


def _fingerprint(admin: Any, *, name: str = "store") -> str:
    driver = CryptoMigrationDriver(
        surfaces=(SqliteSurface(name=name, admin=admin),),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
    )
    return driver._target_fingerprint()


def _surface_sequence_fingerprint(surfaces: list[SqliteSurface]) -> str:
    driver = CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
    )
    return driver._target_fingerprint()


# ----------------------- #

_SHAPES = (
    "attrs_slotted",
    "attrs_plain",
    "plain_dict",
    "own_slots",
    "inherited_slots",
    "dict_subclass",
    "mapping_backed",
    "mapping_proxy",
    "pydantic",
    "callable_instance",
    "nested_attrs_a",
    "nested_attrs_b",
    "hook_property",
    "hook_method",
    "runtime_no_hook",
    "runtime_with_hook",
    "bare_callable",
    "bare_function",
    "lambda",
    "none",
    "bytes",
)
_REFUSED_SHAPES = frozenset(
    {
        "runtime_no_hook",
        "bare_callable",
        "bare_function",
        "lambda",
        "none",
        "bytes",
    }
)


@dataclass(frozen=True)
class _AdminSpec:
    shape: str
    payload: Any


_LEAF_SPECS = st.one_of(
    st.tuples(st.just("none"), st.just(None)),
    st.tuples(st.just("int"), st.integers(-10, 10)),
    st.tuples(st.just("str"), st.text("abcXYZ", max_size=4)),
    st.sampled_from(
        [
            ("enum", _Color.RED),
            ("uuid", UUID("12345678-1234-5678-1234-567812345678")),
            ("datetime", datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)),
            ("timedelta", timedelta(seconds=7)),
            ("decimal", Decimal("1.5")),
            ("path", Path("alpha/beta")),
            ("ip", IPv4Address("127.0.0.1")),
            ("url", Url("https://example.com/a")),
        ]
    ),
)
_SET_LEAF_SPECS = st.one_of(
    st.tuples(st.just("none"), st.just(None)),
    st.tuples(st.just("int"), st.integers(-10, 10)),
    st.tuples(st.just("str"), st.text("abcXYZ", max_size=3)),
)


def _sorted_pairs(items: Mapping[Any, Any]) -> tuple[tuple[Any, Any], ...]:
    return tuple(sorted(items.items(), key=lambda pair: str(pair[0])))


_PAYLOADS = st.recursive(
    _LEAF_SPECS,
    lambda children: st.one_of(
        st.lists(children, max_size=3).map(lambda items: ("list", tuple(items))),
        st.lists(_SET_LEAF_SPECS, max_size=3)
        .map(lambda items: frozenset(items))
        .map(lambda items: ("set", items)),
        st.dictionaries(st.integers(-3, 3), children, min_size=1, max_size=3).map(
            lambda mapping: ("map_int", _sorted_pairs(mapping))
        ),
        st.dictionaries(st.text("abcXYZ", max_size=3), children, min_size=1, max_size=3).map(
            lambda mapping: ("map_str", _sorted_pairs(mapping))
        ),
        st.dictionaries(st.text("abcXYZ", max_size=3), children, min_size=1, max_size=3).map(
            lambda mapping: ("mapping_proxy", _sorted_pairs(mapping))
        ),
        children.map(lambda child: ("nested_attrs_a", child)),
        children.map(lambda child: ("nested_attrs_b", child)),
    ),
    max_leaves=5,
)

_ADMIN_SPECS = st.builds(
    _AdminSpec,
    shape=st.sampled_from(_SHAPES),
    payload=_PAYLOADS,
)


def _leaf_value(spec: tuple[str, Any]) -> Any:
    return spec[1]


def _payload_value(spec: Any, *, reverse: bool = False) -> Any:
    kind, content = spec
    if kind in {
        "none",
        "int",
        "str",
        "enum",
        "uuid",
        "datetime",
        "timedelta",
        "decimal",
        "path",
        "ip",
        "url",
    }:
        return _leaf_value(spec)
    if kind == "list":
        return [_payload_value(item, reverse=reverse) for item in content]
    if kind == "set":
        return {_leaf_value(item) for item in content}
    if kind in {"map_int", "map_str", "mapping_proxy"}:
        items = [(key, _payload_value(value, reverse=reverse)) for key, value in content]
        if reverse:
            items.reverse()
        mapping = dict(items)
        if kind == "mapping_proxy":
            return MappingProxyType(mapping)
        return mapping
    if kind == "nested_attrs_a":
        return _NestedAttrsA(_payload_value(content, reverse=reverse))
    if kind == "nested_attrs_b":
        return _NestedAttrsB(_payload_value(content, reverse=reverse))
    raise AssertionError(kind)


def _admin_object(spec: _AdminSpec, *, reverse: bool = False) -> Any:
    shape = spec.shape
    payload = _payload_value(spec.payload, reverse=reverse)
    if shape == "attrs_slotted":
        return _AttrsSlotted(shape=shape, payload=payload)
    if shape == "attrs_plain":
        return _AttrsPlain(shape=shape, payload=payload)
    if shape == "plain_dict":
        return _PlainDict(shape, payload)
    if shape == "own_slots":
        return _OwnSlots(shape, payload)
    if shape == "inherited_slots":
        return _InheritedSlots(shape, payload)
    if shape == "dict_subclass":
        admin = _DictSubclass({"shape": shape, "payload": payload})
        admin.tags = ["schema", "config"]  # type: ignore[attr-defined]
        return admin
    if shape == "mapping_backed":
        return _MappingBacked(shape, payload)
    if shape == "mapping_proxy":
        return MappingProxyType({"shape": shape, "payload": payload})
    if shape == "pydantic":
        return _PydanticAdmin(shape=shape, payload=payload)
    if shape == "callable_instance":
        return _CallableAdmin(shape=shape, payload=payload)
    if shape == "nested_attrs_a":
        return _HolderWithNestedAttrs(shape=shape, payload=_NestedAttrsA(payload))
    if shape == "nested_attrs_b":
        return _HolderWithNestedAttrs(shape=shape, payload=_NestedAttrsB(payload))
    if shape == "hook_property":
        return _HookedPropertyAdmin(shape=shape, payload=payload)
    if shape == "hook_method":
        return _HookedMethodAdmin(shape=shape, payload=payload)
    if shape == "runtime_no_hook":
        return _RuntimeWithoutHook(shape, payload)
    if shape == "runtime_with_hook":
        return _RuntimeWithHook(shape, payload)
    if shape == "bare_callable":
        return _BareCallable()
    if shape == "bare_function":
        return _bare_function
    if shape == "lambda":
        return lambda: 1
    if shape == "none":
        return None
    if shape == "bytes":
        return b"bytes"
    raise AssertionError(shape)


def _assert_refused(admin: Any) -> None:
    with pytest.raises(CoreException) as refused:
        _fingerprint(admin)
    assert refused.value.code == UNRENDERABLE
    assert "admin" in str(refused.value)
    assert "0x" not in str(refused.value)


# ----------------------- #


@settings(max_examples=2000, deadline=None)
@given(spec=_ADMIN_SPECS)
def test_admin_identity_is_stable_and_never_renders_addresses(spec: _AdminSpec) -> None:
    first = _admin_object(spec)
    second = _admin_object(spec)

    if spec.shape in _REFUSED_SHAPES:
        _assert_refused(first)
        _assert_refused(second)
        return

    first_fingerprint = _fingerprint(first)
    assert first_fingerprint == _fingerprint(second)

    config = _surface_config(SqliteSurface(name="store", admin=first))
    encoded = json.dumps(config, sort_keys=True)
    assert " at 0x" not in encoded


@settings(max_examples=2000, deadline=None)
@given(spec=_ADMIN_SPECS)
def test_admin_identity_ignores_mapping_and_set_insertion_order(spec: _AdminSpec) -> None:
    if spec.shape in _REFUSED_SHAPES:
        _assert_refused(_admin_object(spec))
        return

    forward = _fingerprint(_admin_object(spec))
    reverse = _fingerprint(_admin_object(spec, reverse=True))
    assert forward == reverse


@settings(max_examples=2000, deadline=None)
@given(spec=_ADMIN_SPECS, other=_ADMIN_SPECS)
def test_distinct_admin_identity_means_distinct_fingerprint(
    spec: _AdminSpec, other: _AdminSpec
) -> None:
    if spec == other:
        return

    spec_refused = spec.shape in _REFUSED_SHAPES
    other_refused = other.shape in _REFUSED_SHAPES
    if spec_refused or other_refused:
        if spec_refused and other_refused:
            _assert_refused(_admin_object(spec))
            _assert_refused(_admin_object(other))
        return

    assert _fingerprint(_admin_object(spec)) != _fingerprint(_admin_object(other))


@settings(max_examples=2000, deadline=None)
@given(specs=st.lists(_ADMIN_SPECS, min_size=1, max_size=8))
def test_surface_sequences_are_stable_across_surface_list_permutations(
    specs: list[_AdminSpec],
) -> None:
    surfaces = [
        SqliteSurface(name=f"store-{index}", admin=_admin_object(spec))
        for index, spec in enumerate(specs)
    ]
    refused = [spec for spec in specs if spec.shape in _REFUSED_SHAPES]
    if refused:
        with pytest.raises(CoreException) as caught:
            _surface_sequence_fingerprint(surfaces)
        assert caught.value.code == UNRENDERABLE
        return

    forward = _surface_sequence_fingerprint(surfaces)
    reverse = _surface_sequence_fingerprint(list(reversed(surfaces)))
    fresh = _surface_sequence_fingerprint(
        [
            SqliteSurface(name=f"store-{index}", admin=_admin_object(spec))
            for index, spec in enumerate(specs)
        ]
    )
    assert forward == reverse == fresh


def test_admin_identity_is_stable_across_processes_and_hash_seeds() -> None:
    script = """
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum
from ipaddress import IPv4Address
from pathlib import PurePath
from types import MappingProxyType
from uuid import UUID

import attrs

from forze.application.contracts.crypto import KeyRef
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    SqliteSurface,
    crypto_migration_record_spec,
)
from forze_kits.aggregates.crypto_migration.driver import _surface_config
from tests.support.crypto_migration_conformance import WHOLE


class Color(Enum):
    RED = "red"


@attrs.define(slots=True)
class Nested:
    value: object


@attrs.define(slots=True)
class Admin:
    store: str
    tags: set
    mapping: MappingProxyType
    nested: Nested


admin = Admin(
    store="state",
    tags={"alpha", "beta", "gamma", "delta"},
    mapping=MappingProxyType({"z": 1, "a": 2, "m": 3}),
    nested=Nested(
        {
            "when": datetime(2026, 1, 1, tzinfo=UTC),
            "delta": timedelta(seconds=5),
            "decimal": Decimal("2.5"),
            "path": PurePath("one/two"),
            "uuid": UUID("12345678-1234-5678-1234-567812345678"),
            "ip": IPv4Address("10.0.0.1"),
            "color": Color.RED,
        }
    ),
)
driver = CryptoMigrationDriver(
    surfaces=(SqliteSurface(name="store", admin=admin),),
    suites=frozenset({WHOLE}),
    key=KeyRef(key_id="k2"),
    record_spec=crypto_migration_record_spec(),
)
print(driver._target_fingerprint())
print(json.dumps(_surface_config(driver.surfaces[0]), sort_keys=True))
"""
    root = Path(__file__).resolve().parents[5]
    outputs = []
    for seed in ("0", "1", "12345"):
        env = dict(os.environ)
        env["PYTHONHASHSEED"] = seed
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert " at 0x" not in completed.stdout
        outputs.append(completed.stdout)

    assert len(set(outputs)) == 1


class _Box:
    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value


class _PrivateSlots:
    __slots__ = ("__first", "__second")

    def __init__(self, first: int) -> None:
        self.__first = first


class _InstanceHook:
    def __init__(self, value: Any) -> None:
        self.crypto_migration_target_identity = value


class _SlotHook:
    __slots__ = ("crypto_migration_target_identity",)

    def __init__(self, value: Any) -> None:
        self.crypto_migration_target_identity = value


class _ZeroArgIdentity:
    def __call__(self) -> dict[str, str]:
        return {"hook": "callable"}


class _PlainValueHook:
    crypto_migration_target_identity = "class-value"


class _CallableClassValueHook:
    crypto_migration_target_identity = _ZeroArgIdentity()


class _ListSubclass(list):
    pass


class _SetSubclass(set):
    pass


def test_admin_identity_covers_hooks_slots_cycles_and_container_subclasses() -> None:
    assert _fingerprint({_Color.RED: "a"})
    assert _fingerprint({(1, 2): "a"})
    assert _fingerprint(_Box(_PrivateSlots(1))) != _fingerprint(_Box(_PrivateSlots(2)))

    assert _fingerprint(_InstanceHook(lambda: {"instance": "hook"}))
    assert _fingerprint(_InstanceHook("instance-value"))
    assert _fingerprint(_SlotHook({"slot": "value"}))
    assert _fingerprint(_PlainValueHook())
    assert _fingerprint(_CallableClassValueHook())
    assert _fingerprint(_Box(_HookedPropertyAdmin(shape="nested", payload=1)))

    tagged_list = _ListSubclass([1, 2])
    tagged_list.tag = "alpha"  # type: ignore[attr-defined]
    plain_list = _ListSubclass([1, 2])
    assert _fingerprint(_Box(tagged_list)) != _fingerprint(_Box(plain_list))

    tagged_set = _SetSubclass({1, 2})
    tagged_set.tag = "alpha"  # type: ignore[attr-defined]
    plain_set = _SetSubclass({1, 2})
    assert _fingerprint(_Box(tagged_set)) != _fingerprint(_Box(plain_set))

    uid = UUID("12345678-1234-5678-1234-567812345678")
    with pytest.raises(CoreException) as duplicate:
        _fingerprint({uid: "a", str(uid): "b"})
    assert duplicate.value.code == UNRENDERABLE

    cycle: list[Any] = []
    cycle.append(cycle)
    with pytest.raises(CoreException) as cyclic:
        _fingerprint({"cycle": cycle})
    assert cyclic.value.code == UNRENDERABLE

    for bad in (object(), _BareCallable(), lambda: 1):
        with pytest.raises(CoreException) as refused:
            _fingerprint(_Box(bad))
        assert refused.value.code == UNRENDERABLE
